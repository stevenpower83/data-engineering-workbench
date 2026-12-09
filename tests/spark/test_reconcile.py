"""Reconciliation on local Delta against the OData mock: findings and candidates recorded, nothing changed."""

import itertools

import pytest

from tests.mocks.odata_server import ODataMock
from workbench import control, runner
from workbench.config import parse_feed

_ids = itertools.count()
SOURCE = [{"OrderID": i, "OrderDate": f"1997-0{1 + (i - 1) // 10}-15T00:00:00Z"} for i in range(1, 31)]  # 10 a month


@pytest.fixture
def env(spark, monkeypatch):
    n = next(_ids)
    monkeypatch.setattr(
        control.record_reconciliation,
        "__kwdefaults__",
        {"table": f"ctl.reconciliation_{n}", "candidate_table": f"ctl.repair_candidate_{n}"},
    )
    mock = ODataMock([dict(r) for r in SOURCE], entity_set="Orders", page_size=8).start()
    spark.sql("CREATE SCHEMA IF NOT EXISTS shop_current")
    yield mock, n
    mock.stop()


def make_feed(mock, n, reconcile):
    return parse_feed(
        f"""
name: orders_{n}
system: shop
source: {{type: odata, uri: "{mock.url}", format: json}}
bronze: {{table: shop.orders_{n}, strategy: append_batch}}
match: {{keys: [OrderID]}}
apply: {{mode: upsert, table: shop_current.orders_r{n}}}
reconcile: {reconcile}
""",
        env={},
    )


RANGES = "{column: OrderDate, every: month, from: '1997-01-01T00:00:00Z', to: '1997-04-01T00:00:00Z'}"


def target_rows(spark, feed, rows, deleted=()):
    """The apply target as JSON lands it: strings, with the deleted marker."""
    data = [(str(r["OrderID"]), r["OrderDate"], r["OrderID"] in deleted) for r in rows]
    spark.sql(f"DROP TABLE IF EXISTS {feed.apply.table}")
    spark.createDataFrame(data, "OrderID string, OrderDate string, _is_deleted boolean").write.format(
        "delta"
    ).saveAsTable(feed.apply.table)


def test_a_matching_target_reconciles_clean(spark, env):
    mock, n = env
    feed = make_feed(mock, n, f"{{keys: true, ranges: {RANGES}}}")
    target_rows(spark, feed, SOURCE)
    out = runner.reconcile_feed(spark, feed, "run-1")
    assert out["mismatches"] == 0
    assert (out["keys"]["source_keys"], out["keys"]["target_keys"]) == (30, 30)
    assert out["ranges"] == {"periods": 3, "mismatched": 0, "sample": []}
    assert set(out["limits"]) == {"keys", "ranges"}
    kinds = sorted(r["kind"] for r in spark.table(f"ctl.reconciliation_{n}").collect())
    assert kinds == ["keys", "ranges"]


def test_differences_become_repair_candidates_and_nothing_changes(spark, env):
    mock, n = env
    feed = make_feed(mock, n, f"{{keys: true, ranges: {RANGES}}}")
    target = [r for r in SOURCE if r["OrderID"] != 5] + [{"OrderID": 99, "OrderDate": "1997-03-01T00:00:00Z"}]
    target_rows(spark, feed, target, deleted={12})  # 12 was deleted in the target, but the source still has it
    before = spark.table(feed.apply.table).count()
    out = runner.reconcile_feed(spark, feed, "run-1")
    assert out["keys"]["missing_in_target"] == 2 and out["keys"]["sample_missing_in_target"] == [["12"], ["5"]]
    assert out["keys"]["sample_missing_in_source"] == [["99"]]
    assert out["ranges"]["mismatched"] == 3  # Jan -1 (5), Feb -1 (12 deleted), Mar +1 (99)
    candidates = spark.table(f"ctl.repair_candidate_{n}").collect()
    assert sorted(r["kind"] for r in candidates) == [
        "missing_in_source",
        "missing_in_target",
        "missing_in_target",
        "range_count",
        "range_count",
        "range_count",
    ]
    assert spark.table(feed.apply.table).count() == before  # findings only


def test_fail_on_mismatch_fails_after_recording(spark, env):
    mock, n = env
    feed = make_feed(mock, n, "{keys: true, fail_on_mismatch: true}")
    target_rows(spark, feed, SOURCE[:-1])
    with pytest.raises(runner.ReconciliationMismatch, match="1 difference"):
        runner.reconcile_feed(spark, feed, "run-1")
    assert spark.table(f"ctl.reconciliation_{n}").count() == 1


def test_feeds_without_a_reconcile_section_are_skipped(spark, env):
    mock, n = env
    feed = parse_feed(
        f"""
name: plain_{n}
system: shop
source: {{type: odata, uri: "{mock.url}", format: json}}
bronze: {{table: shop.plain_{n}, strategy: append_batch}}
""",
        env={},
    )
    assert runner.reconcile_feed(spark, feed, "run-1")["outcome"] == "skipped"
