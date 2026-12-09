"""Watermark and range extraction end to end: the real OData extractor against the mock service,
real landing, control tables, bronze and the current-state upsert on local Delta.
"""

import itertools

import pytest

from tests.mocks.odata_server import ODataMock
from workbench import control, runner
from workbench.config import parse_feed
from workbench.landing import LandingZone

_ids = itertools.count()


def order(i, modified, status="open"):
    return {"OrderID": i, "ModifiedAt": modified, "Status": status}


ROWS = [order(i, f"2026-12-09T0{i % 5}:00:00Z") for i in range(1, 11)]  # top: 04:00


@pytest.fixture
def env(spark, tmp_path, monkeypatch):
    n = next(_ids)
    for cls, defaults in (
        (control.BatchRegistry, (f"ctl.batch_log_w{n}",)),
        (control.StageRegistry, (f"ctl.stage_log_w{n}",)),
        (control.Windows, (f"ctl.extract_window_w{n}", f"ctl.checkpoint_w{n}")),
    ):
        monkeypatch.setattr(cls.__init__, "__defaults__", defaults)
    monkeypatch.setattr(
        control.record_check,
        "__kwdefaults__",
        {"batch_id": None, "pending": None, "error": None, "table": f"ctl.source_check_w{n}"},
    )
    mock = ODataMock([dict(r) for r in ROWS], entity_set="Orders", page_size=4).start()
    zone = LandingZone(local_root=tmp_path, prefix=str(tmp_path / "Files" / "landing"))
    spark.sql("CREATE SCHEMA IF NOT EXISTS shop_current")
    yield mock, zone, n
    mock.stop()


def feed_for(mock, n, extract, name="orders"):
    return parse_feed(
        f"""
name: {name}_{n}
system: shop
source: {{type: odata, uri: "{mock.url}", format: json}}
bronze: {{table: shop.orders_w{n}, strategy: append_batch, key: [OrderID]}}
extract: {extract}
match: {{keys: [OrderID]}}
apply: {{mode: upsert, table: shop_current.orders_w{n}}}
""",
        env={},
    )


WATERMARK = "{mode: watermark, column: ModifiedAt, overlap: 10m}"


def run(spark, feed, zone, run_id="run"):
    landed = runner.land_batch(spark, feed, zone, run_id)
    if landed["outcome"] == "skipped":
        return landed, None
    runner.load_bronze(spark, feed, zone, landed["batch_id"], run_id)
    return landed, runner.apply_batch(spark, feed, zone, landed["batch_id"], run_id)


def checkpoint(spark, feed):
    return control.Windows(spark).checkpoint(feed.name)


def test_first_run_reads_up_to_the_captured_top_and_checkpoints_after_the_commit(spark, env):
    mock, zone, n = env
    feed = feed_for(mock, n, WATERMARK)
    landed, applied = run(spark, feed, zone)
    assert landed["window"] == "ModifiedAt in [-inf, 2026-12-09T04:00:00Z]"
    assert applied["inserted"] == 10 and applied["checkpoint_advanced"]
    assert checkpoint(spark, feed) == "2026-12-09T04:00:00Z"


def test_nothing_new_is_a_recorded_no_change_without_reading_the_data(spark, env):
    mock, zone, n = env
    feed = feed_for(mock, n, WATERMARK)
    run(spark, feed, zone)
    mock.requests.clear()
    landed, _ = run(spark, feed, zone, "r2")
    assert landed["outcome"] == "skipped" and landed["reason"] == "nothing after the checkpoint"
    assert len(mock.requests) == 1 and "$top=1" in mock.requests[0]  # only the high-water mark probe
    checks = [r["outcome"] for r in spark.table(f"ctl.source_check_w{n}").collect()]
    assert sorted(checks) == ["new_batch", "no_change"]


def test_equal_timestamp_and_late_rows_are_picked_up_once(spark, env):
    mock, zone, n = env
    feed = feed_for(mock, n, WATERMARK)
    run(spark, feed, zone)  # checkpoint 04:00
    mock.rows += [
        order(11, "2026-12-09T04:00:00Z"),  # same timestamp as the checkpoint, committed after the read
        order(12, "2026-12-09T03:55:00Z"),  # a late commit, inside the 10m overlap
        order(13, "2026-12-09T05:00:00Z"),  # new
    ]
    landed, applied = run(spark, feed, zone, "r2")
    assert landed["window"] == "ModifiedAt in [2026-12-09T03:50:00Z, 2026-12-09T05:00:00Z]"
    assert (applied["inserted"], applied["updated"]) == (3, 0)
    assert applied["unchanged"] == 2  # rows re-read inside the overlap are compared, not duplicated
    assert spark.table(feed.apply.table).count() == 13
    landed, _ = run(spark, feed, zone, "r3")
    assert landed["outcome"] == "skipped"


def test_a_failure_between_commit_and_checkpoint_replays_harmlessly(spark, env, monkeypatch):
    mock, zone, n = env
    feed = feed_for(mock, n, WATERMARK)
    real = runner.advance_checkpoint
    monkeypatch.setattr(runner, "advance_checkpoint", lambda *a: (_ for _ in ()).throw(RuntimeError("lost")))
    with pytest.raises(RuntimeError, match="lost"):
        run(spark, feed, zone)
    assert checkpoint(spark, feed) is None and spark.table(feed.apply.table).count() == 10  # committed
    monkeypatch.setattr(runner, "advance_checkpoint", real)
    landed, _ = run(spark, feed, zone, "r2")
    assert landed["outcome"] == "skipped"  # same window, same batch, already applied
    assert checkpoint(spark, feed) == "2026-12-09T04:00:00Z"  # caught up
    assert spark.table(feed.apply.table).count() == 10


def test_a_backfill_range_leaves_the_forward_checkpoint_alone(spark, env):
    mock, zone, n = env
    forward = feed_for(mock, n, WATERMARK)
    run(spark, forward, zone)
    mock.rows += [order(20, "2026-12-01T00:00:00Z", "historic")]
    backfill = feed_for(
        mock, n, "{mode: range, column: ModifiedAt, from: '2026-12-01T00:00:00Z', to: '2026-12-02T00:00:00Z'}", "bf"
    )
    landed, applied = run(spark, backfill, zone)
    assert landed["window"] == "ModifiedAt in [2026-12-01T00:00:00Z, 2026-12-02T00:00:00Z)"
    assert applied["inserted"] == 1
    assert checkpoint(spark, forward) == "2026-12-09T04:00:00Z" and checkpoint(spark, backfill) is None
    again, _ = run(spark, backfill, zone, "r2")
    assert again["outcome"] == "skipped"  # the same range again: the same batch


def test_integer_watermarks(spark, env):
    mock, zone, n = env
    feed = feed_for(mock, n, "{mode: watermark, column: OrderID, type: integer}")
    run(spark, feed, zone)
    mock.rows += [order(11, "2026-12-09T09:00:00Z")]
    landed, applied = run(spark, feed, zone, "r2")
    assert landed["window"] == "OrderID in [10, 11]"  # >= the checkpoint: an equal id is re-read, not lost
    assert (applied["inserted"], applied["unchanged"]) == (1, 1)
