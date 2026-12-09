"""Reconciliation rules (plain Python) and the reconcile feed section."""

import pytest

from tests.mocks.odata_server import ODataMock
from workbench.config import ConfigError, parse_feed
from workbench.extract import ODataExtractor
from workbench.extract.window import periods
from workbench.reconcile import LIMITS, PeriodCount, RangeResult, compare_keys, summary


def test_key_sets_name_both_kinds_of_difference():
    result = compare_keys([(1,), (2,), (3,)], [("2",), ("3",), ("9",)])  # a JSON source vs string bronze
    assert result.missing_in_target == [("1",)]
    assert result.missing_in_source == [("9",)]  # a delete candidate, not a delete
    assert result.mismatches == 2
    assert summary(result)["sample_missing_in_source"] == [["9"]]


def test_composite_keys_and_equal_sets():
    assert compare_keys([(1, "A"), (1, "B")], [("1", "B"), ("1", "A")]).mismatches == 0


def test_period_counts_report_only_mismatched_periods():
    result = RangeResult([PeriodCount("a", "b", 10, 10), PeriodCount("b", "c", 7, 9)])
    assert [p.lower for p in result.mismatched] == ["b"] and result.mismatched[0].difference == -2
    assert summary(result) == {
        "periods": 2,
        "mismatched": 1,
        "sample": [{"from": "b", "to": "c", "source": 7, "target": 9}],
    }


def test_every_result_says_what_it_cant_prove():
    assert "attribute differences" in LIMITS["keys"] and "cancel out" in LIMITS["ranges"]


def test_calendar_periods_end_at_the_upper_bound():
    months = periods("timestamp", "1996-07-15T00:00:00Z", "1996-10-01T00:00:00Z", "month")
    assert [(w.lower, w.upper) for w in months] == [
        ("1996-07-15T00:00:00Z", "1996-08-15T00:00:00Z"),
        ("1996-08-15T00:00:00Z", "1996-09-15T00:00:00Z"),
        ("1996-09-15T00:00:00Z", "1996-10-01T00:00:00Z"),
    ]
    assert len(periods("timestamp", "1996-12-01T00:00:00Z", "1998-01-01T00:00:00Z", "year")) == 2
    assert [(w.lower, w.upper) for w in periods("integer", "0", "25", 10)] == [("0", "10"), ("10", "20"), ("20", "25")]


BASE = """
name: orders
system: shop
source: {{type: {type}, uri: "https://example.test/odata/Orders", format: json}}
bronze: {{table: shop.orders, strategy: append_batch}}
match: {{keys: [OrderID]}}
apply: {{mode: upsert, table: shop_current.orders}}
reconcile: {reconcile}
"""


def feed(reconcile, source_type="odata"):
    return parse_feed(BASE.format(type=source_type, reconcile=reconcile), env={})


def test_reconcile_section():
    f = feed(
        "{keys: true, ranges: {column: OrderDate, every: month, "
        "from: '1996-07-01T00:00:00Z', to: '1998-06-01T00:00:00Z'}}"
    )
    r = f.patterns.reconcile
    assert r.keys and r.ranges.every == "month" and not r.fail_on_mismatch


@pytest.mark.parametrize(
    "reconcile, message",
    [
        ("{}", "needs keys: true, ranges, or both"),
        ("{ranges: {column: d, every: week, from: '2026-01-01T00:00:00Z', to: '2026-02-01T00:00:00Z'}}", "every must"),
        ("{ranges: {column: n, type: integer, every: 0, from: 0, to: 10}}", "positive step"),
        ("{ranges: {column: d, every: day, from: '2026-02-01T00:00:00Z', to: '2026-01-01T00:00:00Z'}}", "after"),
        ("{ranges: {column: d, every: day, from: '2020-01-01T00:00:00Z', to: '2026-01-01T00:00:00Z'}}", "500 periods"),
        ("{keys: true, mode: fast}", "unknown settings"),
    ],
)
def test_invalid_reconcile_sections(reconcile, message):
    with pytest.raises(ConfigError, match=message):
        feed(reconcile)


def test_reconcile_needs_an_apply_target_and_a_source_that_can_list_keys():
    with pytest.raises(ConfigError, match="isn't supported by source type 'http_file'"):
        parse_feed(BASE.format(type="http_file", reconcile="{keys: true}").replace("json", "parquet"), env={})
    text = (
        BASE.format(type="odata", reconcile="{keys: true}")
        .replace("apply: {mode: upsert, table: shop_current.orders}\n", "")
        .replace("match: {keys: [OrderID]}\n", "")
    )
    with pytest.raises(ConfigError, match="needs an apply section"):
        parse_feed(text, env={})


def test_odata_keys_read_only_the_key_columns():
    mock = ODataMock([{"OrderID": i, "Total": i * 2} for i in range(1, 46)], entity_set="Orders").start()
    try:
        keys = ODataExtractor(mock.url).keys(("OrderID",))
        assert keys == [(i,) for i in range(1, 46)]
        assert all("$select=OrderID" in p for p in mock.requests)
    finally:
        mock.stop()
