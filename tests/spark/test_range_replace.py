"""Range replacement on Delta: only the declared range changes, boundary moves fail, reruns are idempotent."""

import itertools

import pytest

from workbench.apply import DeleteLimitExceeded, RejectedDelivery
from workbench.apply.range_replace import RangeReplace
from workbench.config import parse_feed

_ids = itertools.count()
SCHEMA = "OrderID string, OrderDate string, Status string"  # as JSON lands: every value a string


def make_feed(target, year, fraction=0.5):
    return parse_feed(
        f"""
name: orders
system: shop
source: {{type: odata, uri: "https://example.test/odata/Orders", format: json}}
bronze: {{table: shop.orders, strategy: append_batch}}
extract: {{mode: range, column: OrderDate, from: "{year}-01-01T00:00:00Z", to: "{year + 1}-01-01T00:00:00Z"}}
match: {{keys: [OrderID]}}
apply: {{mode: range_replace, table: {target}, max_delete_fraction: {fraction}}}
""",
        env={},
    )


@pytest.fixture
def target(spark):
    spark.sql("CREATE SCHEMA IF NOT EXISTS shop_current")
    return f"shop_current.orders_{next(_ids)}"


def apply(spark, feed, rows, batch):
    return RangeReplace().apply(spark, spark.createDataFrame(rows, SCHEMA), feed, batch, "run-1")


def state(spark, target):
    return {r["OrderID"]: (r["Status"], r["_is_deleted"]) for r in spark.table(target).collect()}


Y1997 = [
    ("1", "1997-02-01T00:00:00Z", "open"),
    ("2", "1997-06-01T00:00:00Z", "open"),
    ("3", "1997-12-31T23:59:59Z", "open"),
]
Y1998 = [("4", "1998-01-01T00:00:00Z", "open"), ("5", "1998-03-01T00:00:00Z", "open")]


@pytest.fixture
def two_years(spark, target):
    apply(spark, make_feed(target, 1997), Y1997, "r97")
    apply(spark, make_feed(target, 1998), Y1998, "r98")
    return target


def test_only_rows_inside_the_range_change(spark, two_years):
    target = two_years
    reload = [
        ("1", "1997-02-01T00:00:00Z", "shipped"),
        ("3", "1997-12-31T23:59:59Z", "open"),
        ("6", "1997-07-01T00:00:00Z", "open"),
    ]
    out = apply(spark, make_feed(target, 1997), reload, "r97b")
    assert (out.inserted, out.updated, out.unchanged, out.deleted) == (1, 1, 1, 1)
    assert state(spark, target) == {
        "1": ("shipped", False),
        "2": ("open", True),  # gone from the source's 1997: deleted, inside the range only
        "3": ("open", False),
        "4": ("open", False),  # 1998 untouched
        "5": ("open", False),
        "6": ("open", False),
    }


def test_rerunning_a_range_changes_nothing(spark, two_years):
    target = two_years
    feed = make_feed(target, 1997)
    apply(spark, feed, Y1997[:2], "r97b")
    before = spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1").collect()[0]["version"]
    out = apply(spark, feed, Y1997[:2], "r97b")
    assert (out.inserted, out.updated, out.deleted) == (0, 0, 0)
    assert spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1").collect()[0]["version"] == before


def test_a_row_outside_the_declared_range_rejects_the_delivery(spark, two_years):
    with pytest.raises(RejectedDelivery, match="outside the declared range"):
        apply(spark, make_feed(two_years, 1997), [*Y1997, ("9", "1998-01-01T00:00:00Z", "open")], "bad")


def test_a_key_that_moved_across_the_boundary_fails_clearly(spark, two_years):
    moved = [*Y1997, ("4", "1997-11-30T00:00:00Z", "open")]  # the target has order 4 in 1998
    with pytest.raises(RejectedDelivery, match="moved across the boundary"):
        apply(spark, make_feed(two_years, 1997), moved, "bad")
    assert state(spark, two_years)["4"] == ("open", False)


def test_an_empty_range_is_refused(spark, two_years):
    with pytest.raises(RejectedDelivery, match="empty"):
        apply(spark, make_feed(two_years, 1997), [], "empty")


def test_deleting_most_of_a_range_is_refused(spark, two_years):
    with pytest.raises(DeleteLimitExceeded, match="delete 2 of 3"):
        apply(spark, make_feed(two_years, 1997, fraction=0.5), Y1997[:1], "small")


def test_sap_style_dates_are_read_as_timestamps(spark, target):
    feed = make_feed(target, 2025)
    rows = [("1", "/Date(1735689600000)/", "open"), ("2", "/Date(1765238400000)/", "open")]  # 2025-01-01, 2025-12-09
    out = apply(spark, feed, rows, "sap")
    assert out.inserted == 2
