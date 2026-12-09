"""SCD2 history against real Delta tables: versions, late arrivals, tombstones, replay, rejections.

Each delivery carries `_batch_id` as bronze does; `accepted` is what the runner passes: every
delivery already applied to the target.
"""

import itertools
from datetime import datetime, timezone

import pytest
from pyspark.sql import functions as F

from workbench.apply import CompareSpecChanged, RejectedDelivery
from workbench.apply.scd2 import Scd2History
from workbench.config import parse_feed

_ids = itertools.count()
UTC = timezone.utc
SCHEMA = "customer_id int, status string, tier string, modified_at timestamp"
TOMB_SCHEMA = SCHEMA + ", is_deleted string"


def t(day):
    return datetime(2026, 12, day, tzinfo=UTC)


def make_feed(target, compare="", deletes="none"):
    contract = "{sequence: [modified_at]}"
    if deletes == "tombstone":
        contract = "{sequence: [modified_at], deletes: tombstone, flag_column: is_deleted}"
    return parse_feed(
        f"""
name: customers
system: crm
source: {{type: http_file, uri: "https://example.test/c.parquet", format: parquet, contract: {contract}}}
bronze: {{table: crm.customers, strategy: append_batch}}
match: {{keys: [customer_id]}}
{compare}
apply: {{mode: scd2, table: {target}, deletes: {deletes}}}
""",
        env={},
    )


class History:
    """Applies deliveries in turn, keeping them as the runner would find them in bronze."""

    def __init__(self, spark, feed, schema=SCHEMA):
        self.spark, self.feed, self.schema = spark, feed, schema
        self.applied = None
        self.n = 0

    def deliver(self, rows, batch=None):
        self.n += 1
        batch = batch or f"b{self.n}"
        delivery = self.spark.createDataFrame(rows, self.schema).withColumn("_batch_id", F.lit(batch))
        accepted = self.applied.where(F.col("_batch_id") != batch) if self.applied is not None else None
        out = Scd2History().apply(self.spark, delivery, self.feed, batch, "run-1", accepted=accepted)
        self.applied = delivery if self.applied is None else self.applied.unionByName(delivery)
        return out


@pytest.fixture
def target(spark):
    spark.sql("CREATE SCHEMA IF NOT EXISTS crm_history")
    return f"crm_history.scd2_{next(_ids)}"


def versions(spark, target, key=1):
    rows = spark.table(target).where(F.col("customer_id") == key).orderBy("_valid_from").collect()
    return [
        (r["status"], r["_valid_from"].day, r["_valid_to"].day if r["_valid_to"] else None, r["_is_current"])
        for r in rows
    ]


def last_version(spark, target):
    return spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1").collect()[0]["version"]


def test_one_delivery_with_several_versions_builds_the_history(spark, target):
    h = History(spark, make_feed(target))
    out = h.deliver([(1, "new", "a", t(1)), (1, "active", "a", t(3)), (2, "new", "b", t(2))])
    assert (out.created_table, out.inserted) == (True, 3)
    assert versions(spark, target) == [("new", 1, 3, False), ("active", 3, None, True)]


def test_a_new_version_closes_the_current_one(spark, target):
    h = History(spark, make_feed(target))
    h.deliver([(1, "new", "a", t(1))])
    out = h.deliver([(1, "active", "a", t(4))])
    assert (out.inserted, out.updated) == (1, 1)  # one version added, one closed
    assert versions(spark, target) == [("new", 1, 4, False), ("active", 4, None, True)]


def test_an_unchanged_row_with_a_newer_sequence_isnt_a_new_version(spark, target):
    h = History(spark, make_feed(target, compare="compare: {columns: [status]}"))
    h.deliver([(1, "new", "a", t(1))])
    out = h.deliver([(1, "new", "z", t(5))])  # only an untracked attribute changed
    assert (out.inserted, out.updated, out.unchanged) == (0, 0, 1)
    assert versions(spark, target) == [("new", 1, None, True)]


def test_replaying_a_batch_writes_nothing(spark, target):
    h = History(spark, make_feed(target))
    h.deliver([(1, "new", "a", t(1)), (1, "active", "a", t(3))])
    before = last_version(spark, target)
    out = h.deliver([(1, "new", "a", t(1)), (1, "active", "a", t(3))], batch="b1")
    assert (out.inserted, out.updated, out.removed) == (0, 0, 0)
    assert last_version(spark, target) == before


def test_a_late_arrival_splits_the_version_that_covered_its_time(spark, target):
    h = History(spark, make_feed(target))
    h.deliver([(1, "new", "a", t(1)), (1, "closed", "a", t(9))])
    out = h.deliver([(1, "active", "a", t(5))])
    assert out.inserted == 1
    assert versions(spark, target) == [("new", 1, 5, False), ("active", 5, 9, False), ("closed", 9, None, True)]


def test_a_late_change_between_two_equal_versions_lands_in_the_right_place(spark, target):
    # new@1 and new@7 collapse into one stored version; the change at day 4 must split it, and the
    # day-7 delivery (kept in bronze) restores "new" from day 7. A stored-history rebuild would lose it.
    h = History(spark, make_feed(target))
    h.deliver([(1, "new", "a", t(1))])
    h.deliver([(1, "new", "a", t(7))])
    assert versions(spark, target) == [("new", 1, None, True)]
    h.deliver([(1, "paused", "a", t(4))])
    assert versions(spark, target) == [("new", 1, 4, False), ("paused", 4, 7, False), ("new", 7, None, True)]


def test_a_late_arrival_equal_to_its_successor_removes_the_redundant_version(spark, target):
    h = History(spark, make_feed(target))
    h.deliver([(1, "new", "a", t(1)), (1, "active", "a", t(6))])
    out = h.deliver([(1, "active", "a", t(3))])  # active started earlier than we knew
    assert (out.inserted, out.removed) == (1, 1)
    assert versions(spark, target) == [("new", 1, 3, False), ("active", 3, None, True)]


def test_a_tombstone_closes_the_history_and_a_later_version_reopens_it(spark, target):
    h = History(spark, make_feed(target, deletes="tombstone"), TOMB_SCHEMA)
    h.deliver([(1, "new", "a", t(1), None)])
    out = h.deliver([(1, None, None, t(4), "true")])
    assert (out.deleted, out.updated) == (1, 1)
    rows = spark.table(target).orderBy("_valid_from").collect()
    assert [(r["_is_deleted"], r["_is_current"], r["_valid_to"] is None) for r in rows] == [
        (False, False, False),
        (True, False, True),
    ]
    assert versions(spark, target)[0][2] == 4  # closed when the tombstone says, not when it loaded
    h.deliver([(1, "back", "a", t(8), None)])
    current = spark.table(target).where("_is_current").collect()
    assert [r["status"] for r in current] == ["back"]


def test_different_rows_sharing_a_key_and_sequence_are_rejected(spark, target):
    h = History(spark, make_feed(target))
    with pytest.raises(RejectedDelivery, match="sharing one modified_at"):
        h.deliver([(1, "new", "a", t(1)), (1, "active", "a", t(1))])
    assert not spark.catalog.tableExists(target)


def test_identical_rows_sharing_a_key_and_sequence_collapse(spark, target):
    h = History(spark, make_feed(target))
    out = h.deliver([(1, "new", "a", t(1)), (1, "new", "a", t(1))])
    assert out.inserted == 1


def test_a_version_recorded_earlier_cant_be_changed_in_place(spark, target):
    h = History(spark, make_feed(target))
    h.deliver([(1, "new", "a", t(1))])
    with pytest.raises(RejectedDelivery, match="already recorded with different content"):
        h.deliver([(1, "renamed", "a", t(1))])


def test_null_sequence_values_are_rejected(spark, target):
    h = History(spark, make_feed(target))
    with pytest.raises(RejectedDelivery, match="effective time"):
        h.deliver([(1, "new", "a", None)])


def test_a_changed_comparison_fails_unless_a_rebuild_is_accepted(spark, target):
    h = History(spark, make_feed(target))
    h.deliver([(1, "new", "a", t(1)), (1, "new", "b", t(3))])
    assert len(versions(spark, target)) == 2  # tier is tracked by default
    h.feed = make_feed(target, compare="compare: {columns: [status]}")
    with pytest.raises(CompareSpecChanged, match="update_all"):
        h.deliver([(2, "new", "a", t(1))])
    h.feed = make_feed(target, compare="compare: {columns: [status], on_spec_change: update_all}")
    h.deliver([(2, "new", "a", t(1))])
    assert versions(spark, target) == [("new", 1, None, True)]  # rebuilt: tier no longer splits it
