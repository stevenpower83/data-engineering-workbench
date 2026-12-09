"""Deletes in the current-state upsert: tombstones and missing keys, against real Delta tables."""

import itertools
from datetime import datetime, timezone

import pytest

from workbench.apply import DeleteLimitExceeded, RejectedDelivery
from workbench.apply.upsert import CurrentStateUpsert
from workbench.config import parse_feed

_ids = itertools.count()
UTC = timezone.utc
SCHEMA = "customer_id int, name string, is_deleted string"
SEQ_SCHEMA = "customer_id int, name string, is_deleted string, modified_at timestamp"


def make_feed(target, deletes, contract, system="crm", match="{keys: [customer_id]}", extra=""):
    text = f"""
name: customers_{system}
system: {system}
source:
  type: http_file
  uri: https://example.test/customers.parquet
  format: parquet
  contract: {contract}
bronze: {{table: crm.customers, strategy: append_batch}}
match: {match}
apply: {{mode: upsert, table: {target}, deletes: {deletes}{extra}}}
"""
    return parse_feed(text, env={})


TOMB = "{deletes: tombstone, flag_column: is_deleted}"
TOMB_SEQ = "{deletes: tombstone, flag_column: is_deleted, sequence: [modified_at]}"
COMPLETE = "{delivery: complete}"


@pytest.fixture
def target(spark):
    spark.sql("CREATE SCHEMA IF NOT EXISTS crm_current")
    return f"crm_current.deletes_{next(_ids)}"


def apply(spark, feed, rows, schema=SCHEMA, batch="b1"):
    return CurrentStateUpsert().apply(spark, spark.createDataFrame(rows, schema), feed, batch, "run-1")


def live(spark, target):
    return sorted(r["customer_id"] for r in spark.table(target).where("NOT _is_deleted").collect())


def deleted(spark, target):
    return {r["customer_id"]: r["_batch_id"] for r in spark.table(target).where("_is_deleted").collect()}


def version(spark, target):
    return spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1").collect()[0]["version"]


def t(hour):
    return datetime(2026, 12, 9, hour, tzinfo=UTC)


V1 = [(1, "Ann", None), (2, "Bob", "false"), (3, "Cy", "0")]


# --- tombstones -------------------------------------------------------------------------------
def test_a_tombstone_marks_its_key_deleted_and_keeps_the_row(spark, target):
    feed = make_feed(target, "tombstone", TOMB)
    apply(spark, feed, V1)
    out = apply(spark, feed, [(2, "Bob", "true"), (4, "Di", None)], batch="b2")
    assert (out.inserted, out.deleted) == (1, 1)
    assert live(spark, target) == [1, 3, 4]
    assert deleted(spark, target) == {2: "b2"}  # which batch deleted it


def test_replaying_a_tombstone_changes_nothing(spark, target):
    feed = make_feed(target, "tombstone", TOMB)
    apply(spark, feed, V1)
    apply(spark, feed, [(2, "Bob", "X")], batch="b2")  # SAP-style flag
    before = version(spark, target)
    out = apply(spark, feed, [(2, "Bob", "X")], batch="b2")
    assert (out.deleted, out.unchanged) == (0, 1)
    assert version(spark, target) == before


def test_a_tombstone_for_an_unknown_key_writes_nothing(spark, target):
    feed = make_feed(target, "tombstone", TOMB)
    out = apply(spark, feed, [(1, "Ann", None), (9, "Ghost", "true")])
    assert (out.inserted, out.unchanged) == (1, 1)
    assert spark.table(target).count() == 1


def test_a_deleted_key_that_arrives_again_is_restored(spark, target):
    feed = make_feed(target, "tombstone", TOMB)
    apply(spark, feed, V1)
    apply(spark, feed, [(1, "Ann", "true")], batch="b2")
    out = apply(spark, feed, [(1, "Ann", None)], batch="b3")  # same content as before the delete
    assert out.updated == 1
    assert 1 in live(spark, target)


def test_with_a_sequence_an_older_tombstone_is_stale(spark, target):
    feed = make_feed(target, "tombstone", TOMB_SEQ)
    apply(spark, feed, [(1, "Ann", None, t(5))], SEQ_SCHEMA)
    out = apply(spark, feed, [(1, "Ann", "true", t(4))], SEQ_SCHEMA, "b2")
    assert (out.stale, out.deleted) == (1, 0)
    assert live(spark, target) == [1]


def test_with_a_sequence_a_late_older_version_cant_resurrect_a_deleted_key(spark, target):
    feed = make_feed(target, "tombstone", TOMB_SEQ)
    apply(spark, feed, [(1, "Ann", None, t(5))], SEQ_SCHEMA)
    apply(spark, feed, [(1, "Ann", "true", t(7))], SEQ_SCHEMA, "b2")
    out = apply(spark, feed, [(1, "Ann B", None, t(6))], SEQ_SCHEMA, "b3")
    assert out.stale == 1
    assert deleted(spark, target) == {1: "b2"}
    out = apply(spark, feed, [(1, "Ann C", None, t(8))], SEQ_SCHEMA, "b4")  # a genuinely newer version
    assert out.updated == 1 and live(spark, target) == [1]


# --- missing keys -----------------------------------------------------------------------------
def test_keys_missing_from_a_complete_snapshot_are_marked_deleted(spark, target):
    feed = make_feed(target, "missing_keys", COMPLETE, extra=", max_delete_fraction: 0.5")
    apply(spark, feed, V1)
    out = apply(spark, feed, [(1, "Ann", None), (3, "Cy", "0"), (4, "Di", None)], batch="b2")
    assert (out.inserted, out.unchanged, out.deleted) == (1, 2, 1)
    assert live(spark, target) == [1, 3, 4] and deleted(spark, target) == {2: "b2"}
    before = version(spark, target)
    out = apply(spark, feed, [(1, "Ann", None), (3, "Cy", "0"), (4, "Di", None)], batch="b2")
    assert out.deleted == 0 and version(spark, target) == before  # replay: already deleted


def test_a_missing_key_that_reappears_is_restored(spark, target):
    feed = make_feed(target, "missing_keys", COMPLETE, extra=", max_delete_fraction: 0.5")
    apply(spark, feed, V1)
    apply(spark, feed, V1[:2], batch="b2")
    out = apply(spark, feed, V1, batch="b3")
    assert (out.updated, out.deleted) == (1, 0)
    assert live(spark, target) == [1, 2, 3]


def test_an_empty_snapshot_is_refused(spark, target):
    feed = make_feed(target, "missing_keys", COMPLETE)
    apply(spark, feed, V1)
    with pytest.raises(RejectedDelivery, match="empty"):
        apply(spark, feed, [], batch="b2")
    assert live(spark, target) == [1, 2, 3]


def test_an_unexpectedly_small_snapshot_is_refused(spark, target):
    feed = make_feed(target, "missing_keys", COMPLETE)  # default limit: 20% of the keys
    apply(spark, feed, V1)
    before = version(spark, target)
    with pytest.raises(DeleteLimitExceeded, match="delete 2 of 3 keys"):
        apply(spark, feed, [V1[0]], batch="b2")
    assert version(spark, target) == before  # nothing written


def test_missing_key_deletes_are_scoped_to_the_feeds_own_system(spark, target):
    qualified = "{keys: [customer_id], qualify_with_system: true}"
    crm = make_feed(target, "missing_keys", COMPLETE, match=qualified, extra=", max_delete_fraction: 0.5")
    erp = make_feed(target, "missing_keys", COMPLETE, system="erp", match=qualified)
    apply(spark, crm, V1)
    apply(spark, erp, [(1, "Ann (erp)", None), (7, "Gus", None)], batch="e1")
    out = apply(spark, crm, V1[:2], batch="b2")
    assert out.deleted == 1
    rows = {(r["_source_system"], r["customer_id"]): r["_is_deleted"] for r in spark.table(target).collect()}
    assert rows == {
        ("crm", 1): False,
        ("crm", 2): False,
        ("crm", 3): True,
        ("erp", 1): False,  # same id, other system: untouched
        ("erp", 7): False,
    }


def test_switching_deletes_on_for_an_existing_target_adds_the_marker(spark, target):
    plain = parse_feed(
        f"""
name: customers
system: crm
source: {{type: http_file, uri: "https://example.test/c.parquet", format: parquet, contract: {COMPLETE}}}
bronze: {{table: crm.customers, strategy: append_batch}}
match: {{keys: [customer_id]}}
apply: {{mode: upsert, table: {target}}}
""",
        env={},
    )
    apply(spark, plain, V1)
    assert "_is_deleted" not in spark.table(target).columns
    feed = make_feed(target, "missing_keys", COMPLETE, extra=", max_delete_fraction: 0.5")
    out = apply(spark, feed, V1[:2], batch="b2")
    assert out.deleted == 1 and live(spark, target) == [1, 2]
    assert spark.table(target).where("_is_deleted IS NULL").count() == 0
