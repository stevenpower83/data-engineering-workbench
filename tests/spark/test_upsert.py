"""CurrentStateUpsert against real Delta tables: inserts, changes, replays, rejections, ordering."""

import itertools
from datetime import datetime, timezone
from decimal import Decimal

import pytest

from workbench.apply import CompareSpecChanged, RejectedDelivery
from workbench.apply.upsert import CurrentStateUpsert
from workbench.config import parse_feed
from workbench.schema import SchemaDriftError

_ids = itertools.count()
UTC = timezone.utc
SCHEMA = "customer_id int, name string, status string, credit decimal(10,2)"


def make_feed(target: str, match="{keys: [customer_id]}", compare="", contract=""):
    text = f"""
name: customers
system: crm
source:
  type: http_file
  uri: https://example.test/customers.parquet
  format: parquet
{contract}
bronze: {{table: crm.customers, strategy: append_batch}}
match: {match}
{compare}
apply: {{mode: upsert, table: {target}}}
"""
    return parse_feed(text, env={})


@pytest.fixture
def target(spark):
    name = f"current_{next(_ids)}"
    spark.sql("CREATE SCHEMA IF NOT EXISTS crm_current")
    return f"crm_current.{name}"


def apply(spark, feed, rows, schema=SCHEMA, batch="b1"):
    delivery = spark.createDataFrame(rows, schema)
    return CurrentStateUpsert().apply(spark, delivery, feed, batch, "run-1")


def state(spark, target, columns="customer_id, name, status, credit"):
    return sorted(tuple(r) for r in spark.table(target).selectExpr(*columns.split(", ")).collect())


V1 = [(1, "Ann", "active", Decimal("10.00")), (2, "Bob", "active", None), (3, "Cy", "lapsed", Decimal("0.50"))]


def test_first_delivery_creates_the_target(spark, target):
    out = apply(spark, make_feed(target), V1)
    assert (out.created_table, out.inserted, out.updated) == (True, 3, 0)
    assert state(spark, target) == sorted(V1)
    assert out.compare_spec.startswith("rowhash-v1:sha256:")


def test_inserts_changed_and_unchanged_matches(spark, target):
    feed = make_feed(target)
    apply(spark, feed, V1)
    v2 = [
        (1, "Ann", "active", Decimal("10.0")),  # same value, different scale: unchanged
        (2, "Bob", "active", Decimal("0.00")),  # NULL -> 0: a change
        (3, "Cy", "active", Decimal("0.50")),  # status change
        (4, "Di", "active", None),  # new key
    ]
    out = apply(spark, feed, v2, batch="b2")
    assert (out.inserted, out.updated, out.unchanged, out.stale) == (1, 2, 1, 0)
    rows = {r["customer_id"]: r for r in spark.table(target).collect()}
    assert rows[1]["_batch_id"] == "b1"  # unchanged rows keep the batch that last changed them
    assert rows[2]["_batch_id"] == rows[3]["_batch_id"] == rows[4]["_batch_id"] == "b2"
    assert state(spark, target) == sorted(
        [(1, "Ann", "active", Decimal("10.00")), (2, "Bob", "active", Decimal("0.00")), *v2[2:]]
    )


def test_replaying_a_committed_batch_changes_nothing(spark, target):
    feed = make_feed(target)
    apply(spark, feed, V1)
    version = spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1").collect()[0]["version"]
    out = apply(spark, feed, V1)
    assert (out.inserted, out.updated, out.unchanged) == (0, 0, 3)
    assert spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1").collect()[0]["version"] == version  # no commit


def test_keys_missing_from_a_delivery_are_left_alone(spark, target):
    feed = make_feed(target)
    apply(spark, feed, V1)
    out = apply(spark, feed, [V1[0]], batch="b2")
    assert out.deleted == 0 and spark.table(target).count() == 3


def test_composite_keys(spark, target):
    feed = make_feed(target, match="{keys: [student_id, enrolment_id]}")
    schema = "student_id int, enrolment_id string, status string"
    apply(spark, feed, [(1, "E1", "open"), (1, "E2", "open"), (2, "E1", "open")], schema)
    out = apply(spark, feed, [(1, "E1", "open"), (1, "E2", "closed"), (2, "E2", "open")], schema, "b2")
    assert (out.inserted, out.updated, out.unchanged) == (1, 1, 1)
    assert spark.table(target).count() == 4


def test_system_qualified_keys_keep_systems_apart(spark, target):
    feed = make_feed(target, match="{keys: [customer_id], qualify_with_system: true}")
    apply(spark, feed, V1)
    row = spark.table(target).where("customer_id = 1").collect()[0]
    assert row["_source_system"] == "crm"


def test_null_keys_reject_the_whole_delivery(spark, target):
    feed = make_feed(target)
    with pytest.raises(RejectedDelivery, match="null key") as err:
        apply(spark, feed, [*V1, (None, "Ghost", "active", None)])
    assert err.value.rejected == 1
    assert not spark.catalog.tableExists(target)  # nothing written


def test_duplicate_keys_are_rejected_by_default(spark, target):
    feed = make_feed(target)
    apply(spark, feed, V1)
    with pytest.raises(RejectedDelivery, match="more than once") as err:
        apply(spark, feed, [*V1, (1, "Ann", "lapsed", None)], batch="b2")
    assert err.value.rejected == 2
    assert state(spark, target) == sorted(V1)  # unchanged


SEQ_SCHEMA = "customer_id int, name string, status string, modified_at timestamp"
SEQ = "  contract: {delivery: partial, sequence: [modified_at]}"


def t(hour):
    return datetime(2026, 12, 7, hour, tzinfo=UTC)


def test_latest_per_key_keeps_the_newest_version(spark, target):
    feed = make_feed(target, match="{keys: [customer_id], duplicates: latest}", contract=SEQ)
    rows = [(1, "Ann", "draft", t(1)), (1, "Ann", "active", t(3)), (1, "Ann", "pending", t(2)), (2, "Bob", "x", t(1))]
    out = apply(spark, feed, rows, SEQ_SCHEMA)
    assert (out.inserted, out.superseded) == (2, 2)
    assert spark.table(target).where("customer_id = 1").collect()[0]["status"] == "active"


def test_a_tie_on_the_newest_sequence_is_rejected_not_guessed(spark, target):
    feed = make_feed(target, match="{keys: [customer_id], duplicates: latest}", contract=SEQ)
    with pytest.raises(RejectedDelivery, match="newest sequence"):
        apply(spark, feed, [(1, "Ann", "active", t(3)), (1, "Ann", "lapsed", t(3))], SEQ_SCHEMA)


def test_identical_rows_sharing_the_newest_sequence_are_not_a_tie(spark, target):
    feed = make_feed(target, match="{keys: [customer_id], duplicates: latest}", contract=SEQ)
    out = apply(spark, feed, [(1, "Ann", "active", t(3)), (1, "Ann", "active", t(3))], SEQ_SCHEMA)
    assert (out.inserted, out.superseded) == (1, 1)


def test_null_sequence_values_are_rejected(spark, target):
    feed = make_feed(target, match="{keys: [customer_id], duplicates: latest}", contract=SEQ)
    with pytest.raises(RejectedDelivery, match="null sequence"):
        apply(spark, feed, [(1, "Ann", "active", None)], SEQ_SCHEMA)


def test_late_arriving_older_versions_dont_overwrite_newer_ones(spark, target):
    feed = make_feed(target, contract=SEQ)
    apply(spark, feed, [(1, "Ann", "active", t(5)), (2, "Bob", "active", t(5))], SEQ_SCHEMA)
    late = [(1, "Ann", "draft", t(4)), (2, "Bob", "lapsed", t(6)), (3, "Cy", "new", t(1))]
    out = apply(spark, feed, late, SEQ_SCHEMA, "b2")
    assert (out.inserted, out.updated, out.stale) == (1, 1, 1)
    rows = {r["customer_id"]: r["status"] for r in spark.table(target).collect()}
    assert rows == {1: "active", 2: "lapsed", 3: "new"}


def test_a_newer_sequence_with_the_same_content_updates_the_version(spark, target):
    feed = make_feed(target, compare="compare: {columns: [name, status]}", contract=SEQ)
    apply(spark, feed, [(1, "Ann", "active", t(5))], SEQ_SCHEMA)
    out = apply(spark, feed, [(1, "Ann", "active", t(7))], SEQ_SCHEMA, "b2")
    assert out.updated == 1  # otherwise a later delivery stamped t(6) would look newer than this one
    out = apply(spark, feed, [(1, "Ann", "lapsed", t(6))], SEQ_SCHEMA, "b3")
    assert out.stale == 1


def test_selected_columns_ignore_changes_elsewhere(spark, target):
    feed = make_feed(target, compare="compare: {mode: columns, columns: [status]}")
    apply(spark, feed, V1)
    out = apply(spark, feed, [(1, "Ann B", "active", Decimal("99.00"))], batch="b2")
    assert (out.updated, out.unchanged) == (0, 1)
    out = apply(spark, feed, [(1, "Ann", None, Decimal("10.00"))], batch="b3")
    assert out.updated == 1  # active -> NULL is a change (null-safe comparison)


def test_row_hash_over_selected_columns(spark, target):
    feed = make_feed(target, compare="compare: {exclude: [credit]}")
    apply(spark, feed, V1)
    out = apply(spark, feed, [(1, "Ann", "active", Decimal("55.00")), (2, "Bobby", "active", None)], batch="b2")
    assert (out.updated, out.unchanged) == (1, 1)


def test_always_update_rewrites_every_match(spark, target):
    feed = make_feed(target, compare="compare: {mode: always, reason: source sends only changed rows}")
    apply(spark, feed, V1)
    out = apply(spark, feed, V1, batch="b2")
    assert (out.updated, out.unchanged) == (3, 0)


def test_a_changed_comparison_definition_fails_unless_accepted(spark, target):
    apply(spark, make_feed(target), V1)
    narrower = make_feed(target, compare="compare: {columns: [status]}")
    with pytest.raises(CompareSpecChanged, match="update_all"):
        apply(spark, narrower, V1, batch="b2")
    accepted = make_feed(target, compare="compare: {columns: [status], on_spec_change: update_all}")
    out = apply(spark, accepted, V1, batch="b2")
    assert out.updated == 3  # one-time rewrite under the new definition
    out = apply(spark, narrower, V1, batch="b3")
    assert (out.updated, out.unchanged) == (0, 3)


def test_a_new_source_column_is_added_and_compared(spark, target):
    feed = make_feed(target, compare="compare: {columns: [status, tier]}")
    apply(spark, feed, [(1, "Ann", "active", None, "gold")], SCHEMA + ", tier string")
    out = apply(spark, feed, [(1, "Ann", "active", None, "gold", "x")], SCHEMA + ", tier string, region string", "b2")
    assert out.added_columns == ("region",) and out.unchanged == 1
    assert "region" in spark.table(target).columns


def test_a_changed_column_type_fails(spark, target):
    feed = make_feed(target)
    apply(spark, feed, V1)
    with pytest.raises(SchemaDriftError):
        apply(spark, feed, [(1, "Ann", "active", "ten")], "customer_id int, name string, status string, credit string")


def test_columns_the_source_stopped_sending_are_nulled_on_update(spark, target):
    feed = make_feed(target, compare="compare: {columns: [status]}")
    apply(spark, feed, V1)
    out = apply(spark, feed, [(1, "Ann", "lapsed")], "customer_id int, name string, status string", "b2")
    assert out.updated == 1
    row = spark.table(target).where("customer_id = 1").collect()[0]
    assert row["credit"] is None and row["status"] == "lapsed"


def test_configured_columns_must_exist_in_the_delivery(spark, target):
    feed = make_feed(target, compare="compare: {columns: [status, missing_col]}")
    with pytest.raises(ValueError, match="missing_col"):
        apply(spark, feed, V1)
