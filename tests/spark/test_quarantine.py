"""match.on_reject: quarantine on Delta: bad rows set aside with a reason, the rest applied, replay-safe."""

import itertools
from datetime import datetime, timezone

import pytest

from workbench.apply.upsert import CurrentStateUpsert
from workbench.config import parse_feed

_ids = itertools.count()
SCHEMA = "customer_id int, name string, modified_at timestamp"


def t(hour):
    return datetime(2026, 12, 11, hour, tzinfo=timezone.utc)


def make_feed(target, duplicates="reject", sequence=False):
    contract = "  contract: {sequence: [modified_at]}" if sequence else ""
    return parse_feed(
        f"""
name: customers
system: crm
source:
  type: http_file
  uri: https://example.test/customers.parquet
  format: parquet
{contract}
bronze: {{table: crm.customers, strategy: append_batch}}
match: {{keys: [customer_id], duplicates: {duplicates}, on_reject: quarantine}}
apply: {{mode: upsert, table: {target}}}
""",
        env={},
    )


@pytest.fixture
def target(spark):
    spark.sql("CREATE SCHEMA IF NOT EXISTS crm_current")
    return f"crm_current.quarantine_{next(_ids)}"


def apply(spark, feed, rows, batch="b1"):
    return CurrentStateUpsert().apply(spark, spark.createDataFrame(rows, SCHEMA), feed, batch, "run-1")


def quarantined(spark, feed):
    rows = spark.table(feed.apply.quarantine_table).collect()
    return sorted(((r["customer_id"] or 0), r["_reason"], r["_batch_id"]) for r in rows)


def test_bad_rows_are_set_aside_and_the_rest_applied(spark, target):
    feed = make_feed(target)
    rows = [(1, "Ann", t(1)), (None, "Ghost", t(1)), (2, "Bob", t(1)), (2, "Bobby", t(2)), (3, "Cy", t(1))]
    out = apply(spark, feed, rows)
    assert (out.inserted, out.quarantined) == (2, 3)
    assert sorted(r["customer_id"] for r in spark.table(target).collect()) == [1, 3]
    assert quarantined(spark, feed) == [(0, "null key", "b1"), (2, "duplicate key", "b1"), (2, "duplicate key", "b1")]


def test_replaying_a_batch_doesnt_duplicate_its_quarantined_rows(spark, target):
    feed = make_feed(target)
    rows = [(1, "Ann", t(1)), (1, "Ann B", t(2))]
    apply(spark, feed, rows)
    out = apply(spark, feed, rows)
    assert out.quarantined == 2 and len(quarantined(spark, feed)) == 2


def test_a_tie_on_the_newest_sequence_sets_the_key_aside(spark, target):
    feed = make_feed(target, duplicates="latest", sequence=True)
    rows = [(1, "Ann", t(1)), (1, "Ann B", t(3)), (2, "Bob", t(3)), (2, "Bobby", t(3)), (2, "Bob", t(1))]
    out = apply(spark, feed, rows)
    assert (out.inserted, out.superseded, out.quarantined) == (1, 1, 3)
    assert spark.table(target).collect()[0]["name"] == "Ann B"
    assert {r[1] for r in quarantined(spark, feed)} == {"tie on the newest sequence"}


def test_a_clean_delivery_quarantines_nothing(spark, target):
    feed = make_feed(target)
    out = apply(spark, feed, [(1, "Ann", t(1))])
    assert out.quarantined == 0 and not spark.catalog.tableExists(feed.apply.quarantine_table)
