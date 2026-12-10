"""The lab's record-handling drills, locally: the real feed files and fixtures, v1 then v2.

The same outcomes are checked live in Fabric (docs/operations.md, Record-handling drills).
"""

from dataclasses import replace
from pathlib import Path

from pyspark.sql import functions as F

from workbench.apply import applier_for
from workbench.config import load_feed

FIXTURES = Path("tests/fixtures/records")


def delivery(spark, name, batch):
    return spark.read.parquet(str(FIXTURES.resolve() / name)).withColumn("_batch_id", F.lit(batch))


def drill_feed(name, table):
    feed = load_feed(Path(f"feeds/{name}.yml"), env={})
    return replace(feed, patterns=replace(feed.patterns, apply=replace(feed.patterns.apply, table=table)))


def test_snapshot_drill_deletes_the_missing_customer(spark):
    spark.sql("CREATE SCHEMA IF NOT EXISTS drill_current")
    spark.sql("DROP TABLE IF EXISTS drill_current.customers_local")
    feed = drill_feed("records_drill_snapshot", "drill_current.customers_local")
    applier = applier_for("upsert")
    applier.apply(spark, delivery(spark, "customers_v1.parquet", "v1"), feed, "v1", "run")
    out = applier.apply(spark, delivery(spark, "customers_v2.parquet", "v2"), feed, "v2", "run")
    assert (out.inserted, out.updated, out.unchanged, out.deleted) == (1, 1, 4, 1)
    deleted = [r["customer_id"] for r in spark.table(feed.apply.table).where("_is_deleted").collect()]
    assert deleted == [6]


def test_history_drill_places_the_late_version_and_closes_on_the_tombstone(spark):
    spark.sql("CREATE SCHEMA IF NOT EXISTS drill_history")
    spark.sql("DROP TABLE IF EXISTS drill_history.customers_local")
    feed = drill_feed("records_drill_history", "drill_history.customers_local")
    applier = applier_for("scd2")
    v1 = delivery(spark, "history_v1.parquet", "v1")
    applier.apply(spark, v1, feed, "v1", "run")
    out = applier.apply(spark, delivery(spark, "history_v2.parquet", "v2"), feed, "v2", "run", accepted=v1)
    assert (out.inserted, out.deleted, out.updated, out.unchanged) == (1, 1, 2, 1)
    rows = spark.table(feed.apply.table).orderBy("customer_id", "_valid_from").collect()
    assert [(r["customer_id"], r["status"], r["_is_current"], r["_is_deleted"]) for r in rows] == [
        (1, "new", False, False),
        (1, "paused", False, False),
        (1, "active", True, False),
        (2, "new", False, False),
        (2, None, False, True),
        (3, "new", True, False),
    ]
