"""Walk the enrolments example through five deliveries on local Spark + Delta.

    uv sync --extra spark          # and a Java 17 runtime on PATH or in JAVA_HOME
    uv run python examples/patterns/demo.py

Each step prints what the upsert did. The data is synthetic.
"""

from __future__ import annotations

import sys
import tempfile
from datetime import date, datetime, timezone
from pathlib import Path

from workbench.apply import RejectedDelivery
from workbench.apply.upsert import CurrentStateUpsert
from workbench.config import load_feed

FEED = Path(__file__).with_name("enrolments.yml")
SCHEMA = (
    "student_id int, enrolment_id string, school_id string, status string, "
    "start_date date, end_date date, modified_at timestamp"
)


def at(day: int, hour: int = 9) -> datetime:
    return datetime(2026, 12, day, hour, tzinfo=timezone.utc)


START = date(2027, 1, 27)
DELIVERIES = [
    (
        "1. first delivery",
        [
            (1001, "E1", "S01", "enrolled", START, None, at(1)),
            (1001, "E2", "S01", "enrolled", START, None, at(1)),
            (1002, "E1", "S02", "enrolled", START, None, at(1)),
        ],
    ),
    (
        "2. a change, a new enrolment, and two versions of one record",
        [
            (1001, "E1", "S01", "withdrawn", START, date(2027, 3, 1), at(2)),
            (1003, "E1", "S01", "pending", START, None, at(2, 9)),
            (1003, "E1", "S01", "enrolled", START, None, at(2, 15)),  # newer version wins
        ],
    ),
    ("3. the same delivery again (a replay)", None),
    (
        "4. a late, older version of 1001/E1",
        [
            (1001, "E1", "S01", "enrolled", START, None, at(1, 12)),  # older than the withdrawal
        ],
    ),
    (
        "5. an ambiguous delivery: two different versions with the same timestamp",
        [
            (1002, "E1", "S02", "deferred", START, None, at(5)),
            (1002, "E1", "S03", "enrolled", START, None, at(5)),
        ],
    ),
]


def spark_session(warehouse: str):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[2]")
        .appName("patterns-demo")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", warehouse)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def main() -> int:
    feed = load_feed(FEED, env={})
    with tempfile.TemporaryDirectory() as warehouse:
        spark = spark_session(warehouse)
        previous = None
        for step, (title, rows) in enumerate(DELIVERIES, start=1):
            rows = previous if rows is None else rows
            delivery = spark.createDataFrame(rows, SCHEMA)
            print(f"\n{title}")
            try:
                out = CurrentStateUpsert().apply(spark, delivery, feed, f"batch{step}", "demo")
                print(
                    f"   inserted {out.inserted}, updated {out.updated}, unchanged {out.unchanged}, "
                    f"stale {out.stale}, superseded {out.superseded}"
                )
            except RejectedDelivery as exc:
                print(f"   rejected, nothing written: {exc}")
            previous = rows
        print("\ncurrent state:")
        spark.table(feed.apply.table).select(
            "student_id", "enrolment_id", "school_id", "status", "modified_at", "_batch_id"
        ).orderBy("student_id", "enrolment_id").show(truncate=False)
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
