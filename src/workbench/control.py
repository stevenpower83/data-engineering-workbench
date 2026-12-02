r"""Batch control table: one row per batch, linking source content, landing, bronze and the platform run.

Status flow:  started -> landed -> loading -> succeeded
                 \________\__________\-----> failed   (rerun resumes from what's committed)

The landing manifest is the commit marker for landing. Bronze writes are idempotent per batch,
so a rerun after any failure is safe. Not handled here: two runs of the same feed at once.
That's prevented by the orchestrator (pipeline concurrency = 1).

Writes use the Delta Lake API with typed column expressions, so no values are ever
interpolated into SQL text.
"""

from __future__ import annotations

from dataclasses import dataclass

STARTED, LANDED, LOADING, SUCCEEDED, FAILED = "started", "landed", "loading", "succeeded", "failed"
CONTROL_TABLE = "ctl.batch_log"

_COLUMNS = """
  batch_id STRING NOT NULL,
  feed STRING NOT NULL,
  system STRING NOT NULL,
  source_uri STRING NOT NULL,
  source_fingerprint STRING NOT NULL,
  landing_folder STRING,
  bronze_table STRING NOT NULL,
  status STRING NOT NULL,
  attempts INT NOT NULL,
  rows_loaded BIGINT,
  pipeline_run_id STRING,
  error STRING,
  started_at TIMESTAMP NOT NULL,
  finished_at TIMESTAMP
"""
_REQUEST_SCHEMA = (
    "batch_id string, feed string, system string, source_uri string, "
    "source_fingerprint string, landing_folder string, bronze_table string, "
    "pipeline_run_id string"
)


@dataclass(frozen=True)
class BatchRecord:
    batch_id: str
    feed: str
    system: str
    source_uri: str
    source_fingerprint: str
    landing_folder: str | None
    bronze_table: str
    status: str
    attempts: int
    rows_loaded: int | None
    pipeline_run_id: str | None
    error: str | None


class BatchRegistry:
    def __init__(self, spark, table: str = CONTROL_TABLE):
        self.spark = spark
        self.table = table

    def ensure(self) -> None:
        self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.table.split('.')[0]}")
        self.spark.sql(f"CREATE TABLE IF NOT EXISTS {self.table} ({_COLUMNS}) USING DELTA")

    def _delta(self):
        from delta.tables import DeltaTable

        return DeltaTable.forName(self.spark, self.table)

    def get(self, batch_id: str) -> BatchRecord | None:
        from pyspark.sql import functions as F

        rows = self.spark.table(self.table).where(F.col("batch_id") == F.lit(batch_id)).limit(1).collect()
        if not rows:
            return None
        row = rows[0].asDict()
        return BatchRecord(**{k: row[k] for k in BatchRecord.__dataclass_fields__})

    def start(
        self,
        *,
        batch_id: str,
        feed: str,
        system: str,
        source_uri: str,
        source_fingerprint: str,
        landing_folder: str,
        bronze_table: str,
        pipeline_run_id: str,
    ) -> None:
        """Insert a new batch, or count another attempt on an existing one."""
        from pyspark.sql import functions as F

        request = self.spark.createDataFrame(
            [
                (
                    batch_id,
                    feed,
                    system,
                    source_uri,
                    source_fingerprint,
                    landing_folder,
                    bronze_table,
                    pipeline_run_id,
                )
            ],
            _REQUEST_SCHEMA,
        )
        null_str, null_ts = F.lit(None).cast("string"), F.lit(None).cast("timestamp")
        (
            self._delta()
            .alias("t")
            .merge(request.alias("s"), "t.batch_id = s.batch_id")
            .whenMatchedUpdate(
                set={
                    "status": F.lit(STARTED),
                    "attempts": F.col("t.attempts") + 1,
                    "pipeline_run_id": F.col("s.pipeline_run_id"),
                    "error": null_str,
                    "started_at": F.current_timestamp(),
                    "finished_at": null_ts,
                }
            )
            .whenNotMatchedInsert(
                values={
                    **{
                        c: F.col(f"s.{c}")
                        for c in (
                            "batch_id",
                            "feed",
                            "system",
                            "source_uri",
                            "source_fingerprint",
                            "landing_folder",
                            "bronze_table",
                            "pipeline_run_id",
                        )
                    },
                    "status": F.lit(STARTED),
                    "attempts": F.lit(1),
                    "rows_loaded": F.lit(None).cast("bigint"),
                    "error": null_str,
                    "started_at": F.current_timestamp(),
                    "finished_at": null_ts,
                }
            )
            .execute()
        )

    def mark(
        self,
        batch_id: str,
        status: str,
        *,
        pipeline_run_id: str | None = None,
        rows_loaded: int | None = None,
        error: str | None = None,
    ) -> None:
        from pyspark.sql import functions as F

        updates = {
            "status": F.lit(status),
            "error": F.lit(error[:4000]).cast("string") if error else F.lit(None).cast("string"),
            "finished_at": (F.current_timestamp() if status in (SUCCEEDED, FAILED) else F.lit(None).cast("timestamp")),
        }
        if pipeline_run_id is not None:
            updates["pipeline_run_id"] = F.lit(pipeline_run_id)
        if rows_loaded is not None:
            updates["rows_loaded"] = F.lit(rows_loaded).cast("bigint")
        self._delta().update(condition=F.col("batch_id") == F.lit(batch_id), set=updates)
