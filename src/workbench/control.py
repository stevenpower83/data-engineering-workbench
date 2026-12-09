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
from datetime import datetime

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


# --- Downstream stages -------------------------------------------------------------------------
# ctl.batch_log tracks extraction and the bronze load. Stages after bronze (apply: the current-state
# projection; transform: the dbt run) are tracked separately in ctl.stage_log, one row per
# (batch, stage), so a failed stage can be rerun from bronze without extracting again.

APPLY, TRANSFORM = "apply", "transform"
STAGE_TABLE = "ctl.stage_log"
_STAGE_COLUMNS = """
  batch_id STRING NOT NULL,
  stage STRING NOT NULL,
  feed STRING NOT NULL,
  target STRING,
  status STRING NOT NULL,
  attempts INT NOT NULL,
  landed_at TIMESTAMP,
  inserted BIGINT,
  updated BIGINT,
  unchanged BIGINT,
  stale BIGINT,
  deleted BIGINT,
  rejected BIGINT,
  detail STRING,
  pipeline_run_id STRING,
  error STRING,
  started_at TIMESTAMP NOT NULL,
  finished_at TIMESTAMP
"""
COUNT_FIELDS = ("inserted", "updated", "unchanged", "stale", "deleted", "rejected")


@dataclass(frozen=True)
class StageRecord:
    batch_id: str
    stage: str
    feed: str
    target: str | None
    status: str
    attempts: int
    landed_at: datetime | None
    error: str | None


class StageRegistry:
    def __init__(self, spark, table: str = STAGE_TABLE):
        self.spark = spark
        self.table = table

    def ensure(self) -> None:
        self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.table.split('.')[0]}")
        self.spark.sql(f"CREATE TABLE IF NOT EXISTS {self.table} ({_STAGE_COLUMNS}) USING DELTA")

    def get(self, batch_id: str, stage: str) -> StageRecord | None:
        from pyspark.sql import functions as F

        rows = (
            self.spark.table(self.table)
            .where((F.col("batch_id") == F.lit(batch_id)) & (F.col("stage") == F.lit(stage)))
            .limit(1)
            .collect()
        )
        if not rows:
            return None
        row = rows[0].asDict()
        return StageRecord(**{k: row[k] for k in StageRecord.__dataclass_fields__})

    def succeeded_batches(self, stage: str, target: str) -> list[str]:
        """Batches whose `stage` succeeded on `target`, e.g. every delivery already applied to it."""
        from pyspark.sql import functions as F

        rows = (
            self.spark.table(self.table)
            .where((F.col("stage") == stage) & (F.col("target") == target) & (F.col("status") == SUCCEEDED))
            .select("batch_id")
            .collect()
        )
        return [r["batch_id"] for r in rows]

    def succeeded_after(self, stage: str, target: str, landed_at: datetime) -> StageRecord | None:
        """A succeeded run of `stage` on `target` for a batch that landed after `landed_at`.

        Compared in Spark with a time-zone-aware literal: PySpark returns stored timestamps as
        naive local times, which can't be compared safely with a UTC value in Python.
        """
        from pyspark.sql import functions as F

        rows = (
            self.spark.table(self.table)
            .where(
                (F.col("stage") == stage)
                & (F.col("target") == target)
                & (F.col("status") == SUCCEEDED)
                & (F.col("landed_at") > F.lit(landed_at))
            )
            .orderBy(F.col("landed_at").desc())
            .limit(1)
            .collect()
        )
        if not rows:
            return None
        row = rows[0].asDict()
        return StageRecord(**{k: row[k] for k in StageRecord.__dataclass_fields__})

    def start(self, *, batch_id: str, stage: str, feed: str, target: str | None, landed_at, pipeline_run_id: str):
        from delta.tables import DeltaTable
        from pyspark.sql import functions as F

        request = self.spark.createDataFrame(
            [(batch_id, stage, feed, target, landed_at, pipeline_run_id)],
            "batch_id string, stage string, feed string, target string, landed_at timestamp, pipeline_run_id string",
        )
        reset = {
            "status": F.lit(STARTED),
            "error": F.lit(None).cast("string"),
            "detail": F.lit(None).cast("string"),
            "started_at": F.current_timestamp(),
            "finished_at": F.lit(None).cast("timestamp"),
            "pipeline_run_id": F.col("s.pipeline_run_id"),
            **{c: F.lit(None).cast("bigint") for c in COUNT_FIELDS},
        }
        (
            DeltaTable.forName(self.spark, self.table)
            .alias("t")
            .merge(request.alias("s"), "t.batch_id = s.batch_id AND t.stage = s.stage")
            .whenMatchedUpdate(set={**reset, "attempts": F.col("t.attempts") + 1})
            .whenNotMatchedInsert(
                values={
                    **{c: F.col(f"s.{c}") for c in ("batch_id", "stage", "feed", "target", "landed_at")},
                    **reset,
                    "attempts": F.lit(1),
                }
            )
            .execute()
        )

    def finish(
        self,
        batch_id: str,
        stage: str,
        status: str,
        *,
        counts: dict[str, int] | None = None,
        detail: str | None = None,
        error: str | None = None,
    ) -> None:
        from delta.tables import DeltaTable
        from pyspark.sql import functions as F

        updates = {
            "status": F.lit(status),
            "finished_at": F.current_timestamp(),
            "error": F.lit(error[:4000] if error else None).cast("string"),
            "detail": F.lit(detail).cast("string"),
        }
        for name, value in (counts or {}).items():
            if name in COUNT_FIELDS:
                updates[name] = F.lit(int(value)).cast("bigint")
        condition = (F.col("batch_id") == F.lit(batch_id)) & (F.col("stage") == F.lit(stage))
        DeltaTable.forName(self.spark, self.table).update(condition=condition, set=updates)


# --- Source checks -----------------------------------------------------------------------------
# One row per check of a source, whatever the outcome. "No change" is then a recorded, successful
# check, distinguishable from a run that never happened or failed.

CHECK_TABLE = "ctl.source_check"
NEW_BATCH, NO_CHANGE, RESUMED_DOWNSTREAM, CHECK_FAILED = "new_batch", "no_change", "resume_downstream", "failed"


def record_check(
    spark,
    *,
    feed: str,
    outcome: str,
    pipeline_run_id: str,
    batch_id: str | None = None,
    pending: str | None = None,
    error: str | None = None,
    table: str = CHECK_TABLE,
) -> None:
    from pyspark.sql import functions as F

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {table.split('.')[0]}")
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {table} (feed STRING NOT NULL, checked_at TIMESTAMP NOT NULL, "
        "outcome STRING NOT NULL, batch_id STRING, pending_stages STRING, pipeline_run_id STRING, error STRING) "
        "USING DELTA"
    )
    row = spark.createDataFrame(
        [(feed, outcome, batch_id, pending, pipeline_run_id, error[:4000] if error else None)],
        "feed string, outcome string, batch_id string, pending_stages string, pipeline_run_id string, error string",
    )
    row.select(
        "feed",
        F.current_timestamp().alias("checked_at"),
        "outcome",
        "batch_id",
        "pending_stages",
        "pipeline_run_id",
        "error",
    ).write.format("delta").mode("append").saveAsTable(table)


# --- Extraction windows and checkpoints --------------------------------------------------------
# A watermark or range batch records the window it read (ctl.extract_window, one row per batch).
# A watermark feed's checkpoint (ctl.checkpoint, one row per feed) is the upper bound of the last
# batch whose target commit succeeded. It only moves forward, and only after that commit, so a
# failure in between re-reads the same window and replays harmlessly. Range batches (backfills,
# repairs) never touch it.

WINDOW_TABLE = "ctl.extract_window"
CHECKPOINT_TABLE = "ctl.checkpoint"


@dataclass(frozen=True)
class WindowRecord:
    batch_id: str
    feed: str
    mode: str
    column: str
    kind: str
    lower: str | None
    upper: str | None


class Windows:
    def __init__(self, spark, window_table: str = WINDOW_TABLE, checkpoint_table: str = CHECKPOINT_TABLE):
        self.spark = spark
        self.window_table = window_table
        self.checkpoint_table = checkpoint_table

    def ensure(self) -> None:
        for table in (self.window_table, self.checkpoint_table):
            self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {table.split('.')[0]}")
        self.spark.sql(
            f"CREATE TABLE IF NOT EXISTS {self.window_table} (batch_id STRING NOT NULL, feed STRING NOT NULL, "
            "mode STRING NOT NULL, column STRING NOT NULL, kind STRING NOT NULL, lower STRING, upper STRING, "
            "recorded_at TIMESTAMP NOT NULL) USING DELTA"
        )
        self.spark.sql(
            f"CREATE TABLE IF NOT EXISTS {self.checkpoint_table} (feed STRING NOT NULL, column STRING NOT NULL, "
            "kind STRING NOT NULL, value STRING NOT NULL, batch_id STRING NOT NULL, updated_at TIMESTAMP NOT NULL) "
            "USING DELTA"
        )

    def record(self, *, batch_id: str, feed: str, mode: str, window) -> None:
        """Persist the bounds a batch was read with (replaced if the batch is landed again)."""
        from delta.tables import DeltaTable
        from pyspark.sql import functions as F

        row = self.spark.createDataFrame(
            [(batch_id, feed, mode, window.column, window.kind, window.lower, window.upper)],
            "batch_id string, feed string, mode string, column string, kind string, lower string, upper string",
        ).withColumn("recorded_at", F.current_timestamp())
        (
            DeltaTable.forName(self.spark, self.window_table)
            .alias("t")
            .merge(row.alias("s"), "t.batch_id = s.batch_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    def get(self, batch_id: str) -> WindowRecord | None:
        from pyspark.sql import functions as F

        rows = self.spark.table(self.window_table).where(F.col("batch_id") == F.lit(batch_id)).limit(1).collect()
        if not rows:
            return None
        row = rows[0].asDict()
        return WindowRecord(**{k: row[k] for k in WindowRecord.__dataclass_fields__})

    def checkpoint(self, feed: str) -> str | None:
        from pyspark.sql import functions as F

        rows = self.spark.table(self.checkpoint_table).where(F.col("feed") == F.lit(feed)).limit(1).collect()
        return rows[0]["value"] if rows else None

    def advance(self, *, feed: str, column: str, kind: str, value: str, batch_id: str) -> bool:
        """Move the feed's checkpoint to `value` if that's later; return whether it moved."""
        from delta.tables import DeltaTable
        from pyspark.sql import functions as F

        from workbench.extract.window import is_after

        current = self.checkpoint(feed)
        if current is not None and not is_after(kind, value, current):
            return False
        row = self.spark.createDataFrame(
            [(feed, column, kind, value, batch_id)],
            "feed string, column string, kind string, value string, batch_id string",
        ).withColumn("updated_at", F.current_timestamp())
        (
            DeltaTable.forName(self.spark, self.checkpoint_table)
            .alias("t")
            .merge(row.alias("s"), "t.feed = s.feed")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        return True


# --- Reconciliation ----------------------------------------------------------------------------
# One row per check run (ctl.reconciliation) and one per repair candidate (ctl.repair_candidate).
# Findings, not actions: nothing here changes a target.

RECONCILIATION_TABLE = "ctl.reconciliation"
CANDIDATE_TABLE = "ctl.repair_candidate"
MAX_CANDIDATES = 100_000  # per check; the count in ctl.reconciliation is always complete


def record_reconciliation(
    spark,
    *,
    feed: str,
    pipeline_run_id: str,
    kind: str,
    source_count: int,
    target_count: int,
    mismatches: int,
    detail: str,
    limits: str,
    candidates: list[tuple],  # (kind, key_json, range_from, range_to, source_count, target_count)
    table: str = RECONCILIATION_TABLE,
    candidate_table: str = CANDIDATE_TABLE,
) -> None:
    from pyspark.sql import functions as F

    for t in (table, candidate_table):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {t.split('.')[0]}")
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {table} (feed STRING NOT NULL, kind STRING NOT NULL, checked_at TIMESTAMP NOT "
        "NULL, pipeline_run_id STRING, source_count BIGINT, target_count BIGINT, mismatches BIGINT, detail STRING, "
        "limits STRING) USING DELTA"
    )
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {candidate_table} (feed STRING NOT NULL, pipeline_run_id STRING, "
        "kind STRING NOT NULL, key STRING, range_from STRING, range_to STRING, source_count BIGINT, "
        "target_count BIGINT, found_at TIMESTAMP NOT NULL) USING DELTA"
    )
    spark.createDataFrame(
        [(feed, kind, pipeline_run_id, source_count, target_count, mismatches, detail, limits)],
        "feed string, kind string, pipeline_run_id string, source_count bigint, target_count bigint, "
        "mismatches bigint, detail string, limits string",
    ).withColumn("checked_at", F.current_timestamp()).write.format("delta").mode("append").option(
        "mergeSchema", "false"
    ).saveAsTable(table)
    if candidates:
        rows = [(feed, pipeline_run_id, *c) for c in candidates[:MAX_CANDIDATES]]
        spark.createDataFrame(
            rows,
            "feed string, pipeline_run_id string, kind string, key string, range_from string, range_to string, "
            "source_count bigint, target_count bigint",
        ).withColumn("found_at", F.current_timestamp()).write.format("delta").mode("append").saveAsTable(
            candidate_table
        )
