"""The two ingestion steps a platform job runs, each returning JSON-serialisable evidence.

    land_batch:  source -> landing   (identify batch, skip if already loaded, land + manifest)
    load_bronze: landing -> bronze   (read landed file natively, audit columns, strategy write, verify)

They're separate so the orchestrator shows each step's duration and failure point, and so
a failed bronze load can be rerun without touching the source again.
"""

from __future__ import annotations

import json
import logging
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import PurePosixPath

from workbench import control, fabric
from workbench.audit import BATCH_ID, add_audit_columns
from workbench.config import FeedConfig, PlatformConfig, SourceConfig
from workbench.dbt_cloud import DbtCloudClient
from workbench.extract import EXTRACTORS, Extractor
from workbench.identity import batch_id as make_batch_id
from workbench.landing import MANIFEST_NAME, LandingZone, Manifest
from workbench.strategies import strategy_for

log = logging.getLogger("workbench")


def extractor_for(source: SourceConfig) -> Extractor:
    try:
        return EXTRACTORS[source.type](source.uri)
    except KeyError:
        raise ValueError(f"no extractor for source type {source.type!r}") from None


def land_batch(spark, feed: FeedConfig, zone: LandingZone, pipeline_run_id: str) -> dict:
    registry = control.BatchRegistry(spark)
    registry.ensure()
    extractor = extractor_for(feed.source)

    fingerprint = extractor.fingerprint()
    bid = make_batch_id(feed.name, feed.source.uri, fingerprint)
    log.info("feed %s: fingerprint %s -> batch %s", feed.name, fingerprint, bid)
    result = {
        "feed": feed.name,
        "batch_id": bid,
        "source_uri": feed.source.uri,
        "source_fingerprint": fingerprint,
        "pipeline_run_id": pipeline_run_id,
    }

    existing = registry.get(bid)
    if existing and existing.status == control.SUCCEEDED:
        log.info("batch %s already succeeded; skipping", bid)
        return {**result, "outcome": "skipped", "landing_folder": existing.landing_folder}

    now = datetime.now(timezone.utc)
    folder = (
        existing.landing_folder
        if existing and existing.landing_folder
        else zone.batch_folder(feed.system, feed.name, bid, now.date())
    )
    registry.start(
        batch_id=bid,
        feed=feed.name,
        system=feed.system,
        source_uri=feed.source.uri,
        source_fingerprint=fingerprint,
        landing_folder=folder,
        bronze_table=feed.bronze.table,
        pipeline_run_id=pipeline_run_id,
    )
    try:
        if zone.local_path(f"{folder}/{MANIFEST_NAME}").exists():
            log.info("batch %s already landed in %s (manifest present); reusing", bid, folder)
            outcome = "resumed"
        else:
            landed = extractor.land(zone.local_path(folder))
            zone.write_manifest(
                folder,
                Manifest(
                    feed=feed.name,
                    system=feed.system,
                    batch_id=bid,
                    source_uri=feed.source.uri,
                    source_fingerprint=fingerprint,
                    file_name=landed.file_name,
                    bytes=landed.bytes,
                    md5=landed.md5,
                    landed_at=now.isoformat(),
                    pipeline_run_id=pipeline_run_id,
                ),
            )
            log.info("landed batch %s to %s", bid, folder)
            outcome = "landed"
        registry.mark(bid, control.LANDED, pipeline_run_id=pipeline_run_id)
    except Exception as exc:
        registry.mark(bid, control.FAILED, error=f"landing: {exc}")
        raise
    return {**result, "outcome": outcome, "landing_folder": folder}


def load_bronze(spark, feed: FeedConfig, zone: LandingZone, batch_id: str, pipeline_run_id: str) -> dict:
    registry = control.BatchRegistry(spark)
    record = registry.get(batch_id)
    if record is None or not record.landing_folder:
        raise RuntimeError(f"batch {batch_id} has not been landed")
    if record.status == control.SUCCEEDED:
        log.info("batch %s already succeeded; nothing to load", batch_id)
        return {"feed": feed.name, "batch_id": batch_id, "outcome": "skipped"}

    manifest = json.loads(zone.local_path(f"{record.landing_folder}/{MANIFEST_NAME}").read_text(encoding="utf-8"))
    registry.mark(batch_id, control.LOADING, pipeline_run_id=pipeline_run_id)
    try:
        path = str(PurePosixPath(record.landing_folder, manifest["file_name"]))
        source_df = read_landed(spark, feed.source.format, path)
        source_rows = source_df.count()
        df = add_audit_columns(source_df, batch_id, pipeline_run_id)

        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {feed.bronze.schema}")
        outcome = strategy_for(feed.bronze.strategy).write(spark, df, feed.bronze.table, batch_id)
        evidence = bronze_evidence(spark, feed, batch_id)
        if evidence["rows_in_batch"] != source_rows:
            raise RuntimeError(
                f"verification failed: landed file has {source_rows} rows, bronze batch has {evidence['rows_in_batch']}"
            )
        registry.mark(batch_id, control.SUCCEEDED, rows_loaded=source_rows)
    except Exception as exc:
        registry.mark(batch_id, control.FAILED, error=f"bronze: {exc}")
        raise
    log.info("batch %s loaded to %s: %s rows", batch_id, feed.bronze.table, source_rows)
    return {
        "feed": feed.name,
        "batch_id": batch_id,
        "outcome": "loaded",
        "bronze_table": feed.bronze.table,
        "source_rows": source_rows,
        **asdict(outcome),
        **evidence,
    }


# Reader options per landed format. JSON values all land as strings: inferring types per batch
# would let one delivery silently change a column's type. Typing happens in dbt staging.
READ_OPTIONS: dict[str, dict[str, str]] = {
    "json": {"primitivesAsString": "true"},
    "csv": {"header": "true"},
}


def read_landed(spark, file_format: str, path: str):
    return spark.read.format(file_format).options(**READ_OPTIONS.get(file_format, {})).load(path)


def transform_with_dbt(
    platform: PlatformConfig,
    *,
    fabric_token: str,
    dbt_token: str,
    workspace_id: str,
    lakehouse_id: str,
    feed: str,
    batch_id: str,
    pipeline_run_id: str,
) -> dict:
    """Hand over to dbt: refresh the lakehouse SQL endpoint, then run the environment's dbt job.

    Raises when the dbt run fails, so the pipeline activity fails and the Monitor hub shows it.
    """
    if platform.dbt is None:
        log.info("no dbt job configured for environment %s; skipping", platform.environment)
        return {"outcome": "skipped", "reason": "no dbt job configured"}

    endpoint = fabric.sql_endpoint_id(fabric_token, workspace_id, lakehouse_id)
    refresh = fabric.refresh_sql_endpoint(fabric_token, workspace_id, endpoint)
    log.info("lakehouse SQL endpoint refreshed: %s", refresh.get("status"))

    client = DbtCloudClient(platform.dbt.host, platform.dbt.account_id, dbt_token)
    result = client.run_job(
        platform.dbt.job_id, cause=f"Fabric pl_ingest_feed: feed {feed}, batch {batch_id}, run {pipeline_run_id}"
    )
    evidence = {"outcome": "transformed" if result.succeeded else "failed", **asdict(result)}
    if not result.succeeded:
        failed = [s["name"] for s in result.steps if s["status"] not in ("Success", "Skipped")]
        raise RuntimeError(f"dbt run {result.run_id} {result.status} at {failed}: {result.url}")
    return evidence


def bronze_evidence(spark, feed: FeedConfig, batch_id: str) -> dict:
    """Counts that show what arrived and how it was verified."""
    from pyspark.sql import functions as F

    def count_if(condition):
        return F.sum(F.when(condition, 1).otherwise(0))

    aggregates = [
        count_if(F.col(BATCH_ID) == F.lit(batch_id)).alias("rows_in_batch"),
        F.count(F.lit(1)).alias("total_rows"),
        F.countDistinct(BATCH_ID).alias("batches"),
    ]
    if feed.bronze.key:
        key = F.col(feed.bronze.key[0])
        aggregates += [F.countDistinct(key).alias("distinct_keys"), count_if(key.isNull()).alias("null_keys")]
    row = spark.table(feed.bronze.table).agg(*aggregates).collect()[0].asDict()
    return {k: (int(v) if v is not None else 0) for k, v in row.items()}
