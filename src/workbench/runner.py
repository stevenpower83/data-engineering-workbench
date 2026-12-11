"""The steps a platform job runs for one feed, each returning JSON-serialisable evidence.

    land_batch:      source -> landing   (identify batch, skip if already done, land + manifest)
    load_bronze:     landing -> bronze   (read landed file natively, audit columns, strategy write, verify)
    apply_batch:     bronze -> current   (match, compare and apply one batch; only with an apply section)
    transform_batch: dbt                 (refresh the SQL endpoint, run the dbt job)

They're separate so the orchestrator shows each step's duration and failure point, and so a
failed step can be rerun without touching the source again. A batch whose bronze load already
succeeded is only skipped when every downstream stage for it succeeded too; otherwise
land_batch returns `resume_downstream` and the pipeline reruns just the pending stages.
"""

from __future__ import annotations

import json
import logging
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import PurePosixPath
from typing import cast

from workbench import control, fabric
from workbench.apply import RejectedDelivery, applier_for
from workbench.audit import BATCH_ID, add_audit_columns
from workbench.config import FeedConfig, PlatformConfig, SourceConfig
from workbench.dbt_cloud import DbtCloudClient
from workbench.extract import EXTRACTORS, BoundedExtractor, Extractor
from workbench.extract.window import Window, behind, is_after
from workbench.identity import batch_id as make_batch_id
from workbench.landing import MANIFEST_NAME, LandingZone, Manifest
from workbench.strategies import strategy_for

log = logging.getLogger("workbench")


def extractor_for(source: SourceConfig) -> Extractor:
    try:
        return EXTRACTORS[source.type](source.uri)
    except KeyError:
        raise ValueError(f"no extractor for source type {source.type!r}") from None


def pending_stages(spark, feed: FeedConfig, batch_id: str, transform_configured: bool) -> list[str]:
    """Downstream stages that haven't succeeded for a batch whose bronze load has.

    apply is pending until it succeeds. transform is pending only after an attempt that didn't
    succeed: batches loaded before stages were tracked have no row and aren't rerun.
    """
    stages = control.StageRegistry(spark)
    stages.ensure()
    pending = []
    if feed.apply:
        record = stages.get(batch_id, control.APPLY)
        if record is None or record.status != control.SUCCEEDED:
            pending.append(control.APPLY)
    if transform_configured:
        record = stages.get(batch_id, control.TRANSFORM)
        if record is not None and record.status != control.SUCCEEDED:
            pending.append(control.TRANSFORM)
        elif record is None and control.APPLY in pending:
            pending.append(control.TRANSFORM)  # the current-state target will change: dbt must follow
    return pending


def plan_window(windows: control.Windows, feed: FeedConfig, extractor: BoundedExtractor) -> Window | None:
    """The slice a watermark or range feed reads this run; None when a watermark has nothing new.

    watermark: from the checkpoint (less the overlap, which re-reads rows a late commit put behind
    it; the row-hash comparison makes re-reads harmless) up to the high-water mark captured now,
    before reading, so rows committed during the read wait for the next run. Nothing new when the
    high-water mark hasn't moved past the checkpoint.
    range: the configured [from, to).
    """
    e = feed.patterns.extract
    assert e.column is not None
    if e.mode == "range":
        return Window(e.column, e.kind, e.lower, e.upper, upper_inclusive=False)
    top = extractor.high_water_mark(e.column, e.kind)
    checkpoint = windows.checkpoint(feed.name)
    if top is None or (checkpoint is not None and not is_after(e.kind, top, checkpoint)):
        log.info("feed %s: high-water mark %s, checkpoint %s; nothing new", feed.name, top, checkpoint)
        return None
    lower = behind(e.kind, checkpoint, e.overlap) if checkpoint is not None else e.start
    return Window(e.column, e.kind, lower, top)


def advance_checkpoint(spark, feed: FeedConfig, batch_id: str) -> bool:
    """After a watermark batch's target commit: move the feed's checkpoint to the batch's upper bound."""
    if feed.patterns.extract.mode != "watermark":
        return False
    windows = control.Windows(spark)
    windows.ensure()
    record = windows.get(batch_id)
    if record is None or record.upper is None:
        return False
    moved = windows.advance(
        feed=feed.name, column=record.column, kind=record.kind, value=record.upper, batch_id=batch_id
    )
    if moved:
        log.info("feed %s: checkpoint advanced to %s (batch %s)", feed.name, record.upper, batch_id)
    return moved


def land_batch(
    spark, feed: FeedConfig, zone: LandingZone, pipeline_run_id: str, transform_configured: bool = False
) -> dict:
    registry = control.BatchRegistry(spark)
    registry.ensure()
    extractor = extractor_for(feed.source)
    mode = feed.patterns.extract.mode
    windows = window = None
    identity = feed.source.uri

    try:
        if mode != "snapshot":
            windows = control.Windows(spark)
            windows.ensure()
            window = plan_window(windows, feed, cast(BoundedExtractor, extractor))
            if window is None:
                control.record_check(spark, feed=feed.name, outcome=control.NO_CHANGE, pipeline_run_id=pipeline_run_id)
                return {
                    "feed": feed.name,
                    "outcome": "skipped",
                    "reason": "nothing after the checkpoint",
                    "checkpoint": windows.checkpoint(feed.name),
                    "pipeline_run_id": pipeline_run_id,
                }
            extractor = cast(BoundedExtractor, extractor).windowed(window)  # config checked extract_modes
            if mode == "range":  # the range is part of what was asked for: another range is another batch
                identity = f"{feed.source.uri}#{window.describe()}"
        fingerprint = extractor.fingerprint()
    except Exception as exc:
        control.record_check(
            spark,
            feed=feed.name,
            outcome=control.CHECK_FAILED,
            pipeline_run_id=pipeline_run_id,
            error=f"source check: {exc}",
        )
        raise
    bid = make_batch_id(feed.name, identity, fingerprint)
    log.info("feed %s: fingerprint %s -> batch %s", feed.name, fingerprint, bid)
    result = {
        "feed": feed.name,
        "batch_id": bid,
        "source_uri": feed.source.uri,
        "source_fingerprint": fingerprint,
        "pipeline_run_id": pipeline_run_id,
    }
    if window is not None:
        result["window"] = window.describe()

    existing = registry.get(bid)
    if existing and existing.status == control.SUCCEEDED:
        pending = pending_stages(spark, feed, bid, transform_configured)
        if not pending:  # a crash after the commit, before the checkpoint: catch it up now
            advance_checkpoint(spark, feed, bid)
        outcome = control.RESUMED_DOWNSTREAM if pending else control.NO_CHANGE
        control.record_check(
            spark,
            feed=feed.name,
            outcome=outcome,
            pipeline_run_id=pipeline_run_id,
            batch_id=bid,
            pending=",".join(pending) or None,
        )
        if pending:
            log.info("batch %s already in bronze; resuming %s", bid, pending)
            return {
                **result,
                "outcome": "resume_downstream",
                "pending": pending,
                "landing_folder": existing.landing_folder,
            }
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
    if windows is not None and window is not None:
        windows.record(batch_id=bid, feed=feed.name, mode=mode, window=window)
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
        control.record_check(
            spark,
            feed=feed.name,
            outcome=control.CHECK_FAILED,
            pipeline_run_id=pipeline_run_id,
            batch_id=bid,
            error=f"landing: {exc}",
        )
        raise
    control.record_check(
        spark, feed=feed.name, outcome=control.NEW_BATCH, pipeline_run_id=pipeline_run_id, batch_id=bid
    )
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
    if feed.apply is None:  # bronze is the target: its commit is what the checkpoint follows
        advance_checkpoint(spark, feed, batch_id)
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


class OutOfOrderApply(RuntimeError):
    """Applying this batch would overwrite the target with an older delivery."""


def apply_batch(spark, feed: FeedConfig, zone: LandingZone, batch_id: str, pipeline_run_id: str) -> dict:
    """Bronze batch -> current-state target (workbench.apply). Skipped when the feed has no apply section."""
    if feed.apply is None:
        return {"feed": feed.name, "batch_id": batch_id, "outcome": "skipped", "reason": "no apply section"}
    record = control.BatchRegistry(spark).get(batch_id)
    if record is None or record.status != control.SUCCEEDED:
        raise RuntimeError(f"batch {batch_id} isn't loaded to bronze (status {record.status if record else None})")
    stages = control.StageRegistry(spark)
    stages.ensure()
    previous = stages.get(batch_id, control.APPLY)
    if previous and previous.status == control.SUCCEEDED:
        return {"feed": feed.name, "batch_id": batch_id, "outcome": "skipped", "reason": "already applied"}

    manifest = json.loads(zone.local_path(f"{record.landing_folder}/{MANIFEST_NAME}").read_text(encoding="utf-8"))
    landed_at = datetime.fromisoformat(manifest["landed_at"])
    target = feed.apply.table
    if not feed.patterns.contract.sequence:
        # Without a sequence in the data, delivery order is the only ordering: a batch that landed
        # before the one already applied would roll the target back.
        latest = stages.succeeded_after(control.APPLY, target, landed_at)
        if latest:
            raise OutOfOrderApply(
                f"{target} already reflects batch {latest.batch_id}, which landed after {batch_id}; applying "
                "an older delivery would roll the target back. Add source.contract.sequence so each record's "
                "version decides, or rerun the latest batch instead"
            )

    stages.start(
        batch_id=batch_id,
        stage=control.APPLY,
        feed=feed.name,
        target=target,
        landed_at=landed_at,
        pipeline_run_id=pipeline_run_id,
    )
    try:
        from pyspark.sql import functions as F

        bronze = spark.table(feed.bronze.table)
        delivery = bronze.where(F.col(BATCH_ID) == F.lit(batch_id))
        applier = applier_for(feed.apply.mode)
        accepted = None
        if applier.needs_history:  # every delivery already applied to the target, from bronze
            earlier = [b for b in stages.succeeded_batches(control.APPLY, target) if b != batch_id]
            accepted = bronze.where(F.col(BATCH_ID).isin(earlier)) if earlier else None
        outcome = applier.apply(spark, delivery, feed, batch_id, pipeline_run_id, accepted=accepted)
    except RejectedDelivery as exc:
        stages.finish(batch_id, control.APPLY, control.FAILED, counts={"rejected": exc.rejected}, error=str(exc))
        raise
    except Exception as exc:
        stages.finish(batch_id, control.APPLY, control.FAILED, error=str(exc))
        raise
    evidence = asdict(outcome)
    stages.finish(
        batch_id,
        control.APPLY,
        control.SUCCEEDED,
        counts={**evidence, "rejected": outcome.quarantined},
        detail=json.dumps(
            {"compare_spec": outcome.compare_spec, "superseded": outcome.superseded, "removed": outcome.removed}
        ),
    )
    # Only after the stage is recorded: if this fails, the next run re-reads the same window, finds
    # the batch applied, and catches the checkpoint up (land_batch).
    evidence["checkpoint_advanced"] = advance_checkpoint(spark, feed, batch_id)
    log.info(
        "batch %s applied to %s: %s",
        batch_id,
        target,
        {k: evidence[k] for k in ("inserted", "updated", "unchanged", "stale")},
    )
    return {"feed": feed.name, "batch_id": batch_id, "outcome": "applied", **evidence}


class ReconciliationMismatch(RuntimeError):
    """A reconciliation check found differences and the feed asks for that to fail the run."""


def reconcile_feed(spark, feed: FeedConfig, pipeline_run_id: str) -> dict:
    """Compare the source with the apply target (feed section `reconcile`); record findings and candidates.

    Non-destructive: candidates go to ctl.repair_candidate for a person, a range reload or a delete
    policy to act on. Fails only with reconcile.fail_on_mismatch, after recording.
    """
    from pyspark.sql import functions as F

    from workbench import reconcile as rc
    from workbench.apply.base import IS_CURRENT, IS_DELETED, SOURCE_SYSTEM
    from workbench.apply.range_replace import range_value

    config = feed.patterns.reconcile
    if config is None or feed.apply is None or feed.patterns.match is None:
        return {"feed": feed.name, "outcome": "skipped", "reason": "no reconcile section"}
    extractor = cast(BoundedExtractor, extractor_for(feed.source))
    target = spark.table(feed.apply.table)
    live = F.lit(True)
    if IS_DELETED in target.columns:
        live = live & ~F.coalesce(F.col(IS_DELETED), F.lit(False))
    if IS_CURRENT in target.columns:  # scd2: the current version of each key
        live = live & F.col(IS_CURRENT)
    if feed.patterns.match.qualify_with_system:
        live = live & (F.col(SOURCE_SYSTEM) == F.lit(feed.system))
    target = target.where(live)
    keys = feed.patterns.match.keys
    evidence: dict = {"feed": feed.name, "outcome": "reconciled", "target": feed.apply.table, "limits": {}}
    mismatches = 0

    if config.keys:
        result = rc.compare_keys(extractor.keys(keys), (tuple(r) for r in target.select(*keys).collect()))
        candidates = [
            ("missing_in_target", json.dumps(list(k)), None, None, None, None) for k in result.missing_in_target
        ]
        candidates += [
            ("missing_in_source", json.dumps(list(k)), None, None, None, None) for k in result.missing_in_source
        ]
        evidence["keys"] = rc.summary(result)
        evidence["limits"]["keys"] = rc.LIMITS["keys"]
        control.record_reconciliation(
            spark,
            feed=feed.name,
            pipeline_run_id=pipeline_run_id,
            kind="keys",
            source_count=result.source_keys,
            target_count=result.target_keys,
            mismatches=result.mismatches,
            detail=json.dumps(evidence["keys"]),
            limits=rc.LIMITS["keys"],
            candidates=candidates,
        )
        mismatches += result.mismatches

    if config.ranges:
        g = config.ranges
        from workbench.extract.window import parse_value, periods

        windows = periods(g.kind, g.lower, g.upper, g.every)
        column = {c.lower(): c for c in target.columns}.get(g.column.lower())
        if column is None:
            raise ValueError(f"{feed.apply.table} has no column {g.column} to count periods by")
        value = range_value(F.col(column), g.kind)
        counts = target.agg(
            *[
                F.sum(
                    F.when(
                        (value >= F.lit(parse_value(g.kind, w.lower))) & (value < F.lit(parse_value(g.kind, w.upper))),
                        1,
                    ).otherwise(0)
                ).alias(f"p{i}")
                for i, w in enumerate(windows)
            ]
        ).collect()[0]
        rows = []
        for i, w in enumerate(windows):
            source = extractor.windowed(
                Window(g.column, g.kind, w.lower, w.upper, upper_inclusive=False)
            ).source_count()
            if source is None:
                raise RuntimeError(f"{feed.source.uri} can't count a range ($count); range reconciliation needs it")
            rows.append(rc.PeriodCount(w.lower or "", w.upper or "", source, int(counts[f"p{i}"] or 0)))
        ranged = rc.RangeResult(rows)
        evidence["ranges"] = rc.summary(ranged)
        evidence["limits"]["ranges"] = rc.LIMITS["ranges"]
        control.record_reconciliation(
            spark,
            feed=feed.name,
            pipeline_run_id=pipeline_run_id,
            kind="ranges",
            source_count=sum(p.source for p in rows),
            target_count=sum(p.target for p in rows),
            mismatches=ranged.mismatches,
            detail=json.dumps(evidence["ranges"]),
            limits=rc.LIMITS["ranges"],
            candidates=[("range_count", None, p.lower, p.upper, p.source, p.target) for p in ranged.mismatched],
        )
        mismatches += ranged.mismatches

    evidence["mismatches"] = mismatches
    log.info("feed %s reconciled against %s: %s difference(s)", feed.name, feed.apply.table, mismatches)
    if mismatches and config.fail_on_mismatch:
        raise ReconciliationMismatch(
            f"{feed.name}: reconciliation found {mismatches} difference(s); see ctl.repair_candidate"
        )
    return evidence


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


def transform_batch(
    spark, platform: PlatformConfig, *, feed: str, batch_id: str, pipeline_run_id: str, **handover
) -> dict:
    """transform_with_dbt, tracked in ctl.stage_log so a failed dbt run is retried by the next run."""
    if platform.dbt is None:
        return transform_with_dbt(platform, feed=feed, batch_id=batch_id, pipeline_run_id=pipeline_run_id, **handover)
    stages = control.StageRegistry(spark)
    stages.ensure()
    previous = stages.get(batch_id, control.TRANSFORM)
    if previous and previous.status == control.SUCCEEDED:
        return {"outcome": "skipped", "reason": "already transformed"}
    stages.start(
        batch_id=batch_id,
        stage=control.TRANSFORM,
        feed=feed,
        target=None,
        landed_at=None,
        pipeline_run_id=pipeline_run_id,
    )
    try:
        evidence = transform_with_dbt(
            platform, feed=feed, batch_id=batch_id, pipeline_run_id=pipeline_run_id, **handover
        )
    except Exception as exc:
        stages.finish(batch_id, control.TRANSFORM, control.FAILED, error=str(exc))
        raise
    stages.finish(batch_id, control.TRANSFORM, control.SUCCEEDED, detail=json.dumps({"run": evidence.get("run_id")}))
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
