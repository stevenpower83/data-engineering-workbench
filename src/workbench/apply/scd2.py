"""SCD2 history: one row per version of each key, dated by the source's own sequence.

Contract (docs/patterns.md#scd2-history):
- Business key: match.keys. A version is identified by key + `_valid_from`.
- History-triggering attributes: the compared columns (compare.columns, or every non-key column
  except the sequence). A delivery row whose hash equals the version before it isn't a new version.
- Effective dating: `_valid_from` is the row's source.contract.sequence value, never the load time;
  `_valid_to` is the next version's `_valid_from` (exclusive), NULL on the latest; `_is_current`
  marks the latest version unless the key is deleted.
- Ordering: by sequence. Rows sharing a key and sequence must be identical, within a delivery and
  across deliveries; otherwise the delivery is rejected, never guessed.
- Late arrivals: a version older than the current one is inserted into its place, splitting the
  version that covered that time.
- Deletes (apply.deletes: tombstone): a tombstone closes the version before it and is kept as a
  `_is_deleted` row, so the history shows when the key was deleted. A later version reopens it.
- Replay: applying a batch again produces the same history, so nothing is written.

How: for each key the batch touches, the history is rebuilt from every delivery already applied
to the target (bronze rows, passed by the runner as `accepted`) plus this one, then the difference
from the stored history is written in one MERGE. Rebuilding from bronze, rather than from the
stored history, is what makes late arrivals correct: a stored history has already collapsed
unchanged versions, so it can't tell where a late change between two equal versions belongs.
"""

from __future__ import annotations

from functools import reduce

from workbench.apply.base import (
    APPLIED_AT,
    APPLIED_BATCH,
    APPLIED_RUN,
    COMPARE_SPEC,
    IS_CURRENT,
    IS_DELETED,
    ROW_HASH,
    SOURCE_SYSTEM,
    TARGET_METADATA,
    VALID_FROM,
    VALID_TO,
    Applier,
    ApplyOutcome,
    CompareSpecChanged,
    RejectedDelivery,
)
from workbench.apply.spark_hash import quoted, row_hash_column
from workbench.apply.upsert import TOMBSTONE, TRUE_FLAGS
from workbench.audit import AUDIT_COLUMNS, BATCH_ID
from workbench.patterns import CompareConfig
from workbench.rowhash import spec_id
from workbench.schema import compare as compare_schemas
from workbench.schema import spark_types

_SAMPLE = 5
_ACTION = "__action"
_IDENT = "__ident"  # what a version is: its row hash, or "tombstone"


def _sample(df, columns) -> str:
    return ", ".join(str(tuple(r)) for r in df.select(*columns).limit(_SAMPLE).collect())


class Scd2History(Applier):
    name = "scd2"
    needs_history = True

    def apply(self, spark, delivery, feed, batch_id: str, pipeline_run_id: str, accepted=None) -> ApplyOutcome:
        from delta.tables import DeltaTable
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        patterns = feed.patterns
        match, contract, target = patterns.match, patterns.contract, patterns.apply.table
        cmp = patterns.compare or CompareConfig()
        (sequence,) = contract.sequence
        keys = list(match.key_columns())
        tombstones = patterns.apply.deletes == "tombstone"

        def events(df, origin_default):
            """Delivery rows as history events: business columns, origin batch, valid_from, tombstone."""
            origin = F.col(BATCH_ID) if BATCH_ID in df.columns else F.lit(origin_default)
            df = df.withColumn("__origin", origin).drop(*[c for c in AUDIT_COLUMNS if c in df.columns])
            df = df.withColumnRenamed("__origin", APPLIED_BATCH)
            if match.qualify_with_system:
                df = df.withColumn(SOURCE_SYSTEM, F.lit(feed.system))
            lowered = {c.lower(): c for c in df.columns if not c.startswith("_")}
            if tombstones:
                flag = F.lower(F.trim(F.col(quoted(lowered[contract.flag_column.lower()])).cast("string")))
                df = df.withColumn(TOMBSTONE, F.coalesce(flag.isin(*TRUE_FLAGS), F.lit(False)))
            else:
                df = df.withColumn(TOMBSTONE, F.lit(False))
            return df.withColumn(VALID_FROM, F.col(quoted(lowered[sequence.lower()])))

        current = delivery.drop(*[c for c in AUDIT_COLUMNS if c in delivery.columns])
        business = [c for c in current.columns if not c.startswith("_")]
        lowered = {c.lower(): c for c in business}
        needed = [*match.keys, sequence, *cmp.columns, *cmp.exclude]
        if tombstones:
            needed.append(contract.flag_column)
        absent = sorted({n for n in needed if n.lower() not in lowered})
        if absent:
            raise ValueError(f"{feed.name}: configured columns not in the delivery: {absent}")

        new = events(delivery, batch_id)
        null_keys = reduce(lambda a, b: a | b, [F.col(quoted(k)).isNull() for k in keys])
        n_null = new.where(null_keys).count()
        if n_null:
            raise RejectedDelivery(
                f"{n_null} row(s) have a null key in {keys}; keys must identify every record", n_null
            )
        n_null_seq = new.where(F.col(VALID_FROM).isNull()).count()
        if n_null_seq:
            raise RejectedDelivery(
                f"{n_null_seq} row(s) have a null {sequence}; every version needs its effective time", n_null_seq
            )

        # The history-triggering attributes and their hash. The sequence changes with every version,
        # so it's never compared; nor is the tombstone flag (a tombstone is its own kind of event).
        if cmp.columns:
            compared = [lowered[c.lower()] for c in cmp.columns]
        else:
            excluded = {k.lower() for k in keys} | {sequence.lower()} | {c.lower() for c in cmp.exclude}
            if tombstones:
                excluded.add(contract.flag_column.lower())
            compared = [c for c in business if c.lower() not in excluded]
        types = spark_types(current.schema)
        compared_types = {c: types[c] for c in compared}
        spec = spec_id(compared_types)
        hashed = row_hash_column(compared_types)
        version = [*keys, VALID_FROM]

        def identified(df):
            row_hash = F.when(F.col(TOMBSTONE), F.lit(None).cast("string")).otherwise(hashed)
            return df.withColumn(ROW_HASH, row_hash).withColumn(_IDENT, F.coalesce(F.col(ROW_HASH), F.lit("tombstone")))

        new = identified(new)
        conflicts = new.groupBy(*version).agg(F.countDistinct(_IDENT).alias("n")).where("n > 1")
        n_conflicts = conflicts.count()
        if n_conflicts:
            raise RejectedDelivery(
                f"{n_conflicts} key(s) have different rows sharing one {sequence} value, "
                f"e.g. {_sample(conflicts, version)}; which version applies at that time can't be decided",
                n_conflicts,
            )
        new = new.dropDuplicates(version)

        exists = spark.catalog.tableExists(target)
        stored = spark.table(target) if exists else None
        rebuild_all = False
        if stored is not None:
            target_types = {
                k: v for k, v in spark_types(stored.schema).items() if k not in TARGET_METADATA and k != SOURCE_SYSTEM
            }
            diff = compare_schemas(target_types, {c: types[c] for c in current.columns if c in types})
            specs = {r[0] for r in stored.select(COMPARE_SPEC).distinct().collect()} - {spec}
            if specs:
                if cmp.on_spec_change == "fail":
                    raise CompareSpecChanged(
                        f"{target} was built under {sorted(specs)}, the feed now declares {spec}. Set "
                        "compare.on_spec_change: update_all for one run to rebuild every key's history from bronze"
                    )
                rebuild_all = True
            if diff.added:
                additions = ", ".join(f"{quoted(c)} {types[c]}" for c in diff.added)
                spark.sql(f"ALTER TABLE {target} ADD COLUMNS ({additions})")
                stored = spark.table(target)
        else:
            diff = None

        # Every event for the keys this batch touches: earlier accepted deliveries plus this one.
        history_events = new
        if accepted is not None:
            earlier = identified(events(accepted, None))
            if not rebuild_all:
                earlier = earlier.join(new.select(*keys).distinct(), keys, "left_semi")
            clash = (
                earlier.alias("e")
                .join(new.alias("n"), [F.col(f"e.{quoted(c)}") == F.col(f"n.{quoted(c)}") for c in version])
                .where(F.col(f"e.{_IDENT}") != F.col(f"n.{_IDENT}"))
                .select(*[F.col(f"n.{quoted(c)}").alias(c) for c in version])
            )
            n_clash = clash.count()
            if n_clash:
                raise RejectedDelivery(
                    f"{n_clash} version(s) were already recorded with different content at the same {sequence}, "
                    f"e.g. {_sample(clash, version)}; a correction needs a new {sequence} value",
                    n_clash,
                )
            # Where an earlier delivery already carried a version, it keeps the credit (_batch_id).
            both = earlier.withColumn("__prio", F.lit(0)).unionByName(
                new.withColumn("__prio", F.lit(1)), allowMissingColumns=True
            )
            first = F.row_number().over(Window.partitionBy(*version).orderBy("__prio"))
            history_events = both.withColumn("__n", first).where("__n = 1").drop("__n", "__prio")

        # Collapse: a version equal to the one before it isn't a change; repeated tombstones neither.
        by_key = Window.partitionBy(*keys).orderBy(VALID_FROM)
        prev_hash, prev_tomb = F.lag(ROW_HASH).over(by_key), F.lag(TOMBSTONE).over(by_key)
        first = prev_tomb.isNull()
        keep = F.when(F.col(TOMBSTONE), first | ~prev_tomb).otherwise(
            first | prev_tomb | ~F.col(ROW_HASH).eqNullSafe(prev_hash)
        )
        kept = history_events.withColumn("__keep", keep).where("__keep").drop("__keep")
        history = (
            kept.withColumn(VALID_TO, F.lead(VALID_FROM).over(by_key))
            .withColumn(IS_DELETED, F.col(TOMBSTONE))
            .withColumn(IS_CURRENT, F.col(VALID_TO).isNull() & ~F.col(TOMBSTONE))
            .withColumn(COMPARE_SPEC, F.lit(spec))
            .withColumn(APPLIED_AT, F.current_timestamp())
            .withColumn(APPLIED_RUN, F.lit(pipeline_run_id))
            .drop(TOMBSTONE, _IDENT)
        )
        columns = [c for c in history.columns]

        if stored is None:
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS {patterns.apply.schema}")
            history.write.format("delta").saveAsTable(target)
            written = spark.table(target)
            n_deleted = written.where(F.col(IS_DELETED)).count()
            n_versions = written.count()
            return ApplyOutcome(
                target, n_versions - n_deleted, 0, new.count() - n_versions, 0, 0, n_deleted, True, spec
            )

        # The stored versions of the affected keys, and what changes between them and the rebuild.
        affected = history.select(*keys).distinct()
        stored_affected = stored if rebuild_all else stored.join(affected, keys, "left_semi")
        tracked = [VALID_TO, IS_CURRENT, IS_DELETED, ROW_HASH]
        same_version = [F.col(f"h.{quoted(c)}") == F.col(f"s.{quoted(c)}") for c in version]
        compared_rows = history.alias("h").join(
            stored_affected.select(*version, *tracked).alias("s"), same_version, "left"
        )
        differs = reduce(
            lambda a, b: a | b, [~F.col(f"h.{quoted(c)}").eqNullSafe(F.col(f"s.{quoted(c)}")) for c in tracked]
        )
        upserts = compared_rows.select(
            *[F.col(f"h.{quoted(c)}").alias(c) for c in columns],
            F.when(F.col(f"s.{quoted(VALID_FROM)}").isNull(), "insert")
            .when(differs, "update")
            .otherwise("same")
            .alias(_ACTION),
        )
        removals = (
            stored_affected.select(*version)
            .join(history.select(*version), version, "left_anti")
            .withColumn(_ACTION, F.lit("remove"))
        )
        changes = upserts.where(F.col(_ACTION) != "same").unionByName(removals, allowMissingColumns=True)
        counts = {
            (r[_ACTION], bool(r[IS_DELETED])): int(r["count"])
            for r in changes.groupBy(_ACTION, IS_DELETED).count().collect()
        }
        inserted = counts.get(("insert", False), 0)
        deleted = counts.get(("insert", True), 0)
        updated = counts.get(("update", False), 0) + counts.get(("update", True), 0)
        removed = sum(v for (action, _), v in counts.items() if action == "remove")
        from_this_batch = upserts.where((F.col(_ACTION) == "insert") & (F.col(APPLIED_BATCH) == batch_id)).count()

        if inserted or deleted or updated or removed:
            values = {quoted(c): F.col(f"c.{quoted(c)}") for c in columns}
            # An existing version keeps its content (same key, time and hash); only its dating changes.
            redated = {quoted(c): F.col(f"c.{quoted(c)}") for c in (*tracked, COMPARE_SPEC, APPLIED_AT, APPLIED_RUN)}
            on = " AND ".join(f"t.{quoted(c)} = c.{quoted(c)}" for c in version)
            (
                DeltaTable.forName(spark, target)
                .alias("t")
                .merge(changes.alias("c"), on)
                .whenMatchedDelete(condition=F.col(f"c.{_ACTION}") == "remove")
                .whenMatchedUpdate(condition=F.col(f"c.{_ACTION}") == "update", set=redated)
                .whenNotMatchedInsert(condition=F.col(f"c.{_ACTION}") == "insert", values=values)
                .execute()
            )
            metrics = spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1").collect()[0]["operationMetrics"] or {}
            got = tuple(
                int(metrics.get(m, -1))
                for m in ("numTargetRowsInserted", "numTargetRowsUpdated", "numTargetRowsDeleted")
            )
            expected = (inserted + deleted, updated, removed)
            if got != expected:
                raise RuntimeError(
                    f"{target}: MERGE reported {got} inserted/updated/deleted rows, expected {expected}; "
                    "another writer may have changed the target"
                )

        return ApplyOutcome(
            target,
            inserted,
            updated,
            new.count() - from_this_batch,
            0,
            0,
            deleted,
            False,
            spec,
            added_columns=diff.added if diff else (),
            removed=removed,
        )
