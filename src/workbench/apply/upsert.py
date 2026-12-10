"""Keyed current-state upsert (SCD1): insert new keys, update changed matches, leave the rest alone.

Use for mutable records (customers, orders, accounts) where consumers want the latest version of
each key. Bronze still keeps every delivery; this target holds one row per key.

One Delta MERGE commits the whole batch atomically. Before it runs, the delivery is checked
against the matching contract (null keys and ambiguous duplicates are rejected) and every row is
classified, so the evidence says how many rows were inserted, updated, unchanged or stale, and
the MERGE's own metrics are checked against that.

Deletes (apply.deletes) mark the key's row deleted (`_is_deleted`) instead of removing it:
- tombstone: a delivery row whose source.contract.flag_column is true deletes its key. With a
  sequence, an older tombstone than the target's version is stale, like any older version.
- missing_keys: a key in the target but not in the delivery is deleted. Only for a complete,
  consistent snapshot (validated in config); an empty delivery is refused, and so is one that
  would delete more than apply.max_delete_fraction of the target's keys.
A deleted key that arrives again is restored. Without apply.deletes, a missing key is left alone.
"""

from __future__ import annotations

import hashlib
from functools import reduce

from workbench.apply.base import (
    APPLIED_AT,
    APPLIED_BATCH,
    APPLIED_RUN,
    COMPARE_SPEC,
    IS_DELETED,
    ROW_HASH,
    SOURCE_SYSTEM,
    TARGET_METADATA,
    Applier,
    ApplyOutcome,
    CompareSpecChanged,
    DeleteLimitExceeded,
    RejectedDelivery,
)
from workbench.apply.spark_hash import quoted, row_hash_column
from workbench.audit import AUDIT_COLUMNS
from workbench.patterns import CompareConfig
from workbench.rowhash import spec_id
from workbench.schema import compare as compare_schemas
from workbench.schema import spark_types

_SAMPLE = 5
TOMBSTONE = "__tombstone"  # working column: this delivery row is a delete event
TRUE_FLAGS = ("true", "1", "x", "y", "yes")  # flag values that mean "deleted" (case-insensitive)


def _sample(df, columns) -> str:
    return ", ".join(str(tuple(r)) for r in df.select(*columns).limit(_SAMPLE).collect())


QUARANTINE_REASON = "_reason"


def _quarantine(spark, table: str, frames: list, batch_id: str) -> int:
    """Write this batch's rejected rows to the quarantine table (replacing any from an earlier
    attempt at the same batch, so a replay doesn't duplicate them); return how many."""
    from functools import reduce as _reduce

    from pyspark.sql import functions as F

    from workbench.apply.base import APPLIED_BATCH

    if not frames:
        if spark.catalog.tableExists(table):
            from delta.tables import DeltaTable

            DeltaTable.forName(spark, table).delete(F.col(APPLIED_BATCH) == F.lit(batch_id))
        return 0
    rows = _reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), frames)
    rows = rows.drop(*[c for c in (ROW_HASH, TOMBSTONE, "__content", "__rank") if c in rows.columns])
    rows = rows.withColumn(APPLIED_BATCH, F.lit(batch_id)).withColumn("_quarantined_at", F.current_timestamp())
    if not spark.catalog.tableExists(table):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {table.split('.')[0]}")
        rows.write.format("delta").saveAsTable(table)
    else:
        rows.writeTo(table).option("mergeSchema", "true").overwrite(F.col(APPLIED_BATCH) == F.lit(batch_id))
    return spark.table(table).where(F.col(APPLIED_BATCH) == F.lit(batch_id)).count()


def _newer(seq: tuple[str, ...], left: str, right: str):
    """left's sequence > right's, comparing the sequence columns in order."""
    from pyspark.sql import functions as F

    def col(side, name):
        return F.col(f"{side}.{quoted(name)}")

    condition = None
    for i in reversed(range(len(seq))):
        greater = col(left, seq[i]) > col(right, seq[i])
        equal_before = reduce(lambda acc, j: acc & (col(left, seq[j]) == col(right, seq[j])), range(i), F.lit(True))
        term = equal_before & greater
        condition = term if condition is None else (condition | term)
    return condition


class CurrentStateUpsert(Applier):
    name = "upsert"
    replaces_range = False  # RangeReplace: keys missing inside extract's [from, to) are deleted

    def apply(self, spark, delivery, feed, batch_id: str, pipeline_run_id: str, accepted=None) -> ApplyOutcome:
        from delta.tables import DeltaTable
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        patterns = feed.patterns
        match, contract, target = patterns.match, patterns.contract, patterns.apply.table
        cmp = patterns.compare or CompareConfig()
        seq = contract.sequence
        deletes = patterns.apply.deletes
        deletes_missing = deletes == "missing_keys" or self.replaces_range
        range_col = ""
        tracks_deletes = deletes != "none" or self.replaces_range

        df = delivery.drop(*[c for c in AUDIT_COLUMNS if c in delivery.columns])
        business = [c for c in df.columns if not c.startswith("_")]
        lowered = {c.lower(): c for c in business}
        needed = list(match.keys) + list(seq) + list(cmp.columns) + list(cmp.exclude)
        if contract.flag_column and deletes == "tombstone":
            needed.append(contract.flag_column)
        absent = sorted({n for n in needed if n.lower() not in lowered})
        if absent:
            raise ValueError(f"{feed.name}: configured columns not in the delivery: {absent}")
        if match.qualify_with_system:
            df = df.withColumn(SOURCE_SYSTEM, F.lit(feed.system))
        keys = list(match.key_columns())
        key_set = {k.lower() for k in keys}
        if deletes == "tombstone":
            flag = F.lower(F.trim(F.col(quoted(lowered[contract.flag_column.lower()])).cast("string")))
            df = df.withColumn(TOMBSTONE, F.coalesce(flag.isin(*TRUE_FLAGS), F.lit(False)))
        else:
            df = df.withColumn(TOMBSTONE, F.lit(False))
        if deletes_missing and df.limit(1).count() == 0:
            raise RejectedDelivery(
                "the delivery is empty, so every key in scope would be deleted. A source that really emptied "
                "is cleared deliberately, by hand",
                0,
            )
        if self.replaces_range:
            from workbench.apply.range_replace import in_range

            extract = patterns.extract
            range_col = lowered.get((extract.column or "").lower(), "")
            if not range_col:
                raise ValueError(f"{feed.name}: range column {extract.column} isn't in the delivery")
            outside = df.where(~in_range(F.col(quoted(range_col)), extract)).count()
            if outside:
                raise RejectedDelivery(
                    f"{outside} row(s) fall outside the declared range {extract.column} in "
                    f"[{extract.lower}, {extract.upper}); a range delivery must hold only that range",
                    outside,
                )

        # Rejections first. By default nothing is written when the delivery breaks the contract;
        # with match.on_reject: quarantine the offending rows are set aside and the rest applied.
        quarantine = match.on_reject == "quarantine"
        set_aside: list = []

        def reject(rows, message: str, count: int, reason: str):
            nonlocal df
            if not quarantine:
                raise RejectedDelivery(message, count)
            set_aside.append(rows.withColumn(QUARANTINE_REASON, F.lit(reason)))
            df = df.join(rows.select(*keys).distinct(), keys, "left_anti") if reason != "null key" else df

        null_keys = reduce(lambda a, b: a | b, [F.col(quoted(k)).isNull() for k in keys])
        n_null = df.where(null_keys).count()
        if n_null:
            reject(
                df.where(null_keys),
                f"{n_null} row(s) have a null key in {keys}; keys must identify every record",
                n_null,
                "null key",
            )
            df = df.where(~null_keys)
        if seq:
            null_seq = reduce(lambda a, b: a | b, [F.col(quoted(s)).isNull() for s in seq])
            n_null_seq = df.where(null_seq).count()
            if n_null_seq:
                # the key's other rows go too: its newest version can't be known
                reject(
                    df.join(df.where(null_seq).select(*keys).distinct(), keys, "left_semi"),
                    f"{n_null_seq} row(s) have a null sequence value in {list(seq)}; ordering must be complete",
                    n_null_seq,
                    "null sequence",
                )

        # The comparison columns and the hash definition.
        if cmp.columns:
            compared = [lowered[c.lower()] for c in cmp.columns]
        else:
            excluded = key_set | {c.lower() for c in cmp.exclude}
            compared = [c for c in business if c.lower() not in excluded]
        types = spark_types(df.schema)
        compared_types = {c: types[c] for c in compared}
        if cmp.mode == "row_hash":
            spec = spec_id(compared_types)
            df = df.withColumn(ROW_HASH, row_hash_column(compared_types))
        else:
            described = ",".join(sorted(c.lower() for c in compared))
            spec = f"{cmp.mode}:{hashlib.sha256(described.encode()).hexdigest()[:12]}"
            df = df.withColumn(ROW_HASH, F.lit(None).cast("string"))

        # Several versions of one key in this delivery.
        superseded = 0
        dup_keys = df.groupBy(*keys).count().where(F.col("count") > 1)
        n_dup = dup_keys.count()
        if n_dup and match.duplicates == "reject":
            rows = dup_keys.agg(F.sum("count")).collect()[0][0]
            reject(
                df.join(dup_keys.select(*keys), keys, "left_semi"),
                f"{n_dup} key(s) appear more than once ({rows} rows), e.g. {_sample(dup_keys, keys)}; "
                "set match.duplicates: latest with a reliable source.contract.sequence to keep the newest",
                int(rows),
                "duplicate key",
            )
        if n_dup and match.duplicates == "latest":
            content = F.sha2(F.to_json(F.struct(*[F.col(quoted(c)) for c in business])), 256)
            ranked = df.withColumn("__content", content).withColumn(
                "__rank", F.rank().over(Window.partitionBy(*keys).orderBy(*[F.col(quoted(s)).desc() for s in seq]))
            )
            newest = ranked.where(F.col("__rank") == 1)
            ties = newest.groupBy(*keys).agg(F.countDistinct("__content").alias("versions")).where("versions > 1")
            n_ties = ties.count()
            if n_ties:
                reject(
                    df.join(ties.select(*keys), keys, "left_semi"),
                    f"{n_ties} key(s) have different rows sharing the newest sequence value, "
                    f"e.g. {_sample(ties, keys)}; the newest version can't be chosen",
                    n_ties,
                    "tie on the newest sequence",
                )
                newest = newest.join(ties.select(*keys), keys, "left_anti")
            total = df.count()
            df = newest.dropDuplicates(keys).drop("__content", "__rank")
            superseded = total - df.count()

        quarantined = _quarantine(spark, patterns.apply.quarantine_table, set_aside, batch_id) if quarantine else 0

        columns = [c for c in df.columns if c not in (ROW_HASH, TOMBSTONE)]
        stamp = {
            APPLIED_BATCH: F.lit(batch_id),
            APPLIED_AT: F.current_timestamp(),
            APPLIED_RUN: F.lit(pipeline_run_id),
        }
        meta_values = {**stamp, ROW_HASH: F.col(f"s.{ROW_HASH}"), COMPARE_SPEC: F.lit(spec)}
        if tracks_deletes:
            meta_values[IS_DELETED] = F.lit(False)
        tomb = F.col(f"s.{TOMBSTONE}")

        if not spark.catalog.tableExists(target):
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS {patterns.apply.schema}")
            out = (
                df.alias("s")
                .where(~tomb)  # a tombstone for a key never seen has nothing to delete
                .select(*[F.col(f"s.{quoted(c)}") for c in columns], *[v.alias(k) for k, v in meta_values.items()])
            )
            out.write.format("delta").saveAsTable(target)
            inserted = spark.table(target).count()
            ignored = df.where(F.col(TOMBSTONE)).count() if deletes == "tombstone" else 0
            return ApplyOutcome(target, inserted, 0, ignored, 0, superseded, 0, True, spec, quarantined=quarantined)

        # Additive schema evolution, as in bronze: new columns are added, type changes fail. Checked
        # first, because a type change is the more fundamental problem.
        current = spark.table(target)
        target_types = {k: v for k, v in spark_types(current.schema).items() if k not in TARGET_METADATA}
        incoming = {c: types[c] for c in columns}
        diff = compare_schemas(target_types, incoming)

        specs = {r[0] for r in current.select(COMPARE_SPEC).distinct().collect()} - {spec}
        force_update = False
        if specs:
            if cmp.on_spec_change == "fail":
                raise CompareSpecChanged(
                    f"{target} was compared under {sorted(specs)}, the feed now declares {spec}. Every matched "
                    "row would look changed. If the change is intended, set compare.on_spec_change: update_all "
                    "for one run (each matched row is rewritten once), then set it back"
                )
            force_update = True

        additions = [f"{quoted(c)} {incoming[c]}" for c in diff.added]
        add_marker = tracks_deletes and IS_DELETED not in current.columns  # deletes switched on
        if add_marker:
            additions.append(f"{IS_DELETED} boolean")
        if additions:
            spark.sql(f"ALTER TABLE {target} ADD COLUMNS ({', '.join(additions)})")
            if add_marker:  # existing rows are live; NULL would drop out of `NOT _is_deleted` filters
                DeltaTable.forName(spark, target).update(set={IS_DELETED: F.lit(False)})
            current = spark.table(target)

        # Classify every row against the target, then MERGE only what changes.
        key_match = reduce(lambda a, b: a & b, [F.col(f"s.{quoted(k)}") == F.col(f"t.{quoted(k)}") for k in keys])
        if cmp.mode == "row_hash":
            differs = ~F.col(f"s.{ROW_HASH}").eqNullSafe(F.col(f"t.{ROW_HASH}"))
        elif cmp.mode == "columns":
            same = reduce(
                lambda a, b: a & b,
                [F.col(f"s.{quoted(c)}").eqNullSafe(F.col(f"t.{quoted(c)}")) for c in compared],
                F.lit(True),
            )
            differs = ~same
        else:
            differs = F.lit(True)
        stale = _newer(seq, "t", "s") if seq else F.lit(False)
        newer = _newer(seq, "s", "t") if seq else F.lit(False)
        was_deleted = F.coalesce(F.col(f"t.{IS_DELETED}"), F.lit(False)) if tracks_deletes else F.lit(False)
        # A deleted key that arrives again is restored, even with the same content.
        changed = (F.lit(force_update) | differs | newer | was_deleted) & ~stale & ~tomb
        tombstoned = tomb & ~was_deleted & ~stale

        target_cols = [k for k in keys] + [ROW_HASH, APPLIED_BATCH] + list(seq)
        if cmp.mode == "columns":
            target_cols += compared
        if tracks_deletes:
            target_cols.append(IS_DELETED)
        if self.replaces_range:
            target_cols.append(range_col)
        t_side = current.select(*[F.col(quoted(c)) for c in dict.fromkeys(target_cols)]).alias("t")
        exists = F.col(f"t.{APPLIED_BATCH}").isNotNull()
        classified = (
            df.alias("s")
            .join(t_side, key_match, "left")
            .select(
                F.when(~exists & tomb, "unchanged")  # nothing to delete
                .when(~exists, "inserted")
                .when(stale, "stale")
                .when(tombstoned, "deleted")
                .when(changed, "updated")
                .otherwise("unchanged")
                .alias("action")
            )
        )
        counts = {r["action"]: int(r["count"]) for r in classified.groupBy("action").count().collect()}
        inserted, updated, deleted = counts.get("inserted", 0), counts.get("updated", 0), counts.get("deleted", 0)

        # Keys missing from a complete snapshot (or from the range), scoped to what this feed owns.
        in_scope = ~F.coalesce(F.col(f"t.{IS_DELETED}"), F.lit(False)) if tracks_deletes else F.lit(True)
        if match.qualify_with_system:
            in_scope = in_scope & (F.col(f"t.{SOURCE_SYSTEM}") == F.lit(feed.system))
        if self.replaces_range:
            from workbench.apply.range_replace import in_range

            t_range = F.col(f"t.{quoted(range_col)}")
            inside = in_range(t_range, patterns.extract)
            # A delivered key the target holds outside the range moved across the boundary.
            moved = (
                df.alias("s")
                .join(current.alias("t"), key_match)
                .where(~F.coalesce(F.col(f"t.{IS_DELETED}"), F.lit(False)) & ~inside)
                .select(*[F.col(f"s.{quoted(k)}") for k in keys])
            )
            n_moved = moved.count()
            if n_moved:
                raise RejectedDelivery(
                    f"{n_moved} key(s) are in the target outside the range but in this delivery inside it, e.g. "
                    f"{_sample(moved, keys)}; the key moved across the boundary. Reload a range covering both",
                    n_moved,
                )
            in_scope = in_scope & inside
        missing = 0
        if deletes_missing:
            live = t_side.where(in_scope)
            missing = live.join(df.alias("s"), key_match, "left_anti").count()
            limit = patterns.apply.max_delete_fraction
            population = live.count()
            if missing > limit * population:
                raise DeleteLimitExceeded(
                    f"{target}: the delivery would delete {missing} of {population} keys, more than "
                    f"apply.max_delete_fraction ({limit:g}) allows; check the source sent its whole population. "
                    "If the deletes are real, raise the limit for one run"
                )
            deleted += missing

        if inserted or updated or deleted:
            set_values = {quoted(c): F.col(f"s.{quoted(c)}") for c in columns}
            set_values.update({quoted(c): F.lit(None).cast(target_types[c]) for c in diff.missing})
            set_values.update({k: v for k, v in meta_values.items()})
            marked_deleted = {**stamp, IS_DELETED: F.lit(True)}
            merge = DeltaTable.forName(spark, target).alias("t").merge(df.alias("s"), key_match)
            if deletes == "tombstone":
                # The tombstone's own sequence and flag are kept, so an older version stays stale.
                kept = {quoted(c): F.col(f"s.{quoted(c)}") for c in (*seq, contract.flag_column) if c}
                merge = merge.whenMatchedUpdate(condition=tombstoned, set={**kept, **marked_deleted})
            merge = merge.whenMatchedUpdate(condition=changed, set=set_values).whenNotMatchedInsert(
                condition=~tomb, values=set_values
            )
            if deletes_missing:
                merge = merge.whenNotMatchedBySourceUpdate(condition=in_scope, set=marked_deleted)
            merge.execute()
            metrics = spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1").collect()[0]["operationMetrics"] or {}
            got = (int(metrics.get("numTargetRowsInserted", -1)), int(metrics.get("numTargetRowsUpdated", -1)))
            if got != (inserted, updated + deleted):
                raise RuntimeError(
                    f"{target}: MERGE reported {got[0]} inserted / {got[1]} updated, expected {inserted} / "
                    f"{updated + deleted} (including {deleted} marked deleted); another writer may have changed it"
                )

        return ApplyOutcome(
            target,
            inserted,
            updated,
            counts.get("unchanged", 0),
            counts.get("stale", 0),
            superseded,
            deleted,
            False,
            spec,
            added_columns=diff.added,
            quarantined=quarantined,
        )
