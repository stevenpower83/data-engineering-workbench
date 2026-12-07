"""Keyed current-state upsert (SCD1): insert new keys, update changed matches, leave the rest alone.

Use for mutable records (customers, orders, accounts) where consumers want the latest version of
each key. Bronze still keeps every delivery; this target holds one row per key.

One Delta MERGE commits the whole batch atomically. Before it runs, the delivery is checked
against the matching contract (null keys and ambiguous duplicates are rejected) and every row is
classified, so the evidence says how many rows were inserted, updated, unchanged or stale, and
the MERGE's own metrics are checked against that.

Not handled here: deletes. A key missing from a delivery is left as it is; deleting it needs a
complete, consistent source population (see docs/patterns.md).
"""

from __future__ import annotations

import hashlib
from functools import reduce

from workbench.apply.base import (
    APPLIED_AT,
    APPLIED_BATCH,
    APPLIED_RUN,
    COMPARE_SPEC,
    ROW_HASH,
    SOURCE_SYSTEM,
    TARGET_METADATA,
    Applier,
    ApplyOutcome,
    CompareSpecChanged,
    RejectedDelivery,
)
from workbench.apply.spark_hash import quoted, row_hash_column
from workbench.audit import AUDIT_COLUMNS
from workbench.patterns import CompareConfig
from workbench.rowhash import spec_id
from workbench.schema import compare as compare_schemas
from workbench.schema import spark_types

_SAMPLE = 5


def _sample(df, columns) -> str:
    return ", ".join(str(tuple(r)) for r in df.select(*columns).limit(_SAMPLE).collect())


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

    def apply(self, spark, delivery, feed, batch_id: str, pipeline_run_id: str) -> ApplyOutcome:
        from delta.tables import DeltaTable
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        patterns = feed.patterns
        match, contract, target = patterns.match, patterns.contract, patterns.apply.table
        cmp = patterns.compare or CompareConfig()
        seq = contract.sequence

        df = delivery.drop(*[c for c in AUDIT_COLUMNS if c in delivery.columns])
        business = [c for c in df.columns if not c.startswith("_")]
        lowered = {c.lower(): c for c in business}
        needed = list(match.keys) + list(seq) + list(cmp.columns) + list(cmp.exclude)
        absent = sorted({n for n in needed if n.lower() not in lowered})
        if absent:
            raise ValueError(f"{feed.name}: configured columns not in the delivery: {absent}")
        if match.qualify_with_system:
            df = df.withColumn(SOURCE_SYSTEM, F.lit(feed.system))
        keys = list(match.key_columns())
        key_set = {k.lower() for k in keys}

        # Rejections first: nothing is written when the delivery breaks the contract.
        null_keys = reduce(lambda a, b: a | b, [F.col(quoted(k)).isNull() for k in keys])
        n_null = df.where(null_keys).count()
        if n_null:
            raise RejectedDelivery(
                f"{n_null} row(s) have a null key in {keys}; keys must identify every record", n_null
            )
        if seq:
            null_seq = reduce(lambda a, b: a | b, [F.col(quoted(s)).isNull() for s in seq])
            n_null_seq = df.where(null_seq).count()
            if n_null_seq:
                raise RejectedDelivery(
                    f"{n_null_seq} row(s) have a null sequence value in {list(seq)}; ordering must be complete",
                    n_null_seq,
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
        if n_dup:
            if match.duplicates == "reject":
                rows = dup_keys.agg(F.sum("count")).collect()[0][0]
                raise RejectedDelivery(
                    f"{n_dup} key(s) appear more than once ({rows} rows), e.g. {_sample(dup_keys, keys)}; "
                    "set match.duplicates: latest with a reliable source.contract.sequence to keep the newest",
                    int(rows),
                )
            content = F.sha2(F.to_json(F.struct(*[F.col(quoted(c)) for c in business])), 256)
            ranked = df.withColumn("__content", content).withColumn(
                "__rank", F.rank().over(Window.partitionBy(*keys).orderBy(*[F.col(quoted(s)).desc() for s in seq]))
            )
            newest = ranked.where(F.col("__rank") == 1)
            ties = newest.groupBy(*keys).agg(F.countDistinct("__content").alias("versions")).where("versions > 1")
            n_ties = ties.count()
            if n_ties:
                raise RejectedDelivery(
                    f"{n_ties} key(s) have different rows sharing the newest sequence value, "
                    f"e.g. {_sample(ties, keys)}; the newest version can't be chosen",
                    n_ties,
                )
            total = df.count()
            df = newest.dropDuplicates(keys).drop("__content", "__rank")
            superseded = total - df.count()

        columns = [c for c in df.columns if c != ROW_HASH]
        meta_values = {
            APPLIED_BATCH: F.lit(batch_id),
            ROW_HASH: F.col(f"s.{ROW_HASH}"),
            COMPARE_SPEC: F.lit(spec),
            APPLIED_AT: F.current_timestamp(),
            APPLIED_RUN: F.lit(pipeline_run_id),
        }

        if not spark.catalog.tableExists(target):
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS {patterns.apply.schema}")
            out = df.alias("s").select(
                *[F.col(f"s.{quoted(c)}") for c in columns], *[v.alias(k) for k, v in meta_values.items()]
            )
            out.write.format("delta").saveAsTable(target)
            inserted = spark.table(target).count()
            return ApplyOutcome(target, inserted, 0, 0, 0, superseded, 0, True, spec)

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

        if diff.added:
            additions = ", ".join(f"{quoted(c)} {incoming[c]}" for c in diff.added)
            spark.sql(f"ALTER TABLE {target} ADD COLUMNS ({additions})")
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
        changed = (F.lit(force_update) | differs | newer) & ~stale

        target_cols = [k for k in keys] + [ROW_HASH, APPLIED_BATCH] + list(seq)
        if cmp.mode == "columns":
            target_cols += compared
        t_side = current.select(*[F.col(quoted(c)) for c in dict.fromkeys(target_cols)]).alias("t")
        classified = (
            df.alias("s")
            .join(t_side, key_match, "left")
            .select(
                F.when(F.col(f"t.{APPLIED_BATCH}").isNull(), "inserted")
                .when(stale, "stale")
                .when(changed, "updated")
                .otherwise("unchanged")
                .alias("action")
            )
        )
        counts = {r["action"]: int(r["count"]) for r in classified.groupBy("action").count().collect()}
        inserted, updated = counts.get("inserted", 0), counts.get("updated", 0)

        if inserted or updated:
            set_values = {quoted(c): F.col(f"s.{quoted(c)}") for c in columns}
            set_values.update({quoted(c): F.lit(None).cast(target_types[c]) for c in diff.missing})
            set_values.update({k: v for k, v in meta_values.items()})
            (
                DeltaTable.forName(spark, target)
                .alias("t")
                .merge(df.alias("s"), key_match)
                .whenMatchedUpdate(condition=changed, set=set_values)
                .whenNotMatchedInsert(values=set_values)
                .execute()
            )
            metrics = spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1").collect()[0]["operationMetrics"] or {}
            got = (int(metrics.get("numTargetRowsInserted", -1)), int(metrics.get("numTargetRowsUpdated", -1)))
            if got != (inserted, updated):
                raise RuntimeError(
                    f"{target}: MERGE reported {got[0]} inserted / {got[1]} updated, expected {inserted} / {updated}; "
                    "another writer may have changed the target"
                )

        return ApplyOutcome(
            target,
            inserted,
            updated,
            counts.get("unchanged", 0),
            counts.get("stale", 0),
            superseded,
            0,
            False,
            spec,
            added_columns=diff.added,
        )
