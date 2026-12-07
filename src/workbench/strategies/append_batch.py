"""AppendBatch: each batch is appended; rerunning a batch replaces only that batch's rows.

Use for event-like or file-drop feeds where every batch is new data. The overwrite of the
batch's rows is a single atomic Delta commit, so a rerun never duplicates or half-writes a batch.
It uses DataFrameWriterV2 (`writeTo(...).overwrite(condition)`), which open-source Delta and
Fabric both support; the older `saveAsTable` + `replaceWhere` form fails on open-source Delta.
"""

from __future__ import annotations

from workbench.audit import BATCH_ID
from workbench.schema import compare, spark_types
from workbench.strategies.base import BronzeStrategy, WriteOutcome


class AppendBatch(BronzeStrategy):
    name = "append_batch"

    def write(self, spark, df, table: str, batch_id: str) -> WriteOutcome:
        self._check_batch_id(batch_id)
        if not spark.catalog.tableExists(table):
            df.write.format("delta").saveAsTable(table)
            return WriteOutcome(self._last_operation_rows(spark, table), created_table=True)

        from pyspark.sql import functions as F

        diff = compare(spark_types(spark.table(table).schema), spark_types(df.schema))
        df.writeTo(table).option("mergeSchema", "true").overwrite(F.col(BATCH_ID) == F.lit(batch_id))
        return WriteOutcome(
            self._last_operation_rows(spark, table),
            created_table=False,
            added_columns=diff.added,
            missing_columns=diff.missing,
        )
