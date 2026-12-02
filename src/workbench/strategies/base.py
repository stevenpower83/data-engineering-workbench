"""Contract shared by bronze load strategies."""

from __future__ import annotations

import re
from abc import ABC, abstractmethod
from dataclasses import dataclass

_BATCH_ID = re.compile(r"^[0-9a-f]{16}$")


@dataclass(frozen=True)
class WriteOutcome:
    rows_written: int
    created_table: bool
    added_columns: tuple[str, ...] = ()
    missing_columns: tuple[str, ...] = ()


class BronzeStrategy(ABC):
    """Writes one batch's DataFrame (already carrying audit columns) to a bronze Delta table.

    Every strategy must be idempotent per batch: writing the same batch twice leaves the
    table as if it was written once.
    """

    name: str

    @abstractmethod
    def write(self, spark, df, table: str, batch_id: str) -> WriteOutcome: ...

    @staticmethod
    def _check_batch_id(batch_id: str) -> str:
        if not _BATCH_ID.fullmatch(batch_id):
            raise ValueError(f"unexpected batch id {batch_id!r}")
        return batch_id

    @staticmethod
    def _last_operation_rows(spark, table: str) -> int:
        """Rows written by the table's latest commit (Delta history operationMetrics).

        Reliable only with one writer per table, which the orchestrator guarantees.
        """
        row = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").collect()[0]
        metrics = row["operationMetrics"] or {}
        return int(metrics.get("numOutputRows", 0))
