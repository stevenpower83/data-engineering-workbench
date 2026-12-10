"""Contract shared by appliers: they project one bronze batch into a current-state target."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass

# Columns an applier adds to its target. They never take part in matching or comparison.
SOURCE_SYSTEM = "_source_system"  # part of the key when match.qualify_with_system is set
APPLIED_BATCH = "_batch_id"  # the bronze batch that last changed this row
ROW_HASH = "_row_hash"
COMPARE_SPEC = "_compare_spec"  # how _row_hash (or the column comparison) was defined
APPLIED_AT = "_applied_at"
APPLIED_RUN = "_pipeline_run_id"
# Only on targets of feeds with apply.deletes: a deleted key keeps its row, marked deleted, so the
# deletion is auditable (_batch_id says which batch deleted it) and a late-arriving older version
# can't bring it back. Consumers filter on it.
IS_DELETED = "_is_deleted"
# SCD2 history (apply.mode: scd2): when each version was effective, from source.contract.sequence.
VALID_FROM = "_valid_from"
VALID_TO = "_valid_to"  # exclusive; NULL on the latest version
IS_CURRENT = "_is_current"
TARGET_METADATA = (
    APPLIED_BATCH,
    ROW_HASH,
    COMPARE_SPEC,
    APPLIED_AT,
    APPLIED_RUN,
    IS_DELETED,
    VALID_FROM,
    VALID_TO,
    IS_CURRENT,
)


class RejectedDelivery(RuntimeError):
    """The delivery breaks the matching contract (null keys, ambiguous duplicates). Nothing was written."""

    def __init__(self, message: str, rejected: int):
        super().__init__(message)
        self.rejected = rejected


class DeleteLimitExceeded(RuntimeError):
    """A delivery would delete more of the target than apply.max_delete_fraction allows. Nothing was written."""


class CompareSpecChanged(RuntimeError):
    """The target's rows were compared under a different definition than the feed now declares."""


@dataclass(frozen=True)
class ApplyOutcome:
    target: str
    inserted: int
    updated: int
    unchanged: int
    stale: int  # older than the target's version by source.contract.sequence; not applied
    superseded: int  # older versions of a key within this delivery (match.duplicates: latest)
    deleted: int  # keys marked deleted: tombstones, or keys missing from a complete snapshot
    created_table: bool
    compare_spec: str
    added_columns: tuple[str, ...] = ()
    removed: int = 0  # scd2: versions removed because a late arrival made them redundant
    quarantined: int = 0  # rows set aside by match.on_reject: quarantine, in apply.quarantine_table


class Applier(ABC):
    """Applies one batch, read from bronze, to a target. Applying the same batch again changes nothing."""

    name: str
    # True when the applier rebuilds from every delivery already applied to the target; the runner
    # then passes those bronze rows as `accepted`.
    needs_history = False

    @abstractmethod
    def apply(self, spark, delivery, feed, batch_id: str, pipeline_run_id: str, accepted=None) -> ApplyOutcome: ...
