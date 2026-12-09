"""Appliers: bronze batch -> current-state target, selected by `apply.mode` in the feed file.

Bronze keeps every delivery as it arrived; an applier maintains a projection of it (one row
per key) for consumers that want the current state. See docs/patterns.md.
"""

from workbench.apply.base import Applier, ApplyOutcome, CompareSpecChanged, DeleteLimitExceeded, RejectedDelivery
from workbench.apply.range_replace import RangeReplace
from workbench.apply.scd2 import Scd2History
from workbench.apply.upsert import CurrentStateUpsert

APPLIERS: dict[str, type[Applier]] = {
    CurrentStateUpsert.name: CurrentStateUpsert,
    Scd2History.name: Scd2History,
    RangeReplace.name: RangeReplace,
}


def applier_for(mode: str) -> Applier:
    try:
        return APPLIERS[mode]()
    except KeyError:
        raise ValueError(f"unknown apply mode {mode!r}; known: {sorted(APPLIERS)}") from None


__all__ = [
    "APPLIERS",
    "Applier",
    "ApplyOutcome",
    "CompareSpecChanged",
    "DeleteLimitExceeded",
    "RejectedDelivery",
    "applier_for",
]
