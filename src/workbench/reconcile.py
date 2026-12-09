"""Reconciliation: compare the source with the target and name what would need repair.

Two checks (feed section `reconcile`), both non-destructive. They record findings and repair
candidates (ctl.reconciliation, ctl.repair_candidate); a person or a later run acts on them.

    keys     the source's whole key set against the target's live keys: keys the target lacks
             (missed inserts) and keys the source no longer has (delete candidates)
    ranges   row counts per period, source against target: periods that need a range reload

Each result carries what the check can't prove (LIMITS), because equal counts don't prove equal
contents and two separate reads aren't one snapshot. Plain Python; the Spark side is in runner.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field

SAMPLE = 20

LIMITS = {
    "keys": (
        "Compares key sets only: attribute differences aren't detected. The source keys and the target "
        "were read at different times (and an OData read isn't one snapshot), so a record that changed "
        "in between can show as missing on either side. Delete candidates aren't deletes."
    ),
    "ranges": (
        "Equal counts don't prove equal contents: an insert and a delete in the same period cancel out, "
        "and attribute-only changes don't change a count. A period is only as accurate as the range "
        "column; a record whose value moved shows as a difference in two periods."
    ),
}


@dataclass(frozen=True)
class KeyResult:
    source_keys: int
    target_keys: int
    missing_in_target: list[tuple]  # in the source, not live in the target
    missing_in_source: list[tuple]  # live in the target, gone from the source: delete candidates

    @property
    def mismatches(self) -> int:
        return len(self.missing_in_target) + len(self.missing_in_source)


@dataclass(frozen=True)
class PeriodCount:
    lower: str
    upper: str
    source: int
    target: int

    @property
    def difference(self) -> int:
        return self.source - self.target


@dataclass(frozen=True)
class RangeResult:
    periods: list[PeriodCount] = field(default_factory=list)

    @property
    def mismatched(self) -> list[PeriodCount]:
        return [p for p in self.periods if p.difference]

    @property
    def mismatches(self) -> int:
        return len(self.mismatched)


def normalise(key: Iterable) -> tuple:
    """Keys compared as text: a JSON source may send 10248 where bronze holds "10248"."""
    return tuple("" if v is None else str(v) for v in key)


def compare_keys(source: Iterable[Iterable], target: Iterable[Iterable]) -> KeyResult:
    src = {normalise(k) for k in source}
    tgt = {normalise(k) for k in target}
    return KeyResult(len(src), len(tgt), sorted(src - tgt), sorted(tgt - src))


def summary(result: KeyResult | RangeResult) -> dict:
    """JSON-ready evidence with samples, not every candidate."""
    if isinstance(result, KeyResult):
        return {
            "source_keys": result.source_keys,
            "target_keys": result.target_keys,
            "missing_in_target": len(result.missing_in_target),
            "missing_in_source": len(result.missing_in_source),
            "sample_missing_in_target": [list(k) for k in result.missing_in_target[:SAMPLE]],
            "sample_missing_in_source": [list(k) for k in result.missing_in_source[:SAMPLE]],
        }
    return {
        "periods": len(result.periods),
        "mismatched": result.mismatches,
        "sample": [
            {"from": p.lower, "to": p.upper, "source": p.source, "target": p.target} for p in result.mismatched[:SAMPLE]
        ],
    }
