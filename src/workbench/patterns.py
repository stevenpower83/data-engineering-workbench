"""The four record-handling decisions a feed makes, and which combinations are valid.

    extract   what to retrieve from the source            (source + extract sections)
    match     which records are the same entity           (match section)
    compare   which matched records have changed          (compare section)
    apply     how the target reflects those records       (apply section)

They're separate settings because they're separate questions: a watermark says what to extract, a
business key says which record it is, a row hash says whether it changed, and an upsert says how
to write it. Deletes need their own source contract; they never follow from the others.

A feed with no `apply` section behaves exactly as before: bronze keeps every delivery
(`append_batch`) and nothing else happens. Values that are designed but not built yet are named
in PLANNED, so they fail validation with a clear message instead of being half-accepted.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from workbench.extract.window import KINDS, PERIODS, WindowError, behind, canonical, is_after, periods

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
STATUS_DOC = "docs/patterns.md#status"

# Implemented values, then values that are designed but not implemented yet.
EXTRACT_MODES = ("snapshot", "watermark", "range")
DELIVERIES = ("complete", "partial", "unknown")
SOURCE_DELETES = ("none", "soft_flag", "tombstone")
DUPLICATE_POLICIES = ("reject", "latest")
REJECT_POLICIES = ("fail", "quarantine")
COMPARE_MODES = ("row_hash", "columns", "always")
SPEC_CHANGE_POLICIES = ("fail", "update_all")
APPLY_MODES = ("upsert", "scd2", "range_replace")
APPLY_DELETES = ("none", "missing_keys", "tombstone")
DEFAULT_MAX_DELETE_FRACTION = 0.2
PLANNED = {
    "extract.mode": ("cdc",),
}


class PatternError(ValueError):
    """A record-handling section is invalid, or its combination with others is unsafe."""


@dataclass(frozen=True)
class SourceContract:
    """What the source promises about each delivery. Destructive actions depend on these promises."""

    delivery: str = "unknown"  # complete: the whole current population; partial: some records
    sequence: tuple[str, ...] = ()  # columns that order versions of one key (newest = greatest)
    deletes: str = "none"  # none | soft_flag | tombstone
    flag_column: str | None = None  # the soft-delete flag or tombstone marker column


@dataclass(frozen=True)
class ExtractConfig:
    """What to retrieve. snapshot: everything. watermark: rows at or after the last checkpoint (less
    `overlap`), up to the high-water mark captured before reading. range: rows in [from, to)."""

    mode: str = "snapshot"
    column: str | None = None  # watermark / range: the ordered source column
    kind: str = "timestamp"  # timestamp | integer (the column's values)
    overlap: str | int | None = None  # watermark: re-read this far behind the checkpoint (10m; or a count)
    start: str | None = None  # watermark: lower bound of the first run (default: the beginning)
    lower: str | None = None  # range: from (inclusive)
    upper: str | None = None  # range: to (exclusive)


@dataclass(frozen=True)
class MatchConfig:
    keys: tuple[str, ...]
    qualify_with_system: bool = False  # add the feed's system to the key, for multi-system targets
    duplicates: str = "reject"  # reject | latest (needs source.contract.sequence)
    # What happens to rows that break the matching contract (null keys or sequence values, ambiguous
    # duplicates or ties): fail the whole delivery, or set them aside and apply the rest.
    on_reject: str = "fail"

    def key_columns(self) -> tuple[str, ...]:
        return (("_source_system",) if self.qualify_with_system else ()) + self.keys


@dataclass(frozen=True)
class CompareConfig:
    mode: str = "row_hash"
    columns: tuple[str, ...] = ()  # explicit inclusion; empty means every non-key business column
    exclude: tuple[str, ...] = ()
    reason: str | None = None  # required for mode: always
    on_spec_change: str = "fail"  # fail | update_all (one-time update of every matched row)


@dataclass(frozen=True)
class ApplyConfig:
    mode: str
    table: str  # schema.table of the current-state target
    deletes: str = "none"  # none | missing_keys (complete, consistent snapshots) | tombstone
    # missing_keys and range_replace: refuse a delivery that would delete more than this share of the
    # keys in scope (the target's, or the range's).
    max_delete_fraction: float = DEFAULT_MAX_DELETE_FRACTION

    @property
    def schema(self) -> str:
        return self.table.split(".")[0]

    @property
    def quarantine_table(self) -> str:
        """Where match.on_reject: quarantine sets rejected rows aside, beside the target."""
        return f"{self.table}_quarantine"


@dataclass(frozen=True)
class RangeCounts:
    """Compare source and target row counts per period of one column, over [lower, upper)."""

    column: str
    kind: str
    every: str | int  # timestamp: day | month | year; integer: a step
    lower: str
    upper: str


@dataclass(frozen=True)
class ReconcileConfig:
    """Checks that compare the source with the target and record repair candidates. Never destructive."""

    keys: bool = False  # all-keys: the source's key set against the target's live keys
    ranges: RangeCounts | None = None
    fail_on_mismatch: bool = False  # fail the pipeline activity when a check finds differences


@dataclass(frozen=True)
class RecordPatterns:
    contract: SourceContract = field(default_factory=SourceContract)
    extract: ExtractConfig = field(default_factory=ExtractConfig)
    match: MatchConfig | None = None
    compare: CompareConfig | None = None
    apply: ApplyConfig | None = None
    reconcile: ReconcileConfig | None = None


def _mapping(raw: Any, where: str) -> Mapping:
    if raw is None:
        return {}
    if not isinstance(raw, Mapping):
        raise PatternError(f"{where} must be a mapping")
    return raw


def _unknown_keys(raw: Mapping, allowed: tuple[str, ...], where: str) -> None:
    extra = sorted(set(raw) - set(allowed))
    if extra:
        raise PatternError(f"{where} has unknown settings {extra}; allowed: {list(allowed)}")


def _names(raw: Any, where: str) -> tuple[str, ...]:
    values = [raw] if isinstance(raw, str) else list(raw or [])
    for value in values:
        if not isinstance(value, str) or not _IDENTIFIER.fullmatch(value):
            raise PatternError(f"{where} must list plain identifiers, got {value!r}")
        if value.startswith("_"):
            raise PatternError(f"{where} can't use {value!r}: names starting with '_' are pipeline metadata")
    if len({v.lower() for v in values}) != len(values):
        raise PatternError(f"{where} lists a column twice: {values}")
    return tuple(values)


def _option(raw: Mapping, key: str, implemented: tuple[str, ...], default: str, where: str) -> str:
    value = raw.get(key, default)
    if value in implemented:
        return value
    if value in PLANNED.get(f"{where}.{key}", ()):
        raise PatternError(f"{where}.{key}: {value!r} is planned, not implemented yet ({STATUS_DOC})")
    raise PatternError(f"{where}.{key} must be one of {list(implemented)}, got {value!r}")


def _table(value: Any, where: str) -> str:
    parts = value.split(".") if isinstance(value, str) else []
    if len(parts) != 2 or not all(_IDENTIFIER.fullmatch(p) for p in parts):
        raise PatternError(f"{where} must be schema.table, got {value!r}")
    return value


def parse_patterns(raw_source: Mapping, raw_feed: Mapping) -> RecordPatterns:
    """Parse source.contract, extract, match, compare and apply. Combination rules: validate_patterns()."""
    c = _mapping(raw_source.get("contract"), "source.contract")
    _unknown_keys(c, ("delivery", "sequence", "deletes", "flag_column"), "source.contract")
    contract = SourceContract(
        delivery=_option(c, "delivery", DELIVERIES, "unknown", "source.contract"),
        sequence=_names(c.get("sequence"), "source.contract.sequence"),
        deletes=_option(c, "deletes", SOURCE_DELETES, "none", "source.contract"),
        flag_column=_names(c["flag_column"], "source.contract.flag_column")[0] if c.get("flag_column") else None,
    )

    extract = _parse_extract(_mapping(raw_feed.get("extract"), "extract"))

    match = None
    if "match" in raw_feed:
        m = _mapping(raw_feed["match"], "match")
        _unknown_keys(m, ("keys", "qualify_with_system", "duplicates", "on_reject"), "match")
        keys = _names(m.get("keys"), "match.keys")
        if not keys:
            raise PatternError("match.keys is required: the business key that identifies a record")
        match = MatchConfig(
            keys=keys,
            qualify_with_system=bool(m.get("qualify_with_system", False)),
            duplicates=_option(m, "duplicates", DUPLICATE_POLICIES, "reject", "match"),
            on_reject=_option(m, "on_reject", REJECT_POLICIES, "fail", "match"),
        )

    compare = None
    if "compare" in raw_feed:
        k = _mapping(raw_feed["compare"], "compare")
        _unknown_keys(k, ("mode", "columns", "exclude", "reason", "on_spec_change"), "compare")
        compare = CompareConfig(
            mode=_option(k, "mode", COMPARE_MODES, "row_hash", "compare"),
            columns=_names(k.get("columns"), "compare.columns"),
            exclude=_names(k.get("exclude"), "compare.exclude"),
            reason=k.get("reason") or None,
            on_spec_change=_option(k, "on_spec_change", SPEC_CHANGE_POLICIES, "fail", "compare"),
        )

    apply = None
    if "apply" in raw_feed:
        a = _mapping(raw_feed["apply"], "apply")
        _unknown_keys(a, ("mode", "table", "deletes", "max_delete_fraction"), "apply")
        if not a.get("mode"):
            raise PatternError("apply.mode is required")
        fraction = a.get("max_delete_fraction", DEFAULT_MAX_DELETE_FRACTION)
        if isinstance(fraction, bool) or not isinstance(fraction, (int, float)) or not 0 < fraction <= 1:
            raise PatternError(f"apply.max_delete_fraction must be a number in (0, 1], got {fraction!r}")
        apply = ApplyConfig(
            mode=_option(a, "mode", APPLY_MODES, "", "apply"),
            table=_table(a.get("table"), "apply.table"),
            deletes=_option(a, "deletes", APPLY_DELETES, "none", "apply"),
            max_delete_fraction=float(fraction),
        )
        if "max_delete_fraction" in a and apply.deletes != "missing_keys" and apply.mode != "range_replace":
            raise PatternError("apply.max_delete_fraction only applies to deletes: missing_keys and range_replace")

    reconcile = _parse_reconcile(raw_feed["reconcile"]) if "reconcile" in raw_feed else None
    patterns = RecordPatterns(
        contract=contract, extract=extract, match=match, compare=compare, apply=apply, reconcile=reconcile
    )
    validate_patterns(patterns)
    return patterns


_EXTRACT_KEYS = {
    "snapshot": ("mode",),
    "watermark": ("mode", "column", "type", "overlap", "start"),
    "range": ("mode", "column", "type", "from", "to"),
}


def _parse_extract(e: Mapping) -> ExtractConfig:
    mode = _option(e, "mode", EXTRACT_MODES, "snapshot", "extract")
    _unknown_keys(e, _EXTRACT_KEYS[mode], f"extract (mode: {mode})")
    if mode == "snapshot":
        return ExtractConfig()
    column = _names(e.get("column"), "extract.column")
    if len(column) != 1:
        raise PatternError(f"extract.mode: {mode} needs extract.column: the one ordered column to bound on")
    kind = e.get("type", "timestamp")
    if kind not in KINDS:
        raise PatternError(f"extract.type must be one of {list(KINDS)}, got {kind!r}")

    def bound(key: str) -> str | None:
        if e.get(key) is None:
            return None
        try:
            return canonical(kind, e[key])
        except WindowError as exc:
            raise PatternError(f"extract.{key}: {exc}") from None

    if mode == "watermark":
        overlap = e.get("overlap")
        if overlap is not None:
            if kind == "integer" and (isinstance(overlap, bool) or not isinstance(overlap, int) or overlap < 0):
                raise PatternError("extract.overlap for an integer column is a non-negative count")
            try:
                behind(kind, "1970-01-02T00:00:00Z" if kind == "timestamp" else "0", overlap)
            except WindowError as exc:
                raise PatternError(f"extract.overlap: {exc}") from None
        return ExtractConfig(mode, column[0], kind, overlap=overlap, start=bound("start"))

    lower, upper = bound("from"), bound("to")
    if lower is None or upper is None:
        raise PatternError("extract.mode: range needs extract.from and extract.to (explicit bounds)")
    if not is_after(kind, upper, lower):
        raise PatternError(f"extract.to ({upper}) must be after extract.from ({lower})")
    return ExtractConfig(mode, column[0], kind, lower=lower, upper=upper)


MAX_PERIODS = 500  # one source count request per period


def _parse_reconcile(raw: Any) -> ReconcileConfig:
    r = _mapping(raw, "reconcile")
    _unknown_keys(r, ("keys", "ranges", "fail_on_mismatch"), "reconcile")
    ranges = None
    if r.get("ranges") is not None:
        g = _mapping(r["ranges"], "reconcile.ranges")
        _unknown_keys(g, ("column", "type", "every", "from", "to"), "reconcile.ranges")
        column = _names(g.get("column"), "reconcile.ranges.column")
        if len(column) != 1:
            raise PatternError("reconcile.ranges needs one column")
        kind = g.get("type", "timestamp")
        if kind not in KINDS:
            raise PatternError(f"reconcile.ranges.type must be one of {list(KINDS)}, got {kind!r}")
        every = g.get("every")
        if kind == "timestamp" and every not in PERIODS:
            raise PatternError(f"reconcile.ranges.every must be one of {list(PERIODS)} for timestamps, got {every!r}")
        if kind == "integer" and (isinstance(every, bool) or not isinstance(every, int) or every < 1):
            raise PatternError("reconcile.ranges.every must be a positive step for integers")
        try:
            lower, upper = canonical(kind, g.get("from")), canonical(kind, g.get("to"))
        except WindowError as exc:
            raise PatternError(f"reconcile.ranges: {exc}") from None
        if not is_after(kind, upper, lower):
            raise PatternError("reconcile.ranges.to must be after reconcile.ranges.from")
        if len(periods(kind, lower, upper, every, limit=MAX_PERIODS + 1)) > MAX_PERIODS:
            raise PatternError(f"reconcile.ranges covers more than {MAX_PERIODS} periods; use a longer `every`")
        assert every is not None
        ranges = RangeCounts(column[0], kind, every, lower, upper)
    keys = bool(r.get("keys", False))
    if not keys and ranges is None:
        raise PatternError("reconcile needs keys: true, ranges, or both")
    return ReconcileConfig(keys=keys, ranges=ranges, fail_on_mismatch=bool(r.get("fail_on_mismatch", False)))


def validate_patterns(p: RecordPatterns) -> None:
    """Reject combinations that are meaningless or unsafe, before any work starts."""
    problems: list[str] = []
    c = p.contract
    if c.deletes in ("soft_flag", "tombstone") and not c.flag_column:
        problems.append(f"source.contract.deletes: {c.deletes} needs source.contract.flag_column")
    if c.deletes == "none" and c.flag_column:
        problems.append("source.contract.flag_column is set but source.contract.deletes is none")

    if p.apply is None:
        if p.match or p.compare:
            problems.append("match and compare only take effect with an apply section")
        if p.reconcile:
            problems.append("reconcile compares the source with the apply target; it needs an apply section")
    else:
        if p.match is None:
            problems.append(f"apply.mode: {p.apply.mode} needs match.keys to identify records")
        p_compare = p.compare or CompareConfig()  # default: row hash over every non-key business column
        if p.match:
            keys = {k.lower() for k in p.match.keys}
            if p.match.duplicates == "latest" and not c.sequence:
                problems.append(
                    "match.duplicates: latest needs source.contract.sequence (reliable ordering); "
                    "without it the newest version can't be chosen deterministically"
                )
            overlap = sorted(keys & {col.lower() for col in p_compare.columns})
            if overlap:
                problems.append(f"compare.columns can't include match keys {overlap}: identity isn't a change")
            if keys & {s.lower() for s in c.sequence}:
                problems.append("source.contract.sequence can't be a match key")
        if p_compare.columns and p_compare.exclude:
            problems.append("compare: give columns (inclusion) or exclude, not both")
        if p_compare.mode == "always" and not p_compare.reason:
            problems.append("compare.mode: always rewrites every matched record; give compare.reason")
        if p_compare.mode != "always" and p_compare.reason:
            problems.append("compare.reason only applies to mode: always")
        problems += _delete_problems(p)
        if p.match and p.match.on_reject == "quarantine":
            if p.apply.mode != "upsert":
                problems.append("match.on_reject: quarantine is only available with apply.mode: upsert")
            if p.apply.deletes == "missing_keys":
                problems.append(
                    "match.on_reject: quarantine can't be used with deletes: missing_keys: a quarantined row's "
                    "key would look missing from the snapshot, and be deleted"
                )
        if p.apply.mode == "scd2":
            problems += _scd2_problems(p, p_compare)
        if p.apply.mode == "range_replace":
            if p.extract.mode != "range":
                problems.append("apply.mode: range_replace needs extract.mode: range (the range it replaces)")
            if p.apply.deletes != "none":
                problems.append(
                    "apply.mode: range_replace already deletes keys missing inside the range; leave apply.deletes unset"
                )

    if problems:
        raise PatternError("; ".join(problems))


def _scd2_problems(p: RecordPatterns, compare: CompareConfig) -> list[str]:
    """SCD2 dates each version by the source's own order, so it needs exactly one sequence column."""
    assert p.apply is not None and p.match is not None
    problems = []
    if len(p.contract.sequence) != 1:
        problems.append(
            "apply.mode: scd2 needs exactly one source.contract.sequence column: it becomes each version's "
            "_valid_from (the load time is never used as an effective date)"
        )
    if compare.mode != "row_hash":
        problems.append("apply.mode: scd2 needs compare.mode: row_hash (the hash identifies a version)")
    if p.apply.deletes == "missing_keys":
        problems.append(
            "apply.mode: scd2 can't use deletes: missing_keys: a missing key has no source time to close its "
            "history at; use tombstones"
        )
    if p.match.duplicates == "latest":
        problems.append("match.duplicates: latest doesn't apply to scd2, which keeps every version")
    return problems


def _delete_problems(p: RecordPatterns) -> list[str]:
    """Deletes are destructive, so each kind needs the source promise that makes it safe.

    The extractor's consistent_snapshot capability is checked where the source type is known
    (workbench.config.parse_feed).
    """
    assert p.apply is not None
    c, deletes = p.contract, p.apply.deletes
    problems = []
    if deletes == "missing_keys":
        if c.delivery != "complete":
            problems.append(
                "apply.deletes: missing_keys needs source.contract.delivery: complete; a key missing from a "
                "partial or unknown delivery isn't a delete"
            )
        if p.extract.mode != "snapshot":
            problems.append("apply.deletes: missing_keys needs extract.mode: snapshot (the whole population)")
    if deletes == "tombstone" and c.deletes != "tombstone":
        problems.append("apply.deletes: tombstone needs source.contract.deletes: tombstone and its flag_column")
    if c.deletes == "tombstone" and deletes != "tombstone":
        problems.append(
            "source.contract.deletes: tombstone would be applied as ordinary rows; set apply.deletes: tombstone"
        )
    return problems
