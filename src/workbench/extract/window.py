"""Bounded reads: which slice of a source a watermark or range extraction asks for.

A window is a column and bounds: `column >= lower` (inclusive) up to `upper`, which is inclusive
for a watermark (the captured high-water mark) and exclusive for a range (`[from, to)`). Values are
kept as canonical text, so they can be stored in control tables and compared exactly:

    timestamp   2026-12-09T05:00:00Z   (UTC; microseconds when present)
    integer     12345

Plain Python: the OData filter syntax is built here and tested without a service.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

KINDS = ("timestamp", "integer")
PERIODS = ("day", "month", "year")
_DURATION = re.compile(r"^\s*(\d+)\s*([smhd])\s*$")
_UNITS = {"s": "seconds", "m": "minutes", "h": "hours", "d": "days"}
_V2_DATE = re.compile(r"^/Date\((-?\d+)([+-]\d{4})?\)/$")


class WindowError(ValueError):
    """A bound or duration can't be read."""


@dataclass(frozen=True)
class Window:
    column: str
    kind: str  # timestamp | integer
    lower: str | None  # inclusive; None: from the beginning
    upper: str | None
    upper_inclusive: bool = True  # watermark: <= high-water mark; range: < to

    def describe(self) -> str:
        close = "]" if self.upper_inclusive else ")"
        return f"{self.column} in [{self.lower or '-inf'}, {self.upper or '+inf'}{close}"


def parse_value(kind: str, raw) -> datetime | int:
    """A source or config value as a comparable Python value."""
    if kind == "integer":
        if isinstance(raw, bool):
            raise WindowError(f"not an integer: {raw!r}")
        try:
            return int(raw)
        except (TypeError, ValueError):
            raise WindowError(f"not an integer: {raw!r}") from None
    if isinstance(raw, datetime):
        value = raw
    else:
        text = str(raw).strip()
        legacy = _V2_DATE.match(text)  # OData v2 (SAP Gateway): /Date(1733720400000)/
        if legacy:
            return datetime.fromtimestamp(int(legacy.group(1)) / 1000, tz=timezone.utc)
        try:
            value = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            raise WindowError(f"not a timestamp: {raw!r}") from None
    if value.tzinfo is None:
        raise WindowError(f"timestamp {raw!r} has no time zone; give it in UTC (…Z)")
    return value.astimezone(timezone.utc)


def canonical(kind: str, raw) -> str:
    value = parse_value(kind, raw)
    if isinstance(value, int):
        return str(value)
    fmt = "%Y-%m-%dT%H:%M:%S.%fZ" if value.microsecond else "%Y-%m-%dT%H:%M:%SZ"
    return value.strftime(fmt)


def parse_duration(text) -> timedelta:
    """`30s`, `10m`, `2h`, `1d`."""
    match = _DURATION.match(str(text))
    if not match:
        raise WindowError(f"not a duration (use e.g. 30s, 10m, 2h, 1d): {text!r}")
    return timedelta(**{_UNITS[match.group(2)]: int(match.group(1))})


def behind(kind: str, value: str, overlap) -> str:
    """The lower bound `overlap` before a checkpoint: re-reads rows a late commit put behind it."""
    if not overlap:
        return value
    if kind == "integer":
        return str(int(value) - int(overlap))
    return canonical(kind, parse_value(kind, value) - parse_duration(overlap))  # type: ignore[operator]


def is_after(kind: str, a: str, b: str) -> bool:
    return parse_value(kind, a) > parse_value(kind, b)  # type: ignore[operator]


def odata_literal(kind: str, value: str, v2: bool) -> str:
    if kind == "integer":
        return str(int(value))
    text = canonical(kind, value)
    return f"datetime'{text.rstrip('Z')}'" if v2 else text


def odata_filter(window: Window, v2: bool) -> str:
    """The $filter expression for a window, in the service's OData version."""
    terms = []
    if window.lower is not None:
        terms.append(f"{window.column} ge {odata_literal(window.kind, window.lower, v2)}")
    if window.upper is not None:
        op = "le" if window.upper_inclusive else "lt"
        terms.append(f"{window.column} {op} {odata_literal(window.kind, window.upper, v2)}")
    return " and ".join(terms)


def _next_period(value: datetime, every: str) -> datetime:
    if every == "day":
        return value + timedelta(days=1)
    if every == "month":
        return value.replace(year=value.year + value.month // 12, month=value.month % 12 + 1)
    return value.replace(year=value.year + 1)


def periods(kind: str, lower: str, upper: str, every, limit: int | None = None) -> list[Window]:
    """Consecutive [a, b) windows covering [lower, upper): calendar days, months or years (UTC) for
    timestamps, aligned to `lower`; fixed steps for integers. The last one ends at `upper`."""
    result: list[Window] = []
    start, end = parse_value(kind, lower), parse_value(kind, upper)
    while start < end and (limit is None or len(result) < limit):  # type: ignore[operator]
        if isinstance(start, int):
            nxt: datetime | int = start + int(every)
        else:
            nxt = _next_period(start, every)
        stop = nxt if nxt < end else end  # type: ignore[operator]
        result.append(Window("", kind, canonical(kind, start), canonical(kind, stop), upper_inclusive=False))
        start = stop
    return result
