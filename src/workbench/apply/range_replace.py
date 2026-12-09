"""Range replacement: make the target's rows inside a declared range match the delivery for it.

Use to repair or backfill a historical period (extract.mode: range, `[from, to)` on one column).
Inside the range it behaves like the current-state upsert, and a live key the delivery no longer
has is marked deleted, so the range ends up exactly as the source has it now. Rows outside the
range are never touched.

The range column should be immutable for a key (an order date, an event time): a delivery row
whose key the target holds *outside* the range means the key moved across the boundary, and the
delivery is rejected rather than half-applied. The reverse move (a key leaving the range) can't be
seen from inside the range: it looks like a delete, which apply.max_delete_fraction bounds.
"""

from __future__ import annotations

from workbench.apply.upsert import CurrentStateUpsert
from workbench.extract.window import parse_value


def range_value(column, kind: str):
    """A range column as a comparable Spark value. JSON sources land strings (ISO or v2 /Date(ms)/)."""
    from pyspark.sql import functions as F

    if kind == "integer":
        return column.cast("long")
    millis = F.regexp_extract(column.cast("string"), r"^/Date\((-?\d+)", 1)
    return F.coalesce(
        F.to_timestamp(column),
        F.when(millis != "", F.timestamp_millis(millis.cast("long"))),
    )


def in_range(column, extract):
    """`column` inside the feed's [from, to); NULL or unreadable values are outside."""
    from pyspark.sql import functions as F

    value = range_value(column, extract.kind)
    lower, upper = parse_value(extract.kind, extract.lower), parse_value(extract.kind, extract.upper)
    return F.coalesce((value >= F.lit(lower)) & (value < F.lit(upper)), F.lit(False))


class RangeReplace(CurrentStateUpsert):
    name = "range_replace"
    replaces_range = True
