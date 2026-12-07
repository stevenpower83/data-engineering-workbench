"""Row-hash specification v1: a canonical, versioned encoding of selected columns, hashed with SHA-256.

The row hash answers one question: has a matched record's content changed? It is not an identity
(that's the match key), and like any hash it can collide. SHA-256 makes an accidental collision
vanishingly unlikely, not impossible.

Encoding (`rowhash-v1`):

- Columns are sorted by lower-cased name, so schema order never matters.
- Each column contributes its lower-cased name and its value, each framed as `<byte length>:<text>`.
  Length framing makes the encoding unambiguous: no separator can be confused with data.
- A value is a one-letter type tag plus a canonical text form. NULL is the tag `N` with no text, so
  NULL, an empty string (`S`) and the text "N" all differ.

    ======================  ===  ==========================================================
    Type                    Tag  Canonical text
    ======================  ===  ==========================================================
    string                  S    the value as is (no trimming, case folding or normalisation)
    tinyint..bigint         I    base-10 digits
    decimal(p,s)            D    plain notation, trailing fractional zeros removed: 1.10 -> 1.1
    boolean                 B    true / false
    date                    T    YYYY-MM-DD
    timestamp               Z    microseconds since 1970-01-01T00:00:00Z (an instant, not a wall clock)
    NULL (any type)         N    (none)
    ======================  ===  ==========================================================

- Floating point, binary, timestamp without time zone and nested types are rejected: their text forms
  differ between engines, so a hash over them couldn't be reproduced reliably. Exclude them from the
  comparison or cast them in the source query.
- The hash input starts with the spec version, and `spec_id()` records version, algorithm and the
  typed column list. A target stores the spec id next to each hash, so a change to the columns or the
  encoding is detected instead of silently making every comparison differ.

`row_hash()` here is the reference implementation in plain Python. The Spark adapter
(`workbench.apply.spark_hash`) builds the same encoding as a column expression; tests check both
produce identical hashes on shared vectors.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

SPEC_VERSION = "rowhash-v1"
ALGORITHM = "sha256"
NULL_TAG = "N"
_INTEGER_TYPES = ("tinyint", "smallint", "int", "bigint")
_DECIMAL = re.compile(r"^decimal\(\d+,\d+\)$")
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


class UnsupportedHashType(ValueError):
    """A compared column has a type whose text form isn't stable across engines."""


def type_tag(spark_type: str) -> str:
    """The tag for a Spark simpleString type, or UnsupportedHashType."""
    t = spark_type.lower()
    if t == "string":
        return "S"
    if t in _INTEGER_TYPES:
        return "I"
    if _DECIMAL.fullmatch(t):
        return "D"
    if t == "boolean":
        return "B"
    if t == "date":
        return "T"
    if t == "timestamp":
        return "Z"
    raise UnsupportedHashType(
        f"type {spark_type!r} isn't supported by {SPEC_VERSION} (float, binary, timestamp_ntz and nested types "
        "have engine-specific text forms); exclude the column from the comparison or cast it in the source"
    )


def ordered(columns: Mapping[str, str]) -> list[tuple[str, str]]:
    """(name, type) pairs in hashing order. Names must be unique ignoring case."""
    lowered = [name.lower() for name in columns]
    if len(set(lowered)) != len(lowered):
        raise ValueError(f"column names must be unique ignoring case: {sorted(columns)}")
    for spark_type in columns.values():
        type_tag(spark_type)  # validate every type up front
    return sorted(columns.items(), key=lambda item: item[0].lower())


def spec_id(columns: Mapping[str, str]) -> str:
    """Identifies the hash definition: version, algorithm and the typed column list."""
    described = ",".join(f"{name.lower()}:{spark_type.lower()}" for name, spark_type in ordered(columns))
    return f"{SPEC_VERSION}:{ALGORITHM}:{hashlib.sha256(described.encode()).hexdigest()[:12]}"


def frame(text: str) -> str:
    return f"{len(text.encode('utf-8'))}:{text}"


def canonical_decimal(value: Decimal) -> str:
    if value == 0:
        return "0"  # also folds -0 and 0E-5
    return format(value.normalize(), "f")


def encode_value(value: object, spark_type: str) -> str:
    """Tag + canonical text for one value of the given Spark type."""
    tag = type_tag(spark_type)
    if value is None:
        return NULL_TAG
    if tag == "S":
        if not isinstance(value, str):
            raise TypeError(f"expected str for string, got {type(value).__name__}")
        return tag + value
    if tag == "I":
        if isinstance(value, bool) or not isinstance(value, int):
            raise TypeError(f"expected int for {spark_type}, got {type(value).__name__}")
        return tag + str(value)
    if tag == "D":
        if not isinstance(value, Decimal):
            raise TypeError(f"expected Decimal for {spark_type}, got {type(value).__name__}")
        return tag + canonical_decimal(value)
    if tag == "B":
        if not isinstance(value, bool):
            raise TypeError(f"expected bool, got {type(value).__name__}")
        return tag + ("true" if value else "false")
    if tag == "T":
        if isinstance(value, datetime) or not isinstance(value, date):
            raise TypeError(f"expected date, got {type(value).__name__}")
        return tag + value.isoformat()
    # timestamp: an instant. Naive datetimes are read as UTC (Spark tests run with a UTC session).
    if not isinstance(value, datetime):
        raise TypeError(f"expected datetime for timestamp, got {type(value).__name__}")
    aware = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return tag + str((aware - _EPOCH) // timedelta(microseconds=1))


def canonical_text(row: Mapping[str, object], columns: Mapping[str, str]) -> str:
    """The exact text that is hashed for `row` over `columns` ({name: spark type})."""
    values = {name.lower(): value for name, value in row.items()}
    parts = [SPEC_VERSION]
    for name, spark_type in ordered(columns):
        if name.lower() not in values:
            raise KeyError(f"row has no column {name!r}")
        parts += [frame(name.lower()), frame(encode_value(values[name.lower()], spark_type))]
    return "".join(parts)


def row_hash(row: Mapping[str, object], columns: Mapping[str, str]) -> str:
    """Hex SHA-256 of the canonical text."""
    return hashlib.sha256(canonical_text(row, columns).encode("utf-8")).hexdigest()
