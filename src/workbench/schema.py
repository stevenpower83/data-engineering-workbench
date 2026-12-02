"""Bronze schema policy: additive evolution only.

- New source columns are added to the bronze table (Delta mergeSchema).
- Columns the source stopped sending are kept; new rows hold NULL for them.
- A changed data type fails the load. It needs a human decision, not silent coercion.
"""
from __future__ import annotations

from dataclasses import dataclass


class SchemaDriftError(RuntimeError):
    """The incoming data changes the type of an existing bronze column."""


@dataclass(frozen=True)
class SchemaDiff:
    added: tuple[str, ...]
    missing: tuple[str, ...]


def compare(existing: dict[str, str], incoming: dict[str, str]) -> SchemaDiff:
    """Compare {column: type} maps case-insensitively (Delta's default)."""
    old = {k.lower(): (k, v) for k, v in existing.items()}
    new = {k.lower(): (k, v) for k, v in incoming.items()}
    changed = [f"{old[k][0]}: {old[k][1]} -> {new[k][1]}"
               for k in old.keys() & new.keys() if old[k][1] != new[k][1]]
    if changed:
        raise SchemaDriftError("type changes are not applied automatically: " + "; ".join(sorted(changed)))
    return SchemaDiff(
        added=tuple(new[k][0] for k in new.keys() - old.keys()),
        missing=tuple(old[k][0] for k in old.keys() - new.keys()),
    )


def spark_types(schema) -> dict[str, str]:
    """{column: simpleString type} for a Spark StructType."""
    return {f.name: f.dataType.simpleString() for f in schema.fields}
