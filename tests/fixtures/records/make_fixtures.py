"""Write the record-handling drill files (deletes and SCD2), served to the lab from this repo.

    uv run python tests/fixtures/records/make_fixtures.py

customers_v1/v2: a complete snapshot; v2 drops customer 6 (a missing-key delete), changes 2 and adds 7.
history_v1/v2: versions with a source sequence; v2 brings a late version of customer 1 (between two
known ones), a tombstone for customer 2, and customer 3's version again (a replayed row).
"""

from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).parent


def day(d: int) -> datetime:
    return datetime(2026, 12, d, tzinfo=timezone.utc)


CUSTOMERS_V1 = [
    (1, "Ann", "active"),
    (2, "Bob", "active"),
    (3, "Cy", "lapsed"),
    (4, "Di", "active"),
    (5, "Ed", "active"),
    (6, "Flo", "active"),
]
CUSTOMERS_V2 = [r for r in CUSTOMERS_V1 if r[0] != 6 and r[0] != 2] + [(2, "Bob", "lapsed"), (7, "Gus", "active")]

HISTORY_V1 = [
    (1, "new", day(1), False),
    (1, "active", day(5), False),
    (2, "new", day(2), False),
    (3, "new", day(1), False),
]
HISTORY_V2 = [
    (1, "paused", day(3), False),  # late: between new (1st) and active (5th)
    (2, None, day(6), True),  # tombstone
    (3, "new", day(1), False),  # already recorded, identical
]


def write(name: str, rows, schema: pa.Schema) -> None:
    columns = list(zip(*rows, strict=True))
    table = pa.table({f.name: pa.array(col, f.type) for f, col in zip(schema, columns, strict=True)}, schema=schema)
    pq.write_table(table, HERE / name)


CUSTOMER_SCHEMA = pa.schema([("customer_id", pa.int32()), ("name", pa.string()), ("status", pa.string())])
HISTORY_SCHEMA = pa.schema(
    [
        ("customer_id", pa.int32()),
        ("status", pa.string()),
        ("modified_at", pa.timestamp("us", tz="UTC")),
        ("is_deleted", pa.bool_()),
    ]
)

if __name__ == "__main__":
    write("customers_v1.parquet", sorted(CUSTOMERS_V1), CUSTOMER_SCHEMA)
    write("customers_v2.parquet", sorted(CUSTOMERS_V2), CUSTOMER_SCHEMA)
    write("history_v1.parquet", HISTORY_V1, HISTORY_SCHEMA)
    write("history_v2.parquet", HISTORY_V2, HISTORY_SCHEMA)
    print("wrote record drill fixtures")
