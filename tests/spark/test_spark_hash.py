"""The Spark row-hash expression matches the Python reference on shared vectors."""

from datetime import date, datetime, timezone
from decimal import Decimal

from workbench.apply.spark_hash import canonical_text_column, row_hash_column
from workbench.rowhash import canonical_text, row_hash

UTC = timezone.utc  # PySpark reads naive datetimes in the machine's local zone

COLUMNS = {
    "name": "string",
    "Qty": "int",
    "big": "bigint",
    "amount": "decimal(18,6)",
    "active": "boolean",
    "joined": "date",
    "seen_at": "timestamp",
    "odd name": "string",
}
SCHEMA = (
    "name string, Qty int, big bigint, amount decimal(18,6), active boolean, joined date, seen_at timestamp, "
    "`odd name` string"
)
VECTORS = [
    (
        "Ann",
        1,
        2**40,
        Decimal("1.100000"),
        True,
        date(2026, 1, 2),
        datetime(2026, 12, 7, 1, 30, 0, 123456, tzinfo=UTC),
        "x",
    ),
    ("", 0, -5, Decimal("0.000000"), False, date(1970, 1, 1), datetime(1970, 1, 1, tzinfo=UTC), ""),
    (None, None, None, None, None, None, None, None),
    ("a|b:c", -1, 0, Decimal("-12.345000"), None, None, datetime(2000, 2, 29, 23, 59, 59, tzinfo=UTC), "N"),
    ("Ünïcödé ✓", 7, 1, Decimal("100.000000"), True, date(2024, 2, 29), None, "1:S"),
    (
        "tiny",
        3,
        3,
        Decimal("0.000001"),
        True,
        date(2026, 6, 30),
        datetime(2026, 6, 30, 12, tzinfo=UTC),
        "small decimal",
    ),
]


def test_spark_and_python_hashes_agree(spark):
    df = spark.createDataFrame(VECTORS, SCHEMA)
    spark_rows = df.select(canonical_text_column(COLUMNS), row_hash_column(COLUMNS)).collect()
    names = list(COLUMNS)
    for (spark_text, spark_hash), row in zip(spark_rows, VECTORS, strict=True):
        values = dict(zip(names, row, strict=True))
        assert spark_text == canonical_text(values, COLUMNS)
        assert spark_hash == row_hash(values, COLUMNS)


def test_equal_decimals_of_different_scale_agree_in_spark(spark):
    df = spark.createDataFrame([(Decimal("1.10"),), (Decimal("1.1"),)], "v decimal(10,2)")
    other = spark.createDataFrame([(Decimal("1.1000"),)], "v decimal(12,4)")
    hashes = {
        r[0]
        for r in df.union(other.selectExpr("cast(v as decimal(10,2)) v"))
        .select(row_hash_column({"v": "decimal(10,2)"}))
        .collect()
    }
    assert len(hashes) == 1
    # Different declared scale, same value: the canonical text is the same.
    wide = other.select(row_hash_column({"v": "decimal(12,4)"})).collect()[0][0]
    assert wide in hashes
