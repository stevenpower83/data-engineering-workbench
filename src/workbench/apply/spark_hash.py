"""The rowhash-v1 encoding (workbench.rowhash) as a Spark column expression.

Kept beside the Python reference so the two stay in step; tests/spark/test_spark_hash.py checks
they agree on shared vectors, including NULLs, empty strings, delimiters and decimals.
"""

from __future__ import annotations

from collections.abc import Mapping

from workbench.rowhash import NULL_TAG, SPEC_VERSION, frame, ordered, type_tag


def quoted(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def _canonical(name: str, tag: str):
    from pyspark.sql import functions as F

    column = F.col(quoted(name))
    if tag == "S":
        text = column
    elif tag == "I":
        text = column.cast("string")
    elif tag == "D":
        plain = column.cast("string")
        trimmed = F.regexp_replace(F.regexp_replace(plain, r"0+$", ""), r"\.$", "")
        text = F.when(column == 0, F.lit("0")).when(F.instr(plain, ".") > 0, trimmed).otherwise(plain)
    elif tag == "B":
        text = F.when(column, F.lit("true")).otherwise(F.lit("false"))
    elif tag == "T":
        text = F.date_format(column, "yyyy-MM-dd")
    else:  # Z: microseconds since the epoch, an instant independent of the session time zone
        text = F.expr(f"unix_micros({quoted(name)})").cast("string")
    return F.when(column.isNull(), F.lit(NULL_TAG)).otherwise(F.concat(F.lit(tag), text))


def canonical_text_column(columns: Mapping[str, str]):
    """The canonical text of `columns` ({name: spark simpleString type}), as workbench.rowhash defines it."""
    from pyspark.sql import functions as F

    parts = [F.lit(SPEC_VERSION)]
    for name, spark_type in ordered(columns):
        value = _canonical(name, type_tag(spark_type))
        parts += [F.lit(frame(name.lower())), F.concat(F.octet_length(value).cast("string"), F.lit(":"), value)]
    return F.concat(*parts)


def row_hash_column(columns: Mapping[str, str]):
    """sha2 (SHA-256, hex) of the canonical text."""
    from pyspark.sql import functions as F

    return F.sha2(canonical_text_column(columns), 256)
