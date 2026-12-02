"""Standard audit columns added to every bronze row.

They answer: which batch, which landed file, when, and which platform run loaded this row.
"""

from __future__ import annotations

BATCH_ID = "_batch_id"
SOURCE_FILE = "_source_file"
INGESTED_AT = "_ingested_at"
PIPELINE_RUN_ID = "_pipeline_run_id"
AUDIT_COLUMNS = (BATCH_ID, SOURCE_FILE, INGESTED_AT, PIPELINE_RUN_ID)


def add_audit_columns(df, batch_id: str, pipeline_run_id: str):
    """Append audit columns to a DataFrame read directly from landed files.

    `_metadata.file_path` is the hidden file-source column, so the row's file lineage
    comes from the reader itself rather than from what the caller believes it read.
    """
    from pyspark.sql import functions as F

    clashes = [c for c in AUDIT_COLUMNS if c in df.columns]
    if clashes:
        raise ValueError(f"source already has audit column names: {clashes}")
    return df.select(
        "*",
        F.lit(batch_id).alias(BATCH_ID),
        F.col("_metadata.file_path").alias(SOURCE_FILE),
        F.current_timestamp().alias(INGESTED_AT),
        F.lit(pipeline_run_id).alias(PIPELINE_RUN_ID),
    )
