# /// script
# requires-python = ">=3.12"
# dependencies = ["mssql-python>=0.13", "pyyaml>=6"]
# ///
"""Load one landed file into a Fabric Warehouse raw table as an identifiable batch.

Fabric reads the file itself (COPY INTO). Python only coordinates: it identifies the
batch, records it in dbo.ingest_batch_log, and prints load evidence as JSON.

Usage:
    uv run ingest/load_feed.py feeds/orders.yml

Environment:
    FABRIC_SQL_ENDPOINT  warehouse SQL connection string (host name)
    FABRIC_WAREHOUSE     warehouse (database) name
Authentication uses Entra ID through the Azure default credential chain
(`az login` locally; service principal environment variables in automation).

Replay behaviour (first implementation):
    same file again   -> same batch_id, log says succeeded  -> skipped, no rows written
    new file content  -> new batch_id                       -> appended as a new batch
    interrupted load  -> same batch_id, log says started    -> batch rows deleted, reloaded
Not handled: concurrent runs of the same feed (no lock), and sources that expose
neither Content-MD5 nor ETag + Content-Length.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import re
import sys
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import mssql_python
import yaml

IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
SQL_TYPE = re.compile(r"^[A-Za-z0-9]+(\(\s*\d+\s*(,\s*\d+\s*)?\))?$")
FILE_TYPES = {"parquet": "PARQUET"}  # extend when a feed needs another format
LOG_TABLE = "[dbo].[ingest_batch_log]"


def quote_identifier(name: str) -> str:
    if not IDENTIFIER.fullmatch(name):
        raise ValueError(f"not a plain identifier: {name!r}")
    return f"[{name}]"


def quote_table(two_part: str) -> str:
    parts = two_part.split(".")
    if len(parts) != 2:
        raise ValueError(f"expected schema.table, got {two_part!r}")
    return ".".join(quote_identifier(p) for p in parts)


def sql_literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def read_feed(path: Path) -> dict:
    feed = yaml.safe_load(path.read_text(encoding="utf-8"))
    source, target = feed["source"], feed["target"]
    if source["format"] not in FILE_TYPES:
        raise ValueError(f"unsupported format {source['format']!r}")
    for column, sql_type in target["columns"].items():
        quote_identifier(column)
        if not SQL_TYPE.fullmatch(str(sql_type)):
            raise ValueError(f"unexpected type for {column}: {sql_type!r}")
    if target["key"] not in target["columns"]:
        raise ValueError("target.key must be one of target.columns")
    quote_table(target["table"])
    return feed


def source_fingerprint(uri: str) -> str:
    """Identify the file content from response headers, without downloading it."""
    request = urllib.request.Request(uri, method="HEAD")
    with urllib.request.urlopen(request, timeout=30) as response:
        headers = response.headers
    if headers.get("Content-MD5"):
        return "md5:" + base64.b64decode(headers["Content-MD5"]).hex()
    etag, length = headers.get("ETag"), headers.get("Content-Length")
    if etag and length:
        return f"etag:{etag.strip(chr(34))}:bytes:{length}"
    raise RuntimeError("source exposes neither Content-MD5 nor ETag + Content-Length")


def connect() -> mssql_python.Connection:
    server = os.environ["FABRIC_SQL_ENDPOINT"]
    database = os.environ["FABRIC_WAREHOUSE"]
    return mssql_python.connect(
        f"Server={server};Database={database};"
        "Authentication=ActiveDirectoryDefault;Encrypt=yes",
        autocommit=True,  # transactions below are explicit
    )


def ensure_tables(cur, raw: str, load: str, columns: dict) -> None:
    file_columns = ",\n  ".join(f"{quote_identifier(c)} {t}" for c, t in columns.items())
    cur.execute(f"""
IF OBJECT_ID('dbo.ingest_batch_log') IS NULL
CREATE TABLE {LOG_TABLE} (
  batch_id varchar(32) NOT NULL,
  feed varchar(100) NOT NULL,
  source_uri varchar(1000) NOT NULL,
  source_fingerprint varchar(200) NOT NULL,
  target_table varchar(256) NOT NULL,
  status varchar(20) NOT NULL,
  attempts int NOT NULL,
  rows_loaded bigint NULL,
  started_at datetime2(6) NOT NULL,
  finished_at datetime2(6) NULL
)""")
    cur.execute(f"""
IF OBJECT_ID({sql_literal(raw)}) IS NULL
CREATE TABLE {raw} (
  {file_columns},
  [_batch_id] varchar(32) NOT NULL,
  [_source_uri] varchar(1000) NOT NULL,
  [_loaded_at] datetime2(6) NOT NULL
)""")
    cur.execute(f"""
IF OBJECT_ID({sql_literal(load)}) IS NULL
CREATE TABLE {load} (
  {file_columns}
)""")


def evidence(cur, raw: str, key: str, batch_id: str) -> dict:
    k = quote_identifier(key)
    cur.execute(f"""
SELECT
  (SELECT COUNT_BIG(*) FROM {raw} WHERE [_batch_id] = ?) AS batch_rows,
  COUNT_BIG(*) AS total_rows,
  COUNT_BIG(DISTINCT {k}) AS distinct_keys,
  SUM(CASE WHEN {k} IS NULL THEN 1 ELSE 0 END) AS null_keys,
  COUNT_BIG(DISTINCT [_batch_id]) AS batches
FROM {raw}""", batch_id)
    row = cur.fetchone()
    return {
        "batch_rows": row[0], "total_rows": row[1], "distinct_keys": row[2],
        "null_keys": row[3] or 0, "batches_in_table": row[4],
    }


def run(feed_path: Path) -> dict:
    feed = read_feed(feed_path)
    name, source, target = feed["name"], feed["source"], feed["target"]
    uri, columns = source["uri"], target["columns"]
    raw = quote_table(target["table"])
    schema, table = target["table"].split(".")
    load = quote_table(f"{schema}.{table}__load")
    column_list = ", ".join(quote_identifier(c) for c in columns)

    fingerprint = source_fingerprint(uri)
    batch_id = hashlib.sha256(f"{name}|{uri}|{fingerprint}".encode()).hexdigest()[:16]
    now = lambda: datetime.now(timezone.utc).replace(tzinfo=None)  # noqa: E731
    result = {"feed": name, "batch_id": batch_id, "source_uri": uri,
              "source_fingerprint": fingerprint, "target_table": target["table"]}

    with connect() as conn:
        cur = conn.cursor()
        ensure_tables(cur, raw, load, columns)

        cur.execute(f"SELECT status FROM {LOG_TABLE} WHERE batch_id = ?", batch_id)
        row = cur.fetchone()
        status = row[0] if row else None

        if status == "succeeded":
            result["outcome"] = "skipped: batch already loaded"
            result.update(evidence(cur, raw, target["key"], batch_id))
            return result
        if status is None:
            cur.execute(
                f"INSERT INTO {LOG_TABLE} (batch_id, feed, source_uri, source_fingerprint,"
                " target_table, status, attempts, started_at) VALUES (?, ?, ?, ?, ?, 'started', 1, ?)",
                batch_id, name, uri, fingerprint, target["table"], now())
            result["outcome"] = "loaded: new batch"
        else:
            cur.execute(
                f"UPDATE {LOG_TABLE} SET status = 'started', attempts = attempts + 1,"
                " started_at = ?, finished_at = NULL WHERE batch_id = ?", now(), batch_id)
            result["outcome"] = f"recovered: previous attempt ended as {status!r}"

        # Fabric reads the file directly into the transient load table.
        cur.execute(f"TRUNCATE TABLE {load}")
        cur.execute(
            f"COPY INTO {load} FROM {sql_literal(uri)} "
            f"WITH (FILE_TYPE = {sql_literal(FILE_TYPES[source['format']])})")
        cur.execute(f"SELECT COUNT_BIG(*) FROM {load}")
        file_rows = cur.fetchone()[0]

        # Replace this batch's rows and mark it succeeded in one transaction.
        cur.execute("BEGIN TRANSACTION")
        try:
            cur.execute(f"DELETE FROM {raw} WHERE [_batch_id] = ?", batch_id)
            cur.execute(
                f"INSERT INTO {raw} ({column_list}, [_batch_id], [_source_uri], [_loaded_at]) "
                f"SELECT {column_list}, ?, ?, ? FROM {load}", batch_id, uri, now())
            cur.execute(
                f"UPDATE {LOG_TABLE} SET status = 'succeeded', rows_loaded = ?, finished_at = ?"
                " WHERE batch_id = ?", file_rows, now(), batch_id)
            cur.execute("COMMIT TRANSACTION")
        except Exception:
            cur.execute("IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION")
            raise

        result["file_rows"] = file_rows
        result.update(evidence(cur, raw, target["key"], batch_id))
        if result["batch_rows"] != file_rows:
            raise RuntimeError(f"verification failed: file had {file_rows} rows, "
                               f"batch has {result['batch_rows']}")
        return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("feed", type=Path, help="path to a feed YAML file")
    args = parser.parse_args()
    print(json.dumps(run(args.feed), indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
