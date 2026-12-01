# Fabric Warehouse ingestion → dbt staging

Working notes for the first workbench example.

> **Experiment 0, superseded (2026-12-02).** This loads straight into a warehouse table from a
> local script. It proved batch identity and replay, but it isn't a standard medallion layout and it
> runs outside the platform's orchestration and monitoring. The next iteration lands raw files and
> bronze Delta tables in a lakehouse, using a reusable ingestion library, run and monitored as Fabric
> pipelines. This folder is kept as the baseline for comparison.

## What I was trying to do

Load a landed Parquet file into a Fabric Warehouse raw table so it stands on its own
(what arrived, where it landed, how much, how it was verified), then hand over to dbt to
declare the source, build a staging model and test it.

```
public Parquet file ──COPY INTO (Fabric reads the file)──▶ dbo.lab_orders_raw__load
                                                              │ one transaction
                                                              ▼
                       dbo.ingest_batch_log ◀── status ── dbo.lab_orders_raw  (+ _batch_id, _source_uri, _loaded_at)
                                                              │
                                                    dbt source() ▶ stg_orders ▶ tests
```

- **Fabric** performs the file load. Rows never pass through Python.
- **`ingest/load_feed.py`** coordinates the load: it identifies the batch, records it,
  replaces that batch's rows atomically and prints evidence.
- **dbt** owns the source declaration, the staging model and the tests. It can be rerun
  against landed batches without reingesting.

The public file stands in for an upstream landing area. A private ADLS landing zone and
source-system extraction are separate, future experiments.

## Layout

| Path | Purpose |
|---|---|
| `feeds/orders.yml` | The feed's metadata. Every field is read by the loader. |
| `ingest/load_feed.py` | Single-file loader (uv inline dependencies: `mssql-python`, `pyyaml`). |
| `dbt/` | The dbt project. Set it as the **project subdirectory** in dbt Cloud. |
| `evidence/` | Sanitised results from each observed run. |

## Batch identity and replay

`batch_id` = first 16 hex characters of `sha256(feed | source_uri | fingerprint)`. The fingerprint
comes from the source's `Content-MD5` header, or `ETag` + `Content-Length`, read with an
HTTP HEAD request so the file is never downloaded.

| Case | What happens | Verified |
|---|---|---|
| Same file submitted again | Log says `succeeded`, so the load is skipped and no rows are written | Yes |
| Interrupted load (crash after COPY INTO, before commit) | Log says `started`, so the batch's rows are deleted and reloaded | Yes (simulated) |
| Genuinely new file content | New `batch_id`, appended as a new batch | Not yet |
| Two runs of the same feed at once | Not handled (no lock) | — |

A non-empty raw table proves nothing about a particular file. The batch log and `_batch_id` do.

## How to run

Prerequisites: a Fabric warehouse, [uv](https://docs.astral.sh/uv/), the Azure CLI signed in
(`az login`) to the warehouse's tenant, and optionally the Fabric CLI (`fab`) and
[go-sqlcmd](https://github.com/microsoft/go-sqlcmd) for ad-hoc queries.

```powershell
cd examples/fabric-dbt-ingestion
$fab = Join-Path (uv tool dir --bin) 'fab.exe'   # if fab is not on PATH
$env:FABRIC_SQL_ENDPOINT = (& $fab get "<workspace>.Workspace/<warehouse>.Warehouse" -q properties.connectionString).Trim()
$env:FABRIC_WAREHOUSE = '<warehouse>'
uv run ingest/load_feed.py feeds/orders.yml
```

Running it again is safe. The output is JSON with the batch id, outcome, file rows, batch rows,
total rows, distinct and null keys, and the number of batches in the table.

Ad-hoc check:

```powershell
sqlcmd -S $env:FABRIC_SQL_ENDPOINT -d $env:FABRIC_WAREHOUSE --authentication-method ActiveDirectoryDefault `
  -Q "SELECT batch_id, status, attempts, rows_loaded FROM dbo.ingest_batch_log"
```

## What I observed

- Baseline: 99 rows, 99 distinct `ID`s, 0 null `ID`s, one batch. See [evidence/01-raw-load.md](evidence/01-raw-load.md).
- `mssql-python` installs natively on Windows ARM64 (Python 3.12) and authenticates with the
  `az` login. No ODBC driver or stored secret is needed.
- The sample blob serves `Content-MD5`, so the content hash comes free with a HEAD request.
- Fabric Warehouse column names are case-sensitive under the default collation. The raw columns are
  upper case (`ID`, `USER_ID`, `ORDER_DATE`, `STATUS`), as in the file.

## What I'd change

- The loader uses a permanent `__load` table per feed. Concurrent runs would collide. That's
  acceptable for a lab, but it would need a lock or a per-batch load table.
- `target.columns` duplicates the file schema. If a second feed shows this is tedious, consider
  reading the Parquet schema, but only once something needs it.

## Status

- [x] Raw load into Fabric with batch log and replay checks
- [ ] dbt Cloud connection, source, `stg_orders`, tests (built by hand in Studio)
- [ ] Source-to-staging reconciliation test (VS Code)
- [ ] Deployment job with a separate lab schema; deliberate duplicate, failure and recovery
