# Architecture

## Layers

![Landing and bronze owned by the ingestion library; silver and gold built and tested by dbt](images/06-medallion-layers.png)

| Layer | Where | Written by | Contract |
|---|---|---|---|
| **Landing** | `lh_bronze/Files/landing/<system>/<feed>/ingest_date=<date>/batch_id=<id>/` | *Land batch* | Exactly what arrived, written once, with `_manifest.json` written last |
| **Bronze** | `lh_bronze` Delta tables, one schema per source system (`jaffle.orders`) | *Load bronze* | Source schema as delivered + audit columns; idempotent per batch; additive schema changes only |
| **Control** | `lh_bronze` → `ctl.batch_log` | both steps | One row per batch: fingerprint, landing folder, status, attempts, rows, run id, error |
| **Silver / gold** | Fabric Warehouse `wh_analytics`, built by dbt | dbt Cloud | dbt owns sources, models and tests (see [dbt.md](dbt.md)); built and tested in an audit schema, published only when tests pass; staging and the `fct_orders` / `dim_customers` marts are live |

Landing sits inside the bronze lakehouse's **Files** area, the standard Fabric layout. When
external systems push files in, the production pattern is a separate ADLS container (external
writers only get access there) linked into `lh_bronze/Files` with a OneLake shortcut. The paths
and code stay the same.

## The handover

Sources and targets vary independently because they only meet at the landed batch:

```mermaid
flowchart LR
    subgraph extract [source-specific · pure Python]
        X1[HttpFileExtractor]
        X2[ODataExtractor<br/>SAP Gateway · Dynamics · Northwind]
    end
    M[[landed batch<br/>files + manifest<br/>+ batch id]]
    subgraph load [target-specific · Spark]
        S1[AppendBatch → Fabric Delta]
        S2[MergeUpsert<br/><i>planned</i>]
    end
    X1 & X2 --> M --> S1 & S2
```

- **Extractors** (`workbench.extract`) know the source: authentication, paging, fingerprinting,
  integrity checks. They don't know bronze exists.
- **Strategies** (`workbench.strategies`) know Delta: how a batch is written and replayed.
  They don't know where the data came from.
- **The runner** (`workbench.runner`) connects them through the control table. Notebooks only pass
  parameters to it.

## Batch identity and replay

![Same file again is skipped, a new file becomes a new batch, an interrupted load resumes: no duplicates](images/03-batch-identity-and-replay.png)

`batch_id = sha256(feed | source_uri | fingerprint)[:16]`, where the fingerprint comes from
the source without downloading it (for HTTP: Content-MD5, else ETag + size).

| Case | Handled by |
|---|---|
| The same file submitted twice | Same batch id, status `succeeded` → skipped |
| A genuinely new file | New batch id → appended |
| Interrupted while landing | The manifest is missing → landed again into the same folder |
| Interrupted after landing | The manifest is present → reused; the source isn't contacted |
| Interrupted while loading | `replaceWhere _batch_id = …` rewrites only that batch, atomically |
| Concurrent runs of one feed | Prevented by pipeline concurrency 1, not by the library |

A non-empty table proves nothing about a particular file. The control table and `_batch_id` do.

## Orchestration

![One pipeline for every feed](images/02-one-pipeline-many-feeds.png)

`pl_run_feeds` is what the schedule triggers: it runs each scheduled feed through
`pl_ingest_feed`, one at a time (a schedule can't pass parameters, so `deploy` renders the feed
list from the environment file's `schedule` section). A failed feed doesn't stop the others.

`pl_ingest_feed(feed)` runs *Land batch* (notebook) → *New batch to load?* (If condition on the
notebook's exit value) → *Load bronze* (notebook) → *Transform (dbt)* (notebook: refresh the
lakehouse SQL endpoint, then run the dbt Production job and wait). The notebooks share one Spark
session (`sessionTag`, plus high concurrency for pipeline notebooks). The ingestion steps retry on
transient errors; the dbt step doesn't. The pipeline runs one at a time. The notebooks return JSON evidence, which appears in the Monitor
hub and in `python -m deploy run`.

```mermaid
sequenceDiagram
    participant P as pl_ingest_feed
    participant L as Land batch
    participant B as Load bronze
    participant T as Transform (dbt)
    participant D as dbt Cloud
    P->>L: feed, run id
    L->>L: fingerprint source (no download)
    alt new or unfinished batch
        L->>L: land file + manifest, verify MD5
        P->>B: batch id (same Spark session)
        B->>B: audit columns, Delta write for this batch only, verify counts
        P->>T: batch id
        T->>T: refresh lakehouse SQL endpoint
        T->>D: run production job, wait
        D-->>T: build and test result
    else already loaded
        L-->>P: skipped
    end
```

## Influences

The design draws on established metadata-driven frameworks: strategy classes selected by
configuration, validation before execution, standard audit columns, checkpoint after commit,
and rules enforced by tests. It separates extraction from loading, so a new source never
requires a new target implementation.
