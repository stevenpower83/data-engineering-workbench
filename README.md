<div align="center">

# Data Engineering Workbench

**Metadata-driven ingestion on Microsoft Fabric, transformed and tested with dbt, deployed as code.**

[![CI](https://github.com/stevenpower83/data-engineering-workbench/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/stevenpower83/data-engineering-workbench/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/stevenpower83/data-engineering-workbench)](https://github.com/stevenpower83/data-engineering-workbench/releases/latest)
[![Last commit](https://img.shields.io/github/last-commit/stevenpower83/data-engineering-workbench/main)](https://github.com/stevenpower83/data-engineering-workbench/commits/main)
[![Python](https://img.shields.io/badge/python-3.10%2B-3776AB?logo=python&logoColor=white)](docs/getting-started.md)
[![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-lakehouse%20%2B%20warehouse-117865)](docs/architecture.md)
[![dbt](https://img.shields.io/badge/dbt%20Cloud-staging%20%2B%20tests-FF694B?logo=dbt&logoColor=white)](docs/dbt.md)
[![fabric-cicd](https://img.shields.io/badge/deploy-fabric--cicd-5C2D91)](docs/ci-cd.md)

[How it works](#how-it-works) · [What it shows](#what-it-shows) · [Documentation](#documentation) · [Quick start](#quick-start) · [Status](#status) · [Roadmap](#roadmap)

</div>

![How the workbench works: sources land and load to bronze under Fabric pipelines, which trigger dbt to build tested silver and gold models](docs/images/01-overview.png)

A personal lab for building data pipelines the way a production platform would: every source is
configuration, every run is safe to repeat, every row can be traced, and nothing reaches `main`
without passing checks.

## How it works

### 1 · One pipeline runs every feed

```mermaid
flowchart LR
    S([Source<br/>file or OData]):::src -->|Land batch| L[(Landing<br/>raw data + manifest)]:::lake
    L -->|Load bronze| B[(Bronze<br/>Delta table)]:::lake
    B -->|Transform| D[dbt models<br/>tested]:::dbt
    classDef src fill:#eef2f7,stroke:#64748b,color:#1e293b
    classDef lake fill:#e0f2f1,stroke:#117865,color:#0f3d38
    classDef dbt fill:#fff1ec,stroke:#ff694b,color:#5a1e0e
```

A feed is one YAML file. The Fabric pipeline `pl_ingest_feed` lands the source data untouched,
loads it into a bronze Delta table with lineage columns, then starts dbt to build and test the
models. `pl_run_feeds` runs every scheduled feed daily.

> **Source data:** dbt's public sample dataset (Jaffle Shop orders and customers), downloaded as
> Parquet files, and Northwind from a public **OData** service, read page by page as an SAP Gateway
> or Dynamics source would be. PostgreSQL is planned.

### 2 · Safe to run again

```mermaid
flowchart LR
    F([Fingerprint the source]):::src --> Q{Seen this<br/>content?}
    Q -->|yes, loaded| K[Skip<br/>nothing written]:::ok
    Q -->|yes, unfinished| R[Resume<br/>same batch]:::ok
    Q -->|no| N[New batch<br/>appended]:::ok
    classDef src fill:#eef2f7,stroke:#64748b,color:#1e293b
    classDef ok fill:#e0f2f1,stroke:#117865,color:#0f3d38
```

Each batch gets an id from its content. Rerunning never duplicates rows, and a failed load picks up
where it stopped.

### 3 · Every row is traceable

```mermaid
flowchart LR
    M[dbt model row]:::dbt --> B[Bronze row<br/>_batch_id]:::lake --> F[Landed file<br/>+ manifest]:::lake --> P[Fabric<br/>pipeline run]:::src
    classDef src fill:#eef2f7,stroke:#64748b,color:#1e293b
    classDef lake fill:#e0f2f1,stroke:#117865,color:#0f3d38
    classDef dbt fill:#fff1ec,stroke:#ff694b,color:#5a1e0e
```

### 4 · Changes ship through checks

```mermaid
flowchart LR
    C([Change]):::src --> PR[Pull request]:::src --> CI{{CI: lint · types · tests<br/>+ dbt build}}:::dbt --> MN[main]:::src --> FB[Fabric<br/>fabric-cicd]:::lake
    classDef src fill:#eef2f7,stroke:#64748b,color:#1e293b
    classDef lake fill:#e0f2f1,stroke:#117865,color:#0f3d38
    classDef dbt fill:#fff1ec,stroke:#ff694b,color:#5a1e0e
```

### See it run

| Fabric pipeline | Lineage on bronze rows | dbt run started by Fabric |
|:---:|:---:|:---:|
| ![A pl_ingest_feed run: Land batch, Load bronze and Transform dbt, all succeeded](docs/images/screens/02-fabric-pipeline-run.png) | ![Bronze rows with audit columns](docs/images/screens/04-bronze-lineage.png) | ![dbt Cloud run triggered by Fabric](docs/images/screens/09-dbt-run-from-fabric.png) |

## What it shows

| | |
|---|---|
| **Feeds are configuration** | One YAML file per source. New feeds of an existing type need no code. |
| **New sources plug in** | A second source type, OData, was added as one extractor class: the load side, notebooks and pipeline didn't change. dbt joins both systems in one mart. |
| **Replay-safe by design** | Content-based batch identity: the same file is skipped, a new one is appended, an interrupted load resumes. A failed dbt run is resumed by the next run without extracting again. |
| **Record handling as configuration** | Extract, match, compare and apply are separate feed settings, with an explicit source contract. Current-state upsert or SCD2 history: null keys and ambiguous duplicates are rejected, changes are found with a typed, versioned SHA-256 row hash, deletes need the source promise that makes them safe, and every apply records its counts. [Read the patterns](docs/patterns.md). |
| **Lineage on every row** | `_batch_id`, `_source_file`, `_ingested_at`, `_pipeline_run_id` link each row to its file, its Fabric run and the dbt run it triggered. |
| **dbt owns transformation** | Sources over bronze, staging and gold marts with tests, reconciliation and freshness, CI on every pull request, production runs from the Fabric pipeline. |
| **Runs like production** | A daily schedule as code, an email alert on failure, retries, a shared Spark session, concurrency 1, monitoring in Fabric's Monitor hub, the dbt token in Azure Key Vault. |
| **Bad data stays out** | Write-audit-publish: dbt builds and tests in an audit schema and publishes only when every test passes. Proved with deliberate bad deliveries. [Read the drill](docs/operations.md#failure-drill). |
| **Deployed as code** | Fabric items published with Microsoft's `fabric-cicd`; per-environment settings; no tenant IDs in the repo. |

## Documentation

| If you want to… | Read |
|---|---|
| Deploy it into your own Fabric workspace | [Getting started](docs/getting-started.md) |
| Understand the layers, batch identity and orchestration | [Architecture](docs/architecture.md) |
| See how dbt is set up and triggered | [dbt](docs/dbt.md) |
| Onboard a new source | [Adding a feed](docs/adding-a-feed.md) |
| Choose how records are matched, compared and applied (and what's planned) | [Record handling patterns](docs/patterns.md) |
| Add a new source type or load strategy | [Extending](docs/extending.md) |
| Monitor, rerun, diagnose, and see the failure drill | [Operations](docs/operations.md) |
| Understand CI, branch rules and deployment | [CI/CD](docs/ci-cd.md) |
| Check the conventions and the checks that enforce them | [Standards](docs/standards.md) |
| Know why it's built this way | [Design decisions](docs/decisions.md) |

## Quick start

You need a Fabric workspace on a trial or paid capacity, [uv](https://docs.astral.sh/uv/) and the
Azure CLI. dbt is optional.

```bash
cp .env.example .env              # set your workspace name (dbt settings are optional)
az login
uv run python -m deploy doctor    # checks tools, sign-in, workspace, capacity (read-only)
uv run python -m deploy plan      # shows what will be created (read-only)
uv run python -m deploy deploy    # builds the library, publishes items, uploads feed config
uv run python -m deploy run --feed jaffle_orders   # one feed
uv run python -m deploy run                        # every scheduled feed (what the schedule runs)
uv run python -m deploy verify --feed northwind_customers   # run, then check the tables agree
uv run python -m deploy status    # recent runs, each step's evidence
```

No Fabric needed for the tests: `uv run pytest` runs the unit tests anywhere. The Spark tests and the
record-handling example also need `uv sync --extra spark` and Java 17 (see
[examples/patterns](examples/patterns)).

<details><summary><b>Repository layout</b></summary>

| Path | What's there |
|---|---|
| [`src/workbench/`](src/workbench) | The ingestion library (a wheel), attached to Fabric notebooks through an Environment |
| [`feeds/`](feeds) | One YAML file per source |
| [`environments/`](environments) | One file per deployment target: workspace, Spark size, feeds, optional dbt job |
| [`fabric/`](fabric) | Fabric items: lakehouse, warehouse `wh_analytics`, environment, four notebooks, two pipelines |
| [`dbt/`](dbt) | The dbt project: sources, staging models, tests (dbt Cloud project subdirectory) |
| [`deploy/`](deploy) | The CLI: `validate`, `doctor`, `plan`, `bootstrap`, `deploy`, `run`, `status` |
| [`tests/`](tests) | Unit, contract and repository-rule tests; Spark tests on local Delta (`tests/spark`); drill fixtures |
| [`docs/`](docs) | The guides above, with diagrams and screenshots |
| [`examples/`](examples) | A runnable record-handling example ([`patterns/`](examples/patterns)); Experiment 0 (direct warehouse load), superseded, kept for comparison |

</details>

## Status

| Area | State |
|---|---|
| File feeds → landing → bronze, replay and recovery | ✅ Verified in Fabric |
| Second feed by configuration only | ✅ Verified |
| Second source type: OData (Northwind), paging and count check, through to a cross-source mart | ✅ Verified |
| Daily schedule (`pl_run_feeds`), defined in the environment file | ✅ Verified |
| Email alert when a scheduled run fails; the run still ends Failed | ✅ Verified |
| Clean-room deploy into an empty workspace | ✅ Verified |
| dbt sources, staging, tests and freshness; dev, CI and production jobs | ✅ Verified |
| Fabric pipeline triggers dbt (SQL endpoint refresh, Key Vault token) | ✅ Verified |
| Failure drill: duplicate delivery caught by dbt, then recovered | ✅ Verified |
| Write-audit-publish: a failed test leaves published data unchanged | ✅ Verified |
| Customers, gold marts (`fct_orders`, `dim_customers`) and reconciliation tests | ✅ Verified |
| Record handling: match, compare and current-state upsert, replay-safe, with stage tracking | ✅ Verified on local Delta and in Fabric |
| Resume a failed apply or dbt run without extracting again | ✅ Verified |
| Deletes: tombstones and missing keys from complete snapshots, with a delete limit | ✅ Verified on local Delta and in Fabric |
| SCD2 history dated by the source, with late arrivals, tombstones and replay | ✅ Verified on local Delta and in Fabric |
| Quarantine: rows breaking the matching contract set aside, the rest applied | ✅ Verified on local Delta |
| Watermark and range extraction with checkpoints after commit; range repair (`range_replace`) | ✅ Verified on local Delta and in Fabric |
| Reconciliation: all keys and per-period counts against the source, recorded as repair candidates | ✅ Verified on local Delta and in Fabric |
| PostgreSQL source | ⏳ Planned |
| CD from GitHub Actions with OIDC, then an integration test that reads the tables back | ✅ Verified |

## Roadmap

Planned work is tracked as [open `roadmap` issues](https://github.com/stevenpower83/data-engineering-workbench/issues?q=is%3Aissue+is%3Aopen+label%3Aroadmap):

- [PostgreSQL source with incremental loads](https://github.com/stevenpower83/data-engineering-workbench/issues/38)
- [Real SAP source (SAP Gateway demo system)](https://github.com/stevenpower83/data-engineering-workbench/issues/39)
