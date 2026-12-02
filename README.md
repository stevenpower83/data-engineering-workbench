# Data Engineering Workbench

Metadata-driven ingestion on **Microsoft Fabric** with **dbt**: sources land as immutable raw
files, load into **bronze Delta tables** in a lakehouse, and **dbt** builds and tests the models on
**Fabric Warehouse**. Pipelines run and are monitored in Fabric, and everything deploys from this
repo as code.

**Working today:** two file feeds → landing → bronze → dbt staging with tests, triggered from one
Fabric pipeline run; CI on every pull request (including a dbt build); a failure drill with
recovery. [Status](#status) · [Getting started](docs/getting-started.md) · [dbt](docs/dbt.md)

![How the workbench works: sources land and load to bronze under Fabric pipelines, which trigger dbt to build tested silver and gold models](docs/images/01-overview.png)

<details><summary>Same diagram as text</summary>

```mermaid
flowchart LR
    subgraph Sources
        F[Files<br/>HTTP / object storage]
        S[SAP OData]
        P[PostgreSQL]
    end
    subgraph lh_bronze [Fabric lakehouse · lh_bronze]
        L[(Landing<br/>immutable batches)]
        B[(Bronze Delta<br/>+ audit columns)]
        C[(ctl.batch_log)]
    end
    subgraph dbt [dbt on Fabric Warehouse · wh_analytics]
        ST[Staging<br/>tested]
        M[Marts]
    end
    F & S & P -->|Land batch| L -->|Load bronze| B -->|Transform| ST --> M
    L -.-> C
    B -.-> C
```

</details>

![A pl_ingest_feed run in Fabric: Land batch, Load bronze and Transform (dbt), all succeeded](docs/images/screens/02-fabric-pipeline-run.png)

## What it shows

| | |
|---|---|
| **Feeds are configuration** | One YAML file per source. The second feed, `jaffle_customers`, needed no code. |
| **Replay-safe by design** | Content-based batch identity: the same file is skipped, a new one is appended, and an interrupted load resumes without duplicating rows. |
| **Lineage on every row** | `_batch_id`, `_source_file`, `_ingested_at`, `_pipeline_run_id`: trace any row to its landed file and the Fabric run, and on to the dbt run it triggered. |
| **dbt owns transformation** | Sources over bronze, staging models with tests and freshness; developed in dbt Studio or VS Code; CI builds every pull request; production runs from the Fabric pipeline. |
| **Runs like production** | One Fabric pipeline per feed run, with retries, a shared Spark session and concurrency 1, monitored in the Monitor hub. The dbt token lives in Azure Key Vault. |
| **Deployed as code** | Fabric items in [`fabric/`](fabric), published with Microsoft's `fabric-cicd`; per-environment settings; no tenant IDs in the repo. |
| **Rules have checks** | Lint, types, unit and contract tests, and offline repository rules run in CI and pre-commit; `main` only changes through green pull requests. |

## Quick start

You need a Fabric workspace on a trial or paid capacity, [uv](https://docs.astral.sh/uv/) and the
Azure CLI. dbt is optional. Full walkthrough: **[docs/getting-started.md](docs/getting-started.md)**.

```bash
cp .env.example .env              # set your workspace name (dbt settings are optional)
az login
uv run python -m deploy doctor    # checks tools, sign-in, workspace, capacity (read-only)
uv run python -m deploy plan      # shows what will be created (read-only)
uv run python -m deploy deploy    # builds the library, publishes items, uploads feed config
uv run python -m deploy run --feed jaffle_orders
uv run python -m deploy status    # recent runs, each step's evidence
```

## How a feed runs

![One parameterised pipeline serves every feed: Land batch, Load bronze, Transform (dbt)](docs/images/02-one-pipeline-many-feeds.png)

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

| Step | Evidence |
|---|---|
| Landing: one immutable folder per batch, with a manifest | ![Landing folders in lh_bronze](docs/images/screens/01-fabric-landing.png) |
| Bronze rows carry their lineage | ![Bronze rows with audit columns](docs/images/screens/04-bronze-lineage.png) |
| dbt run started by the Fabric pipeline | ![dbt Cloud run triggered by Fabric](docs/images/screens/09-dbt-run-from-fabric.png) |

## dbt on Fabric

![dbt reads bronze from the lakehouse, builds staging (silver) and marts (gold) in Fabric Warehouse, tested; developed in dbt Studio or VS Code through GitHub](docs/images/07-dbt-on-fabric.png)

More in [docs/dbt.md](docs/dbt.md).

## Repository

| Path | What's there |
|---|---|
| [`src/workbench/`](src/workbench) | The ingestion library (a wheel), attached to Fabric notebooks through an Environment |
| [`feeds/`](feeds) | One YAML file per source |
| [`environments/`](environments) | One file per deployment target: workspace, Spark size, feeds, optional dbt job |
| [`fabric/`](fabric) | Fabric items: lakehouse, warehouse `wh_analytics`, environment, three notebooks, pipeline |
| [`dbt/`](dbt) | The dbt project: sources, staging models, tests (dbt Cloud project subdirectory) |
| [`deploy/`](deploy) | The CLI: `validate`, `doctor`, `plan`, `bootstrap`, `deploy`, `run`, `status` |
| [`tests/`](tests) | Unit, contract and repository-rule tests, plus drill fixtures |
| [`docs/`](docs) | [Getting started](docs/getting-started.md) · [architecture](docs/architecture.md) · [dbt](docs/dbt.md) · [add a feed](docs/adding-a-feed.md) · [extend](docs/extending.md) · [operate](docs/operations.md) · [CI/CD](docs/ci-cd.md) · [standards](docs/standards.md) |
| [`examples/`](examples) | Experiment 0 (direct warehouse load), superseded, kept for comparison |

## Status

| Area | State |
|---|---|
| File feeds → landing → bronze, replay and recovery | ✅ Verified in Fabric |
| Second feed by configuration only (`jaffle_customers`) | ✅ Verified |
| Clean-room deploy into an empty workspace | ✅ Verified |
| dbt: source, staging model, tests, freshness; dev, CI and production jobs | ✅ Verified |
| Fabric pipeline triggers dbt (SQL endpoint refresh, Key Vault token) | ✅ Verified |
| Failure drill: duplicate delivery caught by dbt, then recovered | ✅ Verified ([write-up](docs/operations.md#failure-drill)) |
| Marts, reconciliation tests, write-audit-publish | ⏳ Next |
| SAP OData and PostgreSQL sources (Docker mocks), merge and watermark strategies | ⏳ Planned |
| CD from GitHub Actions with a service principal (OIDC) | Ready; needs a federated credential |
