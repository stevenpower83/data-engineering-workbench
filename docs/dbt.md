# dbt

dbt owns everything after bronze: source declarations, models, tests and documentation. It runs on
**dbt Cloud** against the Fabric Warehouse **`wh_analytics`**, reading bronze Delta tables
**cross-database** from the lakehouse **`lh_bronze`**.

```mermaid
flowchart LR
    subgraph lh_bronze [lh_bronze · bronze]
        BO[(jaffle.orders)]
        BC[(jaffle.customers)]
        NO[(northwind.orders)]
        NC[(northwind.customers)]
        NCC[(northwind_current.customers<br/>one row per customer)]
    end
    subgraph wh_analytics [wh_analytics · built by dbt]
        SO[stg_jaffle__orders]
        SC[stg_jaffle__customers]
        NSO[stg_northwind__orders]
        NSC[stg_northwind__customers]
        F[fct_orders]
        D[dim_customers]
        X[fct_sales_orders<br/>both systems]
        DD[dim_date]
    end
    BO --> SO --> F
    BC --> SC --> F --> D
    SC --> D
    NO --> NSO --> X
    NC -->|Apply records: match, compare, upsert| NCC --> NSC -.->|relationships test| NSO
    SO --> X
    X --> DD
```

Every model is built and tested in `analytics__audit` first, and published to `analytics` only
when all tests pass ([write-audit-publish](#write-audit-publish)).

![dbt on Fabric: sources, staging and marts, tested, built into Fabric Warehouse](images/07-dbt-on-fabric.png)

![Lineage in dbt Catalog: the two bronze sources, staging models, fct_orders and dim_customers](images/screens/08-dbt-lineage.png)

## The project

```
dbt/
  dbt_project.yml                       # staging and marts are tables (see write-audit-publish)
  macros/generate_schema_name.sql       # builds into <schema>__audit when wap_audit is set
  models/staging/jaffle/
    _jaffle__sources.yml                # bronze tables as dbt sources, with freshness
    _jaffle__models.yml                 # grain, column docs and tests
    stg_jaffle__orders.sql              # rename, type, latest delivery per order
    stg_jaffle__customers.sql           # the same for customers
  models/staging/northwind/             # OData source: bronze holds strings, staging types them
    stg_northwind__orders.sql
    stg_northwind__customers.sql
  models/marts/
    _marts__models.yml
    fct_orders.sql                      # gold: one row per order, with its customer
    dim_customers.sql                   # gold: one row per customer, with order history
    fct_sales_orders.sql                # gold: orders from both source systems in one shape
    dim_date.sql                        # gold: one row per day across the order date range
  tests/
    assert_fct_orders_reconciles_to_bronze.sql
    assert_customer_order_counts_reconcile.sql
    assert_sales_orders_reconcile_by_system.sql
    assert_northwind_order_dates_plausible.sql
    assert_northwind_freight_not_negative.sql
```

Conventions follow dbt Labs' style guide: `stg_<source>__<entity>`, `fct_`/`dim_` marts, one folder
per source, and YAML files prefixed with `_`.

| Piece | What it does |
|---|---|
| **Sources** `jaffle.*`, `northwind.*`, `northwind_current.*` | Point at the bronze tables in `lh_bronze`, and at the current-state table the ingestion apply step keeps for Northwind customers. `loaded_at_field: _ingested_at` (the ingestion audit column) drives `dbt source freshness` on bronze: warn after 24 hours, error after 72. The current-state source has no freshness check, because an unchanged source leaves its rows untouched. |
| **Staging** `stg_jaffle__*`, `stg_northwind__*` | Rename and type columns (Northwind's OData values arrive as strings: ISO dates and decimals are cast here). For append-only feeds, staging keeps each record **as of its latest delivery**; `stg_northwind__customers` instead reads the current-state table, so that rule lives in one place ([patterns.md](patterns.md#where-application-happens)). Duplicates *within* one delivery are kept on purpose, so tests catch them. |
| **Marts** `fct_orders`, `dim_customers` | The gold tables consumers read: orders with their customer, and customers with first and latest order dates and order count (customers without orders included). |
| **Cross-source mart** `fct_sales_orders` | Orders from both systems in one shape, keyed `<source_system>:<order_id>` because each system has its own ids. It has an **enforced contract**: every column's name and type is declared in `_marts__models.yml`, and the model casts each column to that type. A change that renames, drops, adds or retypes a column fails the build (and the `dbt Cloud` check) before it reaches consumers. |
| **Date dimension** `dim_date` | One row per day from the first to the last order date in `fct_sales_orders`, with calendar year, quarter and month, ISO week, and ISO day of week (1 = Monday). A `relationships` test checks every order date has its day. |
| **Tests** | `unique` and `not_null` on every primary key; `relationships` from orders to customers; `accepted_values` on order status. |
| **Reconciliation** | Three singular tests: every order id ever delivered to bronze is in `fct_orders` and nothing extra; `dim_customers` order counts add up to `fct_orders`; `fct_sales_orders` holds exactly each system's staged orders. |
| **Data quality** | Two singular tests on Northwind orders: order and shipped dates fall between 1990 and today (a null shipped date, an unshipped order, passes), and freight is never negative. Every order's customer existing is the `relationships` test above. All three fail the build: the public dataset has no known gaps on these checks, so none is downgraded to `severity: warn`. |

![The staging model in dbt Studio, with a passing build](images/screens/06-dbt-studio-model.png)

![dim_customers in dbt Catalog: every test passing, including the reconciliation test, with its upstream sources](images/screens/12-dbt-catalog-dim-customers.png)

## Environments and jobs

| dbt Cloud | Schema | Runs |
|---|---|---|
| **Development** (dbt Studio) | `dbt_<you>` | Your `dbt build` while you develop |
| **CI job** | `dbt_cloud_pr_<job>_<pr>`, dropped after merge | On every pull request: `dbt build --select state:modified+`, deferring to Production for unchanged models. Reports a `dbt Cloud` check on the PR. |
| **Production job** | `analytics__audit`, then `analytics` | `dbt source freshness`, then **write-audit-publish**: `dbt build --vars '{wap_audit: true}'`, then `dbt run`, then docs. Triggered by the Fabric pipeline after each new batch, or by hand. |

![All three checks on a pull request, including dbt Cloud](images/screens/11-github-pr-checks.png)

> **First run:** the CI job defers to Production's last run to work out what changed. Until
> Production has run once, CI is cancelled with "could not locate the manifest of another job's
> previous run". Run the Production job once to create that baseline.

## Write-audit-publish

A failing test must stop bad data reaching consumers, not just report it afterwards. The
Production job runs two steps:

| Step | Command | Writes to |
|---|---|---|
| 1 · Write and audit | `dbt build --vars '{wap_audit: true}'` | `analytics__audit`: every model is built **and tested** here |
| 2 · Publish | `dbt run` | `analytics`: rebuilt from the same inputs, **only if step 1 passed** |

dbt Cloud stops a job at the first failing step, so a failed test leaves `analytics` exactly as it
was. The macro [`generate_schema_name`](../dbt/macros/generate_schema_name.sql) adds the
`__audit` suffix when the variable is set, and otherwise follows dbt's default naming.

**Published models are tables.** dbt's convention is to make staging a view, but a view reads
bronze at query time: a bad delivery shows through as soon as it lands, whatever dbt does. A table
is a snapshot that only changes when an audited build publishes it. The
[failure drill](operations.md#failure-drill) proved both points.

The publish step rebuilds instead of swapping the audited object in. That's safe here because
nothing else writes to bronze between the two steps: the pipeline runs one feed at a time, and
dbt runs inside it.

## How the Fabric pipeline hands over to dbt

After **Load bronze**, the **Transform dbt** step (notebook `nb_transform_dbt`):

1. **Refreshes the `lh_bronze` SQL endpoint** with Fabric's
   [refresh metadata API](https://learn.microsoft.com/rest/api/fabric/sqlendpoint/items/refresh-sql-endpoint-metadata),
   so dbt's cross-database read sees the new Delta commit.
2. **Runs the production job and waits.** The trigger cause records the feed, batch and pipeline run,
   so dbt's run history points back to Fabric.
3. **Fails the activity if dbt fails.** There's no retry: a failing test needs a fix, not a rerun.

![A dbt Cloud run triggered by the Fabric pipeline](images/screens/09-dbt-run-from-fabric.png)

![dbt's objects in wh_analytics: production and development schemas](images/screens/10-fabric-dbt-output.png)

## Setup

1. **dbt Cloud project.** Connect GitHub (the dbt Cloud GitHub app, limited to this repo) and set the
   **project subdirectory** to `dbt`. Use dbt version **v1 Latest**: the v2 (Fusion) engine doesn't
   run the Fabric adapter.
2. **Fabric connection.** Server is your workspace SQL host, port 1433, database `wh_analytics`.
   Authenticate with a **service principal** that is a **Member** of the workspace. The Fabric tenant
   setting *Service principals can call Fabric public APIs* must be on.
3. **Environments.** Development (your credentials, schema `dbt_<you>`) and Production (deployment
   profile with the service principal, schema `analytics`).
4. **Jobs.** A CI job (triggered by pull requests, deferring to Production) and a Production job
   (`dbt build`, with source freshness and docs enabled).
5. **Fabric → dbt trigger.**
   - Create a dbt **service token** with *Job Admin* and *Metadata Only* on the project.
   - Store it in Azure Key Vault as secret **`dbt-cloud-api-token`**.
   - Give the identity that runs the pipeline (its owner) **Key Vault Secrets User** on the vault.
   - Set `DBT_CLOUD_HOST`, `DBT_CLOUD_ACCOUNT_ID`, `DBT_CLOUD_PROD_JOB_ID` and `KEY_VAULT_URI` in
     `.env`, then deploy. The CLI renders them into `Files/config/platform.yml` (no secrets) for the
     notebook.

   Leave those variables unset and the pipeline runs ingestion only.
6. **Commit identity.** Studio commits use your dbt login email. Merge pull requests with
   **squash** (enforced on `main`) so `main` carries your GitHub identity instead.

## Developing

- **In dbt Studio:** create a branch, edit, then preview, `dbt build --select <model>`, look at the
  compiled code and lineage, and **Commit and sync**. Open the pull request from Studio.
- **In VS Code:** pull the branch, edit, push. The CI job builds the pull request the same way.
- **Merge** when `checks`, `wheel` and `dbt Cloud` are green. The next new batch, or a manual
  Production run, deploys it.
