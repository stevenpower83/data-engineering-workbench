# Getting started

From nothing to a bronze table in your own Fabric workspace, in about 30 minutes, most of it waiting.
Every command is the same on Windows, macOS and Linux.

## 1. What you need

| Need | Why | How to check |
|---|---|---|
| A Fabric capacity: a [free trial](https://learn.microsoft.com/fabric/fundamentals/fabric-trial) or a paid F SKU | Runs Spark and pipelines | `fab ls .capacities`, or the portal under *Settings → Admin portal → Capacity settings* |
| Contributor (or higher) on a workspace, or permission to create one | Deploy creates items | — |
| [uv](https://docs.astral.sh/uv/getting-started/installation/) | Python, dependencies and the CLI | `uv --version` |
| [Azure CLI](https://learn.microsoft.com/cli/azure/install-azure-cli) | Sign-in for Fabric APIs and OneLake | `az --version` |
| Git | Clone this repo | `git --version` |

The [Fabric CLI](https://microsoft.github.io/fabric-cli/) (`fab`) is optional, but handy for looking around.

## 2. Get the code and configure your target

```bash
git clone https://github.com/stevenpower83/data-engineering-workbench.git
cd data-engineering-workbench
cp .env.example .env
```

Edit `.env`. It's gitignored, so your names never reach the repo:

```ini
FABRIC_WORKSPACE=my-workbench-lab        # an existing workspace, or one bootstrap will create
FABRIC_CAPACITY=<capacity display name>  # only needed if bootstrap should create the workspace
```

The dbt settings in `.env.example` (`DBT_CLOUD_*`, `KEY_VAULT_URI`) are **optional**. Leave them
unset and the pipeline runs ingestion only. To add the dbt step, follow [dbt.md](dbt.md#setup).

The target itself is described in [`environments/lab.yml`](../environments/lab.yml): which
workspace, which Spark size, which feeds. On a small capacity (F2 to F8), set `spark.size: small`.

## 3. Sign in and check your setup

```bash
az login                              # pick an account in your Fabric tenant
uv run python -m deploy doctor
```

`doctor` changes nothing. It checks tools, the repository rules, the environment file, Fabric
sign-in, the workspace, its capacity and its Spark settings, and tells you how to fix anything
that fails. The first run downloads dependencies, so it takes a minute.

No workspace yet? Create it, with the right settings, on your capacity:

```bash
uv run python -m deploy bootstrap
```

## 4. Preview, then deploy

```bash
uv run python -m deploy plan          # what will be created or updated (read-only)
uv run python -m deploy deploy
```

Deploy builds the `workbench` wheel, renders `build/lab/` from `fabric/` and your environment
file, publishes the lakehouse, warehouse, Spark environment, notebooks and pipeline with
`fabric-cicd`, and uploads the feed files and `platform.yml` (runtime settings, no secrets) to
`lh_bronze/Files/config/`. To change only feed settings later, use `deploy --config-only`. **The first deploy takes 5 to 20 minutes** while Fabric
publishes the Spark environment with the library. Later deploys only republish what changed.

## 5. Run a feed and look at the result

```bash
uv run python -m deploy run --feed jaffle_orders
```

The source is dbt's public sample dataset: the feed downloads the orders Parquet file, with no
credentials needed ([`feeds/jaffle_orders.yml`](../feeds/jaffle_orders.yml)).

You'll see each pipeline activity (Land batch, Load bronze and, if dbt is configured, Transform
(dbt)), its duration and the evidence it returned (batch id, rows, distinct keys, null keys). Run it
again and the outcome is `skipped`: same content, same batch. `uv run python -m deploy status`
shows recent runs at any time.

In the Fabric portal:

| Look at | Where |
|---|---|
| The run and each activity | **Monitor** → `pl_ingest_feed` → the run |
| What each step logged | the notebook icon next to *Land batch* or *Load bronze* (run snapshot) |
| The landed file and manifest | `lh_bronze` → **Files** → `landing/jaffle/jaffle_orders/…` |
| The bronze table | `lh_bronze` → **Tables** → `jaffle` → `orders` |
| Batch history | `lh_bronze` SQL endpoint: `SELECT * FROM ctl.batch_log` |

## 6. Make it yours

- **Add a feed**: one YAML file, no code. See [adding-a-feed.md](adding-a-feed.md).
- **Add a source type or load strategy**: see [extending.md](extending.md).
- **Run it day to day**: monitoring, reruns and troubleshooting are in [operations.md](operations.md).
- **Deploy from GitHub Actions**: see [ci-cd.md](ci-cd.md).

## Troubleshooting first runs

| Symptom | Fix |
|---|---|
| `unresolved placeholders: FABRIC_WORKSPACE` | Create `.env` from `.env.example` (step 2) |
| `dbt section is missing [...]` | Set all of `DBT_CLOUD_HOST`, `DBT_CLOUD_ACCOUNT_ID`, `DBT_CLOUD_PROD_JOB_ID`, `KEY_VAULT_URI`, or none of them |
| Transform (dbt) fails reading the secret | The pipeline owner needs **Key Vault Secrets User** on the vault ([dbt.md](dbt.md#setup)) |
| `doctor`: workspace not found | Check the name in `.env`, or run `bootstrap` |
| `doctor`: capacity not active | Resume the capacity, or assign the workspace to an active one |
| Deploy sits on "Checking Environment Publish State" | Normal on the first deploy; Fabric is installing the library |
| A notebook fails with `TooManyRequestsForCapacity` (HTTP 430) | The capacity is busy. Retries usually recover; on small capacities use `spark.size: small`. See [operations.md](operations.md#capacity-throttling-http-430) |
