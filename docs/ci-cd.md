# CI/CD

![From commit to verified deployment: checks, read-only doctor and plan, deploy, then an integration test that reads the tables back](images/05-deploy-flow.svg)

| Workflow | When | What |
|---|---|---|
| [`ci.yml`](../.github/workflows/ci.yml) | Every pull request and push to `main` | ruff, mypy, repository rules, unit tests with a coverage floor (report in the job summary), wheel build, and a smoke test of the wheel in a clean environment |
| [`deploy.yml`](../.github/workflows/deploy.yml) | Push to `main` (when deployable files change), or run manually for `lab` / `test` | `doctor` → `plan` → `deploy` → `verify` integration test |
| dbt Cloud CI job | Every pull request | Builds and tests the changed dbt models in a temporary schema, then reports a `dbt Cloud` check (see [dbt.md](dbt.md)) |

## Protecting `main`

A GitHub **ruleset** on `main` requires a pull request, the `checks` and `wheel` status checks
and a linear history, and blocks force pushes and deletion. The repo allows **squash merging
only** and deletes head branches after merge. The `dbt Cloud` check appears on every PR and can
be added to the ruleset once it has run.

The deploy job runs the same CLI you use locally, so CI and laptop deployments can't drift apart.
It's the Fabric equivalent of `databricks bundle validate / deploy / run`.

## One-time setup for deploy.yml

Sign-in uses **GitHub OIDC (workload identity federation)**: GitHub proves which repository and
environment a job runs in, and Entra ID trusts that claim. No client secret exists to leak or rotate.

1. **App registration.** In Entra ID, create an app registration and its service principal.
2. **Federated credential.** On the app, add a federated credential with issuer
   `https://token.actions.githubusercontent.com`, audience `api://AzureADTokenExchange` and
   subject `repo:<owner>@<owner-id>/<repo>@<repo-id>:environment:lab` (repeat with
   `environment:test` for the test workspace). Newer repositories put the numeric owner and
   repository ids in the subject; `gh api repos/<owner>/<repo> --jq .id` gives the repo id, and a
   failed `azure/login` prints the exact subject it presented.
3. **Fabric tenant setting.** *Service principals can call Fabric public APIs* must be on
   (Admin portal → Tenant settings → Developer settings), ideally scoped to a security group.
4. **Workspace access.** Add the service principal to the workspace as **Contributor**.
5. **dbt token.** Items run as whoever last published them, so after CI deploys, the dbt step
   reads the dbt Cloud token as the service principal. Grant it **Key Vault Secrets User**
   on that one secret (`<vault>/secrets/dbt-cloud-api-token`), not the whole vault.
6. **GitHub environment.** Create the `lab` environment, limited to the `main` branch. Add the
   tenant values as environment **secrets**, not variables: workflow logs of a public
   repository are public, and only secrets are masked. Secrets: `AZURE_CLIENT_ID`,
   `AZURE_TENANT_ID`, `FABRIC_WORKSPACE`, `ALERT_EMAIL`, `ALERT_OUTLOOK_CONNECTION_ID`, and for
   the dbt step `DBT_CLOUD_HOST`, `DBT_CLOUD_ACCOUNT_ID`, `DBT_CLOUD_PROD_JOB_ID`,
   `KEY_VAULT_URI`. Variables: `DRILL_ORDERS_URI` (a public fixture URL) and
   `DEPLOY_ENABLED=true`. Optionally add required reviewers for an approval gate.

Until `DEPLOY_ENABLED` is `true`, the deploy job is skipped rather than failing. Resource ids
returned by the Fabric API are masked in the log too (`::add-mask::`), so a run log shows
item names and counts but no tenant identifiers.

## What CI leaves to a person

Fabric won't share an **Office 365 Outlook** connection with a service principal, and a pipeline
runs as whoever last published it. If CI republished `pl_run_feeds`, the failure alert would
break. So when the environment has an `alert:` section and the deploy signs in as a service
principal, `deploy` publishes everything except `pl_run_feeds` and leaves its schedule alone;
`plan` shows it as `skip`. When `pl_run_feeds` or the schedule changes, deploy once from a laptop:

```bash
uv run python -m deploy deploy --env lab
```

The scheduled run then invokes `pl_ingest_feed`, which CI keeps current. Without an alert,
CI deploys everything, schedule included.

## Integration test

After each deploy, `deploy verify --feed northwind_customers` runs the feed through
`pl_ingest_feed`, then reads the results straight from OneLake with
[delta-rs](https://delta-io.github.io/delta-rs/), without trusting the notebooks' own evidence.
It fails unless:

- the run wrote exactly one `ctl.source_check` row, it isn't `failed`, and its batch is the one
  *Land batch* reported;
- the batch is `succeeded` in `ctl.batch_log`, and bronze holds exactly `rows_loaded` rows with
  that batch id, none with a null key (and as many as *Load bronze* reported, if it ran);
- for a feed with an apply stage: `apply` succeeded in `ctl.stage_log`, the current-state table
  has one row per key and no null keys, and *Apply records*' inserted, updated, unchanged, stale
  and superseded counts add up to the batch;
- with dbt configured: the batch's `transform` stage, if recorded, succeeded, and is recorded
  whenever *Transform dbt* ran.

The sources are public samples that rarely change, so a CI run usually takes the `no_change`
path, which re-checks the batch already loaded. New-batch, rejected and replayed deliveries are
covered by the Spark tests (`tests/spark`); the rules themselves by `tests/unit/test_deploy_verify.py`.

## Good practice built in

- **One deployment per environment at a time** (`concurrency` group; deploys queue rather than cancel).
- **Read-only checks first:** `doctor` and `plan` run before anything changes.
- **Traceable:** deploy output records the library version and Git commit; every pipeline run
  writes its run id into the control table and each bronze row.
- **No tenant values in the repo:** names come from environment variables, and IDs are resolved
  at deploy time by `fabric-cicd` from `fabric/parameter.yml`.
