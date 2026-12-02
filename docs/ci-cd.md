# CI/CD

![From commit to running pipeline: checks, read-only doctor and plan, deploy, smoke run](images/05-deploy-flow.png)

| Workflow | When | What |
|---|---|---|
| [`ci.yml`](../.github/workflows/ci.yml) | Every pull request and push to `main` | ruff, mypy, repository rules, unit tests, wheel build, and a smoke test of the wheel in a clean environment |
| [`deploy.yml`](../.github/workflows/deploy.yml) | Push to `main` (when deployable files change), or run manually for `lab` / `test` | `doctor` → `plan` → `deploy` → `run` smoke test |
| dbt Cloud CI job | Every pull request | Builds and tests the changed dbt models in a temporary schema, then reports a `dbt Cloud` check (see [dbt.md](dbt.md)) |

## Protecting `main`

A GitHub **ruleset** on `main` requires a pull request, the `checks` and `wheel` status checks
and a linear history, and blocks force pushes and deletion. The repo allows **squash merging
only** and deletes head branches after merge. The `dbt Cloud` check appears on every PR and can
be added to the ruleset once it has run.

The deploy job runs the same CLI you use locally, so CI and laptop deployments can't drift apart.
It's the Fabric equivalent of `databricks bundle validate / deploy / run`.

## One-time setup for deploy.yml

Sign-in uses **GitHub OIDC (workload identity federation)**, so no client secret is stored in GitHub.

1. **App registration.** In Entra ID, create an app registration (service principal) for deployments.
2. **Federated credential.** On the app, add a federated credential: *GitHub Actions deploying
   Azure resources*, with your repo, entity type **Environment**, and name `lab` (repeat for `test`).
3. **Fabric tenant setting.** A Fabric admin enables *Service principals can use Fabric APIs*
   (Admin portal → Tenant settings → Developer settings), ideally scoped to a security group
   that contains the app.
4. **Workspace access.** Add the app to the workspace as **Contributor**.
5. **GitHub environment.** In the repo, go to Settings → Environments → `lab` and add these
   **variables** (they aren't secrets):
   `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `FABRIC_WORKSPACE` (and `FABRIC_TEST_WORKSPACE` for
   `test`), plus, for the dbt step, `DBT_CLOUD_HOST`, `DBT_CLOUD_ACCOUNT_ID`,
   `DBT_CLOUD_PROD_JOB_ID` and `KEY_VAULT_URI`.
   Optionally add required reviewers, which gives an approval gate before each deploy.

Until `AZURE_CLIENT_ID` is set, the deploy job is skipped rather than failing.

## Good practice built in

- **One deployment per environment at a time** (`concurrency` group; deploys queue rather than cancel).
- **Read-only checks first:** `doctor` and `plan` run before anything changes.
- **Traceable:** deploy output records the library version and Git commit; every pipeline run
  writes its run id into the control table and each bronze row.
- **No tenant values in the repo:** names come from environment variables, and IDs are resolved
  at deploy time by `fabric-cicd` from `fabric/parameter.yml`.
