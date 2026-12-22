# Standards

Each rule names the check that enforces it, so a rule is never just a convention. All checks
run in CI and in `pre-commit` (`uv run pre-commit install`).

| Area | Rule | Enforced by |
|---|---|---|
| Layering | Config, identity, landing, extract, schema, fabric and dbt_cloud import without Spark | `tests/unit/test_layering.py` |
| Layering | No top-level `pyspark` imports anywhere in the library | `tests/unit/test_layering.py` |
| Registries | Every source type is a registered extractor with `fingerprint()`, `land()` and a docstring | `tests/unit/test_contracts.py` |
| Registries | Every strategy subclasses `BronzeStrategy`, its name matches its key, it shares the `write()` signature, and it's listed in the feed config | `tests/unit/test_contracts.py` |
| Safety | Batch ids are validated before they're used in a Delta predicate | `tests/unit/test_contracts.py` |
| Safety | Control-table writes use the Delta API, never SQL strings with values | code review; `control.py` |
| Config | Feed files parse, use known types and strategies, and are named after the feed | `deploy validate` → `check_feeds` |
| Config | Feed files reference `feeds/feed.schema.json` (editor validation) and validate against it; its values match the code | `deploy validate` → `check_feed_schema`; `tests/unit/test_contracts.py` |
| Config | Environment files parse, list existing feeds and use a known Spark size | `deploy validate` → `check_environments` |
| Fabric items | Each item folder has a `.platform` matching its name and type; logical ids are unique | `deploy validate` → `check_items` |
| Fabric items | No GUIDs (other than logical ids) and no email addresses are committed | `deploy validate` → `check_items` |
| Fabric items | Every `__PLACEHOLDER__` is defined in `parameter.yml` | `deploy validate` → `check_placeholders` |
| Notebooks | Title cell, then a tagged parameters cell; no saved outputs; logic stays in the library; no user paths | `deploy validate` → `check_notebooks` |
| Pipelines | Notebook activities reference notebooks in this repo | `deploy validate` → `check_pipelines` |
| Pipelines | Committed definitions match `fabric/generate.py` | `deploy validate` → `check_generated` |
| Code | Lint and format | `ruff check`, `ruff format --check` |
| Code | Types | `mypy` |
| Tests | Unit test coverage of `workbench` and `deploy` stays at or above the floor (`fail_under` in `pyproject.toml`) | `ci.yml` → `checks` job, `pytest --cov` |
| Packaging | The built wheel installs and imports in a clean environment without Spark | `ci.yml` → `wheel` job |
| Fixtures | Drill fixtures match the source's physical column types | `tests/unit/test_deploy_settings.py` |
| dbt | Every pull request builds and tests the changed dbt models | dbt Cloud CI job (`dbt Cloud` check) |
| Merging | `main` only changes through a pull request with `checks` and `wheel` green, linear history, squash-only | GitHub ruleset on `main` |

## Conventions

- **Names:** feeds and environments use `lower_snake_case`. Fabric items use type prefixes:
  `lh_` lakehouse, `wh_` warehouse, `env_` environment, `nb_` notebook, `pl_` pipeline. dbt models
  follow dbt Labs' style guide (`stg_<source>__<entity>`).
- **Bronze:** the source schema is kept as delivered, plus audit columns prefixed `_`. Schema
  changes are additive only; a type change fails the load for a human decision.
- **Landing:** written once per batch and never modified. The manifest is written last and marks
  the landing as complete.
- **Secrets and tenant values** never go in the repo. Use `.env` locally and GitHub environment
  variables in CI.
