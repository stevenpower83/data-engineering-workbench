# Changelog

All notable changes to this project. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and versions follow [Semantic Versioning](https://semver.org/) (pre-1.0: a minor version can change behaviour).
Each entry links the pull request that made it.

## [0.5.0] - 2026-12-11

Record handling becomes configuration, deployment becomes automatic, and every deploy is checked end to end.

### Added
- Record handling as four separate feed settings (extract, match, compare, apply) with an explicit
  source contract: current-state upsert with a typed, versioned SHA-256 row hash, null-key and duplicate
  policies, stage tracking (`ctl.stage_log`, `ctl.source_check`) and resume after a failed apply or dbt run
  ([#45](https://github.com/stevenpower83/data-engineering-workbench/pull/45)).
- Deletes: tombstones, and keys missing from a complete, consistent snapshot, with a delete limit
  ([#50](https://github.com/stevenpower83/data-engineering-workbench/pull/50)).
- SCD2 history dated by the source's sequence, with late arrivals, tombstones and replay
  ([#51](https://github.com/stevenpower83/data-engineering-workbench/pull/51)).
- Watermark and range extraction (OData v4 and v2), checkpoints that move only after the target commits,
  and range replacement for repairs ([#52](https://github.com/stevenpower83/data-engineering-workbench/pull/52)).
- Reconciliation of key sets and per-period counts against the source, recorded as repair candidates
  ([#53](https://github.com/stevenpower83/data-engineering-workbench/pull/53)).
- Record-handling drills that prove deletes and SCD2 live in the lab
  ([#55](https://github.com/stevenpower83/data-engineering-workbench/pull/55)).
- Quarantine of rows that break the matching contract (`match.on_reject: quarantine`)
  ([#56](https://github.com/stevenpower83/data-engineering-workbench/pull/56)).
- Continuous deployment from GitHub Actions as a service principal over OIDC, with tenant values masked
  in public logs ([#48](https://github.com/stevenpower83/data-engineering-workbench/pull/48)).
- An integration test after every deploy that reads the control tables and bronze back from OneLake
  (`deploy verify`) ([#49](https://github.com/stevenpower83/data-engineering-workbench/pull/49)).
- dbt: data-quality tests for Northwind orders, and `dim_date` for order reporting
  ([#46](https://github.com/stevenpower83/data-engineering-workbench/pull/46),
  [#47](https://github.com/stevenpower83/data-engineering-workbench/pull/47)).
- Extractors retry transient HTTP errors with backoff
  ([#57](https://github.com/stevenpower83/data-engineering-workbench/pull/57)).
- This changelog.

### Changed
- `append_batch` writes with the Delta DataFrameWriterV2 API, the form open-source Delta also supports
  ([#45](https://github.com/stevenpower83/data-engineering-workbench/pull/45)).
- The pipeline, deploy-flow and layer diagrams are redrawn as SVG generated from `docs/images/diagrams.py`,
  with a new record-handling diagram ([#58](https://github.com/stevenpower83/data-engineering-workbench/pull/58)).

### Fixed
- OData: `$count` stays valid when the feed URI has query options
  ([#54](https://github.com/stevenpower83/data-engineering-workbench/pull/54)).
- `deploy validate` rejects pipeline activity names Fabric refuses
  ([#53](https://github.com/stevenpower83/data-engineering-workbench/pull/53)).

## [0.4.0] - 2026-12-07

A second source system over OData, a schedule with failure alerts, and a richer dbt project.

### Added
- OData source: Northwind through to a cross-source mart
  ([#16](https://github.com/stevenpower83/data-engineering-workbench/pull/16), docs
  [#17](https://github.com/stevenpower83/data-engineering-workbench/pull/17)).
- Failure alert email for scheduled runs that keeps the run marked Failed
  ([#18](https://github.com/stevenpower83/data-engineering-workbench/pull/18)).
- dbt: every Northwind and sales mart column documented, and a model contract on `fct_sales_orders`
  ([#43](https://github.com/stevenpower83/data-engineering-workbench/pull/43),
  [#44](https://github.com/stevenpower83/data-engineering-workbench/pull/44)).

### Changed
- README badges link to their docs ([#19](https://github.com/stevenpower83/data-engineering-workbench/pull/19)).
- Local MTX capture notes and backups are ignored
  ([#42](https://github.com/stevenpower83/data-engineering-workbench/pull/42)).

## [0.3.0] - 2026-12-02

Ingestion hands over to dbt, and the platform proves it recovers from bad data.

### Added
- `pl_ingest_feed` refreshes the SQL endpoint and runs the dbt job after a new batch
  ([#4](https://github.com/stevenpower83/data-engineering-workbench/pull/4)).
- Failure drill feed and fixtures; the dbt step is optional
  ([#5](https://github.com/stevenpower83/data-engineering-workbench/pull/5)).
- dbt write-audit-publish, with staging published as tables
  ([#9](https://github.com/stevenpower83/data-engineering-workbench/pull/9),
  [#10](https://github.com/stevenpower83/data-engineering-workbench/pull/10), docs
  [#11](https://github.com/stevenpower83/data-engineering-workbench/pull/11)).
- dbt customers, gold marts and reconciliation tests
  ([#12](https://github.com/stevenpower83/data-engineering-workbench/pull/12), docs
  [#13](https://github.com/stevenpower83/data-engineering-workbench/pull/13)).
- Guides, diagrams and run screenshots, including dbt lineage and catalog
  ([#8](https://github.com/stevenpower83/data-engineering-workbench/pull/8),
  [#14](https://github.com/stevenpower83/data-engineering-workbench/pull/14)).
- Daily schedule: `pl_run_feeds` ([#15](https://github.com/stevenpower83/data-engineering-workbench/pull/15)).

### Fixed
- Feeds are rendered at deploy time; drill fixture timestamps and physical types match the source
  ([#6](https://github.com/stevenpower83/data-engineering-workbench/pull/6),
  [#7](https://github.com/stevenpower83/data-engineering-workbench/pull/7)).

## [0.2.0] - 2026-12-02

Production deployment.

### Added
- Environments, the `deploy` CLI (validate, doctor, plan, bootstrap, deploy, run, status), CI/CD and the
  repository standards, with retries for transient Fabric API failures.
- `wh_analytics` warehouse and the dbt project scaffold
  ([#2](https://github.com/stevenpower83/data-engineering-workbench/pull/2)).
- Jaffle Shop bronze source and `stg_jaffle__orders`
  ([#3](https://github.com/stevenpower83/data-engineering-workbench/pull/3)).

## [0.1.1] - 2026-12-02

### Added
- Lakehouse bronze ingestion foundation on Fabric: feed metadata, batch identity, landing with manifests,
  audit columns and the batch control table.
- An earlier direct-to-warehouse orders load, kept as experiment 0
  ([#1](https://github.com/stevenpower83/data-engineering-workbench/pull/1)).

[0.5.0]: https://github.com/stevenpower83/data-engineering-workbench/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/stevenpower83/data-engineering-workbench/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/stevenpower83/data-engineering-workbench/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/stevenpower83/data-engineering-workbench/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/stevenpower83/data-engineering-workbench/releases/tag/v0.1.1
