# Adding a feed

A feed with an existing source type and load strategy is **configuration only**. The repo proves
it: [`jaffle_customers`](../feeds/jaffle_customers.yml) was added with one YAML file and one line in
`environments/lab.yml`. No code, notebook or pipeline changed.

![Adding a source is adding a feed file; one pipeline serves them all](images/02-one-pipeline-many-feeds.svg)

## 1. Write the feed file

Create `feeds/<name>.yml`. The file name must match `name`. The first line points editors at
[`feeds/feed.schema.json`](../feeds/feed.schema.json), so VS Code (with the YAML extension) completes
and checks fields as you type; `deploy validate` checks every feed against the same schema.

```yaml
# yaml-language-server: $schema=./feed.schema.json
name: shop_products
system: shop                      # groups landing folders and the bronze schema

source:
  type: http_file                   # a registered source type (see below)
  uri: ${PRODUCTS_URI}                 # resolved from .env at deploy time
  format: parquet                   # parquet | csv | json

bronze:
  table: shop.products              # schema.table in lh_bronze
  strategy: append_batch            # a registered load strategy (see below)
  key: [ID]                         # business key, used for load evidence
```

Values can use `${NAME}` (required) or `${NAME:-default}` placeholders, resolved from the shell or
`.env` **at deploy time**, so Fabric receives a concrete feed file. Use them for anything that differs between environments, such as a
source host, so the same file works against a mock and a real source.

| Field | Read by | Notes |
|---|---|---|
| `name` | batch identity, landing path, control table | lower_snake_case |
| `system` | landing path | the source system |
| `source.type` | `workbench.extract.EXTRACTORS` | `http_file` |
| `source.uri` | the extractor | — |
| `source.format` | Spark reader in *Load bronze* | — |
| `bronze.table` | the strategy | the schema is created if missing |
| `bronze.strategy` | `workbench.strategies.STRATEGIES` | `append_batch` |
| `bronze.key` | load evidence (distinct and null counts) | optional |

### Optional: a current-state table

For mutable records (customers, orders, enrolments), add the record-handling sections and the
pipeline also keeps one row per key. Bronze is unchanged. [patterns.md](patterns.md) explains each
setting and which combinations are valid.

```yaml
source:
  # ... type, uri, format as above
  contract:
    delivery: complete              # complete | partial | unknown (default)
    sequence: [modified_at]         # optional: the source's version order
    deletes: none                   # none | soft_flag | tombstone

match:
  keys: [product_id]                # single or composite
  duplicates: reject                # reject (default) | latest (needs contract.sequence)

compare:
  mode: row_hash                    # row_hash (default) | columns | always
  columns: [name, price, status]    # optional; default: every non-key column

apply:
  mode: upsert
  table: shop_current.products
  deletes: none                     # none | tombstone | missing_keys (complete, consistent snapshots)
```

For history instead of current state, use `mode: scd2` with one `contract.sequence` column
([SCD2 history](patterns.md#scd2-history)). To read only what changed, add
`extract: {mode: watermark, column: ModifiedAt, overlap: 10m}`
([`northwind_orders_watermark`](../feeds/northwind_orders_watermark.yml)); to repair a period,
`extract: {mode: range, ...}` with `apply.mode: range_replace`
([`northwind_orders_repair`](../feeds/northwind_orders_repair.yml)).

Combinations are checked before anything runs; a planned mode (CDC)
fails with "planned, not implemented yet". [`examples/patterns/`](../examples/patterns/) has a
worked example you can run locally.

## 2. Add it to an environment

```yaml
# environments/lab.yml
feeds:
  - jaffle_orders
  - shop_products
```

## 3. Check, deploy, run

```bash
uv run python -m deploy validate      # catches typos, unknown types, name mismatches
uv run python -m deploy deploy        # uploads the new feed file (items only change if they changed)
uv run python -m deploy run --feed shop_products
```

No pipeline or notebook changes are needed: `pl_ingest_feed` takes the feed name as a
parameter and the notebooks read its metadata from `lh_bronze/Files/config/feeds/`.

## Registered source types and strategies

| Source type | Reads | Batch identity |
|---|---|---|
| `http_file` | one file over HTTP(S) | Content-MD5, else ETag + size, from an HTTP HEAD request |
| `odata` | one OData entity set (v4, or v2 as SAP Gateway serves it), following the service's paging | SHA-256 of the records; landing checks the count against `$count` |

| Strategy | Use when | Rerun behaviour |
|---|---|---|
| `append_batch` | every batch is new data (file drops, events) | replaces only that batch's rows (one atomic Delta overwrite of `_batch_id = <batch>`) |

| Apply mode | Use when | Rerun behaviour |
|---|---|---|
| `upsert` | consumers want the current version of each record | applying a batch again changes nothing |

Need something else? See [extending.md](extending.md).
