# Adding a feed

A feed with an existing source type and load strategy is **configuration only**. The repo proves
it: [`jaffle_customers`](../feeds/jaffle_customers.yml) was added with one YAML file and one line in
`environments/lab.yml`. No code, notebook or pipeline changed.

![Adding a source is adding a feed file; one pipeline serves them all](images/02-one-pipeline-many-feeds.png)

## 1. Write the feed file

Create `feeds/<name>.yml`. The file name must match `name`.

```yaml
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
| `append_batch` | every batch is new data (file drops, events) | replaces only that batch's rows (atomic Delta `replaceWhere`) |

Need something else? See [extending.md](extending.md).
