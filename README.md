# data-engineering-workbench
My personal workbench for building and testing metadata-driven data pipelines. I use it to explore how ingestion, transformation and reconciliation patterns carry across different sources and platforms

## Examples

| Example | What it tries |
|---|---|
| [fabric-dbt-ingestion](examples/fabric-dbt-ingestion/README.md) | Parquet file → Fabric Warehouse raw table with batch identity and replay checks → dbt source, staging model and tests |
