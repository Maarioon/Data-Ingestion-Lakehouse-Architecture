# Architecture

![Architecture](architecture.svg)

## Design choices

- **DuckDB + Parquet instead of a warehouse.** The data volume is gigabytes, not terabytes; a single-node engine over columnar files is cheaper, has no cluster to run, and the same files can later be read by Spark, Athena or Snowflake external tables.
- **Raw is immutable.** Raw JSON is kept as received so any downstream bug can be fixed by replaying, not re-extracting.
- **Partition by ingestion date.** Idempotent reruns overwrite a single partition. Query engines prune on `dt`.
- **dbt owns business logic.** Python only does extraction and type-casting; joins, dedupe and metrics are SQL models with tests (`unique`, `not_null`, `relationships`, accepted ranges).
- **Orchestrator is thin.** The DAG calls the same CLI commands developers run locally, so there is one code path.

## Failure handling

| Failure | Behaviour |
|---|---|
| Source API 5xx / timeout | `ingest` retries 3x with backoff; Airflow retries the task twice more |
| Source returns an empty list | `ingest` exits non-zero (an empty day is almost always an outage, not data) |
| Schema drift (new/removed field) | `to_parquet` fails on missing required columns; new columns pass through to bronze and are ignored by staging until modelled |
| dbt test fails | `dbt build` stops before downstream models; Slack alert; previous day's marts remain |

## Environments

`dev` is local (DuckDB file). `prod` writes to S3 with the IAM role from `terraform/`, using task-role credentials; there are no keys in the image or the repo.
