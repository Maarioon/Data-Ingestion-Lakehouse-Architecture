# Data-Ingestion-Lakehouse-Architecture

> **New here? Start with the [step-by-step guide](docs/STEP-BY-STEP.md)** and the **[hands-on walkthrough](docs/WALKTHROUGH.md).** The guide walks through prerequisites, setup, building each component, deploying, verifying, troubleshooting and adapting the project to your own.

A small, production-shaped data platform: an Airflow-orchestrated daily ELT that lands raw JSON, converts it to partitioned Parquet, builds analytics models with dbt on DuckDB, exposes pipeline metrics to Prometheus/Grafana, and ships through a CI pipeline with security gates (SAST, IaC scanning, image scanning, SBOM, signing).

![Architecture](docs/architecture.svg)

## Data flow

| Layer | Path | Format | Written by |
|---|---|---|---|
| raw | `lake/raw/dt=YYYY-MM-DD/posts.json` | JSON, exactly as received | `ingestion.ingest` |
| bronze | `lake/bronze/posts/dt=YYYY-MM-DD/*.parquet` | Parquet, typed, partitioned by day | `ingestion.to_parquet` |
| silver / gold | `lake/analytics.duckdb` | dbt models (`stg_posts`, `fct_user_activity`) | `dbt run` |

In AWS the `lake/` prefix maps to the S3 bucket created by `terraform/` (same layout, `s3://<bucket>/raw/...`); DuckDB reads it through the `httpfs` extension.

## Quick start (local, no cloud account)

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 1. ingest (uses the bundled sample when SOURCE_URL is unset)
python -m ingestion.ingest --dt 2026-12-18
# 2. raw -> Parquet
python -m ingestion.to_parquet --dt 2026-12-18
# 3. models + tests
cd dbt && dbt build --profiles-dir .
```

Run the full stack with Airflow, Prometheus and Grafana:

```bash
cp .env.example .env
docker compose up -d --build
# Airflow UI http://localhost:8080  Grafana http://localhost:3000  Prometheus http://localhost:9090
```

## Orchestration

[`airflow/dags/daily_lakehouse.py`](airflow/dags/daily_lakehouse.py): `ingest >> to_parquet >> dbt_build`, 2 retries with backoff, 1 h SLA, `max_active_runs=1`, and a failure callback that posts to Slack (`SLACK_WEBHOOK_URL`) with the DAG, task and log link. Backfill with `airflow dags backfill daily_lakehouse -s 2026-12-01 -e 2026-12-07`; every step is idempotent for a given `dt` (partition is overwritten, not appended).

## Observability

Each step writes a Prometheus text file (`lake/metrics/*.prom`) with rows processed, duration and last-success timestamp. The node-exporter textfile collector exposes them; alert rules in [`monitoring/alerts.yml`](monitoring/alerts.yml) fire when a run has not succeeded for 26 h or row counts drop by more than 50 % day over day.

## Security gates (CI)

| Gate | Tool | Fails the build on |
|---|---|---|
| Code quality | ruff, pytest | any lint error / test failure |
| SAST | Semgrep | findings at ERROR severity |
| IaC | Checkov on `terraform/` and `k8s/` | any failed check not suppressed with a documented reason |
| Dependencies + image | Trivy | HIGH / CRITICAL with a fix available |
| Supply chain | Syft SBOM, Cosign keyless signing | (signing runs on `main` only) |
| Secrets | gitleaks | any detected secret |

## Kubernetes

[`k8s/`](k8s) runs the ingestion as a CronJob under a dedicated ServiceAccount with a default-deny NetworkPolicy (egress only to DNS and 443), a namespaced Role with no API access, pod security restricted settings, and resource limits.

## Layout

```
ingestion/   extract + Parquet conversion (pure functions + thin CLI)
dbt/         staging and mart models, tests, docs
airflow/     DAG
terraform/   S3 lake bucket, pipeline IAM role
k8s/         CronJob, RBAC, NetworkPolicy
monitoring/  Prometheus config + alert rules
tests/       unit tests
```
