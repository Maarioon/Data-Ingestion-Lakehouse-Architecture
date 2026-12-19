# Data-Ingestion-Lakehouse-Architecture: step-by-step guide

> Follow this document from top to bottom and you will have the whole project running on your own machine, understand every moving part, and know exactly what to change to build your own version. Commands are given for **Windows PowerShell** and for **macOS / Linux (bash)** wherever they differ.

## Contents

1. [What you are building](#what-you-are-building)
2. [Prerequisites](#prerequisites)
3. [Get the code](#get-the-code)
4. [Project map: what every file is for](#project-map-what-every-file-is-for)
5. [Set up your local environment](#set-up-your-local-environment)
6. [Build and understand it, step by step](#build-and-understand-it-step-by-step)
7. [Run the local stack](#run-the-local-stack)
8. [Deploy the infrastructure](#deploy-the-infrastructure)
9. [Verify it works](#verify-it-works)
10. [How the CI pipeline protects you](#how-the-ci-pipeline-protects-you)
11. [Make it your own](#make-it-your-own)
12. [Troubleshooting](#troubleshooting)
13. [Clean up](#clean-up)
14. [Further reading](#further-reading)

## What you are building

A small, production-shaped data platform: an Airflow-orchestrated daily ELT that lands raw JSON, converts it to partitioned Parquet, builds analytics models with dbt on DuckDB, exposes pipeline metrics to Prometheus/Grafana, and ships through a CI pipeline with security gates (SAST, IaC scanning, image scanning, SBOM, signing).

![Architecture](architecture.svg)

*Figure 1: the architecture you will assemble. The same diagram, with a written walkthrough of every box and arrow, is in [architecture.md](architecture.md).*

| | |
|---|---|
| Difficulty | Intermediate |
| Time to reproduce | 3 to 5 hours including cloud deployment |
| What you need | Git, Python 3.11+, Terraform 1.5+, AWS CLI v2, Docker Desktop (with Compose v2), kubectl, GNU Make (optional) |
| Cloud cost | Deploying the Terraform creates billable AWS resources; see [Clean up](#clean-up). Running the tests costs nothing. |

**How much has been verified.** The unit tests pass (4 tests on the last run). `terraform validate` passes for the Terraform in this repo, but it has **not** been applied to a real AWS account by the author, so read the plan carefully before you apply. The Docker Compose stack is provided as a starting point for a local end-to-end run. Anything not listed here is a design described in the documentation rather than something measured.

## Prerequisites

Install each tool below, then run its check command. Every check should print a version number rather than an error.

| Tool | Windows (PowerShell) | macOS (Homebrew) | Check |
|---|---|---|---|
| Git | `winget install --id Git.Git -e` | `brew install git` | `git --version` |
| Python 3.12+ | `winget install --id Python.Python.3.12 -e` | `brew install python@3.12` | `python --version` |
| Terraform 1.6.0+ | `winget install --id Hashicorp.Terraform -e` | `brew install hashicorp/tap/terraform` | `terraform version` |
| AWS CLI v2 | `winget install --id Amazon.AWSCLI -e` | `brew install awscli` | `aws --version` |
| Docker Desktop (with Compose v2) | `winget install --id Docker.DockerDesktop -e` | `brew install --cask docker` | `docker compose version` |
| kubectl | `winget install --id Kubernetes.kubectl -e` | `brew install kubectl` | `kubectl version --client` |
| GNU Make (optional) | `winget install --id GnuWin32.Make -e` | `xcode-select --install` | `make --version` |

On Linux use your package manager (`apt`, `dnf`, ...) or the vendor's download page for the same tools.

**An AWS account** is also required for the deployment steps. Create one at <https://aws.amazon.com>, then create an IAM user or SSO profile for yourself (do not use the root user for daily work), and configure it:

```bash
aws configure sso        # recommended: short-lived credentials
# or: aws configure         # access key + secret for an IAM user
aws sts get-caller-identity   # prints the account you are about to change
```
Always run that last command before `terraform apply`. It prints the account ID and ARN that Terraform will act on. **Never paste that account ID into a public repository, issue or screenshot.**

## Get the code

```bash
git clone https://github.com/Maarioon/Data-Ingestion-Lakehouse-Architecture.git
cd Data-Ingestion-Lakehouse-Architecture
```
Look around before you run anything:

```bash
ls            # macOS / Linux
dir           # Windows
```
## Project map: what every file is for

| Path | What it is |
|---|---|
| `.editorconfig` | Editor formatting rules |
| `.env.example` | Supporting file |
| `.github/workflows/ci.yml` | GitHub Actions pipeline (lint, test, validate on every push and pull request) |
| `.gitignore` | Files Git must never track (virtualenvs, state, secrets) |
| `Dockerfile` | Container image build |
| `LICENSE` | MIT license |
| `Makefile` | Shortcut targets: install, test, run, dbt, up, down |
| `README.md` | Project overview |
| `airflow/dags/daily_lakehouse.py` | Daily lakehouse ELT: ingest -> parquet -> dbt build, with Slack alerting on failure. |
| `data/sample_posts.json` | JSON data or policy document |
| `dbt/dbt_project.yml` | YAML configuration |
| `dbt/models/marts/fct_user_activity.sql` | SQL script |
| `dbt/models/schema.yml` | YAML configuration |
| `dbt/models/staging/stg_posts.sql` | SQL script |
| `dbt/profiles.yml` | YAML configuration |
| `dbt/tests/generic/dbt_utils_free_non_negative.sql` | SQL script |
| `docker-compose.yml` | Local stack: airflow, node-exporter, prometheus, grafana |
| `docs/architecture.md` | Documentation |
| `docs/architecture.svg` | Architecture diagram (vector) |
| `ingestion/__init__.py` | Package marker |
| `ingestion/common.py` | Python module |
| `ingestion/ingest.py` | Extract: pull records from the source API and land them untouched as raw JSON. |
| `ingestion/to_parquet.py` | Load: convert one day of raw JSON to typed, partitioned Parquet using DuckDB. |
| `k8s/ingest-cronjob.yaml` | Kubernetes/YAML manifest: CronJob, Namespace, NetworkPolicy, Role, RoleBinding, ServiceAccount |
| `monitoring/alerts.yml` | YAML configuration |
| `monitoring/prometheus.yml` | YAML configuration |
| `pyproject.toml` | Python package metadata and tool settings |
| `requirements-dev.txt` | Python dependencies |
| `requirements.txt` | Python dependencies |
| `terraform/.terraform.lock.hcl` | Pinned provider checksums (commit this file) |
| `terraform/main.tf` | Terraform configuration (8 resources, 4 variables, 1 outputs) |
| `terraform/versions.tf` | Terraform and provider version pins |
| `tests/conftest.py` | pytest configuration so tests can import the project from the repo root |
| `tests/test_ingest.py` | Unit tests (4 test functions) |
| `tests/test_to_parquet.py` | Unit tests (3 test functions) |

## Set up your local environment

**Step 1. Create an isolated Python environment** so this project's packages do not mix with anything else on your machine.

Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```
If PowerShell refuses to run the script, run `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` once and retry.

macOS / Linux:

```bash
python3 -m venv .venv
source .venv/bin/activate
```
Your prompt now starts with `(.venv)`. Everything you install from here stays inside this folder.

**Step 2. Install the dependencies.**

```bash
pip install -r requirements-dev.txt
```
`requirements-dev.txt` lists exactly what is needed:

```text
-r requirements.txt
pytest>=8.0
ruff>=0.5
```
**Step 3. Run the tests.** This is the quickest way to prove your environment is correct.

```bash
python -m pytest -v
```
What you should see: every test line ending in `PASSED`, and a final summary like:

```text
4 passed, 1 skipped, 1 warning in 0.08s
```
## Build and understand it, step by step

This is the heart of the guide. Each step explains **what** you are building, **why** it is designed that way, and shows the real code from this repository so you can copy the approach for your own project.

### Step 1. Daily lakehouse ELT: ingest -> parquet -> dbt build, with Slack alerting on failure.

**What and why.** Daily lakehouse ELT: ingest -> parquet -> dbt build, with Slack alerting on failure.

**Files for this step:** `airflow/dags/daily_lakehouse.py`

`airflow/dags/daily_lakehouse.py` explained: Daily lakehouse ELT: ingest -> parquet -> dbt build, with Slack alerting on failure.

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `notify_slack` | def | `(context)` | see source |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `notify_slack` (line 13)
  - **Takes** `context`
  - **Decides on** `not url`
  - **Calls** `post`

<details>
<summary><code>airflow/dags/daily_lakehouse.py</code> (48 lines) &mdash; click to read the full file</summary>

```python
"""Daily lakehouse ELT: ingest -> parquet -> dbt build, with Slack alerting on failure."""
import os
from datetime import timedelta

import pendulum
import requests
from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT = os.environ.get("PROJECT_DIR", "/opt/airflow/project")


def notify_slack(context):
    url = os.environ.get("SLACK_WEBHOOK_URL")
    if not url:
        return
    ti = context["task_instance"]
    requests.post(
        url,
        json={"text": f":red_circle: *{ti.dag_id}.{ti.task_id}* failed for `{context['ds']}` - <{ti.log_url}|logs>"},
        timeout=10,
    )


default_args = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "on_failure_callback": notify_slack,
    "sla": timedelta(hours=1),
}

with DAG(
    dag_id="daily_lakehouse",
    description="Raw JSON -> Parquet -> dbt models",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule="0 5 * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["lakehouse"],
) as dag:
    ingest = BashOperator(task_id="ingest", bash_command=f"cd {PROJECT} && python -m ingestion.ingest --dt {{{{ ds }}}}")
    to_parquet = BashOperator(task_id="to_parquet", bash_command=f"cd {PROJECT} && python -m ingestion.to_parquet --dt {{{{ ds }}}}")
    dbt_build = BashOperator(task_id="dbt_build", bash_command=f"cd {PROJECT}/dbt && dbt build --profiles-dir .")

    ingest >> to_parquet >> dbt_build
```

</details>

**Checkpoint 1.** Run `python -m pytest -v` again; the tests that exercise these files must still pass. If a test fails, the failure message names the exact function and the expected value.

### Step 2. The ingestion/common.py module

**What and why.** The `ingestion/common.py` module

**Files for this step:** `ingestion/common.py`

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `write_metrics` | def | `(step: str, rows: int, started: float) -> None` | Prometheus textfile-collector output. |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `write_metrics` (line 8): Prometheus textfile-collector output.
  - **Takes** `step` (`str`), `rows` (`int`), `started` (`float`)
  - **Calls** `mkdir`, `time`, `write_text`

<details>
<summary><code>ingestion/common.py</code> (20 lines) &mdash; click to read the full file</summary>

```python
import os
import time
from pathlib import Path

LAKE = Path(os.environ.get("LAKE_DIR", "lake"))


def write_metrics(step: str, rows: int, started: float) -> None:
    """Prometheus textfile-collector output."""
    d = LAKE / "metrics"
    d.mkdir(parents=True, exist_ok=True)
    now = time.time()
    (d / f"{step}.prom").write_text(
        f"# TYPE lakehouse_rows_processed gauge\n"
        f'lakehouse_rows_processed{{step="{step}"}} {rows}\n'
        f"# TYPE lakehouse_step_duration_seconds gauge\n"
        f'lakehouse_step_duration_seconds{{step="{step}"}} {now - started:.3f}\n'
        f"# TYPE lakehouse_last_success_timestamp gauge\n"
        f'lakehouse_last_success_timestamp{{step="{step}"}} {int(now)}\n'
    )
```

</details>

**Checkpoint 2.** Run `python -m pytest -v` again; the tests that exercise these files must still pass. If a test fails, the failure message names the exact function and the expected value.

### Step 3. Extract: pull records from the source API and land them untouched as raw JSON.

**What and why.** Extract: pull records from the source API and land them untouched as raw JSON.

**Files for this step:** `ingestion/ingest.py`

`ingestion/ingest.py` explained: Extract: pull records from the source API and land them untouched as raw JSON.

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `fetch` | def | `(url: str | None, attempts: int=3, timeout: int=20) -> list[dict]` | Raises: `RuntimeError(f'source unavailable after {attempts} attempts: {last}')`; `ValueError('expected a JSON array from source')` |
| `main` | def | `(argv=None) -> int` | see source |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `fetch` (line 15)
  - **Takes** `url` (`str | None`), `attempts` (`int`), `timeout` (`int`)
  - **Decides on** `not url`; `not isinstance(data, list)`
  - **Calls** `RuntimeError`, `open`, `load`, `raise_for_status`, `json`, `ValueError`, `sleep`
  - **Returns** `json.load(fh)`; `data`
  - **Raises** `RuntimeError(f'source unavailable after {attempts} attempts: {last}')`; `ValueError('expected a JSON array from source')`
- `main` (line 34)
  - **Takes** `argv`
  - **Decides on** `not records`
  - **Calls** `ArgumentParser`, `add_argument`, `parse_args`, `time`, `fetch`, `mkdir`, `write_text`, `write_metrics`
  - **Returns** `0`; `1`

<details>
<summary><code>ingestion/ingest.py</code> (54 lines) &mdash; click to read the full file</summary>

```python
"""Extract: pull records from the source API and land them untouched as raw JSON."""
import argparse
import json
import os
import sys
import time

import requests

from ingestion.common import LAKE, write_metrics

SAMPLE = os.path.join(os.path.dirname(__file__), "..", "data", "sample_posts.json")


def fetch(url: str | None, attempts: int = 3, timeout: int = 20) -> list[dict]:
    if not url:  # offline / local development
        with open(SAMPLE, encoding="utf-8") as fh:
            return json.load(fh)
    last: Exception | None = None
    for i in range(attempts):
        try:
            r = requests.get(url, timeout=timeout)
            r.raise_for_status()
            data = r.json()
            if not isinstance(data, list):
                raise ValueError("expected a JSON array from source")
            return data
        except (requests.RequestException, ValueError) as exc:
            last = exc
            time.sleep(2 ** i)
    raise RuntimeError(f"source unavailable after {attempts} attempts: {last}")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dt", required=True, help="partition date, YYYY-MM-DD")
    args = ap.parse_args(argv)

    started = time.time()
    records = fetch(os.environ.get("SOURCE_URL"))
    if not records:
        print("source returned no records; refusing to write an empty partition", file=sys.stderr)
        return 1

    out = LAKE / "raw" / f"dt={args.dt}"
    out.mkdir(parents=True, exist_ok=True)
    (out / "posts.json").write_text(json.dumps(records), encoding="utf-8")
    write_metrics("ingest", len(records), started)
    print(f"ingested {len(records)} records -> {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
```

</details>

**Checkpoint 3.** Run `python -m pytest -v` again; the tests that exercise these files must still pass. If a test fails, the failure message names the exact function and the expected value.

### Step 4. Load: convert one day of raw JSON to typed, partitioned Parquet using DuckDB.

**What and why.** Load: convert one day of raw JSON to typed, partitioned Parquet using DuckDB.

**Files for this step:** `ingestion/to_parquet.py`

`ingestion/to_parquet.py` explained: Load: convert one day of raw JSON to typed, partitioned Parquet using DuckDB.

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `convert` | def | `(dt: str) -> int` | Raises: `FileNotFoundError(src)`; `ValueError(f'raw data is missing required columns: {sorted(missing)}')` |
| `main` | def | `(argv=None) -> int` | see source |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `convert` (line 14)
  - **Takes** `dt` (`str`)
  - **Decides on** `not src.exists()`; `dest.exists()`; `missing`
  - **Calls** `exists`, `mkdir`, `connect`, `execute`, `FileNotFoundError`, `rmtree`, `ValueError`, `fetchone`
  - **Returns** `con.execute('SELECT count(*) FROM read_parquet(?)', [str(dest / 'part-`
  - **Raises** `FileNotFoundError(src)`; `ValueError(f'raw data is missing required columns: {sorted(missing)}')`
- `main` (line 45)
  - **Takes** `argv`
  - **Calls** `ArgumentParser`, `add_argument`, `parse_args`, `time`, `convert`, `write_metrics`, `print`
  - **Returns** `0`

<details>
<summary><code>ingestion/to_parquet.py</code> (57 lines) &mdash; click to read the full file</summary>

```python
"""Load: convert one day of raw JSON to typed, partitioned Parquet using DuckDB."""
import argparse
import shutil
import sys
import time

import duckdb

from ingestion.common import LAKE, write_metrics

REQUIRED = {"id", "userId", "title", "body"}


def convert(dt: str) -> int:
    src = LAKE / "raw" / f"dt={dt}" / "posts.json"
    if not src.exists():
        raise FileNotFoundError(src)
    dest = LAKE / "bronze" / "posts" / f"dt={dt}"
    if dest.exists():  # idempotent: overwrite the partition
        shutil.rmtree(dest)
    dest.mkdir(parents=True)

    con = duckdb.connect()
    cols = {r[0] for r in con.execute("DESCRIBE SELECT * FROM read_json_auto(?)", [str(src)]).fetchall()}
    missing = REQUIRED - cols
    if missing:
        raise ValueError(f"raw data is missing required columns: {sorted(missing)}")

    con.execute(
        """
        COPY (
            SELECT CAST(id AS BIGINT)      AS post_id,
                   CAST(userId AS BIGINT)  AS user_id,
                   CAST(title AS VARCHAR)  AS title,
                   CAST(body AS VARCHAR)   AS body,
                   CAST(? AS DATE)         AS dt
            FROM read_json_auto(?)
        ) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)
        """,
        [dt, str(src), str(dest / "part-0.parquet")],
    )
    return con.execute("SELECT count(*) FROM read_parquet(?)", [str(dest / "part-0.parquet")]).fetchone()[0]


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dt", required=True)
    args = ap.parse_args(argv)
    started = time.time()
    rows = convert(args.dt)
    write_metrics("to_parquet", rows, started)
    print(f"wrote {rows} rows to bronze/posts/dt={args.dt}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
```

</details>

**Checkpoint 4.** Run `python -m pytest -v` again; the tests that exercise these files must still pass. If a test fails, the failure message names the exact function and the expected value.

### Running the code directly

These modules have a command-line entry point. Run each with `--help` first to see its options (modules without argparse will simply run):

```bash
python -m ingestion.ingest --help
```

```bash
python -m ingestion.to_parquet --help
```

### Shortcut commands

The `Makefile` wraps the common commands. Available targets:

```text
install
test
run
dbt
up
down
```
Run one with `make <target>`. On Windows without `make`, open the `Makefile` and run the listed commands by hand.

### Environment variables this project reads

Set these in the same terminal before running the commands that need them. Never commit real values.

| Variable | Used in |
|---|---|
| `AIRFLOW_ADMIN_PASSWORD` | `docker-compose.yml` |
| `GF_SECURITY_ADMIN_PASSWORD` | `docker-compose.yml` |
| `LAKE_DIR` | `ingestion/common.py` |
| `PROJECT_DIR` | `airflow/dags/daily_lakehouse.py` |
| `SLACK_WEBHOOK_URL` | `airflow/dags/daily_lakehouse.py` |
| `SOURCE_URL` | `docker-compose.yml` |

Windows PowerShell:

```powershell
$env:AIRFLOW_ADMIN_PASSWORD = "your-value-here"
$env:GF_SECURITY_ADMIN_PASSWORD = "your-value-here"
$env:LAKE_DIR = "your-value-here"
$env:PROJECT_DIR = "your-value-here"
$env:SLACK_WEBHOOK_URL = "your-value-here"
$env:SOURCE_URL = "your-value-here"
```
macOS / Linux:

```bash
export AIRFLOW_ADMIN_PASSWORD="your-value-here"
export GF_SECURITY_ADMIN_PASSWORD="your-value-here"
export LAKE_DIR="your-value-here"
export PROJECT_DIR="your-value-here"
export SLACK_WEBHOOK_URL="your-value-here"
export SOURCE_URL="your-value-here"
```
## Run the local stack

`docker-compose.yml` starts these containers:

| Service | Image |
|---|---|
| `airflow` | `built locally` |
| `node-exporter` | `prom/node-exporter:v1.8.2` |
| `prometheus` | `prom/prometheus:v2.54.1` |
| `grafana` | `grafana/grafana-oss:11.2.0` |

**Step 1. Make sure Docker Desktop is running**, then start the stack in the background:

```bash
docker compose up -d
```
**Step 2. Check that every container is healthy** (wait until `STATUS` says `Up` or `healthy`):

```bash
docker compose ps
```
**Step 3. Read the logs** of any service that is not `Up`:

```bash
docker compose logs --tail=100 <service-name>
```
**Step 4. Stop and remove everything when you are done** (add `-v` to also delete stored data):

```bash
docker compose down
```
<details>
<summary><code>docker-compose.yml</code> (46 lines) &mdash; click to read the full file</summary>

```yaml
name: lakehouse

x-airflow: &airflow
  build: .
  environment: &env
    AIRFLOW__CORE__LOAD_EXAMPLES: "false"
    AIRFLOW__CORE__DAGS_FOLDER: /opt/airflow/project/airflow/dags
    PROJECT_DIR: /opt/airflow/project
    LAKE_DIR: /opt/airflow/project/lake
    SLACK_WEBHOOK_URL: ${SLACK_WEBHOOK_URL:-}
    SOURCE_URL: ${SOURCE_URL:-}
  volumes:
    - ./:/opt/airflow/project

services:
  airflow:
    <<: *airflow
    command: standalone
    environment:
      <<: *env
      _AIRFLOW_ADMIN_PASSWORD: ${AIRFLOW_ADMIN_PASSWORD:?set AIRFLOW_ADMIN_PASSWORD in .env}
    ports:
      - "8080:8080"

  node-exporter:
    image: prom/node-exporter:v1.8.2
    command:
      - --collector.textfile.directory=/metrics
    volumes:
      - ./lake/metrics:/metrics:ro
    ports:
      - "9100:9100"

  prometheus:
    image: prom/prometheus:v2.54.1
    volumes:
      - ./monitoring:/etc/prometheus:ro
    ports:
      - "9090:9090"

  grafana:
    image: grafana/grafana-oss:11.2.0
    environment:
      GF_SECURITY_ADMIN_PASSWORD: ${GF_SECURITY_ADMIN_PASSWORD:?set GF_SECURITY_ADMIN_PASSWORD in .env}
    ports:
      - "3000:3000"
```

</details>

### Kubernetes manifests

These manifests are applied with `kubectl`. To try them locally, create a throwaway cluster with kind first (`kind create cluster --name demo`), then:

- `k8s/ingest-cronjob.yaml`: Kubernetes/YAML manifest: CronJob, Namespace, NetworkPolicy, Role, RoleBinding, ServiceAccount

```bash
kubectl apply --dry-run=server -f <file>   # validate against the API first
kubectl apply -f <file>
kubectl get all -A
```
### SQL

`dbt/models/marts/fct_user_activity.sql` (SQL script). Run it against your database with `psql -f dbt/models/marts/fct_user_activity.sql` (PostgreSQL) or paste it into your SQL client.

<details>
<summary><code>dbt/models/marts/fct_user_activity.sql</code> (7 lines) &mdash; click to read the full file</summary>

```sql
select
    user_id,
    count(*)                    as post_count,
    round(avg(body_length), 1)  as avg_body_length,
    max(loaded_dt)              as last_loaded_dt
from {{ ref('stg_posts') }}
group by user_id
```

</details>

`dbt/models/staging/stg_posts.sql` (SQL script). Run it against your database with `psql -f dbt/models/staging/stg_posts.sql` (PostgreSQL) or paste it into your SQL client.

<details>
<summary><code>dbt/models/staging/stg_posts.sql</code> (19 lines) &mdash; click to read the full file</summary>

```sql
with src as (
    select * from read_parquet('{{ env_var("LAKE_DIR", "../lake") }}/bronze/posts/*/*.parquet', hive_partitioning = true)
),

deduped as (
    select
        *,
        row_number() over (partition by post_id order by dt desc) as rn
    from src
)

select
    post_id,
    user_id,
    trim(title)                 as title,
    length(body)                as body_length,
    dt                          as loaded_dt
from deduped
where rn = 1
```

</details>

`dbt/tests/generic/dbt_utils_free_non_negative.sql` (SQL script). Run it against your database with `psql -f dbt/tests/generic/dbt_utils_free_non_negative.sql` (PostgreSQL) or paste it into your SQL client.

<details>
<summary><code>dbt/tests/generic/dbt_utils_free_non_negative.sql</code> (3 lines) &mdash; click to read the full file</summary>

```sql
{% test dbt_utils_free_non_negative(model, column_name) %}
select * from {{ model }} where {{ column_name }} < 0
{% endtest %}
```

</details>

## Deploy the infrastructure

> **Read this first.** The commands below create real AWS resources in your account, and some of them cost money while they exist. `terraform plan` is free and changes nothing, so always run it and read it before `apply`. When you finish experimenting run `terraform destroy` (see [Clean up](#clean-up)).

### Terraform root: `terraform`

Files: `main.tf`, `versions.tf`. Providers: aws.

**Variables you can set**

| Variable | Type | Default | Meaning |
|---|---|---|---|
| `region` | `string` | `"us-east-1"` | see the file |
| `bucket_name` | `string` | `(required)` | Globally unique name for the lake bucket. |
| `oidc_provider_arn` | `string` | `""` | EKS OIDC provider ARN for IRSA. Leave empty to skip creating the pipeline role. |
| `oidc_provider_host` | `string` | `""` | see the file |

**Resources it creates and why each exists**

| Resource | Name | Purpose |
|---|---|---|
| `aws_kms_key` | `lake` | Customer-managed encryption key (rotation on) used to encrypt data at rest |
| `aws_s3_bucket` | `lake` | S3 bucket |
| `aws_s3_bucket_versioning` | `lake` | Turns on object versioning for a bucket |
| `aws_s3_bucket_server_side_encryption_configuration` | `lake` | Default encryption for a bucket |
| `aws_s3_bucket_public_access_block` | `lake` | Blocks all public access to a bucket |
| `aws_s3_bucket_lifecycle_configuration` | `lake` | Lifecycle rules (tiering/expiry) for a bucket |
| `aws_iam_role` | `pipeline` | IAM role that a service or user assumes |
| `aws_iam_role_policy` | `pipeline` | Inline permissions attached to a role |

**Outputs printed after apply:** `bucket`

**Step 1. Move into the folder and download the providers**

```bash
cd terraform
terraform init
```
`init` downloads the provider plugins and prepares the working directory. It is safe to run repeatedly.

**Step 2. Format and validate** (catches typos and wrong argument names without touching AWS)

```bash
terraform fmt -check
terraform validate
```
You should see `Success! The configuration is valid.`

**Step 3. (Optional) override variables.** Create `terraform.tfvars` next to the `.tf` files. It is git-ignored, so values stay private:

```hcl
region = "us-east-1"
bucket_name = "CHANGE_ME"
oidc_provider_arn = ""
oidc_provider_host = ""
```
**Step 4. Preview the changes**

```bash
terraform plan -out tfplan
```
Read the list. `+` means create, `~` update in place, `-` destroy. On a first run you should see only `+` lines. If you see anything you do not understand, stop and ask before continuing.

**Step 5. Apply exactly the plan you reviewed**

```bash
terraform apply tfplan
```
**Step 6. Confirm the result**

```bash
terraform output
terraform state list
```
<details>
<summary><code>terraform/main.tf</code> (135 lines) &mdash; click to read the full file</summary>

```hcl
variable "region" {
  type    = string
  default = "us-east-1"
}

variable "bucket_name" {
  type        = string
  description = "Globally unique name for the lake bucket."
}

variable "oidc_provider_arn" {
  type        = string
  default     = ""
  description = "EKS OIDC provider ARN for IRSA. Leave empty to skip creating the pipeline role."
}

variable "oidc_provider_host" {
  type    = string
  default = ""
}

resource "aws_kms_key" "lake" {
  description             = "Lakehouse bucket encryption"
  enable_key_rotation     = true
  deletion_window_in_days = 14
}

resource "aws_s3_bucket" "lake" {
  bucket = var.bucket_name
}

resource "aws_s3_bucket_versioning" "lake" {
  bucket = aws_s3_bucket.lake.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.lake.arn
    }
  }
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  rule {
    id     = "raw-to-infrequent-access"
    status = "Enabled"

    filter {
      prefix = "raw/"
    }

    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }
}

data "aws_iam_policy_document" "pipeline" {
  statement {
    sid       = "ListLake"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.lake.arn]
  }

  statement {
    sid       = "ReadWriteLake"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.lake.arn}/*"]
  }

  statement {
    sid       = "UseLakeKey"
    actions   = ["kms:Decrypt", "kms:GenerateDataKey"]
    resources = [aws_kms_key.lake.arn]
  }
}

data "aws_iam_policy_document" "irsa_trust" {
  count = var.oidc_provider_arn == "" ? 0 : 1

  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [var.oidc_provider_arn]
    }

    condition {
      test     = "StringEquals"
      variable = "${var.oidc_provider_host}:sub"
      values   = ["system:serviceaccount:lakehouse:ingest"]
    }
  }
}

resource "aws_iam_role" "pipeline" {
  count              = var.oidc_provider_arn == "" ? 0 : 1
  name               = "lakehouse-pipeline"
  assume_role_policy = data.aws_iam_policy_document.irsa_trust[0].json
}

resource "aws_iam_role_policy" "pipeline" {
  count  = var.oidc_provider_arn == "" ? 0 : 1
  name   = "lake-access"
  role   = aws_iam_role.pipeline[0].id
  policy = data.aws_iam_policy_document.pipeline.json
}

output "bucket" {
  value = aws_s3_bucket.lake.bucket
}
```

</details>

<details>
<summary><code>terraform/versions.tf</code> (21 lines) &mdash; click to read the full file</summary>

```hcl
terraform {
  required_version = ">= 1.6.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.60"
    }
  }
}

provider "aws" {
  region = var.region

  default_tags {
    tags = {
      ManagedBy = "terraform"
      Platform  = "lakehouse"
    }
  }
}
```

</details>

## Verify it works

The tests are the executable specification of the behaviour. Run them all, then one file or one test while you work:

```bash
python -m pytest -v
python -m pytest tests/ -k <word-in-test-name> -v
```
| Test file | Test | What it proves |
|---|---|---|
| `tests/test_ingest.py` | `test_offline_sample_is_used_without_source_url` | Offline sample is used without source url. |
| `tests/test_ingest.py` | `test_ingest_writes_partition_and_metrics` | Ingest writes partition and metrics. |
| `tests/test_ingest.py` | `test_empty_source_refuses_to_write` | Empty source refuses to write. |
| `tests/test_ingest.py` | `test_fetch_retries_then_raises` | Fetch retries then raises. |
| `tests/test_to_parquet.py` | `test_convert_types_and_counts` | Convert types and counts. |
| `tests/test_to_parquet.py` | `test_rerun_overwrites_partition` | Rerun overwrites partition. |
| `tests/test_to_parquet.py` | `test_missing_required_column_fails` | Missing required column fails. |

To see that a test genuinely protects behaviour, break the code on purpose (for example change a threshold constant), run the tests, watch the matching test fail with a clear message, then undo the change.

## How the CI pipeline protects you

`.github/workflows/ci.yml` runs automatically on every push and pull request on GitHub, so nobody can merge code that breaks the checks. Its steps, in order:

1. **dbt build on sample data**: `|`
2. **Secrets scan**: `gitleaks/gitleaks-action@v2`
3. **SAST (Semgrep)**: `|`
4. **IaC scan (Checkov)**: `bridgecrewio/checkov-action@v12`
5. **Dependency scan (Trivy fs)**: `aquasecurity/trivy-action@0.28.0`
6. **Image scan (Trivy)**: `aquasecurity/trivy-action@0.28.0`
7. **SBOM**: `anchore/sbom-action@v0`
8. **Sign image**

Open the **Actions** tab of your fork to watch it run. A red cross means a step failed; click it to read the log, fix the cause locally with the same command, and push again.

<details>
<summary><code>.github/workflows/ci.yml</code> (97 lines) &mdash; click to read the full file</summary>

```yaml
name: ci

on:
  pull_request:
  push:
    branches: [main]

permissions:
  contents: read

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: "3.12"
          cache: pip
      - run: pip install -r requirements-dev.txt
      - run: ruff check .
      - run: pytest -q
      - name: dbt build on sample data
        run: |
          python -m ingestion.ingest --dt 2026-12-18
          python -m ingestion.to_parquet --dt 2026-12-18
          cd dbt && dbt build --profiles-dir .

  security:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
        with:
          fetch-depth: 0
      - name: Secrets scan
        uses: gitleaks/gitleaks-action@v2
        env:
          GITHUB_TOKEN: ${{ secrets.GITHUB_TOKEN }}
      - name: SAST (Semgrep)
        run: |
          pip install semgrep
          semgrep scan --config p/python --config p/secrets --severity ERROR --error .
      - name: IaC scan (Checkov)
        uses: bridgecrewio/checkov-action@v12
        with:
          directory: .
          framework: terraform,kubernetes
          quiet: true
          soft_fail: false
      - name: Dependency scan (Trivy fs)
        uses: aquasecurity/trivy-action@0.28.0
        with:
          scan-type: fs
          severity: HIGH,CRITICAL
          ignore-unfixed: true
          exit-code: "1"

  image:
    needs: [test, security]
    runs-on: ubuntu-latest
    permissions:
      contents: read
      packages: write
      id-token: write   # keyless Cosign signing
    steps:
      - uses: actions/checkout@v4
      - uses: docker/setup-buildx-action@v3
      - uses: docker/login-action@v3
        if: github.ref == 'refs/heads/main'
        with:
          registry: ghcr.io
          username: ${{ github.actor }}
          password: ${{ secrets.GITHUB_TOKEN }}
      - uses: docker/build-push-action@v6
        id: build
        with:
          context: .
          push: ${{ github.ref == 'refs/heads/main' }}
          load: ${{ github.ref != 'refs/heads/main' }}
          tags: ghcr.io/${{ github.repository }}:${{ github.sha }}
      - name: Image scan (Trivy)
        uses: aquasecurity/trivy-action@0.28.0
        with:
          image-ref: ghcr.io/${{ github.repository }}:${{ github.sha }}
          severity: HIGH,CRITICAL
          ignore-unfixed: true
          exit-code: "1"
      - name: SBOM
        uses: anchore/sbom-action@v0
        with:
          image: ghcr.io/${{ github.repository }}:${{ github.sha }}
          output-file: sbom.spdx.json
      - uses: sigstore/cosign-installer@v3
        if: github.ref == 'refs/heads/main'
      - name: Sign image
        if: github.ref == 'refs/heads/main'
        run: cosign sign --yes ghcr.io/${{ github.repository }}@${{ steps.build.outputs.digest }}
```

</details>

## Make it your own

Follow this checklist to turn the project into your own, not a copy of mine:

1. **Fork or copy.** Click *Fork* on GitHub (or `git clone` then delete `.git` and run `git init`) so history starts clean.
2. **Rename identifiers.** Search for the project's resource and package names and replace them with yours: `git grep -n "<old-name>"`.
3. **Set your own values.** Put your region, domain names and sizing in `terraform.tfvars`; nothing account-specific is committed. Never commit state files or credentials.
4. **Change one resource at a time.** Edit a `.tf` file, run `terraform plan`, read the diff, apply, and commit. Small steps are easy to roll back.
5. **Keep the tests green.** They are your safety net when you change thresholds, schemas or rules.
6. **Update the diagram** in `docs/architecture.svg` and the notes in `docs/architecture.md` whenever the design changes, so the documentation stays true.
7. **Never commit secrets or account IDs.** Use environment variables or a secret manager; `.gitignore` already excludes common secret files.

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `python` is not recognized | Python not on PATH | Reinstall and tick *Add python.exe to PATH*; or use `py` on Windows |
| `ModuleNotFoundError` when running tests | Virtual environment not active or dependencies not installed | Activate `.venv`, then re-run the install command |
| PowerShell: *running scripts is disabled* | Execution policy | `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` |
| `pytest` collects 0 tests | Wrong directory | Run it from the repository root, where `conftest.py` lives |
| `Error: No valid credential sources found` | AWS credentials missing or expired | `aws sso login` or `aws configure`, then `aws sts get-caller-identity` |
| `AccessDenied` during apply | The IAM identity lacks permission | Attach the permissions the failing service needs; the message names the action |
| `BucketAlreadyExists` / name taken | S3 and some other names are global | Add a unique suffix variable to the name |
| `Error acquiring the state lock` | A previous run was interrupted | Confirm nobody else is running, then `terraform force-unlock <ID>` |
| Plan wants to destroy something unexpectedly | Resource renamed or moved | Use `terraform state mv` or a `moved` block instead of recreating |
| Provider download fails (`PROTOCOL_ERROR`, timeout) | Flaky network | Re-run `terraform init`; set `TF_PLUGIN_CACHE_DIR` to cache providers |
| `Cannot connect to the Docker daemon` | Docker Desktop not running | Start it and wait for the whale icon to settle |
| Port already allocated | Another program uses the port | Stop it or change the left side of the port mapping |
| Container keeps restarting | Dependency not ready or bad config | `docker compose logs <service>` |
| Spark job fails at startup | Missing connector JAR or Java | Install JDK 17 and pass the matching `--packages` for your Spark version |
| `kubectl` talks to the wrong cluster | Wrong context | `kubectl config get-contexts` then `kubectl config use-context <name>` |

## Clean up

Destroy cloud resources as soon as you finish so they stop costing money:

```bash
terraform destroy
```
Review the list, type `yes`, and wait. Afterwards check the AWS console (or `terraform state list`, which should be empty). Some resources such as KMS keys are scheduled for deletion after a waiting period; that is normal.

```bash
docker compose down -v
```
Leave the Python environment with `deactivate` and delete the `.venv` folder when you no longer need it.

## Further reading

- [Terraform AWS provider docs](https://registry.terraform.io/providers/hashicorp/aws/latest/docs)
- [Spark Structured Streaming guide](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)
- [Apache Airflow documentation](https://airflow.apache.org/docs/)
- [dbt documentation](https://docs.getdbt.com/)
- [pytest documentation](https://docs.pytest.org/)
- [AWS documentation](https://docs.aws.amazon.com/)
- [Kubernetes documentation](https://kubernetes.io/docs/home/)
- [Snowflake documentation](https://docs.snowflake.com/)
- [GitHub Actions documentation](https://docs.github.com/actions)

- Architecture write-up for this repo: [architecture.md](architecture.md)

