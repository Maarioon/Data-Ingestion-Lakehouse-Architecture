# Hands-on walkthrough: a daily lakehouse ELT with Airflow, Parquet and dbt

You will build a small but real data platform in layers and understand why each layer exists: **raw** files exactly as received, **bronze** typed Parquet, **models** built with dbt, orchestration with Airflow, and metrics with Prometheus and Grafana. It all runs locally, with no cloud account, and the same layout maps onto S3 when you are ready.

Time: about 2 hours. You need Python 3.11+, Git, and Docker Desktop for the last stage.

---

## The idea in four lines

```
source (HTTP JSON)  -->  raw/dt=YYYY-MM-DD/posts.json      (never edited; the audit trail)
raw                 -->  bronze/posts/dt=.../*.parquet     (typed, compressed, partitioned)
bronze              -->  dbt: stg_posts (view) -> fct_user_activity (table)   in DuckDB
Airflow runs the three steps daily at 05:00 UTC; Prometheus watches; Slack hears about failures
```

Why keep **raw**? If a bug is found in your transformation next month you can replay history from the original bytes. Why Parquet? Columnar, compressed and typed, so queries read only the columns they need.

---

## Step 1. Install and look at the sample data

```powershell
git clone https://github.com/Maarioon/Data-Ingestion-Lakehouse-Architecture.git
cd Data-Ingestion-Lakehouse-Architecture
python -m venv .venv; .\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
pytest -q
```

`data/sample_posts.json` holds six fictional posts (`userId`, `id`, `title`, `body`). When `SOURCE_URL` is not set the pipeline uses this file, which makes the whole project runnable offline.

---

## Step 2. Ingest: land the raw data

```powershell
python -m ingestion.ingest --dt 2026-12-18
```

What `ingestion/ingest.py` does, in order:

1. `fetch(url)`: no URL means read the sample file. With `SOURCE_URL` set it GETs the URL, requires a JSON **array**, and retries up to three times with exponential waits of 1, 2 and 4 seconds (`2 ** i`). After the last failure it raises `RuntimeError("source unavailable after 3 attempts: ...")`.
2. If the source returns nothing, the script exits with code 1 and **refuses to write an empty partition**. An empty day is almost always an upstream failure, not the truth, and writing it silently would corrupt downstream numbers.
3. Writes `lake/raw/dt=2026-12-18/posts.json` unchanged.
4. Calls `write_metrics("ingest", rows, started)`, which creates `lake/metrics/ingest.prom` in Prometheus text format: rows processed, duration, and last success timestamp.

Expected message: `ingested 6 records -> lake/raw/dt=2026-12-18`. Look at the `.prom` file; it is the contract with the monitoring stack.

---

## Step 3. Convert: raw JSON to partitioned Parquet

```powershell
python -m ingestion.to_parquet --dt 2026-12-18
```

`ingestion/to_parquet.py` uses DuckDB as a fast, embedded converter:

- Verifies the required columns `id`, `userId`, `title`, `body` exist (`DESCRIBE SELECT * FROM read_json_auto(...)`); otherwise raises `ValueError` naming the missing ones. This is a **schema gate**: the pipeline fails loudly rather than loading garbage.
- Casts to proper types and renames to snake_case: `id` to `post_id BIGINT`, `userId` to `user_id BIGINT`, plus `dt DATE`.
- Writes `lake/bronze/posts/dt=2026-12-18/part-0.parquet` with ZSTD compression.
- **Idempotent**: if the partition folder exists it is deleted and rewritten, so rerunning a day never duplicates rows.

Expected: `wrote 6 rows to bronze/posts/dt=2026-12-18`.

Run steps 2 and 3 again for a second date (`--dt 2026-12-19`) so the next stage has two partitions to deduplicate.

---

## Step 4. Model: dbt on DuckDB

```powershell
cd dbt
dbt build --profiles-dir .
```

(`dbt` is installed by the requirements; `--profiles-dir .` makes it use the committed `profiles.yml`, which points DuckDB at `lake/analytics.duckdb`.)

Read the models:

- `models/staging/stg_posts.sql` reads **all** bronze partitions with a glob (`bronze/posts/*/*.parquet`, hive partitioning on), assigns `row_number() over (partition by post_id order by dt desc)` and keeps `rn = 1`. Meaning: if the same post appears in several days, the **latest load wins**. Staging is a *view*, cheap and always current.
- `models/marts/fct_user_activity.sql` groups staging by user: `count(*)` as `post_count`, average body length, latest load date. Marts are *tables*, materialized for fast reads.
- `models/schema.yml` declares tests: `post_id` is `unique` and `not_null`, `user_id` is `not_null`, `body_length` passes a custom test, and `fct_user_activity.user_id` is `unique`.
- `tests/generic/dbt_utils_free_non_negative.sql` is a **custom generic test**: any row returned is a failure. It is written locally so the project needs no external package.

`dbt build` runs models and tests together in dependency order. If a test fails, downstream models are skipped, which is the point: bad data stops here, not in a dashboard.

Query the result:

```powershell
python -c "import duckdb; print(duckdb.connect('../lake/analytics.duckdb').sql('select * from fct_user_activity order by user_id'))"
```

---

## Step 5. Orchestrate with Airflow

`airflow/dags/daily_lakehouse.py` expresses the three commands as tasks:

```python
ingest >> to_parquet >> dbt_build
```

Settings that matter: `schedule="0 5 * * *"` (daily 05:00 UTC), `catchup=False` (do not auto-run every missed day; backfill deliberately), `max_active_runs=1` (never two runs at once), `retries=2` with exponential backoff, a one-hour `sla`, and an `on_failure_callback` (`notify_slack`) that posts task name, date and a log link to `SLACK_WEBHOOK_URL`. `{{ ds }}` in the commands is the run's logical date, so a rerun for an old day processes that day.

Start everything:

```powershell
Copy-Item .env.example .env       # set AIRFLOW_ADMIN_PASSWORD and GF_SECURITY_ADMIN_PASSWORD
docker compose up -d --build
```

Open Airflow at <http://localhost:8080>, sign in as `admin` with your password, unpause `daily_lakehouse`, and trigger it. Watch the three tasks turn green in the Graph view. Open Grafana on port 3000 and Prometheus on 9090.

---

## Step 6. Observe

Each step writes `lake/metrics/<step>.prom`. The `node-exporter` container mounts that folder and exposes it as metrics (the textfile collector) on port 9100; `monitoring/prometheus.yml` scrapes it and `monitoring/alerts.yml` holds alert rules (for example "last success timestamp too old"). The pattern, writing a tiny text file per job, works for any batch job without running a metrics server inside it.

**Make an alert fire:** stop the pipeline for longer than the rule's threshold, or lower the threshold in `alerts.yml`, and watch it fire in Prometheus.

---

## Step 7. Move to AWS (optional)

`terraform/main.tf` creates the S3 bucket that mirrors the `lake/` layout (`s3://<bucket>/raw/...`). Run `terraform init; terraform validate; terraform plan` and read it before applying. In DuckDB, read from S3 with the `httpfs` extension and AWS credentials from your environment.

## Step 8. Break it on purpose

| Experiment | Expected result |
|---|---|
| Edit `raw/.../posts.json` and delete the `body` field, rerun `to_parquet` | `ValueError: raw data is missing required columns: ['body']` |
| Point `SOURCE_URL` at a URL that returns an object, not an array | Retries then `RuntimeError` |
| In `stg_posts.sql` change `length(body)` to `-length(body)` and run `dbt build` | The custom `dbt_utils_free_non_negative` test fails and downstream models are skipped |
| Run `to_parquet` twice | Same row count, no duplicates (idempotent) |

## Clean up

```powershell
docker compose down -v
Remove-Item -Recurse lake
```
