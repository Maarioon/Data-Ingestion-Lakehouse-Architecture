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
