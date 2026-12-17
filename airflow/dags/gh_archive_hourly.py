"""Hourly GH Archive -> S3 -> Snowflake -> dbt pipeline.

extract (download/validate/upload, idempotent) -> load (COPY or Snowpipe) -> reconcile -> dbt build
Backfill:  airflow dags backfill gh_archive_hourly -s 2024-06-01 -e 2024-06-02
"""
from __future__ import annotations

import os
from datetime import timedelta

import pendulum
import requests
from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator

from ingestion import config, pipeline

LAG_HOURS = int(os.getenv("GH_LAG_HOURS", "1"))
START = pendulum.parse(os.getenv("GH_START_DATE", "2024-01-01"))
DBT = "/opt/dbt-venv/bin/dbt"


def notify_slack(context) -> None:
    url = os.getenv("SLACK_WEBHOOK_URL")
    if not url:
        return
    ti = context["task_instance"]
    text = f":x: *{ti.dag_id}.{ti.task_id}* failed for {context['logical_date']} — {ti.log_url}"
    try:
        requests.post(url, json={"text": text}, timeout=10)
    except requests.RequestException:
        pass


@dag(
    dag_id="gh_archive_hourly",
    schedule="@hourly",
    start_date=START,
    catchup=False,
    max_active_runs=2,
    tags=["github", "snowflake", "dbt"],
    default_args={
        "owner": "data-eng",
        "retries": 6,  # GH Archive publishes late; retry with backoff
        "retry_delay": timedelta(minutes=10),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=60),
        "on_failure_callback": notify_slack,
    },
)
def gh_archive_hourly():
    @task
    def extract(data_interval_start=None) -> dict:
        hour = data_interval_start - timedelta(hours=LAG_HOURS)
        return pipeline.extract(hour.isoformat())

    @task
    def load(ingest: dict) -> dict:
        return pipeline.load(ingest["key"], config.load_mode())

    @task
    def reconcile(ingest: dict, _loaded: dict) -> dict:
        return pipeline.reconcile(ingest["hour"], ingest["key"], ingest["rows"])

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"cd /opt/airflow/dbt && {DBT} build --profiles-dir .",
        append_env=True,
    )
    dbt_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=f"cd /opt/airflow/dbt && {DBT} source freshness --profiles-dir . || true",
        append_env=True,
    )

    ing = extract()
    ld = load(ing)
    rec = reconcile(ing, ld)
    rec >> dbt_build >> dbt_freshness


gh_archive_hourly()
