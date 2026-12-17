FROM apache/airflow:2.9.3-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends git && rm -rf /var/lib/apt/lists/*

USER airflow
# dbt lives in its own virtualenv to avoid dependency conflicts with Airflow
RUN python -m venv /opt/dbt-venv && /opt/dbt-venv/bin/pip install --no-cache-dir "dbt-snowflake~=1.8.0"
RUN pip install --no-cache-dir boto3 requests snowflake-connector-python
