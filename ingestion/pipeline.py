"""Pipeline steps shared by the Airflow DAG and the CLI/GitHub Actions runner."""
from __future__ import annotations

import logging
from datetime import datetime

from ingestion import config, gharchive, snowflake_utils

log = logging.getLogger(__name__)


def extract(hour_iso: str) -> dict:
    hour = gharchive.to_utc_hour(datetime.fromisoformat(hour_iso))
    return gharchive.ingest_hour(hour).as_dict()


def load(key: str, mode: str | None = None) -> dict:
    mode = mode or config.load_mode()
    if mode == "snowpipe":
        return {"mode": mode, "loaded": None}  # Snowpipe ingests asynchronously from S3 events
    conn = snowflake_utils.connect()
    try:
        return {"mode": mode, "loaded": snowflake_utils.copy_file(conn, key)}
    finally:
        conn.close()


def reconcile(hour_iso: str, key: str, expected_rows: int, timeout_s: int = 900) -> dict:
    """Compare the row count recorded at upload time with what landed in Snowflake."""
    conn = snowflake_utils.connect()
    try:
        n = snowflake_utils.wait_for_rows(conn, key, expected_rows, timeout_s=timeout_s)
        status = "OK" if n == expected_rows else "MISMATCH"
        snowflake_utils.log_run(conn, hour_iso, key, expected_rows, n, status)
    finally:
        conn.close()
    if status != "OK":
        raise AssertionError(f"Row count mismatch for {key}: S3={expected_rows} Snowflake={n}")
    return {"key": key, "rows": n, "status": status}


def process_hour(hour: datetime, mode: str | None = None) -> dict:
    ing = extract(hour.isoformat())
    ld = load(ing["key"], mode)
    rec = reconcile(ing["hour"], ing["key"], ing["rows"])
    return {"ingest": ing, "load": ld, "reconcile": rec}
