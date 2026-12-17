"""Small helpers around snowflake-connector-python."""
from __future__ import annotations

import os
import re
import time

import snowflake.connector

from ingestion import config


def connect(**overrides):
    """Connect with a key pair (preferred, works with MFA-enforced accounts) or a password."""
    params = {
        "account": config.env("SNOWFLAKE_ACCOUNT", required=True),
        "user": config.env("SNOWFLAKE_USER", required=True),
        "role": config.env("SNOWFLAKE_ROLE", "LAKEHOUSE_ROLE"),
        "warehouse": config.env("SNOWFLAKE_WAREHOUSE", "LAKEHOUSE_WH"),
        "database": config.database(),
        "session_parameters": {"TIMEZONE": "UTC", "QUERY_TAG": "gh-lakehouse-pipeline"},
    }
    key_path = config.env("SNOWFLAKE_PRIVATE_KEY_PATH")
    if key_path and os.path.exists(key_path):
        params["private_key_file"] = key_path
        pwd = config.env("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE")
        if pwd:
            params["private_key_file_pwd"] = pwd
    else:
        params["password"] = config.env("SNOWFLAKE_PASSWORD", required=True)
    params.update(overrides)
    return snowflake.connector.connect(**params)


def relative_stage_path(key: str) -> str:
    prefix = config.s3_prefix() + "/"
    return key[len(prefix):] if key.startswith(prefix) else key


def copy_file(conn, key: str) -> int:
    """COPY one staged file into RAW.GITHUB_EVENTS. Snowflake load metadata makes this idempotent."""
    rel = relative_stage_path(key)
    if not re.fullmatch(r"[\w=/.\-]+", rel):
        raise ValueError(f"Unsafe stage path: {rel}")
    db = config.database()
    sql = f"""
        COPY INTO {db}.RAW.GITHUB_EVENTS (payload, source_file, source_row_number)
        FROM (SELECT $1, METADATA$FILENAME, METADATA$FILE_ROW_NUMBER FROM @{db}.RAW.GH_STAGE)
        FILES = ('{rel}')
        ON_ERROR = 'ABORT_STATEMENT'
    """
    with conn.cursor() as cur:
        cur.execute(sql)
        rows = cur.fetchall()
    loaded = 0
    for row in rows:
        # (file, status, rows_parsed, rows_loaded, ...) or a single "0 files processed" message row
        if len(row) >= 4 and str(row[1]).upper() == "LOADED":
            loaded += int(row[3])
    return loaded


def count_rows(conn, key: str) -> int:
    rel = relative_stage_path(key)
    db = config.database()
    sql = f"""
        SELECT COUNT(*) FROM {db}.RAW.GITHUB_EVENTS
        WHERE loaded_at > DATEADD(day, -7, CURRENT_TIMESTAMP()) AND ENDSWITH(source_file, %s)
    """
    with conn.cursor() as cur:
        cur.execute(sql, (rel,))
        return int(cur.fetchone()[0])


def wait_for_rows(conn, key: str, expected: int, timeout_s: int = 900, poll_s: int = 20) -> int:
    """Poll until Snowflake has at least `expected` rows for the file (Snowpipe is async)."""
    deadline = time.time() + timeout_s
    n = count_rows(conn, key)
    while n < expected and time.time() < deadline:
        time.sleep(poll_s)
        n = count_rows(conn, key)
    return n


def log_run(conn, hour_ts: str, key: str, source_rows: int, sf_rows: int, status: str, details: str = "") -> None:
    db = config.database()
    with conn.cursor() as cur:
        cur.execute(
            f"INSERT INTO {db}.OPS.PIPELINE_RUNS (hour_ts, s3_key, source_rows, snowflake_rows, status, details) "
            "VALUES (TO_TIMESTAMP_NTZ(%s), %s, %s, %s, %s, %s)",
            (hour_ts[:19], key, source_rows, sf_rows, status, details),
        )
