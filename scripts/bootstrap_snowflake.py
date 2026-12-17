#!/usr/bin/env python
"""Apply snowflake/*.sql in order, substituting {{VARS}} from the environment.

  python scripts/bootstrap_snowflake.py --step account
  python scripts/bootstrap_snowflake.py --step raw
  AWS_ROLE_ARN=arn:aws:iam::123:role/... python scripts/bootstrap_snowflake.py --step integration
  python scripts/bootstrap_snowflake.py --step snowpipe        # optional
  python scripts/bootstrap_snowflake.py --step cost            # optional

Runs as ACCOUNTADMIN (the SQL files switch to LAKEHOUSE_ROLE where appropriate).
"""
from __future__ import annotations

import argparse
import io
import os
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from snowflake.connector.util_text import split_statements  # noqa: E402

from ingestion import snowflake_utils  # noqa: E402

SQL_DIR = Path(__file__).resolve().parent.parent / "snowflake"
STEPS = {
    "account": "01_account_setup.sql",
    "raw": "02_raw_objects.sql",
    "integration": "03_storage_integration.sql",
    "snowpipe": "04_snowpipe.sql",
    "cost": "99_cost_dashboard.sql",
}
DEFAULTS = {"CREDIT_QUOTA": "10", "S3_RAW_PREFIX": "raw"}


def render(sql: str) -> str:
    def sub(match: re.Match) -> str:
        name = match.group(1)
        value = os.getenv(name, DEFAULTS.get(name))
        if value is None:
            raise SystemExit(f"Set the {name} environment variable for this step")
        return value

    return re.sub(r"\{\{(\w+)\}\}", sub, sql)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--step", choices=[*STEPS, "all"], required=True)
    args = ap.parse_args()
    steps = ["account", "raw"] if args.step == "all" else [args.step]

    conn = snowflake_utils.connect(role="ACCOUNTADMIN", warehouse=None, database=None)
    try:
        cur = conn.cursor()
        for step in steps:
            sql = render((SQL_DIR / STEPS[step]).read_text())
            print(f"--- {STEPS[step]}")
            for stmt, _ in split_statements(io.StringIO(sql), remove_comments=True):
                stmt = stmt.strip().rstrip(";")
                if stmt:
                    print("   ", stmt.splitlines()[0][:100])
                    cur.execute(stmt)
            if step == "integration":
                cur.execute("DESC INTEGRATION GH_S3_INT")
                print("\nPut these into Terraform (terraform.tfvars) and re-apply:")
                for prop, _type, value, *_ in cur.fetchall():
                    if prop in ("STORAGE_AWS_IAM_USER_ARN", "STORAGE_AWS_EXTERNAL_ID"):
                        print(f"  {prop} = {value}")
            if step == "snowpipe":
                cur.execute("SHOW PIPES LIKE 'GH_EVENTS_PIPE' IN SCHEMA GH_LAKEHOUSE.RAW")
                cols = [c[0] for c in cur.description]
                row = dict(zip(cols, cur.fetchone(), strict=False))
                print("\nSet snowflake_sqs_arn in Terraform to:", row["notification_channel"])
    finally:
        conn.close()


if __name__ == "__main__":
    main()
