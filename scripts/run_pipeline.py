#!/usr/bin/env python
"""Run extract -> load -> reconcile for a range of hours (backfills, GitHub Actions, local runs).

Examples:
  python scripts/run_pipeline.py --start 2024-06-01T00 --end 2024-06-01T23
  python scripts/run_pipeline.py --hours-back 3          # latest 3 available hours (idempotent)
"""
from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import UTC, datetime, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from ingestion import config, gharchive, pipeline  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start")
    ap.add_argument("--end")
    ap.add_argument("--hours-back", type=int, help="process the last N hours (after GH_LAG_HOURS)")
    ap.add_argument("--mode", choices=["copy", "snowpipe"], default=None)
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    if args.hours_back:
        lag = int(config.env("GH_LAG_HOURS", "2") or 2)
        end = datetime.now(UTC) - timedelta(hours=lag)
        start = end - timedelta(hours=args.hours_back - 1)
    elif args.start and args.end:
        start, end = datetime.fromisoformat(args.start), datetime.fromisoformat(args.end)
    else:
        ap.error("pass --hours-back or both --start and --end")

    failures = 0
    for hour in gharchive.hour_range(start, end):
        try:
            res = pipeline.process_hour(hour, args.mode)
            logging.info("done %s -> %s", hour.isoformat(), res["reconcile"])
        except gharchive.MissingArchiveError as exc:
            logging.warning("pending: %s", exc)
        except Exception:  # noqa: BLE001 - keep going, report at the end
            logging.exception("failed %s", hour.isoformat())
            failures += 1
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
