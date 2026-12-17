"""Download hourly GH Archive dumps, validate them, and land them in S3 (idempotent)."""
from __future__ import annotations

import argparse
import gzip
import json
import logging
import os
import tempfile
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import requests
from botocore.exceptions import ClientError

from ingestion import config

log = logging.getLogger(__name__)

BASE_URL = os.getenv("GHARCHIVE_BASE_URL", "https://data.gharchive.org")
REQUIRED_KEYS = {"id", "type", "actor", "repo", "created_at"}


class MissingArchiveError(Exception):
    """The hour is not published (yet). Safe to retry later."""


@dataclass
class IngestResult:
    hour: str
    key: str
    rows: int
    size_bytes: int
    status: str  # "uploaded" | "skipped"

    def as_dict(self) -> dict:
        return asdict(self)


def to_utc_hour(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).replace(minute=0, second=0, microsecond=0)


def archive_url(hour: datetime) -> str:
    # GH Archive file names do NOT zero-pad the hour: 2024-01-01-0.json.gz ... 2024-01-01-23.json.gz
    return f"{BASE_URL}/{hour:%Y-%m-%d}-{hour.hour}.json.gz"


def s3_key(hour: datetime, prefix: str = "raw") -> str:
    return (
        f"{prefix}/year={hour:%Y}/month={hour:%m}/day={hour:%d}/hour={hour:%H}/"
        f"{hour:%Y-%m-%d}-{hour.hour}.json.gz"
    )


def download(url: str, dest: Path, timeout: int = 60) -> int:
    with requests.get(url, stream=True, timeout=timeout) as resp:
        if resp.status_code == 404:
            raise MissingArchiveError(f"{url} not published yet")
        resp.raise_for_status()
        size = 0
        with open(dest, "wb") as fh:
            for chunk in resp.iter_content(chunk_size=1024 * 1024):
                fh.write(chunk)
                size += len(chunk)
    return size


def validate_archive(path: Path, sample_every: int = 1000) -> int:
    """Return the row count; raise ValueError for corrupt / empty / malformed files."""
    rows = 0
    try:
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            for line in fh:
                if not line.strip():
                    continue
                rows += 1
                if rows <= 50 or rows % sample_every == 0:
                    try:
                        event = json.loads(line)
                    except json.JSONDecodeError as exc:
                        raise ValueError(f"Invalid JSON on line {rows}: {exc}") from exc
                    missing = REQUIRED_KEYS - event.keys()
                    if missing:
                        raise ValueError(f"Line {rows} is missing keys: {sorted(missing)}")
    except (EOFError, OSError) as exc:  # truncated or non-gzip data
        raise ValueError(f"Corrupt gzip file: {exc}") from exc
    if rows == 0:
        raise ValueError("Archive is empty")
    return rows


def _existing_row_count(s3, bucket: str, key: str) -> tuple[bool, int]:
    try:
        head = s3.head_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in {"404", "NoSuchKey", "NotFound"}:
            return False, 0
        raise
    return True, int(head.get("Metadata", {}).get("row_count", 0))


def ingest_hour(
    hour: datetime,
    bucket: str | None = None,
    prefix: str | None = None,
    s3_client=None,
    force: bool = False,
) -> IngestResult:
    """Download -> validate -> upload one hour. Re-running is a no-op unless force=True."""
    import boto3  # imported lazily so unit tests do not need AWS config

    hour = to_utc_hour(hour)
    bucket = bucket or config.s3_bucket()
    prefix = prefix or config.s3_prefix()
    s3 = s3_client or boto3.client("s3")
    key = s3_key(hour, prefix)

    exists, rows = _existing_row_count(s3, bucket, key)
    if exists and not force:
        log.info("skip %s (already in s3://%s/%s)", hour.isoformat(), bucket, key)
        return IngestResult(hour.isoformat(), key, rows, 0, "skipped")

    url = archive_url(hour)
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "events.json.gz"
        size = download(url, path)
        rows = validate_archive(path)
        s3.upload_file(
            str(path),
            bucket,
            key,
            ExtraArgs={"Metadata": {"row_count": str(rows), "source_url": url}},
        )
    log.info("uploaded %s rows=%s bytes=%s -> s3://%s/%s", hour.isoformat(), rows, size, bucket, key)
    return IngestResult(hour.isoformat(), key, rows, size, "uploaded")


def hour_range(start: datetime, end: datetime):
    cur, end = to_utc_hour(start), to_utc_hour(end)
    while cur <= end:
        yield cur
        cur += timedelta(hours=1)


def ingest_range(start: datetime, end: datetime, **kwargs) -> list[IngestResult]:
    results = []
    for hour in hour_range(start, end):
        try:
            results.append(ingest_hour(hour, **kwargs))
        except MissingArchiveError as exc:
            log.warning("%s", exc)
    return results


def _parse(value: str) -> datetime:
    return to_utc_hour(datetime.fromisoformat(value))


def main() -> None:
    parser = argparse.ArgumentParser(description="Land GH Archive hours in S3")
    parser.add_argument("--start", required=True, help="ISO hour, e.g. 2024-01-01T00")
    parser.add_argument("--end", required=True, help="ISO hour (inclusive)")
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    results = ingest_range(_parse(args.start), _parse(args.end), force=args.force)
    print(json.dumps([r.as_dict() for r in results], indent=2))


if __name__ == "__main__":
    main()
