"""Central configuration, read from environment variables (see .env.example)."""
from __future__ import annotations

import os


def env(name: str, default: str | None = None, required: bool = False) -> str | None:
    value = os.getenv(name, default)
    if required and not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def s3_bucket() -> str:
    return env("S3_BUCKET", required=True)  # type: ignore[return-value]


def s3_prefix() -> str:
    return (env("S3_RAW_PREFIX", "raw") or "raw").strip("/")


def load_mode() -> str:
    """'copy' = pipeline runs COPY INTO itself; 'snowpipe' = Snowpipe auto-ingests from S3 events."""
    return (env("LOAD_MODE", "copy") or "copy").lower()


def database() -> str:
    return env("SNOWFLAKE_DATABASE", "GH_LAKEHOUSE") or "GH_LAKEHOUSE"
