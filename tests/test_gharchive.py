import gzip
import json
from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

from ingestion import gharchive


def _write_gz(path, events):
    with gzip.open(path, "wt", encoding="utf-8") as fh:
        for e in events:
            fh.write(json.dumps(e) + "\n")


def _event(i=1):
    return {"id": str(i), "type": "PushEvent", "actor": {"id": 1}, "repo": {"id": 2}, "created_at": "2024-01-01T00:00:00Z"}


def test_url_does_not_zero_pad_hour():
    assert gharchive.archive_url(datetime(2024, 1, 1, 5, tzinfo=UTC)).endswith("/2024-01-01-5.json.gz")
    assert gharchive.archive_url(datetime(2024, 1, 1, 23, tzinfo=UTC)).endswith("/2024-01-01-23.json.gz")


def test_s3_key_is_hive_partitioned():
    key = gharchive.s3_key(datetime(2024, 3, 9, 7, tzinfo=UTC), "raw")
    assert key == "raw/year=2024/month=03/day=09/hour=07/2024-03-09-7.json.gz"


def test_validate_counts_rows(tmp_path):
    p = tmp_path / "a.json.gz"
    _write_gz(p, [_event(i) for i in range(10)])
    assert gharchive.validate_archive(p) == 10


def test_validate_rejects_bad_files(tmp_path):
    empty = tmp_path / "empty.json.gz"
    _write_gz(empty, [])
    with pytest.raises(ValueError):
        gharchive.validate_archive(empty)

    missing_keys = tmp_path / "mk.json.gz"
    _write_gz(missing_keys, [{"id": "1"}])
    with pytest.raises(ValueError):
        gharchive.validate_archive(missing_keys)

    not_gz = tmp_path / "x.json.gz"
    not_gz.write_text("hello")
    with pytest.raises(ValueError):
        gharchive.validate_archive(not_gz)


def test_ingest_skips_when_object_exists():
    s3 = MagicMock()
    s3.head_object.return_value = {"Metadata": {"row_count": "42"}}
    res = gharchive.ingest_hour(datetime(2024, 1, 1, 1, tzinfo=UTC), bucket="b", prefix="raw", s3_client=s3)
    assert res.status == "skipped" and res.rows == 42
    s3.upload_file.assert_not_called()


def test_ingest_uploads_when_missing(monkeypatch, tmp_path):
    s3 = MagicMock()
    s3.head_object.side_effect = ClientError({"Error": {"Code": "404"}}, "HeadObject")

    def fake_download(url, dest, timeout=60):
        _write_gz(dest, [_event(i) for i in range(5)])
        return dest.stat().st_size

    monkeypatch.setattr(gharchive, "download", fake_download)
    res = gharchive.ingest_hour(datetime(2024, 1, 1, 1, tzinfo=UTC), bucket="b", prefix="raw", s3_client=s3)
    assert res.status == "uploaded" and res.rows == 5
    assert s3.upload_file.call_args.kwargs["ExtraArgs"]["Metadata"]["row_count"] == "5"


def test_missing_archive_propagates(monkeypatch):
    s3 = MagicMock()
    s3.head_object.side_effect = ClientError({"Error": {"Code": "404"}}, "HeadObject")

    def boom(url, dest, timeout=60):
        raise gharchive.MissingArchiveError("nope")

    monkeypatch.setattr(gharchive, "download", boom)
    with pytest.raises(gharchive.MissingArchiveError):
        gharchive.ingest_hour(datetime(2024, 1, 1, 1, tzinfo=UTC), bucket="b", prefix="raw", s3_client=s3)
