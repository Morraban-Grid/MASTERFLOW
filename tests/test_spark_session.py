"""Fail-fast S3A configuration: a storage outage must surface in seconds, not after ~20 retries."""
import pytest

pytest.importorskip("pyspark")

from masterflow.spark.session import s3a_options  # noqa: E402


def test_s3a_points_to_the_configured_endpoint_with_path_style(monkeypatch):
    monkeypatch.setenv("MINIO_ENDPOINT", "http://minio:9000")
    opts = s3a_options()
    assert opts["spark.hadoop.fs.s3a.endpoint"] == "http://minio:9000"
    assert opts["spark.hadoop.fs.s3a.path.style.access"] == "true"


def test_s3a_fails_fast_by_default(monkeypatch):
    monkeypatch.delenv("S3A_MAX_ATTEMPTS", raising=False)
    opts = s3a_options()
    assert int(opts["spark.hadoop.fs.s3a.attempts.maximum"]) <= 3
    assert int(opts["spark.hadoop.fs.s3a.retry.limit"]) <= 3
    assert int(opts["spark.hadoop.fs.s3a.connection.establish.timeout"]) <= 10000


def test_s3a_attempts_are_configurable_and_validated(monkeypatch):
    monkeypatch.setenv("S3A_MAX_ATTEMPTS", "5")
    assert s3a_options()["spark.hadoop.fs.s3a.attempts.maximum"] == "5"
    monkeypatch.setenv("S3A_MAX_ATTEMPTS", "abc")
    assert s3a_options()["spark.hadoop.fs.s3a.attempts.maximum"] == "3"
