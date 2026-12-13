"""SparkSession factory configured for the MinIO (S3A) data lake."""
import os

from pyspark.sql import SparkSession

from masterflow.config.settings import LakeSettings

DEFAULT_S3A_ATTEMPTS = 3


def _s3a_attempts() -> str:
    try:
        value = int(os.getenv("S3A_MAX_ATTEMPTS", DEFAULT_S3A_ATTEMPTS))
    except ValueError:
        return str(DEFAULT_S3A_ATTEMPTS)
    return str(value if value > 0 else DEFAULT_S3A_ATTEMPTS)


def s3a_options() -> dict[str, str]:
    """Hadoop S3A options for MinIO (no secrets), tuned to fail fast.

    The S3A defaults retry ~20 times with growing waits, so a storage outage would hang a job
    for many minutes. A few attempts are enough; Prefect handles the task-level retry.
    """
    attempts = _s3a_attempts()
    return {
        "spark.hadoop.fs.s3a.endpoint": LakeSettings().endpoint,
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.attempts.maximum": attempts,
        "spark.hadoop.fs.s3a.retry.limit": attempts,
        "spark.hadoop.fs.s3a.retry.interval": "500ms",
        "spark.hadoop.fs.s3a.connection.establish.timeout": "5000",
    }


def get_spark(app_name: str) -> SparkSession:
    lake = LakeSettings()
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.hadoop.fs.s3a.access.key", lake.access_key)
        .config("spark.hadoop.fs.s3a.secret.key", lake.secret_key)
    )
    for key, value in s3a_options().items():
        builder = builder.config(key, value)
    return builder.getOrCreate()
