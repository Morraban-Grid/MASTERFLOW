"""SparkSession factory configured for the MinIO (S3A) data lake."""
from pyspark.sql import SparkSession

from masterflow.config.settings import LakeSettings


def get_spark(app_name: str) -> SparkSession:
    lake = LakeSettings()
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.hadoop.fs.s3a.endpoint", lake.endpoint)
        .config("spark.hadoop.fs.s3a.access.key", lake.access_key)
        .config("spark.hadoop.fs.s3a.secret.key", lake.secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )
