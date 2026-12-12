"""Centralized, environment-driven configuration."""
import os
from dataclasses import dataclass, field


@dataclass(frozen=True)
class DatabaseSettings:
    """Database names, schemas and tables used by the batch ETL."""

    # Source database (retail_raw)
    retail_db_name: str = "retail_raw"
    retail_schema: str = "public"
    retail_table: str = "transactions_raw"

    # Target database (masterflow_db)
    masterflow_db_name: str = "masterflow_db"
    masterflow_schema: str = "public"
    masterflow_table: str = "cleaned_transactions"


@dataclass(frozen=True)
class LakeSettings:
    """MinIO (S3-compatible) data lake settings for the Medallion layers."""

    endpoint: str = field(default_factory=lambda: os.getenv("MINIO_ENDPOINT", "http://localhost:9000"))
    access_key: str = field(default_factory=lambda: os.getenv("MINIO_ROOT_USER", ""))
    secret_key: str = field(default_factory=lambda: os.getenv("MINIO_ROOT_PASSWORD", ""))
    bronze_bucket: str = "bronze"
    silver_bucket: str = "silver"
    gold_bucket: str = "gold"

    def path(self, layer: str, dataset: str) -> str:
        """Return the s3a:// path of a dataset inside a Medallion layer."""
        if layer not in {"bronze", "silver", "gold"}:
            raise ValueError(f"Unknown Medallion layer: {layer}")
        return f"s3a://{getattr(self, layer + '_bucket')}/{dataset}"


@dataclass(frozen=True)
class KafkaSettings:
    """Kafka connection settings."""

    bootstrap_servers: str = field(default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    topic: str = field(default_factory=lambda: os.getenv("KAFKA_TOPIC", "retail.transactions"))
