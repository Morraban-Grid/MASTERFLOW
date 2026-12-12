"""Spark job entry points: Kafka -> Bronze -> Silver -> Gold (all stored in MinIO).

Usage: spark-submit jobs.py <bronze|silver|gold>
"""
import sys

from masterflow.config.settings import KafkaSettings, LakeSettings
from masterflow.spark.session import get_spark
from masterflow.spark.transformations import parse_bronze, to_gold, to_silver

DATASET = "transactions"


def run_bronze() -> None:
    spark, kafka, lake = get_spark("masterflow-bronze"), KafkaSettings(), LakeSettings()
    raw = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", kafka.bootstrap_servers)
        .option("subscribe", kafka.topic)
        .option("startingOffsets", "earliest")
        .load()
    )
    parse_bronze(raw).write.mode("overwrite").parquet(lake.path("bronze", DATASET))


def run_silver() -> None:
    spark, lake = get_spark("masterflow-silver"), LakeSettings()
    bronze = spark.read.parquet(lake.path("bronze", DATASET))
    to_silver(bronze).write.mode("overwrite").partitionBy("transaction_day").parquet(lake.path("silver", DATASET))


def run_gold() -> None:
    spark, lake = get_spark("masterflow-gold"), LakeSettings()
    silver = spark.read.parquet(lake.path("silver", DATASET))
    to_gold(silver).write.mode("overwrite").parquet(lake.path("gold", "daily_sales"))


JOBS = {"bronze": run_bronze, "silver": run_silver, "gold": run_gold}

if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in JOBS:
        raise SystemExit(f"Usage: jobs.py <{'|'.join(JOBS)}>")
    JOBS[sys.argv[1]]()
