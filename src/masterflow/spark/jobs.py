"""Spark job entry points: Kafka -> Bronze -> Silver -> Gold (all stored in MinIO).

Usage: spark-submit jobs.py <bronze|batch|silver|gold>
"""
import sys

from masterflow.config.settings import KafkaSettings, LakeSettings
from masterflow.connections.postgres import get_masterflow_engine
from masterflow.metadata.store import PostgresMetadataStore
from masterflow.quality.gate import make_gate
from masterflow.spark.bronze import run_bronze_incremental
from masterflow.spark.offsets import OffsetRanges, to_spark_offsets
from masterflow.spark.session import get_spark
from masterflow.spark.silver import run_silver_incremental
from masterflow.serving.gold_publisher import PostgresGoldPublisher
from masterflow.spark.gold import run_gold_incremental

DATASET = "transactions"


def _kafka_end_offsets(spark, kafka: KafkaSettings) -> dict[int, int]:
    """Latest (end) offset per partition, read through the JVM Kafka client bundled with Spark."""
    jvm = spark._jvm
    props = jvm.java.util.Properties()
    props.put("bootstrap.servers", kafka.bootstrap_servers)
    for key in ("key.deserializer", "value.deserializer"):
        props.put(key, "org.apache.kafka.common.serialization.ByteArrayDeserializer")
    consumer = jvm.org.apache.kafka.clients.consumer.KafkaConsumer(props)
    try:
        partitions = consumer.partitionsFor(kafka.topic)
        topic_partitions = jvm.java.util.ArrayList()
        for info in partitions:
            topic_partitions.add(jvm.org.apache.kafka.common.TopicPartition(kafka.topic, info.partition()))
        ends = consumer.endOffsets(topic_partitions)
        return {tp.partition(): int(ends.get(tp)) for tp in topic_partitions}
    finally:
        consumer.close()


def _kafka_source(spark, kafka: KafkaSettings, ranges: OffsetRanges, latest: dict[int, int]):
    """Read exactly the given offset ranges from Kafka (start inclusive, end exclusive)."""
    starting, ending = to_spark_offsets(kafka.topic, ranges, latest)
    return (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", kafka.bootstrap_servers)
        .option("subscribe", kafka.topic)
        .option("startingOffsets", starting)
        .option("endingOffsets", ending)
        .load()
    )


def run_bronze() -> None:
    spark, kafka, lake = get_spark("masterflow-bronze"), KafkaSettings(), LakeSettings()
    latest = _kafka_end_offsets(spark, kafka)
    run_bronze_incremental(
        spark,
        source=lambda ranges: _kafka_source(spark, kafka, ranges, latest),
        latest_offsets=lambda: latest,
        store=PostgresMetadataStore(get_masterflow_engine()),
        topic=kafka.topic,
        bronze_path=lake.path("bronze", DATASET),
        quarantine_path=lake.path("bronze", f"_quarantine/{DATASET}"),
    )


def run_batch() -> None:
    """Ingest retail_raw.transactions_raw into Bronze as a second source (spec 008, BAT-01)."""
    from masterflow.extractors.retail_db_extractor import RetailDBExtractor
    from masterflow.spark.bronze_batch import run_bronze_batch

    spark, lake = get_spark("masterflow-batch"), LakeSettings()
    run_bronze_batch(
        spark,
        extract=RetailDBExtractor(allow_empty=True).extract,
        store=PostgresMetadataStore(get_masterflow_engine()),
        bronze_path=lake.path("bronze", DATASET),
        quarantine_path=lake.path("bronze", f"_quarantine/{DATASET}"),
    )


def run_silver() -> None:
    spark, lake = get_spark("masterflow-silver"), LakeSettings()
    store = PostgresMetadataStore(get_masterflow_engine())
    run_silver_incremental(
        spark,
        store=store,
        quality=make_gate("silver", store),
        bronze_path=lake.path("bronze", DATASET),
        silver_path=lake.path("silver", DATASET),
        rejected_path=lake.path("silver", f"_rejected/{DATASET}"),
    )


def run_gold() -> None:
    spark, lake = get_spark("masterflow-gold"), LakeSettings()
    engine = get_masterflow_engine()
    store = PostgresMetadataStore(engine)
    run_gold_incremental(
        spark,
        store=store,
        quality=make_gate("gold", store),
        publisher=PostgresGoldPublisher(engine),
        silver_path=lake.path("silver", DATASET),
        gold_path=lake.path("gold", "").rstrip("/"),
    )


JOBS = {"bronze": run_bronze, "batch": run_batch, "silver": run_silver, "gold": run_gold}

if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in JOBS:
        raise SystemExit(f"Usage: jobs.py <{'|'.join(JOBS)}>")
    JOBS[sys.argv[1]]()
