"""Bronze layer: incremental, append-only, typed copy of raw Kafka events (spec 002)."""
from dataclasses import dataclass
from typing import Callable, Protocol

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import MapType, StringType
from pyspark.sql.utils import AnalysisException

from masterflow.metadata.lineage import Edge, lineage_for
from masterflow.spark.offsets import OffsetRanges, compute_offset_ranges
from masterflow.utils.logging import bind_log_context, get_logger

logger = get_logger(__name__)

INT_FIELDS = ("customer_id", "quantity")
DOUBLE_FIELDS = ("price", "discount_applied")
STRING_FIELDS = ("event_id", "product_id", "product_category", "payment_method", "store_location")
TIMESTAMP_FIELDS = ("transaction_date",)
EVENT_FIELDS = ("event_id", "customer_id", "product_id", "product_category", "quantity", "price",
                "discount_applied", "payment_method", "store_location", "transaction_date")

_INT_PATTERN = r"^-?\d+$"


def _typed(field: str) -> F.Column:
    """Cast a string field of the parsed JSON map to its contract type (null if it does not fit)."""
    raw = F.col("fields")[field]
    if field in INT_FIELDS:
        return F.when(raw.rlike(_INT_PATTERN), raw.cast("int"))
    if field in DOUBLE_FIELDS:
        return raw.cast("double")
    if field in TIMESTAMP_FIELDS:
        return raw.cast("timestamp")
    return raw


def parse_bronze(raw: DataFrame, run_id: int, source: str = "kafka") -> tuple[DataFrame, DataFrame]:
    """Split raw Kafka records (binary `value`) into (valid, quarantine) DataFrames.

    Nothing is dropped (BRZ-04): unparseable JSON is quarantined as `invalid_json`, and
    parsed events with a missing or wrongly typed required field as `schema_violation`.
    Only typing is checked here; business rules belong to Silver.
    """
    base = raw.select(
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("value").cast("string").alias("raw_payload"),
    )
    parsed = (
        base.withColumn("fields", F.from_json("raw_payload", MapType(StringType(), StringType())))
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("ingestion_date", F.to_date("ingested_at"))
        .withColumn("run_id", F.lit(run_id).cast("long"))
        .withColumn("source", F.lit(source))
    )
    typed = parsed.select("*", *[_typed(f).alias(f) for f in EVENT_FIELDS])

    any_missing = F.lit(False)
    for field in EVENT_FIELDS:
        any_missing = any_missing | F.col(field).isNull()
    if STRING_FIELDS:
        any_empty = F.lit(False)
        for field in STRING_FIELDS:
            any_empty = any_empty | (F.col(field) == "")
        any_missing = any_missing | any_empty

    meta = ["kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp", "ingested_at", "ingestion_date", "run_id", "source"]

    valid = typed.filter(F.col("fields").isNotNull() & ~any_missing).select(*EVENT_FIELDS, *meta)
    quarantine = (
        typed.filter(F.col("fields").isNull() | any_missing)
        .withColumn("error_reason", F.when(F.col("fields").isNull(), "invalid_json").otherwise("schema_violation"))
        .select("kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp", "raw_payload",
                "error_reason", "ingested_at", "ingestion_date", "run_id", "source")
    )
    return valid, quarantine


def drop_already_ingested(batch: DataFrame, existing: DataFrame) -> DataFrame:
    """Remove rows already present in Bronze, matched on (partition, offset) (BRZ-06)."""
    keys = existing.select("kafka_partition", "kafka_offset")
    return batch.join(keys, on=["kafka_partition", "kafka_offset"], how="left_anti")


class LayerStore(Protocol):
    def start_run(self, layer: str) -> int: ...
    def complete_layer_run(self, run_id: int, rows_in: int, rows_out: int, rows_rejected: int,
                           rows_duplicates: int = 0, watermark: int | None = None,
                           lineage: list[Edge] | None = None) -> None: ...
    def fail_run(self, run_id: int) -> None: ...


class OffsetStore(Protocol):
    def get_committed(self, topic: str) -> dict[int, int]: ...
    def start_run(self, layer: str) -> int: ...
    def complete_run(self, run_id: int, topic: str, new_offsets: dict[int, int],
                     rows_in: int, rows_out: int, rows_rejected: int,
                     lineage: list[Edge] | None = None) -> None: ...
    def fail_run(self, run_id: int) -> None: ...


@dataclass(frozen=True)
class BronzeResult:
    run_id: int
    rows_in: int
    rows_out: int
    rows_rejected: int


def _read_existing(spark: SparkSession, path: str, min_offsets: OffsetRanges) -> DataFrame | None:
    try:
        existing = spark.read.parquet(path)
    except AnalysisException:
        return None
    lowest = min(start for start, _ in min_offsets.values())
    return existing.filter(F.col("kafka_offset") >= lowest)


def run_bronze_incremental(
    spark: SparkSession,
    *,
    source: Callable[[OffsetRanges], DataFrame],
    latest_offsets: Callable[[], dict[int, int]],
    store: OffsetStore,
    topic: str,
    bronze_path: str,
    quarantine_path: str,
) -> BronzeResult:
    """Ingest the Kafka offsets not yet committed and append them to Bronze.

    Offsets are committed only after both writes succeed (at-least-once); re-delivered
    ranges are de-duplicated on (partition, offset), so retries never duplicate rows.
    """
    ranges = compute_offset_ranges(store.get_committed(topic), latest_offsets())
    run_id = store.start_run("bronze")
    unbind_log_context = bind_log_context(run_id=run_id, layer="bronze")
    try:
        if not ranges:
            logger.info("Bronze run %s: no new offsets", run_id)
            store.complete_run(run_id, topic, {}, 0, 0, 0, lineage=lineage_for("bronze"))
            return BronzeResult(run_id, 0, 0, 0)

        raw = source(ranges).cache()
        rows_in = raw.count()
        valid, quarantine = parse_bronze(raw, run_id)

        existing = _read_existing(spark, bronze_path, ranges)
        if existing is not None:
            valid = drop_already_ingested(valid, existing)
            quarantine = quarantine.join(
                existing.select("kafka_partition", "kafka_offset"),
                on=["kafka_partition", "kafka_offset"], how="left_anti",
            )
        valid, quarantine = valid.cache(), quarantine.cache()
        rows_out, rows_rejected = valid.count(), quarantine.count()

        if rows_out:
            valid.write.mode("append").partitionBy("ingestion_date").parquet(bronze_path)
        if rows_rejected:
            quarantine.write.mode("append").partitionBy("ingestion_date").parquet(quarantine_path)

        new_offsets = {p: end - 1 for p, (_, end) in ranges.items()}
        store.complete_run(run_id, topic, new_offsets, rows_in, rows_out, rows_rejected,
                           lineage=lineage_for("bronze"))
        logger.info("Bronze run %s: in=%d out=%d rejected=%d", run_id, rows_in, rows_out, rows_rejected)
        return BronzeResult(run_id, rows_in, rows_out, rows_rejected)
    except Exception:
        store.fail_run(run_id)
        raise
    finally:
        unbind_log_context()
