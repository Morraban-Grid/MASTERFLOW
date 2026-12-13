"""Silver layer: validated, deduplicated, business-correct transactions (spec 003)."""
from dataclasses import dataclass
from typing import Callable, Protocol

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from masterflow.metadata.lineage import Edge, lineage_for
from masterflow.quality.expectations import silver_suite
from masterflow.rules import transactions as rules
from masterflow.utils.logging import bind_log_context, get_logger

logger = get_logger(__name__)

EVENT_COLUMNS = ["event_id", "customer_id", "product_id", "product_category", "quantity", "price",
                 "discount_applied", "payment_method", "store_location", "transaction_date"]
SILVER_COLUMNS = EVENT_COLUMNS + ["total_amount", "transaction_day", "kafka_partition", "kafka_offset",
                                  "kafka_timestamp", "bronze_run_id", "silver_run_id"]


def _reject_rule() -> F.Column:
    """First violated rule, in precedence order (null when the record is valid)."""
    missing = F.lit(False)
    for field in rules.MANDATORY_FIELDS:
        missing = missing | F.col(field).isNull()
    return (
        F.when(missing, rules.R4_MANDATORY_FIELDS)
        .when(~(F.col("quantity") > 0) | F.col("quantity").isNull(), rules.R1_QUANTITY_POSITIVE)
        .when(~(F.col("price") > 0) | F.col("price").isNull(), rules.R2_PRICE_POSITIVE)
        .when(
            ~F.col("discount_applied").between(rules.MIN_DISCOUNT, rules.MAX_DISCOUNT)
            | F.col("discount_applied").isNull(),
            rules.R3_DISCOUNT_IN_RANGE,
        )
    )


def apply_rules(bronze: DataFrame, run_id: int) -> tuple[DataFrame, DataFrame]:
    """Split Bronze rows into (valid, rejected) applying SLV-R1..R5. Records are never corrected."""
    flagged = bronze.withColumn("reject_rule", _reject_rule())

    rejected = (
        flagged.filter(F.col("reject_rule").isNotNull())
        .withColumnRenamed("run_id", "bronze_run_id")
        .withColumn("silver_run_id", F.lit(run_id).cast("long"))
    )
    valid = (
        flagged.filter(F.col("reject_rule").isNull())
        .withColumn(
            "total_amount",
            F.round(F.col("quantity") * F.col("price") * (1 - F.col("discount_applied") / 100),
                    rules.AMOUNT_DECIMALS),
        )
        .withColumn("transaction_day", F.to_date("transaction_date"))
        .withColumnRenamed("run_id", "bronze_run_id")
        .withColumn("silver_run_id", F.lit(run_id).cast("long"))
        .select(*SILVER_COLUMNS)
    )
    return valid, rejected


def dedupe_batch(valid: DataFrame) -> DataFrame:
    """SLV-R6: collapse duplicate event_ids, keeping the earliest Kafka record."""
    order = Window.partitionBy("event_id").orderBy("kafka_timestamp", "kafka_partition", "kafka_offset")
    return valid.withColumn("_rn", F.row_number().over(order)).filter("_rn = 1").drop("_rn")


def _read_or_none(spark: SparkSession, path: str) -> DataFrame | None:
    try:
        return spark.read.option("mergeSchema", "true").parquet(path)  # Bronze files may predate `source`
    except AnalysisException:
        return None


class LayerStore(Protocol):
    def get_watermark(self, layer: str) -> int: ...
    def start_run(self, layer: str) -> int: ...
    def complete_layer_run(self, run_id: int, rows_in: int, rows_out: int, rows_rejected: int,
                           rows_duplicates: int = 0, watermark: int | None = None,
                           lineage: list[Edge] | None = None) -> None: ...
    def fail_run(self, run_id: int) -> None: ...


@dataclass(frozen=True)
class SilverResult:
    run_id: int
    rows_in: int
    rows_out: int
    rows_rejected: int
    rows_duplicates: int


def run_silver_incremental(
    spark: SparkSession, *, store: LayerStore, bronze_path: str, silver_path: str, rejected_path: str,
    quality: Callable[[int, list], object] | None = None,
) -> SilverResult:
    """Process Bronze runs newer than the watermark and merge them into Silver idempotently.

    `quality(run_id, suites)` (spec 010) validates the new rows before they are written; it raises to fail the run.

    Re-processing the same Bronze rows (e.g. a retry after a crash) never duplicates data:
    valid rows are merged by `event_id` and rejected rows by `(partition, offset)`.
    """
    watermark = store.get_watermark("silver")
    run_id = store.start_run("silver")
    unbind_log_context = bind_log_context(run_id=run_id, layer="silver")
    try:
        bronze = _read_or_none(spark, bronze_path)
        new = bronze.filter(F.col("run_id") > watermark).cache() if bronze is not None else None
        rows_in = new.count() if new is not None else 0
        if not rows_in:
            logger.info("Silver run %s: no new Bronze rows", run_id)
            store.complete_layer_run(run_id, 0, 0, 0, 0, watermark=None, lineage=lineage_for("silver"))
            return SilverResult(run_id, 0, 0, 0, 0)

        new_watermark = new.agg(F.max("run_id")).collect()[0][0]
        valid, rejected = apply_rules(new, run_id)
        valid_before = valid.count()

        deduped = dedupe_batch(valid)
        existing = _read_or_none(spark, silver_path)
        if existing is not None:
            deduped = deduped.join(existing.select("event_id").distinct(), on="event_id", how="left_anti")
        deduped = deduped.cache()

        existing_rejected = _read_or_none(spark, rejected_path)
        if existing_rejected is not None:
            rejected = rejected.join(
                existing_rejected.select("kafka_partition", "kafka_offset"),
                on=["kafka_partition", "kafka_offset"], how="left_anti",
            )
        rejected = rejected.cache()

        rows_out = deduped.count()
        if quality is not None and rows_out:
            quality(run_id, [silver_suite(deduped)])  # spec 010: raises before anything is written
        rows_duplicates = valid_before - rows_out
        rows_rejected = new.count() - valid_before  # rejected rows of this batch, even if already stored

        if rows_out:
            deduped.write.mode("append").partitionBy("transaction_day").parquet(silver_path)
        if rejected.count():
            rejected.write.mode("append").parquet(rejected_path)

        store.complete_layer_run(run_id, rows_in, rows_out, rows_rejected, rows_duplicates,
                                 watermark=new_watermark, lineage=lineage_for("silver"))
        logger.info("Silver run %s: in=%d out=%d rejected=%d duplicates=%d",
                    run_id, rows_in, rows_out, rows_rejected, rows_duplicates)
        return SilverResult(run_id, rows_in, rows_out, rows_rejected, rows_duplicates)
    except Exception:
        store.fail_run(run_id)
        raise
    finally:
        unbind_log_context()
