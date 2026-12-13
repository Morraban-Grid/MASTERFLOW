"""Gold layer: business-ready aggregates in MinIO, published to PostgreSQL (spec 004)."""
from dataclasses import dataclass
from typing import Callable, Protocol

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from masterflow.metadata.lineage import Edge, lineage_for
from masterflow.quality.expectations import gold_daily_sales_suite, gold_reconciliation_suite
from masterflow.utils.logging import bind_log_context, get_logger

logger = get_logger(__name__)

RECONCILIATION_TOLERANCE = 0.01  # Silver totals have 2 decimals; allow float noise only


def build_daily_sales(silver: DataFrame) -> DataFrame:
    """Daily sales per category and store (grain: transaction_day x product_category x store_location)."""
    return silver.groupBy("transaction_day", "product_category", "store_location").agg(
        F.count("*").alias("transactions"),
        F.sum("quantity").cast("long").alias("units_sold"),
        F.round(F.sum("total_amount"), 2).alias("revenue"),
        F.round(F.avg("total_amount"), 2).alias("avg_ticket"),
    )


def build_customer_summary(silver: DataFrame) -> DataFrame:
    """Lifetime summary per customer (grain: customer_id)."""
    return silver.groupBy("customer_id").agg(
        F.count("*").alias("orders"),
        F.round(F.sum("total_amount"), 2).alias("lifetime_revenue"),
        F.min("transaction_day").alias("first_order_date"),
        F.max("transaction_day").alias("last_order_date"),
    )


def reconciliation_frame(silver: DataFrame, daily_sales: DataFrame) -> DataFrame:
    """One row per day with `abs_diff` = |Silver total - Gold revenue| (GLD-02)."""
    expected = silver.groupBy("transaction_day").agg(F.sum("total_amount").alias("silver_total"))
    actual = daily_sales.groupBy("transaction_day").agg(F.sum("revenue").alias("gold_total"))
    joined = expected.join(actual, "transaction_day", "full_outer").fillna(0.0, ["silver_total", "gold_total"])
    return joined.withColumn("abs_diff", F.abs(F.col("silver_total") - F.col("gold_total")))


def reconcile_daily_sales(silver: DataFrame, daily_sales: DataFrame) -> list:
    """GLD-02: return the days whose Gold revenue differs from the Silver total."""
    bad = reconciliation_frame(silver, daily_sales).filter(F.col("abs_diff") > RECONCILIATION_TOLERANCE)
    return sorted(r.transaction_day for r in bad.collect())


class LayerStore(Protocol):
    def get_watermark(self, layer: str) -> int: ...
    def start_run(self, layer: str) -> int: ...
    def complete_layer_run(self, run_id: int, rows_in: int, rows_out: int, rows_rejected: int,
                           rows_duplicates: int = 0, watermark: int | None = None,
                           lineage: list[Edge] | None = None) -> None: ...
    def fail_run(self, run_id: int) -> None: ...


class GoldPublisher(Protocol):
    def upsert_daily_sales(self, rows: list[dict]) -> None: ...
    def upsert_customer_summary(self, rows: list[dict]) -> None: ...


@dataclass(frozen=True)
class GoldResult:
    run_id: int
    days_recomputed: int
    daily_rows: int
    customer_rows: int


def run_gold_incremental(
    spark: SparkSession, *, store: LayerStore, publisher: GoldPublisher, silver_path: str, gold_path: str,
    quality: Callable[[int, list], object] | None = None,
) -> GoldResult:
    """Rebuild Gold for the transaction days touched by new Silver rows, then publish it.

    - daily_sales: every affected day is recomputed from all of its Silver rows (late data safe).
    - customer_summary: fully recomputed (a cheap aggregation by customer).
    Every step is deterministic and idempotent, so a retry after a failure converges to the same state.
    """
    watermark = store.get_watermark("gold")
    run_id = store.start_run("gold")
    unbind_log_context = bind_log_context(run_id=run_id, layer="gold")
    try:
        try:
            silver = spark.read.parquet(silver_path)
        except AnalysisException:
            silver = None
        new = silver.filter(F.col("silver_run_id") > watermark) if silver is not None else None
        rows_in = new.count() if new is not None else 0
        if not rows_in:
            logger.info("Gold run %s: no new Silver rows", run_id)
            store.complete_layer_run(run_id, 0, 0, 0, 0, watermark=None, lineage=lineage_for("gold"))
            return GoldResult(run_id, 0, 0, 0)

        new_watermark = new.agg(F.max("silver_run_id")).collect()[0][0]
        days = [r.transaction_day for r in new.select("transaction_day").distinct().collect()]

        affected = silver.filter(F.col("transaction_day").isin(days))
        daily = build_daily_sales(affected).cache()
        if quality is not None:  # spec 010: raises before anything is written or published
            quality(run_id, [gold_daily_sales_suite(daily),
                             gold_reconciliation_suite(reconciliation_frame(affected, daily),
                                                       RECONCILIATION_TOLERANCE)])
        mismatches = reconcile_daily_sales(affected, daily)
        if mismatches:
            raise ValueError(f"Gold reconciliation with Silver failed for days: {mismatches}")
        customers = build_customer_summary(silver).cache()

        (daily.write.mode("overwrite").option("partitionOverwriteMode", "dynamic")
         .partitionBy("transaction_day").parquet(f"{gold_path}/daily_sales"))
        customers.write.mode("overwrite").parquet(f"{gold_path}/customer_summary")

        daily_rows = [r.asDict() for r in daily.collect()]
        customer_rows = [r.asDict() for r in customers.collect()]
        publisher.upsert_daily_sales(daily_rows)
        publisher.upsert_customer_summary(customer_rows)

        store.complete_layer_run(run_id, rows_in, len(daily_rows), 0, 0,
                                 watermark=new_watermark, lineage=lineage_for("gold"))
        logger.info("Gold run %s: days=%d daily_rows=%d customers=%d",
                    run_id, len(days), len(daily_rows), len(customer_rows))
        return GoldResult(run_id, len(days), len(daily_rows), len(customer_rows))
    except Exception:
        store.fail_run(run_id)
        raise
    finally:
        unbind_log_context()
