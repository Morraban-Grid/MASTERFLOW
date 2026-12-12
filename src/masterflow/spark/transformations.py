"""Pure DataFrame transformations for the Silver and Gold layers (easy to unit test)."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType, TimestampType

# Schema of the JSON events published by the Go producer
EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("customer_id", IntegerType()),
        StructField("product_id", StringType()),
        StructField("product_category", StringType()),
        StructField("quantity", IntegerType()),
        StructField("price", DoubleType()),
        StructField("discount_applied", DoubleType()),
        StructField("payment_method", StringType()),
        StructField("store_location", StringType()),
        StructField("transaction_date", TimestampType()),
    ]
)


def parse_bronze(raw: DataFrame) -> DataFrame:
    """Parse raw Kafka records (binary `value`) into typed columns, keeping Kafka metadata."""
    return (
        raw.select(
            F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("event"),
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
        .select("event.*", "topic", "partition", "offset", "kafka_timestamp")
        .withColumn("ingested_at", F.current_timestamp())
    )


def to_silver(bronze: DataFrame) -> DataFrame:
    """Clean Bronze data: drop invalid rows, deduplicate and compute the total amount."""
    cleaned = (
        bronze.dropna(subset=["event_id", "customer_id", "product_id", "transaction_date", "quantity", "price"])
        .filter((F.col("quantity") > 0) & (F.col("price") > 0))
        .withColumn(
            "discount_applied",
            F.when(F.col("discount_applied").between(0, 100), F.col("discount_applied")).otherwise(F.lit(0.0)),
        )
        .dropDuplicates(["event_id"])
    )
    return cleaned.withColumn(
        "total_amount",
        F.round(F.col("quantity") * F.col("price") * (1 - F.col("discount_applied") / 100), 2),
    ).withColumn("transaction_day", F.to_date("transaction_date"))


def to_gold(silver: DataFrame) -> DataFrame:
    """Aggregate Silver data into daily sales per category and store (business-ready)."""
    return silver.groupBy("transaction_day", "product_category", "store_location").agg(
        F.count("*").alias("transactions"),
        F.sum("quantity").alias("units_sold"),
        F.round(F.sum("total_amount"), 2).alias("revenue"),
        F.round(F.avg("total_amount"), 2).alias("avg_ticket"),
    )
