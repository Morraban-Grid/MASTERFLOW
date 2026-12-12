"""Pure DataFrame transformations for the Gold layer (easy to unit test)."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def to_gold(silver: DataFrame) -> DataFrame:
    """Aggregate Silver data into daily sales per category and store (business-ready)."""
    return silver.groupBy("transaction_day", "product_category", "store_location").agg(
        F.count("*").alias("transactions"),
        F.sum("quantity").alias("units_sold"),
        F.round(F.sum("total_amount"), 2).alias("revenue"),
        F.round(F.avg("total_amount"), 2).alias("avg_ticket"),
    )
