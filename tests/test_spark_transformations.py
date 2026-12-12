from datetime import datetime

import pytest

pytest.importorskip("pyspark")

from masterflow.spark.transformations import to_gold  # noqa: E402


COLUMNS = [
    "event_id", "customer_id", "product_id", "product_category",
    "quantity", "price", "discount_applied", "store_location", "transaction_date",
]


def _row(event_id="e1", quantity=2, price=100.0, discount=10.0, category="Toys"):
    return (event_id, 1, "P1", category, quantity, price, discount, "Lima", datetime(2024, 1, 1, 10))


def test_gold_aggregates_daily_sales(spark):
    day = datetime(2024, 1, 1).date()
    silver = spark.createDataFrame(
        [("Toys", "Lima", day, 2, 180.0), ("Toys", "Lima", day, 1, 100.0)],
        "product_category string, store_location string, transaction_day date, quantity int, total_amount double",
    )
    gold = to_gold(silver).collect()

    assert len(gold) == 1
    assert gold[0].transactions == 2
    assert gold[0].units_sold == 3
    assert gold[0].revenue == 280.0
