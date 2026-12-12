from datetime import datetime

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from masterflow.spark.transformations import to_gold, to_silver  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = SparkSession.builder.master("local[1]").appName("tests").getOrCreate()
    yield session
    session.stop()


COLUMNS = [
    "event_id", "customer_id", "product_id", "product_category",
    "quantity", "price", "discount_applied", "store_location", "transaction_date",
]


def _row(event_id="e1", quantity=2, price=100.0, discount=10.0, category="Toys"):
    return (event_id, 1, "P1", category, quantity, price, discount, "Lima", datetime(2024, 1, 1, 10))


def test_silver_computes_total_and_removes_invalid_and_duplicates(spark):
    bronze = spark.createDataFrame(
        [_row("e1"), _row("e1"), _row("e2", quantity=0), _row("e3", discount=150.0)], COLUMNS
    )
    result = {r.event_id: r for r in to_silver(bronze).collect()}

    assert set(result) == {"e1", "e3"}
    assert result["e1"].total_amount == 180.0
    assert result["e3"].discount_applied == 0.0  # invalid discount reset


def test_gold_aggregates_daily_sales(spark):
    bronze = spark.createDataFrame([_row("e1"), _row("e2", quantity=1, discount=0.0)], COLUMNS)
    gold = to_gold(to_silver(bronze)).collect()

    assert len(gold) == 1
    assert gold[0].transactions == 2
    assert gold[0].units_sold == 3
    assert gold[0].revenue == 280.0
