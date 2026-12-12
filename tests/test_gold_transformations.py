"""GLD-AC1 / GLD-AC2: Gold aggregations and reconciliation with Silver."""
import random
from datetime import date

import pytest

pytest.importorskip("pyspark")

from masterflow.spark.gold import build_customer_summary, build_daily_sales, reconcile_daily_sales  # noqa: E402

SILVER_SCHEMA = (
    "event_id string, customer_id int, product_category string, store_location string, "
    "quantity int, total_amount double, transaction_day date, silver_run_id long"
)
D1, D2 = date(2026, 12, 10), date(2026, 12, 11)


def _silver(spark, rows):
    return spark.createDataFrame(rows, SILVER_SCHEMA)


FIXED = [
    ("e1", 1, "Toys", "Lima", 2, 180.0, D1, 1),
    ("e2", 1, "Toys", "Lima", 1, 100.0, D1, 1),
    ("e3", 2, "Toys", "Lima", 3, 30.0, D2, 1),
    ("e4", 2, "Home", "Madrid", 1, 49.99, D2, 1),
]


def test_GLD_AC1_daily_sales_has_expected_values_on_a_fixed_dataset(spark):
    rows = {(r.transaction_day, r.product_category, r.store_location): r
            for r in build_daily_sales(_silver(spark, FIXED)).collect()}
    assert len(rows) == 3

    toys_d1 = rows[(D1, "Toys", "Lima")]
    assert (toys_d1.transactions, toys_d1.units_sold) == (2, 3)
    assert toys_d1.revenue == pytest.approx(280.0) and toys_d1.avg_ticket == pytest.approx(140.0)

    home = rows[(D2, "Home", "Madrid")]
    assert (home.transactions, home.units_sold, home.revenue, home.avg_ticket) == (1, 1, 49.99, 49.99)


def test_GLD_AC1_customer_summary_has_expected_values_on_a_fixed_dataset(spark):
    rows = {r.customer_id: r for r in build_customer_summary(_silver(spark, FIXED)).collect()}
    assert set(rows) == {1, 2}
    assert (rows[1].orders, rows[1].lifetime_revenue) == (2, pytest.approx(280.0))
    assert (rows[1].first_order_date, rows[1].last_order_date) == (D1, D1)
    assert (rows[2].orders, rows[2].lifetime_revenue) == (2, pytest.approx(79.99))
    assert (rows[2].first_order_date, rows[2].last_order_date) == (D2, D2)


def test_GLD_AC1_customer_dates_span_the_whole_history(spark):
    silver = _silver(spark, [("a", 7, "Toys", "Lima", 1, 10.0, D1, 1), ("b", 7, "Toys", "Lima", 1, 20.0, D2, 1)])
    row = build_customer_summary(silver).collect()[0]
    assert (row.first_order_date, row.last_order_date) == (D1, D2)


def test_GLD_AC2_revenue_reconciles_with_silver_on_random_data(spark):
    rnd = random.Random(11)
    days = [date(2026, 12, d) for d in range(1, 8)]
    rows = [
        (f"e{i}", rnd.randint(1, 50), rnd.choice(["Toys", "Home", "Clothing"]), rnd.choice(["Lima", "Madrid", "Tokyo"]),
         rnd.randint(1, 5), round(rnd.uniform(1, 500), 2), rnd.choice(days), 1)
        for i in range(2000)
    ]
    silver = _silver(spark, rows)
    assert reconcile_daily_sales(silver, build_daily_sales(silver)) == []


def test_GLD_AC2_reconciliation_detects_a_mismatching_day(spark):
    silver = _silver(spark, FIXED)
    tampered = build_daily_sales(silver).filter("NOT (product_category = 'Home')")
    assert reconcile_daily_sales(silver, tampered) == [D2]


def test_GLD_01_output_is_deterministic(spark):
    a = sorted(tuple(r) for r in build_daily_sales(_silver(spark, FIXED)).collect())
    b = sorted(tuple(r) for r in build_daily_sales(_silver(spark, list(reversed(FIXED)))).collect())
    assert a == b
