"""DQ-AC1 / DQ-AC2 / DQ-05: Great Expectations suites for Silver and Gold (spec 010)."""
import os
import subprocess
import sys
import textwrap
from datetime import datetime

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("great_expectations")

from masterflow.quality.expectations import (  # noqa: E402
    gold_daily_sales_suite,
    gold_reconciliation_suite,
    silver_suite,
)
from masterflow.quality.gate import validate  # noqa: E402
from masterflow.spark.gold import RECONCILIATION_TOLERANCE, reconciliation_frame  # noqa: E402

SILVER_SCHEMA = ("event_id string, customer_id int, product_id string, product_category string, quantity int, "
                 "price double, discount_applied double, payment_method string, store_location string, "
                 "transaction_date timestamp, total_amount double")
TS = datetime(2026, 12, 12, 10, 0, 0)


def _silver_row(event_id="e1", customer_id=1, product_id="P1", quantity=2, price=100.0, discount=10.0,
                total=None, payment="Cash", store="Lima", transaction_date=TS):
    if total is None:
        total = round(quantity * price * (1 - discount / 100), 2) if None not in (quantity, price, discount) else 0.0
    return (event_id, customer_id, product_id, "Toys", quantity, price, discount, payment, store,
            transaction_date, total)


def _failed(results):
    return sorted(r.expectation for r in results if not r.success)


def _silver_failures(spark, *rows):
    return _failed(validate(silver_suite(spark.createDataFrame(list(rows), SILVER_SCHEMA))))


def test_DQ_AC1_a_consistent_silver_batch_passes_every_expectation(spark):
    results = validate(silver_suite(spark.createDataFrame(
        [_silver_row(), _silver_row(event_id="e2", quantity=1, price=19.99, discount=0.0)], SILVER_SCHEMA)))
    assert results and all(r.success for r in results)
    assert {r.severity for r in results} == {"error", "warn"}


@pytest.mark.parametrize("row, expected", [
    (dict(quantity=0), "SLV-R1: quantity > 0"),
    (dict(price=0.0), "SLV-R2: price > 0"),
    (dict(discount=150.0), "SLV-R3: discount_applied in [0, 100]"),
    (dict(discount=-1.0), "SLV-R3: discount_applied in [0, 100]"),
    (dict(event_id=None), "SLV-R4: event_id is not null"),
    (dict(customer_id=None), "SLV-R4: customer_id is not null"),
    (dict(product_id=None), "SLV-R4: product_id is not null"),
    (dict(transaction_date=None), "SLV-R4: transaction_date is not null"),
    (dict(quantity=None), "quantity is not null"),
    (dict(price=None), "price is not null"),
    (dict(discount=None), "discount_applied is not null"),
    (dict(total=999.0), "SLV-R5: total_amount matches quantity x price x (1 - discount / 100)"),
])
def test_DQ_AC1_each_silver_rule_fails_exactly_its_own_expectation(spark, row, expected):
    assert _silver_failures(spark, _silver_row(**row)) == [expected]


def test_DQ_AC1_duplicated_event_ids_fail_the_uniqueness_expectation(spark):
    assert _silver_failures(spark, _silver_row(), _silver_row()) == ["SLV-R6: event_id is unique"]


@pytest.mark.parametrize("field, expected", [("payment", "payment_method is not null"),
                                             ("store", "store_location is not null")])
def test_DQ_03_non_rule_columns_are_warnings(spark, field, expected):
    results = validate(silver_suite(spark.createDataFrame([_silver_row(**{field: None})], SILVER_SCHEMA)))
    failed = [r for r in results if not r.success]
    assert [(r.expectation, r.severity) for r in failed] == [(expected, "warn")]


def test_DQ_AC1_results_report_rows_observed_and_failed(spark):
    results = validate(silver_suite(spark.createDataFrame(
        [_silver_row(), _silver_row(event_id="e2", quantity=0), _silver_row(event_id="e3", quantity=-1)], SILVER_SCHEMA)))
    quantity = next(r for r in results if r.expectation == "SLV-R1: quantity > 0")
    assert (quantity.observed, quantity.failed, quantity.suite) == (3, 2, "silver")


# ---- Gold -----------------------------------------------------------------
GOLD_SCHEMA = ("transaction_day date, product_category string, store_location string, transactions long, "
               "units_sold long, revenue double, avg_ticket double")
SILVER_FOR_GOLD = ("transaction_day date, product_category string, store_location string, quantity int, "
                   "total_amount double")


def _gold(spark, *rows):
    return spark.createDataFrame(list(rows), GOLD_SCHEMA)


def _day(day=12):
    return datetime(2026, 12, day).date()


def test_DQ_AC2_consistent_gold_passes_every_check(spark):
    daily = _gold(spark, (_day(), "Toys", "Lima", 2, 3, 30.0, 15.0), (_day(), "Toys", "Cusco", 1, 1, 5.0, 5.0))
    assert all(r.success for r in validate(gold_daily_sales_suite(daily)))


def test_DQ_AC2_negative_revenue_and_zero_transactions_fail(spark):
    daily = _gold(spark, (_day(), "Toys", "Lima", 0, 1, -5.0, 1.0))
    assert _failed(validate(gold_daily_sales_suite(daily))) == ["revenue >= 0", "transactions >= 1"]


def test_DQ_AC2_a_duplicated_grain_fails(spark):
    daily = _gold(spark, (_day(), "Toys", "Lima", 1, 1, 5.0, 5.0), (_day(), "Toys", "Lima", 1, 1, 6.0, 6.0))
    assert _failed(validate(gold_daily_sales_suite(daily))) == [
        "one row per (transaction_day, product_category, store_location)"]


def _reconciliation(spark, gold_revenue):
    silver = spark.createDataFrame([(_day(), "Toys", "Lima", 1, 10.0), (_day(), "Toys", "Lima", 1, 20.0)],
                                   SILVER_FOR_GOLD)
    daily = _gold(spark, (_day(), "Toys", "Lima", 2, 2, gold_revenue, 15.0))
    return validate(gold_reconciliation_suite(reconciliation_frame(silver, daily), RECONCILIATION_TOLERANCE))


def test_DQ_AC2_revenue_equal_to_the_silver_total_reconciles(spark):
    assert all(r.success for r in _reconciliation(spark, 30.0))


def test_DQ_AC2_revenue_different_from_the_silver_total_fails(spark):
    assert len(_failed(_reconciliation(spark, 31.0))) == 1


# ---- DQ-05: no Python worker on the executors ------------------------------
def test_DQ_05_validation_needs_no_python_worker(tmp_path):
    """The executors of the compose cluster only run JVM code: make any Python worker crash and validate."""
    script = tmp_path / "jvm_only.py"
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    script.write_text(textwrap.dedent('''
        import os, sys
        sys.path.insert(0, SRC_PATH)
        os.environ["PYSPARK_PYTHON"] = "/bin/false"
        from pyspark.sql import SparkSession
        spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
                 .config("spark.pyspark.python", "/bin/false").getOrCreate())
        try:
            spark.createDataFrame([(1,)], "a int").rdd.map(lambda r: r).collect()
            raise SystemExit("the guard is broken: a Python worker ran")
        except SystemExit:
            raise
        except Exception:
            pass  # expected: Python workers cannot start
        from masterflow.quality.expectations import silver_suite
        from masterflow.quality.gate import validate
        frame = spark.sql("SELECT 'e1' AS event_id, 1 AS customer_id, 'P1' AS product_id, 'Toys' AS product_category, "
                          "2 AS quantity, 100.0 AS price, 10.0 AS discount_applied, 'Cash' AS payment_method, "
                          "'Lima' AS store_location, current_timestamp() AS transaction_date, 180.0 AS total_amount")
        results = validate(silver_suite(frame))
        assert results and all(r.success for r in results), results
        print("JVM-ONLY-OK")
    '''.replace("SRC_PATH", repr(os.path.join(root, "src")))))
    done = subprocess.run([sys.executable, "-I", str(script)], capture_output=True, text=True, timeout=300)
    assert "JVM-ONLY-OK" in done.stdout, done.stderr[-3000:]
