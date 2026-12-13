"""Expectation suites of the Silver and Gold layers (spec 010). Pure: they only build definitions.

Bounds and formulas come from `masterflow.rules.transactions` (CON-07), never retyped here.
"""
from dataclasses import dataclass

import great_expectations as gx
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from masterflow.rules import transactions as rules

ERROR = "error"  # a failure fails the layer run
WARN = "warn"    # a failure is only recorded

gxe = gx.expectations
AMOUNT_TOLERANCE = 0.5 * 10 ** -rules.AMOUNT_DECIMALS
GOLD_GRAIN = ["transaction_day", "product_category", "store_location"]


@dataclass(frozen=True)
class Check:
    """One expectation with its severity (kept in the expectation `meta` to find it in the results)."""

    description: str
    expectation: object
    severity: str = ERROR


@dataclass(frozen=True)
class Suite:
    name: str
    frame: DataFrame
    checks: list[Check]


def _check(description: str, expectation_class, severity: str = ERROR, **kwargs) -> Check:
    return Check(description, expectation_class(meta={"description": description, "severity": severity}, **kwargs),
                 severity)


def silver_suite(valid: DataFrame) -> Suite:
    """Checks of the valid rows a Silver run is about to write (SLV-R1..R6)."""
    expected_total = F.round(
        F.col("quantity") * F.col("price") * (1 - F.col("discount_applied") / 100), rules.AMOUNT_DECIMALS
    )
    frame = valid.withColumn("total_amount_ok", F.abs(F.col("total_amount") - expected_total) < AMOUNT_TOLERANCE)
    checks = [_check(f"{rules.R4_MANDATORY_FIELDS}: {field} is not null", gxe.ExpectColumnValuesToNotBeNull,
                     column=field) for field in rules.MANDATORY_FIELDS]
    checks += [
        _check("quantity is not null", gxe.ExpectColumnValuesToNotBeNull, column="quantity"),
        _check("price is not null", gxe.ExpectColumnValuesToNotBeNull, column="price"),
        _check("discount_applied is not null", gxe.ExpectColumnValuesToNotBeNull, column="discount_applied"),
        _check(f"{rules.R1_QUANTITY_POSITIVE}: quantity > 0", gxe.ExpectColumnValuesToBeBetween,
               column="quantity", min_value=0, strict_min=True),
        _check(f"{rules.R2_PRICE_POSITIVE}: price > 0", gxe.ExpectColumnValuesToBeBetween,
               column="price", min_value=0, strict_min=True),
        _check(f"{rules.R3_DISCOUNT_IN_RANGE}: discount_applied in [{rules.MIN_DISCOUNT:g}, {rules.MAX_DISCOUNT:g}]",
               gxe.ExpectColumnValuesToBeBetween, column="discount_applied",
               min_value=rules.MIN_DISCOUNT, max_value=rules.MAX_DISCOUNT),
        _check("SLV-R5: total_amount matches quantity x price x (1 - discount / 100)",
               gxe.ExpectColumnValuesToBeInSet, column="total_amount_ok", value_set=[True]),
        _check("SLV-R6: event_id is unique", gxe.ExpectColumnValuesToBeUnique, column="event_id"),
        _check("payment_method is not null", gxe.ExpectColumnValuesToNotBeNull, WARN, column="payment_method"),
        _check("store_location is not null", gxe.ExpectColumnValuesToNotBeNull, WARN, column="store_location"),
    ]
    return Suite("silver", frame, checks)


def gold_daily_sales_suite(daily_sales: DataFrame) -> Suite:
    """Checks of the `daily_sales` rows a Gold run is about to write and publish."""
    return Suite("gold_daily_sales", daily_sales, [
        _check("revenue >= 0", gxe.ExpectColumnValuesToBeBetween, column="revenue", min_value=0),
        _check("transactions >= 1", gxe.ExpectColumnValuesToBeBetween, column="transactions", min_value=1),
        _check("one row per (transaction_day, product_category, store_location)",
               gxe.ExpectCompoundColumnsToBeUnique, column_list=GOLD_GRAIN),
    ])


def gold_reconciliation_suite(reconciliation: DataFrame, tolerance: float) -> Suite:
    """`reconciliation` has one row per day with `abs_diff` = |Silver total - Gold revenue| (GLD-02)."""
    return Suite("gold_reconciliation", reconciliation, [
        _check(f"Gold revenue equals the Silver total per day (tolerance {tolerance})",
               gxe.ExpectColumnValuesToBeBetween, column="abs_diff", max_value=tolerance),
    ])
