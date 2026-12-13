"""BAT-AC2: every Silver rule test (SLV-AC1, spec 003) also passes against the batch transformer.

Mirrors tests/test_silver_rules.py, one case per rule and boundary, on the pandas implementation.
"""
from datetime import datetime

import pandas as pd
import pytest

from masterflow.transformers.transactions_transformer import TransactionsTransformer

TS = datetime(2026, 12, 12, 10, 0, 0)


def _row(event_id="e1", customer_id=1, product_id="P1", quantity=2, price=100.0, discount=10.0,
         transaction_date=TS):
    return {"event_id": event_id, "customer_id": customer_id, "product_id": product_id,
            "product_category": "Toys", "quantity": quantity, "price": price, "discount_applied": discount,
            "payment_method": "Cash", "store_location": "Lima", "transaction_date": transaction_date}


def _split(*rows):
    return TransactionsTransformer().split(pd.DataFrame(list(rows)))


# ---- SLV-R1 quantity > 0 -------------------------------------------------
@pytest.mark.parametrize("quantity", [0, -1])
def test_SLV_R1_non_positive_quantity_is_rejected(quantity):
    valid, rejected = _split(_row(quantity=quantity))
    assert valid.empty and rejected.iloc[0]["reject_rule"] == "SLV-R1"


def test_SLV_R1_boundary_quantity_one_is_valid():
    valid, rejected = _split(_row(quantity=1))
    assert len(valid) == 1 and rejected.empty


# ---- SLV-R2 price > 0 ----------------------------------------------------
@pytest.mark.parametrize("price", [0.0, -0.01])
def test_SLV_R2_non_positive_price_is_rejected(price):
    valid, rejected = _split(_row(price=price))
    assert valid.empty and rejected.iloc[0]["reject_rule"] == "SLV-R2"


def test_SLV_R2_smallest_positive_price_is_valid():
    valid, _ = _split(_row(price=0.01))
    assert len(valid) == 1


# ---- SLV-R3 discount in [0, 100] (rejected, never corrected) ------------
@pytest.mark.parametrize("discount", [-0.01, 100.01, 150.0])
def test_SLV_R3_discount_outside_range_is_rejected_not_corrected(discount):
    valid, rejected = _split(_row(discount=discount))
    assert valid.empty and rejected.iloc[0]["reject_rule"] == "SLV-R3"
    assert rejected.iloc[0]["discount_applied"] == discount  # original row kept untouched


@pytest.mark.parametrize("discount", [0.0, 100.0])
def test_SLV_R3_boundary_discounts_are_valid(discount):
    valid, rejected = _split(_row(discount=discount))
    assert len(valid) == 1 and rejected.empty


# ---- SLV-R4 mandatory fields --------------------------------------------
@pytest.mark.parametrize("field", ["event_id", "customer_id", "product_id", "transaction_date"])
def test_SLV_R4_null_mandatory_field_is_rejected(field):
    valid, rejected = _split(_row() | {field: None})
    assert valid.empty and rejected.iloc[0]["reject_rule"] == "SLV-R4"


def test_SLV_R4_takes_precedence_over_other_rules():
    _, rejected = _split(_row(event_id=None, quantity=0, price=-1.0))
    assert rejected.iloc[0]["reject_rule"] == "SLV-R4"


# ---- SLV-R5 total amount (half-up, like Spark's round) -------------------
@pytest.mark.parametrize(
    "quantity, price, discount, expected",
    [(2, 100.0, 10.0, 180.0), (1, 19.99, 0.0, 19.99), (3, 10.0, 100.0, 0.0), (3, 0.33, 15.0, 0.84),
     (1, 0.25, 50.0, 0.13), (1, 1.15, 0.0, 1.15)],
)
def test_SLV_R5_total_amount_is_recomputed_and_rounded(quantity, price, discount, expected):
    valid, _ = _split(_row(quantity=quantity, price=price, discount=discount))
    assert valid.iloc[0]["total_amount"] == pytest.approx(expected)


def test_SLV_R5_ignores_the_total_amount_of_the_source():
    valid, _ = _split(_row(quantity=2, price=100.0, discount=10.0) | {"total_amount": 999.0})
    assert valid.iloc[0]["total_amount"] == 180.0


def test_SLV_R5_adds_transaction_day():
    valid, _ = _split(_row(transaction_date=datetime(2026, 1, 31, 23, 59)))
    assert str(valid.iloc[0]["transaction_day"]) == "2026-01-31"


# ---- SLV-AC2 rejected rows carry the original row + rule ----------------
def test_SLV_AC2_rejected_rows_keep_original_data():
    _, rejected = _split(_row(event_id="bad", quantity=0))
    assert rejected.iloc[0]["event_id"] == "bad" and rejected.iloc[0]["reject_rule"] == "SLV-R1"


# ---- SLV-R6 duplicates ---------------------------------------------------
def test_SLV_R6_duplicate_event_ids_collapse_keeping_the_first_record():
    valid, _ = _split(_row(event_id="dup", price=100.0), _row(event_id="dup", price=999.0),
                      _row(event_id="other"))
    kept = valid.set_index("event_id")
    assert set(kept.index) == {"dup", "other"} and kept.loc["dup", "price"] == 100.0


# ---- BAT-02: the old clamping behaviour is gone ---------------------------
def test_BAT_02_invalid_discount_is_never_clamped_to_null():
    valid, rejected = _split(_row(discount=150.0))
    assert valid.empty and len(rejected) == 1


def test_BAT_02_unparseable_numbers_are_rejected_not_dropped_silently():
    valid, rejected = _split(_row(quantity="abc"))
    assert valid.empty and len(rejected) == 1


def test_BAT_02_transform_returns_only_the_valid_rows():
    out = TransactionsTransformer().transform(pd.DataFrame([_row(), _row(event_id="b", quantity=0)]))
    assert list(out["event_id"]) == ["e1"]
