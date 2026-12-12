"""SLV-AC1 / SLV-AC2: one test per business rule (spec 003), including boundaries."""
from datetime import datetime

import pytest

pytest.importorskip("pyspark")

from masterflow.spark.silver import apply_rules, dedupe_batch  # noqa: E402

SCHEMA = (
    "event_id string, customer_id int, product_id string, product_category string, quantity int, "
    "price double, discount_applied double, payment_method string, store_location string, "
    "transaction_date timestamp, kafka_partition int, kafka_offset long, kafka_timestamp timestamp, run_id long"
)
TS = datetime(2026, 12, 12, 10, 0, 0)


def _row(event_id="e1", customer_id=1, product_id="P1", quantity=2, price=100.0, discount=10.0,
         transaction_date=TS, partition=0, offset=0, kafka_ts=TS, run_id=1):
    return (event_id, customer_id, product_id, "Toys", quantity, price, discount, "Cash", "Lima",
            transaction_date, partition, offset, kafka_ts, run_id)


def _bronze(spark, *rows):
    return spark.createDataFrame(list(rows), SCHEMA)


def _split(spark, *rows):
    valid, rejected = apply_rules(_bronze(spark, *rows), run_id=99)
    return valid.collect(), rejected.collect()


# ---- SLV-R1 quantity > 0 -------------------------------------------------
@pytest.mark.parametrize("quantity", [0, -1])
def test_SLV_R1_non_positive_quantity_is_rejected(spark, quantity):
    valid, rejected = _split(spark, _row(quantity=quantity))
    assert valid == [] and rejected[0].reject_rule == "SLV-R1"


def test_SLV_R1_boundary_quantity_one_is_valid(spark):
    valid, rejected = _split(spark, _row(quantity=1))
    assert len(valid) == 1 and rejected == []


# ---- SLV-R2 price > 0 ----------------------------------------------------
@pytest.mark.parametrize("price", [0.0, -0.01])
def test_SLV_R2_non_positive_price_is_rejected(spark, price):
    valid, rejected = _split(spark, _row(price=price))
    assert valid == [] and rejected[0].reject_rule == "SLV-R2"


def test_SLV_R2_smallest_positive_price_is_valid(spark):
    valid, _ = _split(spark, _row(price=0.01))
    assert len(valid) == 1


# ---- SLV-R3 discount in [0, 100] ----------------------------------------
@pytest.mark.parametrize("discount", [-0.01, 100.01, 150.0])
def test_SLV_R3_discount_outside_range_is_rejected_not_corrected(spark, discount):
    valid, rejected = _split(spark, _row(discount=discount))
    assert valid == [] and rejected[0].reject_rule == "SLV-R3"
    assert rejected[0].discount_applied == discount  # original row kept untouched


@pytest.mark.parametrize("discount", [0.0, 100.0])
def test_SLV_R3_boundary_discounts_are_valid(spark, discount):
    valid, rejected = _split(spark, _row(discount=discount))
    assert len(valid) == 1 and rejected == []


# ---- SLV-R4 mandatory fields --------------------------------------------
@pytest.mark.parametrize(
    "field", ["event_id", "customer_id", "product_id", "transaction_date"]
)
def test_SLV_R4_null_mandatory_field_is_rejected(spark, field):
    row = list(_row())
    idx = {"event_id": 0, "customer_id": 1, "product_id": 2, "transaction_date": 9}[field]
    row[idx] = None
    valid, rejected = _split(spark, tuple(row))
    assert valid == [] and rejected[0].reject_rule == "SLV-R4"


def test_SLV_R4_takes_precedence_over_other_rules(spark):
    _, rejected = _split(spark, _row(event_id=None, quantity=0, price=-1.0))
    assert rejected[0].reject_rule == "SLV-R4"


# ---- SLV-R5 total amount -------------------------------------------------
@pytest.mark.parametrize(
    "quantity, price, discount, expected",
    [(2, 100.0, 10.0, 180.0), (1, 19.99, 0.0, 19.99), (3, 10.0, 100.0, 0.0), (3, 0.33, 15.0, 0.84)],
)
def test_SLV_R5_total_amount_is_recomputed_and_rounded(spark, quantity, price, discount, expected):
    valid, _ = _split(spark, _row(quantity=quantity, price=price, discount=discount))
    assert valid[0].total_amount == pytest.approx(expected)


def test_SLV_R5_adds_transaction_day(spark):
    valid, _ = _split(spark, _row(transaction_date=datetime(2026, 1, 31, 23, 59)))
    assert str(valid[0].transaction_day) == "2026-01-31"


# ---- SLV-AC2 rejected rows carry the original row + rule ----------------
def test_SLV_AC2_rejected_rows_keep_original_data_and_run_id(spark):
    _, rejected = _split(spark, _row(event_id="bad", quantity=0, partition=2, offset=17))
    r = rejected[0]
    assert (r.event_id, r.kafka_partition, r.kafka_offset) == ("bad", 2, 17)
    assert r.silver_run_id == 99 and r.reject_rule == "SLV-R1"


def test_SLV_valid_rows_keep_lineage_columns(spark):
    valid, _ = _split(spark, _row(partition=1, offset=5, run_id=4))
    v = valid[0]
    assert (v.kafka_partition, v.kafka_offset, v.bronze_run_id, v.silver_run_id) == (1, 5, 4, 99)


# ---- SLV-R6 duplicates ---------------------------------------------------
def test_SLV_R6_duplicates_collapse_keeping_earliest_kafka_record(spark):
    early, late = datetime(2026, 12, 12, 10, 0, 0), datetime(2026, 12, 12, 10, 5, 0)
    bronze = _bronze(
        spark,
        _row(event_id="dup", offset=9, kafka_ts=late, price=999.0),
        _row(event_id="dup", offset=3, kafka_ts=early, price=100.0),
        _row(event_id="other", offset=4),
    )
    valid, _ = apply_rules(bronze, run_id=1)
    kept = {r.event_id: r for r in dedupe_batch(valid).collect()}
    assert set(kept) == {"dup", "other"}
    assert kept["dup"].price == 100.0 and kept["dup"].kafka_offset == 3


def test_SLV_R6_tie_on_timestamp_is_broken_by_partition_then_offset(spark):
    bronze = _bronze(spark, _row(event_id="d", partition=1, offset=1), _row(event_id="d", partition=0, offset=7))
    valid, _ = apply_rules(bronze, run_id=1)
    kept = dedupe_batch(valid).collect()
    assert len(kept) == 1 and (kept[0].kafka_partition, kept[0].kafka_offset) == (0, 7)
