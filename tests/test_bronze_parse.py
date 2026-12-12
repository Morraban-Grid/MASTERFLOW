"""BRZ-AC1 / BRZ-03 / BRZ-04: Bronze parsing, typing and quarantine."""
import json
from datetime import datetime

import pytest

pytest.importorskip("pyspark")

from masterflow.spark.bronze import parse_bronze  # noqa: E402

RAW_COLUMNS = ["topic", "partition", "offset", "timestamp", "value"]
KTS = datetime(2026, 12, 12, 21, 57, 10)


def _event(**overrides):
    event = {
        "event_id": "0b0f8c0e-8c0e-4c0e-8c0e-0b0f8c0e8c0e",
        "customer_id": 42,
        "product_id": "P1001",
        "product_category": "Toys",
        "quantity": 2,
        "price": 19.99,
        "discount_applied": 10,
        "payment_method": "Cash",
        "store_location": "Lima",
        "transaction_date": "2026-12-12T21:57:09.123456789Z",
    }
    event.update(overrides)
    return event


def _raw(spark, records):
    """records: list of (partition, offset, payload str|bytes|None)."""
    rows = [
        ("retail.transactions", p, o, KTS, v.encode() if isinstance(v, str) else v)
        for p, o, v in records
    ]
    return spark.createDataFrame(rows, "topic string, partition int, offset long, timestamp timestamp, value binary")


def test_BRZ_AC1_valid_event_is_typed_and_keeps_kafka_metadata(spark):
    raw = _raw(spark, [(1, 7, json.dumps(_event()))])
    valid, quarantine = parse_bronze(raw, run_id=5)

    row = valid.collect()[0]
    assert quarantine.count() == 0
    assert row.event_id == "0b0f8c0e-8c0e-4c0e-8c0e-0b0f8c0e8c0e"
    assert row.customer_id == 42 and row.quantity == 2
    assert row.price == pytest.approx(19.99)
    assert row.discount_applied == 10.0
    assert row.transaction_date.year == 2026 and row.transaction_date.hour == 21
    assert (row.kafka_topic, row.kafka_partition, row.kafka_offset) == ("retail.transactions", 1, 7)
    assert row.kafka_timestamp == KTS
    assert row.run_id == 5
    assert row.ingested_at is not None and row.ingestion_date is not None


@pytest.mark.parametrize(
    "ts",
    ["2026-12-12T21:57:09Z", "2026-12-12T21:57:09.1Z", "2026-12-12T21:57:09.123456789Z", "2026-12-12T21:57:09+00:00"],
)
def test_BRZ_AC1_accepts_rfc3339_variants(spark, ts):
    valid, quarantine = parse_bronze(_raw(spark, [(0, 0, json.dumps(_event(transaction_date=ts)))]), run_id=1)
    assert valid.count() == 1 and quarantine.count() == 0


def test_BRZ_AC1_malformed_json_goes_to_quarantine_with_reason(spark):
    payload = "{not valid json"
    valid, quarantine = parse_bronze(_raw(spark, [(0, 3, payload)]), run_id=9)

    q = quarantine.collect()
    assert valid.count() == 0 and len(q) == 1
    assert q[0].error_reason == "invalid_json"
    assert q[0].raw_payload == payload
    assert (q[0].kafka_partition, q[0].kafka_offset, q[0].run_id) == (0, 3, 9)


def test_BRZ_AC1_null_payload_goes_to_quarantine(spark):
    _, quarantine = parse_bronze(_raw(spark, [(0, 0, None)]), run_id=1)
    assert quarantine.collect()[0].error_reason == "invalid_json"


@pytest.mark.parametrize(
    "bad",
    [
        {"event_id": None},
        {"quantity": "abc"},
        {"quantity": 2.5},
        {"price": "free"},
        {"customer_id": "x"},
        {"transaction_date": "yesterday"},
    ],
)
def test_BRZ_AC1_schema_violations_go_to_quarantine(spark, bad):
    valid, quarantine = parse_bronze(_raw(spark, [(0, 0, json.dumps(_event(**bad)))]), run_id=1)
    assert valid.count() == 0
    assert quarantine.collect()[0].error_reason == "schema_violation"


def test_BRZ_AC1_missing_required_field_is_schema_violation(spark):
    event = _event()
    del event["store_location"]
    _, quarantine = parse_bronze(_raw(spark, [(0, 0, json.dumps(event))]), run_id=1)
    assert quarantine.collect()[0].error_reason == "schema_violation"


def test_BRZ_04_nothing_is_dropped(spark):
    records = [(0, 0, json.dumps(_event())), (0, 1, "garbage"), (0, 2, json.dumps(_event(quantity="x")))]
    valid, quarantine = parse_bronze(_raw(spark, records), run_id=1)
    assert valid.count() + quarantine.count() == 3


def test_BRZ_semantically_invalid_values_still_pass_bronze(spark):
    """Business rules belong to Silver: a negative quantity is valid typing."""
    valid, quarantine = parse_bronze(_raw(spark, [(0, 0, json.dumps(_event(quantity=-1, discount_applied=150)))]), run_id=1)
    assert valid.count() == 1 and quarantine.count() == 0
