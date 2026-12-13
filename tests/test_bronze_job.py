"""BRZ-AC3 / BRZ-01 / BRZ-02 / BRZ-05 / BRZ-06: incremental Bronze job with fakes for Kafka and the offset store."""
import json
from datetime import datetime

import pytest

pytest.importorskip("pyspark")

from masterflow.spark.bronze import drop_already_ingested, run_bronze_incremental  # noqa: E402

TOPIC = "retail.transactions"
KTS = datetime(2026, 12, 12, 21, 0, 0)


def _payload(i, **overrides):
    event = {
        "event_id": f"evt-{i}", "customer_id": 1, "product_id": "P1", "product_category": "Toys",
        "quantity": 1, "price": 10.0, "discount_applied": 0, "payment_method": "Cash",
        "store_location": "Lima", "transaction_date": "2026-12-12T10:00:00Z",
    }
    event.update(overrides)
    return json.dumps(event)


class FakeKafka:
    """In-memory topic. Records are (partition, offset, payload)."""

    def __init__(self, spark):
        self.spark = spark
        self.records = []

    def append(self, partition, payloads):
        start = sum(1 for r in self.records if r[0] == partition)
        for i, payload in enumerate(payloads):
            self.records.append((partition, start + i, payload))

    def latest_offsets(self):
        result = {}
        for p, o, _ in self.records:
            result[p] = max(result.get(p, 0), o + 1)
        return result

    def read(self, ranges):
        rows = [
            (TOPIC, p, o, KTS, v.encode() if v is not None else None)
            for p, o, v in self.records
            if p in ranges and ranges[p][0] <= o < ranges[p][1]
        ]
        return self.spark.createDataFrame(
            rows, "topic string, partition int, offset long, timestamp timestamp, value binary"
        )


class FakeStore:
    def __init__(self, fail_on_complete=False):
        self.committed = {}
        self.lineage = None
        self.runs = {}
        self._next = 1
        self.fail_on_complete = fail_on_complete

    def get_committed(self, topic):
        return dict(self.committed)

    def start_run(self, layer):
        run_id = self._next
        self._next += 1
        self.runs[run_id] = {"layer": layer, "status": "running"}
        return run_id

    def complete_run(self, run_id, topic, new_offsets, rows_in, rows_out, rows_rejected, lineage=None):
        self.lineage = [(src.name, tgt.name) for src, tgt in lineage or []]
        if self.fail_on_complete:
            raise RuntimeError("simulated crash before offset commit")
        self.committed.update(new_offsets)
        self.runs[run_id].update(status="succeeded", rows_in=rows_in, rows_out=rows_out, rows_rejected=rows_rejected)

    def fail_run(self, run_id):
        self.runs[run_id]["status"] = "failed"


@pytest.fixture
def env(spark, tmp_path):
    kafka, store = FakeKafka(spark), FakeStore()
    paths = {"bronze_path": str(tmp_path / "bronze"), "quarantine_path": str(tmp_path / "quarantine")}

    def run(store_=None):
        return run_bronze_incremental(
            spark, source=kafka.read, latest_offsets=kafka.latest_offsets,
            store=store_ or store, topic=TOPIC, **paths,
        )

    def count(name):
        try:
            return spark.read.parquet(paths[name]).count()
        except Exception:
            return 0

    return kafka, store, run, count, paths


def test_BRZ_01_appends_only_new_offsets(spark, env):
    kafka, store, run, count, _ = env
    kafka.append(0, [_payload(i) for i in range(3)])
    run()
    assert count("bronze_path") == 3 and store.committed == {0: 2}

    kafka.append(0, [_payload(i) for i in range(3, 5)])
    result = run()
    assert result.rows_in == 2
    assert count("bronze_path") == 5 and store.committed == {0: 4}


def test_BRZ_AC3_BRZ_05_second_run_without_new_data_changes_nothing(spark, env):
    kafka, store, run, count, _ = env
    kafka.append(0, [_payload(i) for i in range(4)])
    kafka.append(1, [_payload(i) for i in range(10, 12)])
    run()
    before = count("bronze_path")

    result = run()
    assert count("bronze_path") == before == 6
    assert result.rows_in == 0 and result.rows_out == 0
    assert sorted(r["status"] for r in store.runs.values()) == ["succeeded", "succeeded"]


def test_BRZ_04_invalid_records_are_quarantined_not_lost(spark, env):
    kafka, store, run, count, _ = env
    kafka.append(0, [_payload(1), "not json", _payload(2, quantity="x")])
    result = run()
    assert (result.rows_in, result.rows_out, result.rows_rejected) == (3, 1, 2)
    assert count("bronze_path") == 1 and count("quarantine_path") == 2
    assert store.runs[1]["rows_rejected"] == 2


def test_BRZ_02_BRZ_06_crash_before_commit_does_not_duplicate_on_retry(spark, env):
    kafka, store, run, count, _ = env
    kafka.append(0, [_payload(i) for i in range(3)])

    with pytest.raises(RuntimeError):
        run(FakeStore(fail_on_complete=True))
    assert count("bronze_path") == 3  # data was written but offsets were not committed
    assert store.committed == {}

    run()  # retry re-reads the same range
    assert count("bronze_path") == 3  # still no duplicates
    assert store.committed == {0: 2}


def test_BRZ_02_failure_marks_run_failed_and_keeps_offsets(spark, env):
    kafka, store, run, count, _ = env
    kafka.append(0, [_payload(1)])

    def boom(_ranges):
        raise ConnectionError("kafka down")

    with pytest.raises(ConnectionError):
        run_bronze_incremental(
            spark, source=boom, latest_offsets=kafka.latest_offsets, store=store, topic=TOPIC,
            bronze_path="unused", quarantine_path="unused",
        )
    assert store.committed == {}
    assert store.runs[1]["status"] == "failed"


def test_BRZ_06_drop_already_ingested_matches_on_partition_and_offset(spark):
    cols = "kafka_partition int, kafka_offset long, event_id string"
    existing = spark.createDataFrame([(0, 1, "a"), (1, 1, "b")], cols)
    batch = spark.createDataFrame([(0, 1, "a"), (0, 2, "c"), (1, 1, "b"), (1, 2, "d")], cols)
    result = sorted((r.kafka_partition, r.kafka_offset) for r in drop_already_ingested(batch, existing).collect())
    assert result == [(0, 2), (1, 2)]


def test_MET_03_bronze_run_reports_its_lineage_even_without_new_data(spark, env):
    kafka, store, run, count, _ = env
    kafka.append(0, [_payload(1)])
    run()
    assert store.lineage == [("kafka.retail.transactions", "bronze.transactions")]
    store.lineage = None
    run()  # nothing new
    assert store.lineage == [("kafka.retail.transactions", "bronze.transactions")]
