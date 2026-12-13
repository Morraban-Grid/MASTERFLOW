"""SLV-01..04, SLV-AC3, SLV-AC4: incremental, idempotent Silver job."""
from datetime import datetime

import pytest

pytest.importorskip("pyspark")

from masterflow.spark.silver import run_silver_incremental  # noqa: E402

BRONZE_SCHEMA = (
    "event_id string, customer_id int, product_id string, product_category string, quantity int, "
    "price double, discount_applied double, payment_method string, store_location string, "
    "transaction_date timestamp, kafka_topic string, kafka_partition int, kafka_offset long, "
    "kafka_timestamp timestamp, ingested_at timestamp, ingestion_date date, run_id long"
)
NOW = datetime(2026, 12, 12, 10, 0, 0)


def _brow(event_id, run_id, offset, quantity=1, price=10.0, discount=0.0, day=12):
    return (event_id, 1, "P1", "Toys", quantity, price, discount, "Cash", "Lima",
            datetime(2026, 12, day, 9, 0), "t", 0, offset, NOW, NOW, NOW.date(), run_id)


class FakeStore:
    def __init__(self, fail_on_complete=False):
        self.watermark, self.runs, self._next, self.lineage = 0, {}, 1, None
        self.fail_on_complete = fail_on_complete

    def get_watermark(self, layer):
        return self.watermark

    def start_run(self, layer):
        rid, self._next = self._next, self._next + 1
        self.runs[rid] = {"status": "running"}
        return rid

    def complete_layer_run(self, run_id, rows_in, rows_out, rows_rejected, rows_duplicates=0, watermark=None, lineage=None):
        self.lineage = [(src.name, tgt.name) for src, tgt in lineage or []]
        if self.fail_on_complete:
            raise RuntimeError("simulated crash before commit")
        if watermark is not None:
            self.watermark = max(self.watermark, watermark)
        self.runs[run_id] = dict(status="succeeded", rows_in=rows_in, rows_out=rows_out,
                                 rows_rejected=rows_rejected, rows_duplicates=rows_duplicates)

    def fail_run(self, run_id):
        self.runs[run_id]["status"] = "failed"


@pytest.fixture
def env(spark, tmp_path):
    paths = {k: str(tmp_path / k) for k in ("bronze_path", "silver_path", "rejected_path")}
    store = FakeStore()

    def add_bronze(*rows):
        spark.createDataFrame(list(rows), BRONZE_SCHEMA).write.mode("append").parquet(paths["bronze_path"])

    def run(store_=None):
        return run_silver_incremental(spark, store=store_ or store, **paths)

    def read(name):
        try:
            return spark.read.parquet(paths[name])
        except Exception:
            return spark.createDataFrame([], "event_id string")

    return store, add_bronze, run, read


def test_SLV_01_processes_only_new_bronze_runs(spark, env):
    store, add_bronze, run, read = env
    add_bronze(_brow("a", 1, 0), _brow("b", 1, 1))
    r1 = run()
    assert (r1.rows_in, r1.rows_out) == (2, 2) and store.watermark == 1

    add_bronze(_brow("c", 2, 2))
    r2 = run()
    assert (r2.rows_in, r2.rows_out) == (1, 1) and store.watermark == 2
    assert sorted(r.event_id for r in read("silver_path").collect()) == ["a", "b", "c"]


def test_SLV_AC3_running_twice_on_same_bronze_changes_nothing(spark, env):
    store, add_bronze, run, read = env
    add_bronze(_brow("a", 1, 0), _brow("bad", 1, 1, quantity=0))
    run()
    first = sorted(tuple(r) for r in read("silver_path").collect())
    rejected_first = read("rejected_path").count()

    result = run()
    assert result.rows_in == 0
    assert sorted(tuple(r) for r in read("silver_path").collect()) == first
    assert read("rejected_path").count() == rejected_first == 1


def test_SLV_01_duplicate_event_from_a_later_bronze_run_is_not_added_again(spark, env):
    store, add_bronze, run, read = env
    add_bronze(_brow("dup", 1, 0))
    run()
    add_bronze(_brow("dup", 2, 5), _brow("new", 2, 6))
    result = run()
    assert (result.rows_out, result.rows_duplicates) == (1, 1)
    assert sorted(r.event_id for r in read("silver_path").collect()) == ["dup", "new"]


def test_SLV_02_rejected_rows_are_written_with_their_rule(spark, env):
    store, add_bronze, run, read = env
    add_bronze(_brow("ok", 1, 0), _brow("neg", 1, 1, price=-5.0), _brow("disc", 1, 2, discount=120.0))
    run()
    rules = {r.event_id: r.reject_rule for r in read("rejected_path").collect()}
    assert rules == {"neg": "SLV-R2", "disc": "SLV-R3"}


def test_SLV_03_output_is_partitioned_by_transaction_day(spark, env, tmp_path):
    store, add_bronze, run, read = env
    add_bronze(_brow("a", 1, 0, day=10), _brow("b", 1, 1, day=11))
    run()
    names = sorted(p.name for p in (tmp_path / "silver_path").iterdir() if p.name.startswith("transaction_day="))
    assert names == ["transaction_day=2026-12-10", "transaction_day=2026-12-11"]


def test_SLV_AC4_SLV_04_counting_invariant_on_mixed_data(spark, env):
    store, add_bronze, run, read = env
    add_bronze(
        _brow("ok1", 1, 0), _brow("ok2", 1, 1),
        _brow("dup", 1, 2), _brow("dup", 1, 3),          # 1 in-batch duplicate
        _brow("q", 1, 4, quantity=0),                    # rejected
        _brow("p", 1, 5, price=0.0),                     # rejected
    )
    r = run()
    assert r.rows_in == 6
    assert (r.rows_out, r.rows_rejected, r.rows_duplicates) == (3, 2, 1)
    assert r.rows_in == r.rows_out + r.rows_rejected + r.rows_duplicates
    recorded = store.runs[r.run_id]
    assert recorded["rows_in"] == recorded["rows_out"] + recorded["rows_rejected"] + recorded["rows_duplicates"]


def test_SLV_01_crash_before_commit_does_not_duplicate_on_retry(spark, env):
    store, add_bronze, run, read = env
    add_bronze(_brow("a", 1, 0), _brow("bad", 1, 1, quantity=0))
    with pytest.raises(RuntimeError):
        run(FakeStore(fail_on_complete=True))
    assert read("silver_path").count() == 1 and read("rejected_path").count() == 1

    run()  # retry reprocesses the same Bronze run
    assert read("silver_path").count() == 1
    assert read("rejected_path").count() == 1
    assert store.watermark == 1


def test_SLV_failure_marks_run_failed_and_keeps_watermark(spark, env, tmp_path):
    store, add_bronze, run, read = env
    add_bronze(_brow("a", 1, 0))
    with pytest.raises(Exception):
        run_silver_incremental(spark, store=store, bronze_path=str(tmp_path / "bronze_path"),
                               silver_path="/proc/forbidden/silver", rejected_path="/proc/forbidden/rej")
    assert store.watermark == 0
    assert list(store.runs.values())[-1]["status"] == "failed"


def test_MET_03_silver_run_reports_its_lineage_even_without_new_data(spark, env):
    store, add_bronze, run, read = env
    add_bronze(_brow("a", 1, 0))
    run()
    assert store.lineage == [("bronze.transactions", "silver.transactions")]
    store.lineage = None
    run()  # nothing new
    assert store.lineage == [("bronze.transactions", "silver.transactions")]
