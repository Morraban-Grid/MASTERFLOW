"""BAT-01 / BAT-04: the batch extractor feeds the same Bronze contract (source=batch) and is tracked in metadata."""
from datetime import datetime

import pandas as pd
import pytest

pytest.importorskip("pyspark")

from masterflow.spark.bronze import parse_bronze  # noqa: E402
from masterflow.spark.bronze_batch import BATCH_TOPIC, run_bronze_batch  # noqa: E402
from masterflow.spark.silver import SILVER_COLUMNS, run_silver_incremental  # noqa: E402


def _source(n=3, **overrides):
    rows = [{"customer_id": i, "product_id": f"P{i}", "quantity": 1, "price": 10.0 + i,
             "transaction_date": datetime(2026, 1, 1, 9, i), "payment_method": "Cash",
             "store_location": "Lima", "product_category": "Toys", "discount_applied": 0.0,
             "total_amount": 999.0} for i in range(1, n + 1)]
    return pd.DataFrame(rows).assign(**overrides)


class FakeStore:
    def __init__(self):
        self.runs, self._next, self.watermark, self.lineage = {}, 1, 0, None

    def get_watermark(self, layer):
        return self.watermark

    def start_run(self, layer):
        rid, self._next = self._next, self._next + 1
        self.runs[rid] = {"layer": layer, "status": "running"}
        return rid

    def complete_layer_run(self, run_id, rows_in, rows_out, rows_rejected, rows_duplicates=0, watermark=None, lineage=None):
        self.lineage = [(s.name, t.name) for s, t in lineage or []]
        if watermark is not None:
            self.watermark = watermark
        self.runs[run_id].update(status="succeeded", rows_in=rows_in, rows_out=rows_out, rows_rejected=rows_rejected)

    def fail_run(self, run_id):
        self.runs[run_id]["status"] = "failed"


@pytest.fixture
def lake(tmp_path):
    return {"bronze_path": str(tmp_path / "bronze"), "quarantine_path": str(tmp_path / "quarantine")}


def test_BAT_01_batch_rows_land_in_bronze_with_the_kafka_contract_and_source_batch(spark, lake):
    result = run_bronze_batch(spark, extract=_source, store=FakeStore(), **lake)
    bronze = spark.read.parquet(lake["bronze_path"])
    assert result.rows_out == 3 and bronze.count() == 3
    row = bronze.collect()[0]
    assert row.source == "batch" and row.kafka_topic == BATCH_TOPIC and row.event_id.startswith("batch-")
    kafka_schema = parse_bronze(spark.createDataFrame([], "topic string, partition int, offset long, "
                                                          "timestamp timestamp, value binary"), 1)[0].schema
    assert set(kafka_schema.names) - {"source"} <= set(bronze.columns)  # same columns as the Kafka path


def test_BAT_01_batch_rows_have_unique_partition_offset_pairs(spark, lake):
    run_bronze_batch(spark, extract=lambda: _source(5), store=FakeStore(), **lake)
    bronze = spark.read.parquet(lake["bronze_path"])
    assert bronze.select("kafka_partition", "kafka_offset").distinct().count() == 5


def test_BAT_01_rerunning_the_same_source_adds_nothing(spark, lake):
    store = FakeStore()
    run_bronze_batch(spark, extract=_source, store=store, **lake)
    second = run_bronze_batch(spark, extract=_source, store=store, **lake)
    assert second.rows_out == 0 and spark.read.parquet(lake["bronze_path"]).count() == 3


def test_BAT_01_only_new_source_rows_are_appended_and_offsets_keep_growing(spark, lake):
    store = FakeStore()
    run_bronze_batch(spark, extract=lambda: _source(3), store=store, **lake)
    run_bronze_batch(spark, extract=lambda: _source(5), store=store, **lake)
    bronze = spark.read.parquet(lake["bronze_path"])
    assert bronze.count() == 5 and bronze.select("kafka_offset").distinct().count() == 5


def test_BAT_01_untyped_rows_go_to_quarantine_once(spark, lake):
    def extract():
        return pd.concat([_source(2), _source(1, customer_id=None).assign(product_id="X")], ignore_index=True)

    store = FakeStore()
    first = run_bronze_batch(spark, extract=extract, store=store, **lake)
    second = run_bronze_batch(spark, extract=extract, store=store, **lake)
    quarantine = spark.read.parquet(lake["quarantine_path"])
    assert (first.rows_out, first.rows_rejected) == (2, 1) and second.rows_rejected == 0
    assert quarantine.count() == 1 and quarantine.first().error_reason == "schema_violation"


def test_BAT_04_runs_are_recorded_in_metadata_with_lineage(spark, lake):
    store = FakeStore()
    result = run_bronze_batch(spark, extract=_source, store=store, **lake)
    run = store.runs[result.run_id]
    assert run["layer"] == "batch" and run["status"] == "succeeded"
    assert (run["rows_in"], run["rows_out"], run["rows_rejected"]) == (3, 3, 0)
    assert store.lineage == [("postgres.retail_raw.transactions_raw", "bronze.transactions")]


def test_BAT_04_a_failing_extraction_marks_the_run_failed(spark, lake):
    store = FakeStore()

    def boom():
        raise RuntimeError("retail_raw is down")

    with pytest.raises(RuntimeError):
        run_bronze_batch(spark, extract=boom, store=store, **lake)
    assert store.runs[1]["status"] == "failed"


def test_BAT_01_downstream_silver_is_shared_and_reads_the_batch_rows(spark, lake, tmp_path):
    run_bronze_batch(spark, extract=lambda: _source(3, discount_applied=[0.0, 150.0, 10.0]),
                     store=FakeStore(), **lake)
    silver = run_silver_incremental(spark, store=FakeStore(), bronze_path=lake["bronze_path"],
                                    silver_path=str(tmp_path / "silver"), rejected_path=str(tmp_path / "rej"))
    out = spark.read.parquet(str(tmp_path / "silver"))
    assert (silver.rows_out, silver.rows_rejected) == (2, 1)
    assert set(SILVER_COLUMNS) <= set(out.columns)
    assert spark.read.parquet(str(tmp_path / "rej")).first().reject_rule == "SLV-R3"


def test_BAT_01_an_empty_source_succeeds_and_writes_nothing(spark, lake):
    store = FakeStore()
    empty = pd.DataFrame(columns=list(_source().columns))
    result = run_bronze_batch(spark, extract=lambda: empty, store=store, **lake)
    assert (result.rows_in, result.rows_out) == (0, 0) and store.runs[result.run_id]["status"] == "succeeded"


def test_BAT_01_raw_records_need_no_python_worker_on_the_executors(spark):
    """The executors of the compose cluster only run JVM code: no createDataFrame(list) / Python map."""
    from masterflow.spark.bronze_batch import raw_records

    raw = raw_records(spark, ['{"a": 1}', '{"a": 2}'], first_offset=10)
    plan = raw._jdf.queryExecution().executedPlan().toString()
    assert "Python" not in plan and "ExistingRDD" not in plan, plan
    rows = sorted((r.offset, r.value.decode()) for r in raw.collect())
    assert rows == [(10, '{"a": 1}'), (11, '{"a": 2}')]
