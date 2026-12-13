"""DQ-03 / DQ-04 / DQ-AC3: severities, recording, metrics and the layer jobs (spec 010)."""
from datetime import date

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("great_expectations")

from masterflow.flows import medallion_flow as mf  # noqa: E402
from masterflow.quality import gate as gate_module  # noqa: E402
from masterflow.quality.expectations import silver_suite  # noqa: E402
from masterflow.quality.gate import QualityError, QualityResult, make_gate  # noqa: E402
from masterflow.spark.gold import run_gold_incremental  # noqa: E402
from masterflow.spark.silver import run_silver_incremental  # noqa: E402
from tests import test_gold_job as gold_tests  # noqa: E402
from tests import test_silver_job as silver_tests  # noqa: E402
from tests.test_quality_expectations import SILVER_SCHEMA, _silver_row  # noqa: E402


class RecordingStore:
    def __init__(self):
        self.recorded = []

    def record_quality_results(self, run_id, results):
        self.recorded.append((run_id, list(results)))


@pytest.fixture
def pushed(monkeypatch):
    calls = []
    monkeypatch.setattr(gate_module, "push_quality_metrics", lambda layer, failed: calls.append((layer, failed)))
    return calls


def _frame(spark, *rows):
    return spark.createDataFrame(list(rows), SILVER_SCHEMA)


def test_DQ_04_results_are_recorded_and_the_failed_count_is_pushed(spark, pushed):
    store = RecordingStore()
    results = make_gate("silver", store)(7, [silver_suite(_frame(spark, _silver_row(store=None)))])
    assert store.recorded == [(7, results)] and all(isinstance(r, QualityResult) for r in results)
    assert pushed == [("silver", 1)]  # only the store_location warning failed


def test_DQ_03_a_warn_failure_is_recorded_and_does_not_raise(spark, pushed):
    results = make_gate("silver", RecordingStore())(1, [silver_suite(_frame(spark, _silver_row(payment=None)))])
    assert [r.severity for r in results if not r.success] == ["warn"]


def test_DQ_03_an_error_failure_raises_after_recording_and_pushing(spark, pushed):
    store = RecordingStore()
    with pytest.raises(QualityError, match="quantity > 0"):
        make_gate("silver", store)(3, [silver_suite(_frame(spark, _silver_row(quantity=0)))])
    assert len(store.recorded) == 1 and pushed == [("silver", 1)]


# ---- DQ-AC3: the layer jobs --------------------------------------------------
def _failing_gate(run_id, suites):
    raise QualityError("silver: 1 error expectation(s) failed")


def _silver_env(spark, tmp_path):
    paths = {k: str(tmp_path / k) for k in ("bronze_path", "silver_path", "rejected_path")}
    spark.createDataFrame([silver_tests._brow("a", 1, 0), silver_tests._brow("b", 1, 1)],
                          silver_tests.BRONZE_SCHEMA).write.parquet(paths["bronze_path"])
    return silver_tests.FakeStore(), paths


def test_DQ_AC3_an_error_failure_fails_the_silver_run_and_writes_nothing(spark, tmp_path):
    store, paths = _silver_env(spark, tmp_path)
    with pytest.raises(QualityError):
        run_silver_incremental(spark, store=store, quality=_failing_gate, **paths)
    assert store.runs[1]["status"] == "failed" and store.watermark == 0
    assert not (tmp_path / "silver_path").exists() and not (tmp_path / "rejected_path").exists()


def test_DQ_AC3_the_failure_stops_the_pipeline_before_the_next_layer():
    calls, failures = [], []

    def run_layer(layer):
        calls.append(layer)
        if layer == "silver":
            raise QualityError("silver failed its quality gate")

    with pytest.raises(QualityError):
        mf.run_pipeline(mf.LAYERS, run_layer=run_layer, on_failure=lambda layer, exc: failures.append(layer))
    assert calls == ["bronze", "silver"] and failures == ["silver"]


def test_DQ_AC3_a_clean_silver_run_passes_the_real_gate_and_records_every_expectation(spark, tmp_path, pushed):
    store, paths = _silver_env(spark, tmp_path)
    quality_store = RecordingStore()
    result = run_silver_incremental(spark, store=store, quality=make_gate("silver", quality_store), **paths)
    assert result.rows_out == 2 and store.runs[1]["status"] == "succeeded"
    (run_id, results), = quality_store.recorded
    assert run_id == 1 and all(r.success for r in results) and pushed == [("silver", 0)]


def test_DQ_AC3_an_error_failure_fails_the_gold_run_and_publishes_nothing(spark, tmp_path):
    paths = {"silver_path": str(tmp_path / "silver"), "gold_path": str(tmp_path / "gold")}
    spark.createDataFrame([gold_tests._srow("a", 1, date(2026, 12, 10), 100.0, 1)],
                          gold_tests.SILVER_SCHEMA).write.partitionBy("transaction_day").parquet(paths["silver_path"])
    store, publisher = gold_tests.FakeStore(), gold_tests.FakePublisher()
    with pytest.raises(QualityError):
        run_gold_incremental(spark, store=store, publisher=publisher, quality=_failing_gate, **paths)
    assert store.runs[1]["status"] == "failed" and publisher.daily_calls == []
    assert not (tmp_path / "gold").exists()


def test_DQ_AC3_a_clean_gold_run_passes_the_real_gate(spark, tmp_path, pushed):
    paths = {"silver_path": str(tmp_path / "silver"), "gold_path": str(tmp_path / "gold")}
    spark.createDataFrame([gold_tests._srow("a", 1, date(2026, 12, 10), 100.0, 1),
                           gold_tests._srow("b", 2, date(2026, 12, 10), 50.0, 1)],
                          gold_tests.SILVER_SCHEMA).write.partitionBy("transaction_day").parquet(paths["silver_path"])
    quality_store = RecordingStore()
    result = run_gold_incremental(spark, store=gold_tests.FakeStore(), publisher=gold_tests.FakePublisher(),
                                  quality=make_gate("gold", quality_store), **paths)
    (_, results), = quality_store.recorded
    assert result.daily_rows == 1 and all(r.success for r in results)
    assert {r.suite for r in results} == {"gold_daily_sales", "gold_reconciliation"}
