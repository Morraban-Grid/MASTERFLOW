"""Spec 005: orchestration of the Medallion layers."""
import pytest

pytest.importorskip("prefect")

from masterflow.flows import medallion_flow as mf  # noqa: E402
from masterflow.flows.serve import schedule_interval_seconds  # noqa: E402


# ---- ORC-AC2 / ORC-05 / ORC-06: spark-submit command ---------------------
def test_ORC_AC2_command_has_master_url_jars_and_layer(monkeypatch):
    monkeypatch.setenv("SPARK_MASTER_URL", "spark://custom-master:7077")
    monkeypatch.setenv("SPARK_JARS", "/opt/jars/a.jar,/opt/jars/b.jar")
    cmd = mf.build_spark_submit_command("silver")

    assert cmd[0].endswith("spark-submit")
    assert cmd[cmd.index("--master") + 1] == "spark://custom-master:7077"
    assert cmd[cmd.index("--jars") + 1] == "/opt/jars/a.jar,/opt/jars/b.jar"
    assert cmd[-1] == "silver"
    assert cmd[-2].endswith("masterflow/spark/jobs.py")


def test_ORC_06_defaults_come_from_environment_not_code(monkeypatch):
    for var in ("SPARK_MASTER_URL", "SPARK_JARS"):
        monkeypatch.delenv(var, raising=False)
    cmd = mf.build_spark_submit_command("bronze")
    assert cmd[cmd.index("--master") + 1] == "spark://spark-master:7077"


def test_ORC_05_never_uses_docker_to_submit_jobs():
    cmd = mf.build_spark_submit_command("gold")
    assert "docker" not in " ".join(cmd)


def test_ORC_05_driver_is_reachable_from_executors(monkeypatch):
    monkeypatch.setenv("SPARK_DRIVER_HOST", "spark-runner")
    cmd = " ".join(mf.build_spark_submit_command("bronze"))
    assert "spark.driver.host=spark-runner" in cmd
    assert "spark.driver.bindAddress=0.0.0.0" in cmd


def test_unknown_layer_is_rejected():
    with pytest.raises(ValueError):
        mf.build_spark_submit_command("platinum")


# ---- ORC-02 / ORC-03 / ORC-AC1: ordering and failure handling ------------
def test_ORC_02_layers_run_in_medallion_order():
    assert mf.LAYERS == ("bronze", "silver", "gold")
    calls = []
    done = mf.run_pipeline(mf.LAYERS, run_layer=calls.append, on_failure=lambda *_: None)
    assert calls == ["bronze", "silver", "gold"] and done == ["bronze", "silver", "gold"]


def test_ORC_AC1_failed_silver_skips_gold_and_marks_run_failed():
    calls, failures = [], []

    def run_layer(layer):
        calls.append(layer)
        if layer == "silver":
            raise RuntimeError("spark-submit exited with 1")

    with pytest.raises(RuntimeError, match="spark-submit"):
        mf.run_pipeline(mf.LAYERS, run_layer=run_layer, on_failure=lambda layer, exc: failures.append(layer))

    assert calls == ["bronze", "silver"]  # gold never executed
    assert failures == ["silver"]


def test_ORC_03_failure_hook_errors_do_not_mask_the_original_error():
    def run_layer(layer):
        raise RuntimeError("original")

    def broken_hook(layer, exc):
        raise ConnectionError("metadata db down")

    with pytest.raises(RuntimeError, match="original"):
        mf.run_pipeline(["bronze"], run_layer=run_layer, on_failure=broken_hook)


# ---- ORC-02: retries and timeouts ----------------------------------------
def test_ORC_02_layer_task_has_retries_and_timeout():
    assert mf.spark_layer.retries >= 1
    assert mf.spark_layer.timeout_seconds and mf.spark_layer.timeout_seconds > 0


def test_flow_is_named_medallion_pipeline():
    assert mf.medallion_pipeline.name == "medallion-pipeline"


# ---- ORC-04: schedule -----------------------------------------------------
def test_ORC_04_default_schedule_is_every_five_minutes(monkeypatch):
    monkeypatch.delenv("MEDALLION_INTERVAL_SECONDS", raising=False)
    assert schedule_interval_seconds() == 300


def test_ORC_04_schedule_is_configurable_and_validated(monkeypatch):
    monkeypatch.setenv("MEDALLION_INTERVAL_SECONDS", "60")
    assert schedule_interval_seconds() == 60
    monkeypatch.setenv("MEDALLION_INTERVAL_SECONDS", "0")
    assert schedule_interval_seconds() == 300
    monkeypatch.setenv("MEDALLION_INTERVAL_SECONDS", "abc")
    assert schedule_interval_seconds() == 300


# ---- OBS-02: metrics reporting hook ---------------------------------------
def test_OBS_02_success_hook_runs_for_each_completed_layer_with_its_duration():
    seen = []
    mf.run_pipeline(mf.LAYERS, run_layer=lambda layer: None, on_failure=lambda *_: None,
                    on_success=lambda layer, seconds: seen.append((layer, seconds)))
    assert [layer for layer, _ in seen] == ["bronze", "silver", "gold"]
    assert all(seconds >= 0 for _, seconds in seen)


def test_OBS_02_success_hook_is_not_called_for_the_failed_layer():
    seen = []

    def run_layer(layer):
        if layer == "silver":
            raise RuntimeError("boom")

    with pytest.raises(RuntimeError):
        mf.run_pipeline(mf.LAYERS, run_layer=run_layer, on_failure=lambda *_: None,
                        on_success=lambda layer, seconds: seen.append(layer))
    assert seen == ["bronze"]


def test_OBS_02_a_failing_metrics_hook_never_breaks_the_pipeline():
    def broken(layer, seconds):
        raise ConnectionError("pushgateway down")

    done = mf.run_pipeline(mf.LAYERS, run_layer=lambda layer: None, on_failure=lambda *_: None, on_success=broken)
    assert done == ["bronze", "silver", "gold"]
