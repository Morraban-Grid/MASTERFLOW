"""OBS-05: structured (JSON) logs carrying level, timestamp, run_id and layer."""
import json
import sys
import uuid
from datetime import datetime

import pytest

from masterflow.utils.logging import get_logger, log_context


@pytest.fixture
def logger(capsys):
    # A fresh logger per test, created after capsys replaced sys.stderr
    return get_logger(f"test.{uuid.uuid4().hex}"), capsys


def _records(capsys):
    lines = [l for l in capsys.readouterr().err.splitlines() if l.startswith("{")]
    return [json.loads(l) for l in lines]


def test_OBS_05_every_line_is_json_with_level_timestamp_and_message(logger):
    log, capsys = logger
    log.info("hello %s", "world")
    (record,) = _records(capsys)
    assert record["level"] == "INFO" and record["message"] == "hello world"
    assert datetime.fromisoformat(record["timestamp"]).tzinfo is not None  # timezone-aware, ISO 8601
    assert record["logger"].startswith("test.")


def test_OBS_05_run_id_and_layer_are_attached_inside_a_log_context(logger):
    log, capsys = logger
    with log_context(run_id=7, layer="silver"):
        log.warning("inside")
    log.info("outside")
    inside, outside = _records(capsys)
    assert (inside["run_id"], inside["layer"], inside["level"]) == (7, "silver", "WARNING")
    assert "run_id" not in outside and "layer" not in outside


def test_OBS_05_contexts_nest_and_restore(logger):
    log, capsys = logger
    with log_context(layer="gold"):
        with log_context(run_id=3):
            log.info("both")
        log.info("only layer")
    both, only_layer = _records(capsys)
    assert (both["layer"], both["run_id"]) == ("gold", 3)
    assert only_layer["layer"] == "gold" and "run_id" not in only_layer


def test_OBS_05_exceptions_are_logged_as_a_field_not_a_multiline_traceback(logger):
    log, capsys = logger
    try:
        raise ValueError("boom")
    except ValueError:
        log.exception("failed")
    (record,) = _records(capsys)  # still exactly one JSON line
    assert record["level"] == "ERROR" and "ValueError: boom" in record["exception"]


def test_OBS_05_log_level_comes_from_the_environment(monkeypatch, capsys):
    monkeypatch.setenv("LOG_LEVEL", "ERROR")
    log = get_logger(f"test.{uuid.uuid4().hex}")
    log.info("hidden")
    log.error("shown")
    assert [r["message"] for r in _records(capsys)] == ["shown"]


def test_OBS_05_silver_job_logs_carry_its_run_id_and_layer(capsys, spark, tmp_path):
    from masterflow.spark.silver import run_silver_incremental

    class Store:
        def get_watermark(self, layer): return 0
        def start_run(self, layer): return 42
        def complete_layer_run(self, *args, **kwargs): pass
        def fail_run(self, run_id): pass

    run_silver_incremental(spark, store=Store(), bronze_path=str(tmp_path / "none"),
                           silver_path=str(tmp_path / "s"), rejected_path=str(tmp_path / "r"))
    records = [r for r in _records(capsys) if r["logger"] == "masterflow.spark.silver"]
    assert records and all(r["layer"] == "silver" and r["run_id"] == 42 for r in records)
