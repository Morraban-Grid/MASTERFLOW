"""Spec 008: the batch ingestion is wired into the compose stack and scheduled."""
import re
from pathlib import Path

import pandas as pd
import pytest

pytest.importorskip("prefect")

from masterflow.extractors.retail_db_extractor import RetailDBExtractor  # noqa: E402
from masterflow.flows import medallion_flow as mf  # noqa: E402
from masterflow.flows import serve as serve_module  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent


def _compose_service(name: str) -> str:
    text = (ROOT / "docker-compose.yml").read_text()
    match = re.search(rf"^  {re.escape(name)}:\n(.*?)(?=^  \S|\Z)", text, re.S | re.M)
    assert match, f"service {name} not found"
    return match.group(1)


def test_BAT_01_spark_submit_accepts_the_batch_layer_but_it_is_not_a_medallion_layer(monkeypatch):
    assert mf.build_spark_submit_command("batch")[-1] == "batch"
    assert "batch" not in mf.LAYERS  # ORC-02: the Medallion pipeline stays Bronze -> Silver -> Gold


def test_BAT_01_batch_ingest_flow_runs_only_the_batch_layer(monkeypatch):
    seen = []
    monkeypatch.setattr(mf, "run_pipeline", lambda layers, **kwargs: seen.append(tuple(layers)) or list(layers))
    assert mf.batch_ingest.fn() == ["batch"] and seen == [("batch",)]


def test_BAT_01_both_deployments_are_served_with_their_own_interval(monkeypatch):
    captured = []
    monkeypatch.setattr(serve_module, "serve", lambda *deployments: captured.extend(deployments))
    monkeypatch.setenv("MEDALLION_INTERVAL_SECONDS", "120")
    monkeypatch.setenv("BATCH_INTERVAL_SECONDS", "600")
    serve_module.main()
    assert [d.name for d in captured] == ["medallion-scheduled", "batch-scheduled"]
    assert [d.schedules[0].schedule.interval.total_seconds() for d in captured] == [120, 600]


def test_BAT_01_batch_interval_falls_back_to_the_default(monkeypatch):
    monkeypatch.setenv("BATCH_INTERVAL_SECONDS", "not-a-number")
    assert serve_module.schedule_interval_seconds("BATCH_INTERVAL_SECONDS") == 300


def test_BAT_01_runner_gets_the_retail_connection_without_the_superuser():
    runner = _compose_service("spark-runner")
    for variable in ("RETAIL_DB_HOST", "RETAIL_DB_PORT", "RETAIL_DB_NAME", "RETAIL_DB_USER", "RETAIL_DB_PASSWORD"):
        assert variable in runner, variable
    assert "RETAIL_DB_USER: etl_writer" in runner and "RETAIL_DB_PASSWORD: ${ETL_WRITER_PASSWORD" in runner
    assert "POSTGRES_PASSWORD" not in runner and "BATCH_INTERVAL_SECONDS" in runner


def test_BAT_01_etl_writer_can_only_select_from_the_source_table():
    init = (ROOT / "infra" / "postgres" / "init.sql").read_text()
    grants = re.findall(r"GRANT\s+(.+?)\s+ON\s+public\.transactions_raw\s+TO\s+(\w+)", init, re.I)
    assert grants == [("SELECT", "etl_writer")]
    assert init.index("\\connect retail_raw", init.index("grants.sql")) > 0  # after the role exists


def test_BAT_01_an_empty_source_is_not_an_error_for_the_scheduled_batch_only():
    extractor = object.__new__(RetailDBExtractor)
    extractor.allow_empty = True
    extractor._validate_dataframe(pd.DataFrame())  # no exception
    extractor.allow_empty = False
    with pytest.raises(ValueError, match="empty"):
        extractor._validate_dataframe(pd.DataFrame())


def test_BAT_01_pandas_reads_sql_through_the_installed_sqlalchemy():
    """Regression: pandas 3 plus Prefect 2's SQLAlchemy < 2.0.36 made read_sql fail inside the runner."""
    from sqlalchemy import create_engine, text

    engine = create_engine("sqlite://")
    with engine.begin() as connection:
        connection.execute(text("CREATE TABLE t (a INTEGER)"))
        connection.execute(text("INSERT INTO t VALUES (1), (2)"))
    with engine.connect() as connection:
        assert len(pd.read_sql(text("SELECT * FROM t"), connection)) == 2
