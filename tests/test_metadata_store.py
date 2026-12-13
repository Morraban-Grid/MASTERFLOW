"""PostgreSQL metadata store (BRZ-02, MET-06). Needs TEST_DATABASE_URL, e.g. a throw-away local container."""
import os
from pathlib import Path

import pytest

pytest.importorskip("sqlalchemy")

URL = os.getenv("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not URL, reason="TEST_DATABASE_URL not set")

from sqlalchemy import create_engine, text  # noqa: E402

from masterflow.metadata.store import PostgresMetadataStore  # noqa: E402

DDL = Path(__file__).resolve().parents[1] / "infra" / "postgres" / "sql" / "metadata.sql"


@pytest.fixture
def store():
    engine = create_engine(URL)
    with engine.begin() as conn:
        conn.execute(text("DROP SCHEMA IF EXISTS metadata CASCADE"))
        conn.execute(text(DDL.read_text()))
    yield PostgresMetadataStore(engine), engine
    engine.dispose()


def _scalar(engine, sql, **params):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).scalar()


def test_no_offsets_before_first_commit(store):
    s, _ = store
    assert s.get_committed("t") == {}


def test_complete_run_commits_offsets_and_counts_atomically(store):
    s, engine = store
    run_id = s.start_run("bronze")
    s.complete_run(run_id, "t", {0: 9, 1: 4}, rows_in=15, rows_out=14, rows_rejected=1)

    assert s.get_committed("t") == {0: 9, 1: 4}
    row = _scalar(engine, "SELECT status || ':' || rows_in || ':' || rows_out || ':' || rows_rejected FROM metadata.pipeline_runs WHERE run_id=:r", r=run_id)
    assert row == "succeeded:15:14:1"


def test_offsets_only_move_forward(store):
    s, _ = store
    s.complete_run(s.start_run("bronze"), "t", {0: 9}, 1, 1, 0)
    s.complete_run(s.start_run("bronze"), "t", {0: 19}, 1, 1, 0)
    assert s.get_committed("t") == {0: 19}


def test_fail_run_does_not_touch_offsets(store):
    s, engine = store
    s.complete_run(s.start_run("bronze"), "t", {0: 9}, 1, 1, 0)
    run_id = s.start_run("bronze")
    s.fail_run(run_id)
    assert s.get_committed("t") == {0: 9}
    assert _scalar(engine, "SELECT status FROM metadata.pipeline_runs WHERE run_id=:r", r=run_id) == "failed"


def test_commit_and_completion_are_one_transaction(store):
    """MET-06: if the run update fails, offsets must not advance."""
    s, engine = store
    with pytest.raises(Exception):
        s.complete_run(999999, "t", {0: 5}, 1, 1, 0)  # unknown run_id -> must roll back
    assert s.get_committed("t") == {}


def test_layer_run_records_duplicates_and_watermark(store):
    s, engine = store
    assert s.get_watermark("silver") == 0
    run_id = s.start_run("silver")
    s.complete_layer_run(run_id, rows_in=10, rows_out=6, rows_rejected=3, rows_duplicates=1, watermark=4)
    assert s.get_watermark("silver") == 4
    assert _scalar(engine, "SELECT rows_duplicates FROM metadata.pipeline_runs WHERE run_id=:r", r=run_id) == 1


def test_watermark_ignores_failed_runs_and_never_moves_back(store):
    s, _ = store
    s.complete_layer_run(s.start_run("silver"), 1, 1, 0, 0, watermark=7)
    s.fail_run(s.start_run("silver"))
    s.complete_layer_run(s.start_run("silver"), 0, 0, 0, 0, watermark=None)
    assert s.get_watermark("silver") == 7
    assert s.get_watermark("gold") == 0


def test_fail_open_runs_marks_only_running_runs_of_that_layer(store):
    s, engine = store
    stuck = s.start_run("silver")          # JVM killed: row left as running
    done = s.start_run("silver")
    s.complete_layer_run(done, 1, 1, 0)
    other = s.start_run("gold")

    assert s.fail_open_runs("silver") == 1
    status = lambda r: _scalar(engine, "SELECT status FROM metadata.pipeline_runs WHERE run_id=:r", r=r)
    assert (status(stuck), status(done), status(other)) == ("failed", "succeeded", "running")


# ---- MET-03 / MET-AC1 / MET-AC2: lineage recorded with the run ------------
from masterflow.metadata.lineage import lineage_for  # noqa: E402


def _edges(engine, run_id):
    sql = ("SELECT s.name, t.name FROM metadata.lineage l "
           "JOIN metadata.datasets s ON s.dataset_id = l.source_dataset_id "
           "JOIN metadata.datasets t ON t.dataset_id = l.target_dataset_id "
           "WHERE l.run_id = :r ORDER BY 1, 2")
    with engine.connect() as conn:
        return [tuple(r) for r in conn.execute(text(sql), {"r": run_id})]


def test_MET_AC1_successful_layer_run_leaves_one_succeeded_run_and_its_edges(store):
    s, engine = store
    run_id = s.start_run("silver")
    s.complete_layer_run(run_id, 4, 4, 0, 0, watermark=1, lineage=lineage_for("silver"))

    assert _scalar(engine, "SELECT count(*) FROM metadata.pipeline_runs WHERE status='succeeded'") == 1
    assert _edges(engine, run_id) == [("bronze.transactions", "silver.transactions")]


def test_MET_AC1_bronze_run_records_its_edge_together_with_the_offsets(store):
    s, engine = store
    run_id = s.start_run("bronze")
    s.complete_run(run_id, "t", {0: 3}, 4, 4, 0, lineage=lineage_for("bronze"))
    assert _edges(engine, run_id) == [("kafka.retail.transactions", "bronze.transactions")]
    assert s.get_committed("t") == {0: 3}


def test_MET_03_datasets_are_registered_once_across_runs(store):
    s, engine = store
    for _ in range(3):
        s.complete_layer_run(s.start_run("silver"), 1, 1, 0, 0, lineage=lineage_for("silver"))
    assert _scalar(engine, "SELECT count(*) FROM metadata.datasets WHERE name = 'silver.transactions'") == 1
    assert _scalar(engine, "SELECT count(*) FROM metadata.lineage") == 3  # one edge per run


def test_MET_AC2_failed_run_records_no_lineage_and_keeps_offsets(store):
    s, engine = store
    s.complete_run(s.start_run("bronze"), "t", {0: 9}, 1, 1, 0, lineage=lineage_for("bronze"))
    failed = s.start_run("bronze")
    s.fail_run(failed)
    assert _edges(engine, failed) == []
    assert s.get_committed("t") == {0: 9}
    assert _scalar(engine, "SELECT status FROM metadata.pipeline_runs WHERE run_id=:r", r=failed) == "failed"


def test_MET_06_lineage_and_completion_are_one_transaction(store):
    s, engine = store
    with pytest.raises(Exception):
        s.complete_layer_run(999999, 1, 1, 0, 0, lineage=lineage_for("silver"))  # unknown run
    assert _scalar(engine, "SELECT count(*) FROM metadata.lineage") == 0
    assert _scalar(engine, "SELECT count(*) FROM metadata.datasets") == 0


# ---- OBS-02: counts of the latest successful run (source of the pipeline metrics) ----
def test_OBS_02_last_run_summary_returns_the_latest_succeeded_run(store):
    s, _ = store
    assert s.get_last_run_summary("silver") is None
    s.complete_layer_run(s.start_run("silver"), 10, 8, 2, 0)
    s.complete_layer_run(s.start_run("silver"), 20, 15, 4, 1)
    s.fail_run(s.start_run("silver"))  # a failed run must not become "the last run"
    s.complete_layer_run(s.start_run("gold"), 99, 9, 0, 0)

    assert s.get_last_run_summary("silver") == {"rows_in": 20, "rows_out": 15, "rows_rejected": 4}


def test_DQ_04_quality_results_are_stored_per_run(store):
    """spec 010: one row per expectation, tied to its run."""
    from masterflow.quality.gate import QualityResult

    store, engine = store
    run_id = store.start_run("silver")
    store.record_quality_results(run_id, [
        QualityResult("silver", "SLV-R1: quantity > 0", "error", True, 10, 0),
        QualityResult("silver", "payment_method is not null", "warn", False, 10, 2),
    ])
    with engine.connect() as conn:
        rows = conn.execute(text("SELECT expectation, severity, success, observed, failed "
                                 "FROM metadata.quality_results WHERE run_id = :r ORDER BY result_id"),
                            {"r": run_id}).all()
    assert rows == [("SLV-R1: quantity > 0", "error", True, 10, 0), ("payment_method is not null", "warn", False, 10, 2)]
