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
