"""MET-04 / MET-AC3 / GLD-05: least-privilege roles. Needs TEST_DATABASE_URL (a superuser connection)."""
import os
from pathlib import Path

import pytest

pytest.importorskip("sqlalchemy")

URL = os.getenv("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not URL, reason="TEST_DATABASE_URL not set")

from sqlalchemy import create_engine, text  # noqa: E402
from sqlalchemy.exc import ProgrammingError  # noqa: E402

SQL_DIR = Path(__file__).resolve().parents[1] / "infra" / "postgres" / "sql"


@pytest.fixture
def engine():
    eng = create_engine(URL)
    with eng.begin() as conn:
        conn.execute(text("DROP SCHEMA IF EXISTS gold CASCADE"))
        conn.execute(text("DROP SCHEMA IF EXISTS metadata CASCADE"))
        conn.execute(text("CREATE TABLE IF NOT EXISTS public.cleaned_transactions (customer_id INT)"))
        for name in ("roles.sql", "metadata.sql", "gold.sql", "grants.sql"):
            conn.execute(text((SQL_DIR / name).read_text()))
    yield eng
    eng.dispose()


def _as(engine, role):
    conn = engine.connect()
    conn.execute(text(f"SET ROLE {role}"))
    conn.commit()  # a rollback after a denied statement must not revert the role switch
    return conn


def _denied(conn, sql):
    with pytest.raises(ProgrammingError, match="permission denied|must be owner"):
        conn.execute(text(sql))
    conn.rollback()


def test_MET_04_etl_writer_can_do_what_the_pipelines_need(engine):
    with _as(engine, "etl_writer") as conn:
        conn.execute(text("INSERT INTO metadata.pipeline_runs (pipeline, layer, status) VALUES ('x','bronze','running')"))
        conn.execute(text("INSERT INTO metadata.kafka_offsets VALUES ('t', 0, 5)"))
        conn.execute(text("INSERT INTO gold.customer_summary (customer_id, orders, lifetime_revenue, first_order_date, last_order_date) "
                          "VALUES (1, 1, 1, '2026-01-01', '2026-01-01')"))
        conn.execute(text("UPDATE gold.customer_summary SET orders = 2"))
        conn.execute(text("TRUNCATE public.cleaned_transactions"))
        conn.commit()


def test_MET_AC3_etl_writer_cannot_drop_or_alter_tables(engine):
    with _as(engine, "etl_writer") as conn:
        _denied(conn, "DROP TABLE gold.daily_sales")
        _denied(conn, "DROP TABLE metadata.pipeline_runs")
        _denied(conn, "ALTER TABLE gold.daily_sales ADD COLUMN x INT")
        _denied(conn, "CREATE TABLE gold.rogue (id INT)")


def test_MET_AC3_etl_writer_is_not_a_superuser_and_cannot_manage_roles(engine):
    with engine.connect() as conn:
        flags = conn.execute(text("SELECT rolsuper, rolcreaterole, rolcreatedb FROM pg_roles WHERE rolname='etl_writer'")).one()
    assert tuple(flags) == (False, False, False)


def test_MET_AC3_analyst_ro_reads_gold_and_metadata_but_cannot_write(engine):
    with _as(engine, "analyst_ro") as conn:
        assert conn.execute(text("SELECT count(*) FROM gold.daily_sales")).scalar() == 0
        assert conn.execute(text("SELECT count(*) FROM metadata.pipeline_runs")).scalar() == 0
        _denied(conn, "INSERT INTO gold.customer_summary VALUES (1, 1, 1, '2026-01-01', '2026-01-01')")
        _denied(conn, "INSERT INTO metadata.pipeline_runs (pipeline, layer, status) VALUES ('x','x','running')")
        _denied(conn, "DELETE FROM metadata.kafka_offsets")
        _denied(conn, "TRUNCATE gold.daily_sales")
        _denied(conn, "DROP TABLE gold.daily_sales")


def test_MET_04_roles_are_not_superusers(engine):
    with engine.connect() as conn:
        rows = conn.execute(text("SELECT rolname, rolsuper FROM pg_roles WHERE rolname IN ('etl_writer','analyst_ro')")).all()
    assert {r[0] for r in rows} == {"etl_writer", "analyst_ro"} and not any(r[1] for r in rows)
