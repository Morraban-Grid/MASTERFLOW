"""GLD-AC3 / GLD-AC4 / GLD-05: PostgreSQL publication. Needs TEST_DATABASE_URL."""
import os
from datetime import date
from pathlib import Path

import pytest

pytest.importorskip("sqlalchemy")

URL = os.getenv("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not URL, reason="TEST_DATABASE_URL not set")

from sqlalchemy import create_engine, text  # noqa: E402
from sqlalchemy.exc import ProgrammingError  # noqa: E402

from masterflow.serving.gold_publisher import PostgresGoldPublisher  # noqa: E402

SQL_DIR = Path(__file__).resolve().parents[1] / "infra" / "postgres" / "sql"


@pytest.fixture
def pg():
    engine = create_engine(URL)
    with engine.begin() as conn:
        conn.execute(text("DROP SCHEMA IF EXISTS gold CASCADE"))
        conn.execute(text("DROP SCHEMA IF EXISTS metadata CASCADE"))
        for name in ("roles.sql", "metadata.sql", "gold.sql", "grants.sql"):
            conn.execute(text((SQL_DIR / name).read_text()))
    yield PostgresGoldPublisher(engine), engine
    engine.dispose()


def _daily(revenue=280.0, day=date(2026, 12, 10)):
    return {"transaction_day": day, "product_category": "Toys", "store_location": "Lima",
            "transactions": 2, "units_sold": 3, "revenue": revenue, "avg_ticket": revenue / 2}


def _customer(revenue=280.0):
    return {"customer_id": 1, "orders": 2, "lifetime_revenue": revenue,
            "first_order_date": date(2026, 12, 10), "last_order_date": date(2026, 12, 11)}


def _snapshot(engine, table):
    with engine.connect() as conn:
        cols = "transaction_day, product_category, store_location, transactions, units_sold, revenue, avg_ticket" \
            if table == "daily_sales" else "customer_id, orders, lifetime_revenue, first_order_date, last_order_date"
        return [tuple(r) for r in conn.execute(text(f"SELECT {cols} FROM gold.{table} ORDER BY 1"))]


def test_GLD_AC3_publishing_twice_leaves_identical_rows(pg):
    pub, engine = pg
    pub.upsert_daily_sales([_daily()])
    pub.upsert_customer_summary([_customer()])
    first = (_snapshot(engine, "daily_sales"), _snapshot(engine, "customer_summary"))

    pub.upsert_daily_sales([_daily()])
    pub.upsert_customer_summary([_customer()])
    assert (_snapshot(engine, "daily_sales"), _snapshot(engine, "customer_summary")) == first
    assert len(first[0]) == 1 and len(first[1]) == 1


def test_GLD_04_upsert_updates_changed_values(pg):
    pub, engine = pg
    pub.upsert_daily_sales([_daily(revenue=280.0)])
    pub.upsert_daily_sales([_daily(revenue=300.0)])
    rows = _snapshot(engine, "daily_sales")
    assert len(rows) == 1 and float(rows[0][5]) == 300.0


def test_GLD_03_each_dataset_is_published_in_one_transaction(pg):
    pub, engine = pg
    bad = _daily(day=date(2026, 12, 11))
    bad["transactions"] = None  # violates NOT NULL
    with pytest.raises(Exception):
        pub.upsert_daily_sales([_daily(), bad])
    assert _snapshot(engine, "daily_sales") == []  # nothing from the failed batch persisted


def test_empty_batches_are_a_no_op(pg):
    pub, engine = pg
    pub.upsert_daily_sales([])
    pub.upsert_customer_summary([])
    assert _snapshot(engine, "daily_sales") == []


def test_GLD_AC4_analyst_ro_can_read_but_not_write(pg):
    pub, engine = pg
    pub.upsert_daily_sales([_daily()])
    with engine.connect() as conn:
        conn.execute(text("SET ROLE analyst_ro"))
        assert conn.execute(text("SELECT count(*) FROM gold.daily_sales")).scalar() == 1
        assert conn.execute(text("SELECT count(*) FROM gold.customer_summary")).scalar() == 0
        with pytest.raises(ProgrammingError, match="permission denied"):
            conn.execute(text("INSERT INTO gold.daily_sales VALUES ('2026-01-01','x','y',1,1,1,1)"))
