"""Publishes Gold datasets to PostgreSQL with idempotent upserts (GLD-03, GLD-04)."""
from sqlalchemy import text
from sqlalchemy.engine import Engine

_UPSERT_DAILY = text("""
    INSERT INTO gold.daily_sales
        (transaction_day, product_category, store_location, transactions, units_sold, revenue, avg_ticket)
    VALUES (:transaction_day, :product_category, :store_location, :transactions, :units_sold, :revenue, :avg_ticket)
    ON CONFLICT (transaction_day, product_category, store_location) DO UPDATE SET
        transactions = EXCLUDED.transactions, units_sold = EXCLUDED.units_sold,
        revenue = EXCLUDED.revenue, avg_ticket = EXCLUDED.avg_ticket, updated_at = now()
""")

_UPSERT_CUSTOMER = text("""
    INSERT INTO gold.customer_summary (customer_id, orders, lifetime_revenue, first_order_date, last_order_date)
    VALUES (:customer_id, :orders, :lifetime_revenue, :first_order_date, :last_order_date)
    ON CONFLICT (customer_id) DO UPDATE SET
        orders = EXCLUDED.orders, lifetime_revenue = EXCLUDED.lifetime_revenue,
        first_order_date = EXCLUDED.first_order_date, last_order_date = EXCLUDED.last_order_date,
        updated_at = now()
""")


class PostgresGoldPublisher:
    """Gold aggregates are small, so rows are sent from the driver in one transaction per dataset."""

    def __init__(self, engine: Engine) -> None:
        self.engine = engine

    def upsert_daily_sales(self, rows: list[dict]) -> None:
        if rows:
            with self.engine.begin() as conn:
                conn.execute(_UPSERT_DAILY, rows)

    def upsert_customer_summary(self, rows: list[dict]) -> None:
        if rows:
            with self.engine.begin() as conn:
                conn.execute(_UPSERT_CUSTOMER, rows)
