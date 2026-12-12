-- Gold serving schema (idempotent). Requires roles.sql.
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.daily_sales (
    transaction_day   DATE NOT NULL,
    product_category  TEXT NOT NULL,
    store_location    TEXT NOT NULL,
    transactions      BIGINT NOT NULL,
    units_sold        BIGINT NOT NULL,
    revenue           NUMERIC(16, 2) NOT NULL,
    avg_ticket        NUMERIC(14, 2) NOT NULL,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (transaction_day, product_category, store_location)
);

CREATE TABLE IF NOT EXISTS gold.customer_summary (
    customer_id       INTEGER PRIMARY KEY,
    orders            BIGINT NOT NULL,
    lifetime_revenue  NUMERIC(16, 2) NOT NULL,
    first_order_date  DATE NOT NULL,
    last_order_date   DATE NOT NULL,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- GLD-05: analysts read Gold only through the read-only role
GRANT USAGE ON SCHEMA gold TO analyst_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO analyst_ro;
