-- Bootstrap for the Masterflow-Grid PostgreSQL instance.
-- masterflow_db is created by the image; retail_raw is created here.
SELECT 'CREATE DATABASE retail_raw'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'retail_raw')\gexec

\connect retail_raw
CREATE TABLE IF NOT EXISTS public.transactions_raw (
    customer_id       INTEGER,
    product_id        TEXT,
    quantity          INTEGER,
    price             NUMERIC(12, 2),
    transaction_date  TIMESTAMP,
    payment_method    TEXT,
    store_location    TEXT,
    product_category  TEXT,
    discount_applied  NUMERIC(5, 2),
    total_amount      NUMERIC(14, 2)
);

\connect masterflow_db
CREATE TABLE IF NOT EXISTS public.cleaned_transactions (
    customer_id             INTEGER,
    product_id              TEXT,
    quantity                INTEGER,
    price                   NUMERIC(12, 2),
    transaction_date        TIMESTAMP,
    payment_method          TEXT,
    store_location          TEXT,
    product_category        TEXT,
    discount_applied        NUMERIC(5, 2),
    total_amount            NUMERIC(14, 2),
    calculated_total_amount NUMERIC(14, 2)
);

-- Metadata, run tracking and Kafka offsets
\i /sql/metadata.sql

-- Access control: read-only role for analysts (no login; grant it to real users)
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'analyst_ro') THEN
        CREATE ROLE analyst_ro NOLOGIN;
    END IF;
END $$;
GRANT USAGE ON SCHEMA public, metadata TO analyst_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA public, metadata TO analyst_ro;
