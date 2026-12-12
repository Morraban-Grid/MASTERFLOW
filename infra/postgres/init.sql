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

-- Metadata and lineage
CREATE SCHEMA IF NOT EXISTS metadata;

CREATE TABLE IF NOT EXISTS metadata.datasets (
    dataset_id  SERIAL PRIMARY KEY,
    name        TEXT NOT NULL UNIQUE,
    layer       TEXT NOT NULL CHECK (layer IN ('source', 'bronze', 'silver', 'gold', 'warehouse')),
    location    TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS metadata.pipeline_runs (
    run_id       BIGSERIAL PRIMARY KEY,
    pipeline     TEXT NOT NULL,
    status       TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'failed')),
    rows_in      BIGINT,
    rows_out     BIGINT,
    started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at  TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS metadata.lineage (
    lineage_id        BIGSERIAL PRIMARY KEY,
    run_id            BIGINT REFERENCES metadata.pipeline_runs (run_id),
    source_dataset_id INTEGER NOT NULL REFERENCES metadata.datasets (dataset_id),
    target_dataset_id INTEGER NOT NULL REFERENCES metadata.datasets (dataset_id),
    recorded_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Access control: read-only role for analysts (no login; grant it to real users)
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'analyst_ro') THEN
        CREATE ROLE analyst_ro NOLOGIN;
    END IF;
END $$;
GRANT USAGE ON SCHEMA public, metadata TO analyst_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA public, metadata TO analyst_ro;
