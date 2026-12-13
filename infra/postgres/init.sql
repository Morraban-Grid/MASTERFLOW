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

-- Roles, metadata (run tracking, Kafka offsets), Gold serving schema and least-privilege grants.
-- Role passwords are set afterwards by 20-logins.sh from environment variables.
\i /sql/roles.sql
\i /sql/metadata.sql
\i /sql/gold.sql
\i /sql/grants.sql

-- The batch path (spec 008) reads retail_raw with the same login: SELECT on the source table and nothing else.
-- Existing volumes do not re-run init scripts: apply this GRANT by hand there.
\connect retail_raw
GRANT SELECT ON public.transactions_raw TO etl_writer;
