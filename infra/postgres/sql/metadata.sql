-- Metadata schema (idempotent). Applied to masterflow_db by init.sql.
CREATE SCHEMA IF NOT EXISTS metadata;

CREATE TABLE IF NOT EXISTS metadata.datasets (
    dataset_id  SERIAL PRIMARY KEY,
    name        TEXT NOT NULL UNIQUE,
    layer       TEXT NOT NULL CHECK (layer IN ('source', 'bronze', 'silver', 'gold', 'warehouse')),
    location    TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS metadata.pipeline_runs (
    run_id         BIGSERIAL PRIMARY KEY,
    pipeline       TEXT NOT NULL,
    layer          TEXT NOT NULL,
    status         TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'failed')),
    rows_in        BIGINT,
    rows_out       BIGINT,
    rows_rejected  BIGINT,
    rows_duplicates BIGINT,
    watermark      BIGINT,
    started_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at    TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS metadata.kafka_offsets (
    topic                 TEXT NOT NULL,
    partition_id          INTEGER NOT NULL,
    last_committed_offset BIGINT NOT NULL,
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (topic, partition_id)
);

CREATE TABLE IF NOT EXISTS metadata.lineage (
    lineage_id        BIGSERIAL PRIMARY KEY,
    run_id            BIGINT REFERENCES metadata.pipeline_runs (run_id),
    source_dataset_id INTEGER NOT NULL REFERENCES metadata.datasets (dataset_id),
    target_dataset_id INTEGER NOT NULL REFERENCES metadata.datasets (dataset_id),
    recorded_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Data quality outcomes (spec 010): one row per expectation per run.
CREATE TABLE IF NOT EXISTS metadata.quality_results (
    result_id   BIGSERIAL PRIMARY KEY,
    run_id      BIGINT NOT NULL REFERENCES metadata.pipeline_runs (run_id),
    suite       TEXT NOT NULL,
    expectation TEXT NOT NULL,
    severity    TEXT NOT NULL CHECK (severity IN ('error', 'warn')),
    success     BOOLEAN NOT NULL,
    observed    BIGINT NOT NULL,
    failed      BIGINT NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
