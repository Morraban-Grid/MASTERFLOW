# Masterflow-Grid — Real-time Data Engineering Ecosystem

[![CI](https://github.com/Morraban-Grid/masterflow-grid/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/Morraban-Grid/masterflow-grid/actions/workflows/ci.yml)

A containerized data engineering platform that implements a **Medallion Architecture**
(Bronze → Silver → Gold) to manage end-to-end ETL/ELT pipelines, from real-time event
ingestion to business-ready aggregates, with full observability.

**Technologies:** Apache Spark (PySpark), Kafka, Go, Python, PostgreSQL, MinIO, Prefect, Prometheus, Grafana

## Architecture

```
            ┌────────────┐   JSON events   ┌───────┐
            │ Go producer├────────────────►│ Kafka │
            └─────┬──────┘                 └───┬───┘
                  │ /metrics                   │ Spark (PySpark 3.5.0)
                  ▼                            ▼
           ┌────────────┐   ┌──────────────────────────────────┐
           │ Prometheus ├──►│ MinIO (S3): Bronze → Silver → Gold│
           └─────┬──────┘   └──────────────────────────────────┘
                 ▼                       ▲ orchestrated by Prefect 2.x
             Grafana                     │
                              ┌──────────┴──────────┐
                              │ PostgreSQL 15       │
                              │ retail_raw ─ETL─► masterflow_db │
                              │ metadata / lineage / access control │
                              └─────────────────────┘
```

| Layer / component | What it does |
|---|---|
| **Go producer** (`producers/go`) | High-concurrency goroutine workers stream retail transactions to Kafka with `acks=all` and expose Prometheus metrics. |
| **Bronze** | Raw Kafka events parsed to typed Parquet in MinIO, with Kafka metadata kept for traceability. |
| **Silver** | Validated, deduplicated data with recomputed `total_amount`. |
| **Gold** | Business-ready daily sales by category and store. |
| **PostgreSQL 15** | `retail_raw` source and `masterflow_db`, plus the `metadata` schema (datasets, runs, offsets, lineage) and least-privilege roles (`etl_writer`, read-only `analyst_ro`). |
| **Batch ETL** | `retail_raw` enters Bronze as a second source (`source=batch`) so Silver and Gold are shared; the direct "warehouse path" into `cleaned_transactions` applies the same rules as Silver. |
| **Prefect 2.x** | Flows for the Medallion jobs (`medallion_flow.py`) and the batch ETL (`retail_transactions_flow.py`). |
| **Prometheus + Grafana** | Scrapes the producer, Kafka, PostgreSQL, MinIO and a Pushgateway (pipeline run metrics); Prefect is probed through `blackbox-exporter`. Alert rules and three provisioned dashboards (Producer, Pipeline health, Infrastructure). |

## Project structure

```
masterflow-grid/
├── docker-compose.yml          # Full local stack
├── specs/                      # Spec-driven development: requirements and acceptance criteria (001-009)
├── infra/                      # PostgreSQL init, Prometheus (rules, blackbox), Grafana dashboards
├── producers/go/               # Go Kafka producer (+ Dockerfile, tests)
├── src/masterflow/
│   ├── core/                   # Abstract ETL contracts and pipeline
│   ├── extractors/ transformers/ loaders/   # Batch ETL implementations
│   ├── rules/                  # Business rules (spec 003): constants and the pandas implementation
│   ├── spark/                  # Bronze, Silver, Gold and the Spark jobs (incl. batch -> Bronze)
│   ├── flows/                  # Prefect flows
│   ├── metadata/ observability/ serving/   # Run tracking and lineage, pipeline metrics, Gold publication
│   ├── connections/ config/ utils/
├── scripts/                    # Spec traceability check, CI environment generator
├── .github/workflows/ci.yml    # CI: lint, unit tests, Go, static checks, E2E smoke
└── tests/                      # pytest suite (tests/e2e needs the running stack)
```

## Getting started

Requirements: Docker + Docker Compose, Python 3.12, Go 1.26+ (only to run Go tests locally). Developed on WSL2 (Ubuntu 24.04).

```bash
git clone https://github.com/Morraban-Grid/masterflow-grid.git
cd masterflow-grid

cp .env.example .env        # then fill in your own credentials (never commit .env)
docker compose up -d --build

python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
```

Once the stack is up the producer streams events and the `spark-runner` container runs the `medallion-pipeline`
deployment every `MEDALLION_INTERVAL_SECONDS` (default 300 s). To run the flows by hand:

```bash
export PYTHONPATH=src
python -m masterflow.flows.medallion_flow             # Kafka -> Bronze -> Silver -> Gold
python -m masterflow.flows.retail_transactions_flow   # retail_raw -> masterflow_db
```

Service UIs: Spark `:8080` (`SPARK_MASTER_UI_PORT`), Prefect `:4200`, MinIO console `:9001`, Prometheus `:9090`,
Pushgateway `:9091`, Grafana `:3000`.

The batch path into Bronze (`retail_raw` rows with `source=batch`) runs as the `batch-ingest` deployment every
`BATCH_INTERVAL_SECONDS` (default 300 s); Silver and Gold pick the rows up in their next run. Insert data into
`retail_raw.public.transactions_raw` to feed it. On a database volume created before this change, run
`GRANT SELECT ON public.transactions_raw TO etl_writer;` in `retail_raw` once.

## Testing

```bash
pytest                                  # Python (Spark tests need Java 17+); E2E tests are skipped
cd producers/go && go test ./...        # Go
ruff check .                            # lint (pip install ruff)
python scripts/check_traceability.py    # every acceptance criterion of the specs has a test
```

End-to-end smoke test (the same one CI runs; needs Docker):

```bash
python scripts/make_ci_env.py           # .env from .env.example with throw-away values (local use only)
docker compose up -d --build --wait
E2E=1 pytest --noconftest tests/e2e
```

CI (`.github/workflows/ci.yml`) runs on every push and pull request: lint and unit tests, Go vet/test,
`docker compose config`, `promtool`, gitleaks and the E2E smoke job.

## Design decisions

- Strict separation between ETL logic and orchestration.
- Abstract contracts (`Extractor`, `Transformer`, `Loader`) to make extensions easy.
- Idempotent loads (truncate + insert in a single transaction).
- Pure, unit-testable transformation functions for every Medallion layer.
- No secrets in the repository: all credentials are read from environment variables.

## Roadmap

Proposed in [`specs/011-roadmap.md`](specs/011-roadmap.md) (Draft): dimension history (SCD type 2) and, only if
latency matters, streaming for the Bronze layer. Incremental loads, run/lineage tracking and data quality
checks ([`specs/010-data-quality.md`](specs/010-data-quality.md)) are delivered or in progress.
