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
| **PostgreSQL 15** | `retail_raw` → `masterflow_db` batch ETL (SQLAlchemy + psycopg2), plus `metadata` schema for datasets, runs and lineage, and a read-only `analyst_ro` role. |
| **Prefect 2.x** | Flows for the Medallion jobs (`medallion_flow.py`) and the batch ETL (`retail_transactions_flow.py`). |
| **Prometheus + Grafana** | Metrics scraping and a provisioned producer dashboard. |

## Project structure

```
masterflow-grid/
├── docker-compose.yml          # Full local stack
├── infra/                      # PostgreSQL init, Prometheus and Grafana provisioning
├── producers/go/               # Go Kafka producer (+ Dockerfile, tests)
├── src/masterflow/
│   ├── core/                   # Abstract ETL contracts and pipeline
│   ├── extractors/ transformers/ loaders/   # Batch ETL implementations
│   ├── spark/                  # Medallion transformations and Spark jobs
│   ├── flows/                  # Prefect flows
│   ├── connections/ config/ utils/
└── tests/                      # pytest suite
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

Run the pipelines (the producer starts streaming as soon as the stack is up):

```bash
export PYTHONPATH=src
python -m masterflow.flows.medallion_flow             # Kafka -> Bronze -> Silver -> Gold
python -m masterflow.flows.retail_transactions_flow   # retail_raw -> masterflow_db
```

Service UIs: Spark `:8080`, MinIO console `:9001`, Prometheus `:9090`, Grafana `:3000`.

## Testing

```bash
pytest                                  # Python (Spark tests need Java 17+)
cd producers/go && go test ./...        # Go
```

## Design decisions

- Strict separation between ETL logic and orchestration.
- Abstract contracts (`Extractor`, `Transformer`, `Loader`) to make extensions easy.
- Idempotent loads (truncate + insert in a single transaction).
- Pure, unit-testable transformation functions for every Medallion layer.
- No secrets in the repository: all credentials are read from environment variables.

## Roadmap

- Incremental loads and Slowly Changing Dimensions
- Data quality checks with Great Expectations
- Structured streaming for the Bronze layer
- Writing pipeline runs and lineage into the `metadata` schema
