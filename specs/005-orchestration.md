# 005 — Orchestration

Status: Implemented

## Requirements
- **ORC-01** A self-hosted Prefect 2.x server (free, OSS) MUST run in `docker-compose` with its UI exposed.
- **ORC-02** Flow `medallion-pipeline` MUST run Bronze → Silver → Gold in order (the Gold job publishes to PostgreSQL itself), each as a task with retries (≥ 1) and a timeout.
- **ORC-03** A failed layer MUST stop downstream layers and mark the run `failed` in `metadata`.
- **ORC-04** The flow MUST be schedulable (default every 5 minutes) via a Prefect deployment defined in code.
- **ORC-05** Spark jobs MUST be submitted without `docker exec` from the host: a `spark-runner` container runs the flows and submits to the Spark master (no Docker socket mounting).
- **ORC-06** Configuration MUST come from environment variables only.
- **ORC-07** JAR dependencies (Kafka connector, hadoop-aws and its AWS SDK) MUST be pinned and baked into the runner image at build time. A PostgreSQL JDBC driver is not needed: Gold is published through SQLAlchemy.
- **ORC-08** Storage outages MUST fail fast: S3A retries are limited (default 3 attempts, `S3A_MAX_ATTEMPTS`) so a layer fails in seconds, not after the task timeout.

## Acceptance criteria
- **ORC-AC1** Unit: with a failing Silver task, Gold is not executed and the run is recorded `failed`.
- **ORC-AC2** Unit: spark-submit command builder includes master URL, jars and layer name, and never uses `docker`.
- **ORC-AC3** E2E: a triggered flow run completes `Completed` in the Prefect UI/API.

## Implementation notes
- `masterflow/flows/medallion_flow.py` (flow, `run_pipeline`, command builder), `flows/serve.py` (scheduled deployment, `MEDALLION_INTERVAL_SECONDS`), `infra/runner/Dockerfile` (spark-runner image with Java 17 and the pinned jars).
- Spark runs in standalone client mode: the driver lives in `spark-runner`; the master/worker use the plain `apache/spark:3.5.0` image because executors only run JVM code.
- Java is required because Spark runs on the JVM; the AWS SDK jar is the S3 client used by Hadoop's S3A connector to talk to MinIO (no AWS account or service is involved).
- `PostgresMetadataStore.fail_open_runs(layer)` closes runs left as `running` when a job dies before recording its own failure.
- The Spark master UI host port is configurable (`SPARK_MASTER_UI_PORT`) because 8080 is often taken.

## Verification
- Unit: `tests/test_orchestration.py` (ORC-AC1, ORC-AC2, ORC-02, ORC-04..06), `tests/test_spark_session.py` (ORC-08), `tests/test_metadata_store.py::test_fail_open_runs_*`.
- E2E on the real compose stack (Prefect server, Spark master/worker, runner): a triggered run finished `Completed` with Bronze, Silver and Gold executed on the cluster (ORC-AC3); no volume is mounted into the runner (ORC-05).
- Failure path: with MinIO stopped the run ended `Failed` with only the Bronze task executed, runs recorded as `failed`, offsets unchanged. This exposed unbounded S3A retries, fixed by ORC-08 (test written first).
- Recovery: after restarting MinIO the next run ingested the backlog (17,369 rows) and Gold matched Silver.
