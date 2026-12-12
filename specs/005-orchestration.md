# 005 — Orchestration

Status: Draft

## Requirements
- **ORC-01** A self-hosted Prefect 2.x server (free, OSS) MUST run in `docker-compose` with its UI exposed.
- **ORC-02** Flow `medallion-pipeline` MUST run Bronze → Silver → Gold → Publish in order, each as a task with retries (≥ 1) and a timeout.
- **ORC-03** A failed layer MUST stop downstream layers and mark the run `failed` in `metadata`.
- **ORC-04** The flow MUST be schedulable (default every 5 minutes) via a Prefect deployment defined in code.
- **ORC-05** Spark jobs MUST be submitted without `docker exec` from the host: a `spark-runner` container runs the flows and submits to the Spark master (no Docker socket mounting).
- **ORC-06** Configuration MUST come from environment variables only.
- **ORC-07** JAR dependencies (Kafka connector, hadoop-aws, PostgreSQL JDBC) MUST be resolved reproducibly (baked into the runner image at build time).

## Acceptance criteria
- **ORC-AC1** Unit: with a failing Silver task, Gold is not executed and the run is recorded `failed`.
- **ORC-AC2** Unit: spark-submit command builder includes master URL, packages and layer name.
- **ORC-AC3** E2E: a triggered flow run completes `Completed` in the Prefect UI/API.
