# 007 — Observability

Status: Draft

## Requirements
- **OBS-01** Prometheus MUST scrape: the Go producer, Kafka (JMX or kafka-exporter, free), PostgreSQL (`postgres_exporter`), MinIO (native `/minio/v2/metrics/cluster`), Prefect server, and pipeline run metrics. Prefect 2.x exposes no Prometheus endpoint, so it is probed through `blackbox-exporter` (`/api/health`, `probe_success`).
- **OBS-02** Pipeline metrics MUST be exposed: `masterflow_run_duration_seconds{layer}`, `masterflow_rows_total{layer,kind=in|out|rejected}`, `masterflow_last_success_timestamp{layer}` (via Prometheus Pushgateway, free OSS).
- **OBS-03** Grafana dashboards MUST be provisioned as code: *Producer*, *Pipeline health* (per-layer duration, rows, rejection rate, freshness), *Infrastructure*.
- **OBS-04** Alert rules (Prometheus) MUST exist for: producer errors > 0 for 5 min; Gold freshness > 15 min; rejection rate > 20%.
- **OBS-05** All application logs MUST be structured with level, timestamp, run_id and layer.

## Acceptance criteria
- **OBS-AC1** E2E: Prometheus API reports all configured targets `up`.
- **OBS-AC2** E2E: after one pipeline run, `masterflow_last_success_timestamp` exists for all three layers.
- **OBS-AC3** Static: `promtool check rules` and dashboard JSON validation pass in CI.
