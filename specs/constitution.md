# 000 — Constitution

Status: Approved. These principles apply to every spec and every change.

- **CON-01 Approved stack.** Apache Kafka, Apache Spark (PySpark), MinIO, PostgreSQL, Prefect 2.x
  (self-hosted server), Prometheus, Grafana, Great Expectations (open-source core, data quality, spec 010),
  Go, Python and Docker Compose. Adding or replacing a
  component requires a spec change in the same pull request. No component may require an external
  account or API key.
- **CON-02 No secrets in git.** Credentials come only from environment variables / `.env`
  (git-ignored). `.env.example` has empty values. CI MUST fail if a secret pattern is committed.
- **CON-03 English only.** Code, comments, docs, commits, specs, dashboards and logs.
- **CON-04 Idempotency.** Re-running any pipeline step on the same input MUST yield the same final state.
- **CON-05 Test first.** Each acceptance criterion has an automated test before implementation.
- **CON-06 Pure logic.** Business transformations are pure functions, separate from I/O and orchestration.
- **CON-07 One source of truth for business rules.** Defined once (spec 003) and reused by streaming/Spark and batch paths.
- **CON-08 Observable.** Every pipeline step emits logs and metrics and records a run in `metadata`.
- **CON-09 Reproducible.** `docker compose up` plus documented commands reproduce the full system on a clean machine (WSL2 Ubuntu 24.04 reference).
- **CON-10 Conventional commits**, small and in English; `master` is the only long-lived branch.
