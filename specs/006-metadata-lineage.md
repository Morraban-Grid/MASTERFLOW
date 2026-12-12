# 006 — Metadata, lineage & access control

Status: Draft

## Requirements
- **MET-01** Schema `metadata` MUST hold `datasets`, `pipeline_runs`, `lineage`, `kafka_offsets` (topic, partition, last_committed_offset, updated_at).
- **MET-02** Every layer run MUST insert a `pipeline_runs` row (`running`) and finish it with status and row counts (`rows_in`, `rows_out`, `rows_rejected`).
- **MET-03** Every run MUST record lineage edges (source dataset → target dataset, `run_id`).
- **MET-04** Roles: `etl_writer` (write on `metadata`, `gold`, `public`), `analyst_ro` (read-only on `gold`, `metadata`). No application uses a superuser.
- **MET-05** Role passwords are provisioned from environment variables at init; none in SQL files.
- **MET-06** Offset commit and run completion MUST happen in a single transaction.

## Acceptance criteria
- **MET-AC1** Integration: a successful run leaves exactly one `succeeded` run and the expected lineage edges.
- **MET-AC2** Integration: a failed run leaves status `failed` and does not advance offsets.
- **MET-AC3** Integration: `analyst_ro` cannot write; `etl_writer` cannot drop tables.
- **MET-AC4** Static: `grep` over `infra/` finds no literal passwords.
