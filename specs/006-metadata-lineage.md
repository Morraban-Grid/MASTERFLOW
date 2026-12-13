# 006 — Metadata, lineage & access control

Status: Implemented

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

## Implementation notes
- Lineage definitions: `masterflow/metadata/lineage.py` (Kafka topic -> Bronze -> Silver -> Gold datasets in MinIO -> `warehouse.gold.*` tables). Edges are written by `PostgresMetadataStore` in the same transaction that closes the run, for every run, including runs with no new data (MET-03, MET-06).
- Roles: `infra/postgres/sql/roles.sql` (no login, no superuser), `grants.sql` (all privileges in one place) and `infra/postgres/20-logins.sh`, which sets the passwords from `ETL_WRITER_PASSWORD` / `ANALYST_RO_PASSWORD` through psql variables, so no SQL file or image layer contains them (MET-05).
- Tables are owned by the bootstrap superuser, so `etl_writer` can read, write and `TRUNCATE` but cannot `DROP`/`ALTER` or create objects. `analyst_ro` can only read `gold` and `metadata`.
- The runner connects as `etl_writer`; the superuser is used only to initialize the database.
- The official PostgreSQL image trusts connections from 127.0.0.1 inside its own container, so authentication must be tested from another container.

## Verification
- MET-AC1/AC2/MET-03/MET-06: `tests/test_metadata_store.py`, `tests/test_lineage.py` and the lineage tests of each layer job; MET-AC3/MET-04: `tests/test_roles.py`; MET-AC4/MET-05: `tests/test_no_literal_secrets.py`.
- Real stack: a Prefect run as `etl_writer` left 3 succeeded runs and the 6 expected lineage edges, each tied to its run. Over the Docker network, `etl_writer` and `analyst_ro` authenticate with their passwords and wrong or empty passwords are rejected; `etl_writer` gets `must be owner` on `DROP`/`ALTER` and `permission denied` on `CREATE TABLE`/`CREATE ROLE`; `analyst_ro` can read `gold`/`metadata` but is denied `DELETE`, `INSERT` and reading `public`.
