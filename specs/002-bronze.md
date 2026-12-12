# 002 — Bronze layer

Status: Draft

## Purpose
Immutable, replayable, typed copy of raw Kafka events in MinIO (`s3a://bronze/transactions`).

## Decisions
Incremental **micro-batch** (not continuous streaming): each run reads only new Kafka offsets and appends. Triggered by Prefect (spec 005).

## Requirements
- **BRZ-01** Each run MUST read only offsets after the last committed checkpoint and MUST append (never overwrite) to Bronze.
- **BRZ-02** Offsets checkpoint MUST be stored in `metadata` (spec 006) and committed only after the write succeeds (at-least-once).
- **BRZ-03** Output is Parquet partitioned by `ingestion_date`, with columns: all event fields, `kafka_topic`, `kafka_partition`, `kafka_offset`, `kafka_timestamp`, `ingested_at`, `run_id`.
- **BRZ-04** Records that fail JSON parsing or schema typing MUST NOT be dropped: they go to `s3a://bronze/_quarantine/transactions` with the raw payload and an `error_reason`.
- **BRZ-05** Re-running with no new offsets MUST write nothing and succeed (idempotent).
- **BRZ-06** Re-delivering the same offset range MUST NOT create duplicate `(kafka_partition, kafka_offset)` rows.

## Acceptance criteria
- **BRZ-AC1** Unit: `parse_bronze` keeps valid rows typed and routes a malformed JSON row to quarantine with a reason.
- **BRZ-AC2** Unit: offset-range computation returns `(last_committed+1 .. latest)` per partition and an empty range when up to date.
- **BRZ-AC3** Integration (local Spark): two consecutive runs over the same data leave row count unchanged.
- **BRZ-AC4** E2E: Bronze row count + quarantine count == messages produced up to the checkpoint.
