# 008 — Batch ETL integration (retail_raw)

Status: Implemented

## Purpose
Keep the historical-data path (`retail_raw.transactions_raw` → `masterflow_db`) but make it a first-class part of the Medallion model instead of a parallel pipeline.

## Requirements
- **BAT-01** The batch extractor MUST feed the same Bronze contract (as a second source, `source=batch`) instead of writing straight to a final table; downstream layers are shared.
- **BAT-02** The pandas transformer MUST be replaced or wrapped so it applies exactly the rules of spec 003 (CON-07); the conflicting behaviour (clamping vs rejecting) is removed.
- **BAT-03** The direct `retail_raw → cleaned_transactions` flow MAY remain as a documented "warehouse path" only if its output equals Silver for the same input (parity test).
- **BAT-04** Runs MUST be recorded in `metadata` like any other layer.

## Acceptance criteria
- **BAT-AC1** Parity: for a fixed dataset, batch output and Silver output are identical on all shared columns.
- **BAT-AC2** Unit: every Silver rule test (SLV-AC1) also passes against the batch transformer.

## Implementation notes
- **Batch -> Bronze (BAT-01):** `masterflow/spark/bronze_batch.py` serialises each `retail_raw` row like a Kafka event and runs it through `parse_bronze`, so typing, quarantine and columns are identical. Rows carry `source='batch'`, `kafka_topic='batch.retail_raw.transactions_raw'`, partition 0 and synthetic, ever-growing offsets. Run it with `spark-submit masterflow/spark/jobs.py batch`; Silver and Gold then run unchanged.
- **Scheduling:** the Prefect flow `batch-ingest` (a separate deployment, `batch-scheduled`, every `BATCH_INTERVAL_SECONDS`, default 300 s) submits that job from `spark-runner`; Silver picks the new Bronze rows up by watermark on its next run. It is not part of `medallion-pipeline`, which stays Bronze -> Silver -> Gold (ORC-02). An empty `retail_raw` is a successful no-op for this path (the warehouse path still aborts on an empty source).
- **Access:** `spark-runner` reads `retail_raw` as `etl_writer`, which is granted `SELECT` on `public.transactions_raw` only (`infra/postgres/init.sql`). Existing database volumes do not re-run init scripts: run `GRANT SELECT ON public.transactions_raw TO etl_writer;` in `retail_raw` once.
- **Identity and idempotency:** `retail_raw` has no key, so `event_id` is `batch-<sha1 of the row>-<n>` (`n` numbers exact repeats so none is lost). Re-running skips ids already in Bronze and payloads already quarantined. The check loads the known ids into memory: fine for this table size, to be replaced by a join if it grows by orders of magnitude.
- **Rules (BAT-02):** `masterflow/rules/pandas_rules.py` implements SLV-R1..R6 with the same precedence; the old clamping (discount -> null) is gone. Rounding is half-up on the shortest repr of the double, which is how Spark's `round` behaves (checked by the parity test on 0.125, 2.675 ...).
- **Warehouse path (BAT-03):** `retail_transactions_flow` stays, now using the same transformer. `total_amount` is the recomputed one and `calculated_total_amount` is kept equal to it so the existing table does not change.
- **Metadata (BAT-04):** both paths record runs (`layer='batch'` and `layer='warehouse'`) with lineage from `postgres.retail_raw.transactions_raw`.
- Bronze now also writes `source` (`kafka` for the producer path); Silver reads Bronze with `mergeSchema` because older files predate that column.

## Verification
- BAT-AC1: `tests/test_batch_parity.py` (valid rows and rejected rule ids identical to Silver on a dataset with boundaries and half-up cases).
- BAT-AC2: `tests/test_batch_rules.py` (one case per rule and boundary, mirroring `tests/test_silver_rules.py`).
- BAT-01/BAT-04: `tests/test_bronze_batch.py`. `tests/test_batch_wiring.py` covers the compose and schedule wiring. The E2E test `test_BAT_01_batch_rows_from_retail_raw_land_in_bronze_and_a_rerun_adds_nothing` (`tests/e2e`) inserts rows into `retail_raw`, runs `batch-ingest` on the cluster and checks the run in `metadata` plus an idempotent rerun.
