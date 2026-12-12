# 003 — Silver layer & business rules

Status: Draft

## Purpose
Validated, deduplicated, business-correct transactions (`s3a://silver/transactions`).
This spec is the **single source of truth for business rules** (CON-07).

## Business rules
- **SLV-R1** `quantity` MUST be > 0. Violating records are **rejected**.
- **SLV-R2** `price` MUST be > 0. Violating records are **rejected**.
- **SLV-R3** `discount_applied` MUST be in [0, 100]. Violating records are **rejected** (not corrected).
- **SLV-R4** `event_id`, `customer_id`, `product_id`, `transaction_date` MUST be non-null; otherwise **rejected**.
- **SLV-R5** `total_amount = round(quantity × price × (1 − discount_applied/100), 2)` (always recomputed).
- **SLV-R6** Duplicates by `event_id` are collapsed, keeping the earliest Kafka offset.

## Requirements
- **SLV-01** Silver MUST be computed only from Bronze rows not yet processed (watermark on `ingested_at`/`run_id`) and merge idempotently by `event_id`.
- **SLV-02** Rejected records MUST be written to `s3a://silver/_rejected/transactions` with `reject_rule` (e.g. `SLV-R3`) and the original row.
- **SLV-03** Output is Parquet partitioned by `transaction_day`.
- **SLV-04** Each run records counts in/out/rejected in `metadata.pipeline_runs` and `rows_in == rows_out + rows_rejected + duplicates_removed`.
- **SLV-05** Rules are implemented once as pure functions and reused by the batch ETL (spec 008).

## Acceptance criteria
- **SLV-AC1** One unit test per rule R1–R6 (including boundary values 0 and 100 for discount).
- **SLV-AC2** Unit: rejected rows carry the correct `reject_rule`.
- **SLV-AC3** Integration: running Silver twice on the same Bronze data yields identical output.
- **SLV-AC4** Unit: the counting invariant of SLV-04 holds on a mixed dataset.
