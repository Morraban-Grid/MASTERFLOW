# 004 — Gold layer & serving

Status: Implemented

## Purpose
Business-ready aggregates, stored in MinIO and **published to PostgreSQL** (`masterflow_db`) for consumption.

## Datasets
- `daily_sales` — grain: `transaction_day × product_category × store_location`;
  metrics: `transactions`, `units_sold`, `revenue`, `avg_ticket`.
- `customer_summary` — grain: `customer_id`; metrics: `orders`, `lifetime_revenue`, `first_order_date`, `last_order_date`.

## Requirements
- **GLD-01** Gold MUST be rebuilt from Silver deterministically (full recompute per affected `transaction_day`).
- **GLD-02** `sum(revenue)` over `daily_sales` MUST equal `sum(total_amount)` over Silver for the same days.
- **GLD-03** Gold MUST be written to MinIO (`s3a://gold/<dataset>`) and upserted into PostgreSQL tables `gold.daily_sales` and `gold.customer_summary` in one transaction per dataset.
- **GLD-04** PostgreSQL publication MUST be idempotent (upsert on the grain key).
- **GLD-05** Analysts access Gold only through the read-only role `analyst_ro` (spec 006).

## Acceptance criteria
- **GLD-AC1** Unit: aggregation produces expected values on a fixed dataset.
- **GLD-AC2** Unit: reconciliation GLD-02 holds on a randomized dataset.
- **GLD-AC3** Integration (PostgreSQL service): publishing twice leaves identical rows and no duplicates.
- **GLD-AC4** E2E: `SELECT` as `analyst_ro` on `gold.daily_sales` succeeds; `INSERT` fails.

## Implementation notes
- Incremental by Silver `silver_run_id` watermark (stored in `metadata.pipeline_runs`). `daily_sales` is recomputed for every transaction day touched by new Silver rows, from all rows of that day, and written with dynamic partition overwrite, so late data is handled.
- `customer_summary` is fully recomputed on each run (a cheap aggregation by customer) and overwritten.
- Reconciliation (GLD-02) runs inside the job for the recomputed days and aborts the run before anything is written if Silver and Gold disagree (tolerance 0.01).
- Publication sends the (small) aggregates from the Spark driver in one SQLAlchemy transaction per dataset; for much larger Gold tables this should move to a JDBC write into a staging table.
- DDL: `infra/postgres/sql/roles.sql` (analyst_ro) and `gold.sql`; login credentials for the role are part of spec 006.

## Verification
- GLD-AC1/AC2/GLD-01: `tests/test_gold_transformations.py`; job behaviour (GLD-01..04): `tests/test_gold_job.py`; GLD-AC3/AC4/GLD-05: `tests/test_gold_publisher.py` (needs `TEST_DATABASE_URL`).
- Verified against the real stack: Silver, MinIO and PostgreSQL agree (3,675 transactions, 2,369,412.79 revenue); a second Gold run with no new Silver wrote nothing; `analyst_ro` can `SELECT` and gets `permission denied` on `DELETE`.
