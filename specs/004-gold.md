# 004 — Gold layer & serving

Status: Draft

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
