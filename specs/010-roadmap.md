# 010 — Roadmap: data quality, dimension history and streaming Bronze

Status: Draft

## Purpose
The next increments after specs 001–009, in priority order. Each track is independently shippable and
needs its own `Approved` decision before work starts (workflow in `README.md`).

Already delivered, so not part of this spec: *incremental loads* (Bronze by Kafka offsets, Silver and Gold by
watermark, specs 002–004) and *pipeline runs and lineage in `metadata`* (spec 006).

| # | Track | Prefix | Value | Cost | Recommendation |
|---|---|---|---|---|---|
| 1 | Data quality checks | `DQ` | Catches bad data the unit tests cannot see | Medium | Do first |
| 2 | Dimension history (SCD type 2) | `DIM` | Point-in-time analysis of product attributes | Medium, needs a producer change | Do second |
| 3 | Streaming Bronze | `STR` | Latency from ~5 min to seconds | High, conflicts with the batch design | Only if sub-minute latency is a goal |

## Constitution impact
- **CON-01:** track 1 adds Great Expectations (open-source core; no account, no GX Cloud, telemetry off). Approving this
  spec amends CON-01 for that single component. If you prefer no new component, `DQ-01..04` can be implemented with
  plain Spark checks generated from the same rules; the criteria stay the same.
- **CON-07:** expectations are *generated* from `masterflow/rules/transactions.py`, never retyped.
- Track 3 changes the "micro-batch, not streaming" decision of spec 002 and would need that spec amended.

---

## Track 1 — Data quality (DQ)

### Requirements
- **DQ-01** After each Silver run, a suite MUST validate the rows written by that run (not the whole lake): mandatory fields not null, `quantity > 0`, `price > 0`, `discount_applied` in [0, 100], `event_id` unique, `total_amount` equal to the SLV-R5 formula.
- **DQ-02** After each Gold run, a suite MUST check `daily_sales` (`revenue >= 0`, `transactions >= 1`, unique `(transaction_day, product_category, store_location)`) and reconcile `sum(revenue)` with `sum(total_amount)` of Silver for the days processed.
- **DQ-03** Every expectation has a severity. `error` failures MUST fail the layer run (downstream layers do not run, ORC-03); `warn` failures are only recorded.
- **DQ-04** Results MUST be stored in `metadata.quality_results` (`run_id`, `suite`, `expectation`, `severity`, `success`, `observed`, `failed`) and exposed as `masterflow_dq_failed_expectations{layer}` through the Pushgateway, with a Prometheus alert when it is above 0.
- **DQ-05** Validation runs inside the Spark job: no extra service, no network access beyond the stack.

### Acceptance criteria
- **DQ-AC1** Unit: for each Silver rule, a dataset violating only that rule fails exactly the matching expectation.
- **DQ-AC2** Unit: the Gold reconciliation fails when a revenue total is altered and passes on consistent data.
- **DQ-AC3** Integration: an `error` failure leaves the run `failed` and Gold is not executed.
- **DQ-AC4** E2E: after one pipeline run, `metadata.quality_results` has rows for `silver` and `gold`, all successful.

---

## Track 2 — Dimension history, SCD type 2 (DIM)

### Prerequisite (spec 001 change)
Today the producer draws `product_category` at random for every event, so a product has no stable category and a
history table would change version on almost every row. The producer MUST first derive the category from
`product_id` deterministically, with an optional re-classification rate:

- **DIM-00** `product_category` is a function of `product_id`; with `PRODUCER_RECLASSIFY_RATE` (default `0`) a
  fraction of events carries a different, still valid category for that product, to exercise history in tests and demos.

### Requirements
- **DIM-01** `gold.dim_product` holds one row per product version: `product_id`, `product_category`, `valid_from`, `valid_to` (null for the current one), `is_current`.
- **DIM-02** Versions follow the *event time* (`transaction_date`), not the processing time: a category change closes the current version at the first event with the new value.
- **DIM-03** The dimension MUST be rebuilt from Silver for the affected `product_id`s, so reprocessing, retries and out-of-order events give the same result (CON-04).
- **DIM-04** It is published to PostgreSQL like the other Gold tables; `analyst_ro` is read-only; the run and its lineage are recorded in `metadata`.

### Acceptance criteria
- **DIM-AC1** Unit: a category change produces two versions with contiguous validity (no gap, no overlap, one current).
- **DIM-AC2** Unit: processing the same Silver rows twice yields an identical dimension.
- **DIM-AC3** Unit: out-of-order arrival yields the same history as in-order arrival.
- **DIM-AC4** Integration: joining transactions to `dim_product` as of `transaction_date` returns the category valid at that time.

---

## Track 3 — Streaming Bronze (STR)

### Why it is last
Bronze is a Prefect-triggered micro-batch whose offsets are committed in `metadata` in one transaction with the run
(BRZ-02, MET-06). A long-running stream replaces that with its own checkpoint model and its own supervision, and the
gain is only latency (today, the schedule interval, 5 minutes by default).

### Requirements
- **STR-01** A streaming job MUST land events in Bronze with p95 Kafka-to-Bronze latency of at most 30 s.
- **STR-02** Each micro-batch is processed through the existing Bronze logic (`parse_bronze`, quarantine, de-duplication on `(partition, offset)`) and commits its offsets and its `metadata` run in one transaction (`foreachBatch`), so at-least-once and BRZ-06 still hold.
- **STR-03** The mode is selected with `BRONZE_MODE=batch|stream`; both never run at once. The default stays `batch`.
- **STR-04** The streaming job runs as its own compose service with a restart policy and exposes lag and batch duration to Prometheus.

### Acceptance criteria
- **STR-AC1** Unit: the `foreachBatch` handler writes the same rows as the batch job for the same input.
- **STR-AC2** Integration: killing and restarting the stream leaves no duplicate and no missing `(partition, offset)`.
- **STR-AC3** E2E: measured p95 latency is within STR-01.

---

## Order of work
1. DQ-01..05, then mark the spec track as implemented.
2. DIM-00 (producer and spec 001), then DIM-01..04.
3. STR only after deciding that latency matters; otherwise leave it out and say so here.
