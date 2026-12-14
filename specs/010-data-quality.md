# 010 — Data quality

Status: Implemented

## Purpose
Catch bad data that unit tests cannot see: after the rules of spec 003 and the aggregations of spec 004 have run,
validate what is about to be written and record the outcome. Uses Great Expectations (open-source core).

## Decisions
- **Great Expectations** is added to the approved stack (**amends CON-01**). It is the open-source core, run in an
  ephemeral context inside the Spark driver: no account, no GX Cloud, anonymous usage statistics disabled
  (`GX_ANALYTICS_ENABLED=false`), nothing written to disk.
- Validation happens **before** the rows are written, so invalid data never lands (Silver) or is published (Gold).
- Expectations are built from the constants of `masterflow/rules/transactions.py` (CON-07), never retyped.
- Validation uses only JVM-side Spark work: the executors of this stack have no Python.

## Requirements
- **DQ-01** For each Silver run, the new valid rows MUST be validated before they are written: mandatory fields, `quantity`, `price` and `discount_applied` not null; `quantity > 0`; `price > 0`; `discount_applied` in [0, 100]; `event_id` unique; `total_amount` equal to the SLV-R5 formula.
- **DQ-02** For each Gold run, `daily_sales` MUST be validated before it is written and published: `revenue >= 0`, `transactions >= 1`, unique `(transaction_day, product_category, store_location)`; and its revenue per day MUST reconcile with the Silver total within `RECONCILIATION_TOLERANCE`.
- **DQ-03** Every expectation has a severity, `error` or `warn`. A failed `error` expectation MUST fail the layer run (nothing is written, the watermark does not advance, downstream layers do not run, ORC-03); `warn` failures are only recorded.
- **DQ-04** Every expectation outcome MUST be stored in `metadata.quality_results` (`run_id`, `suite`, `expectation`, `severity`, `success`, `observed`, `failed`), the number of failed expectations MUST be pushed as `masterflow_dq_failed_expectations{layer}` and a Prometheus alert `DataQualityFailed` MUST fire when it is above 0.
- **DQ-05** Validation MUST run inside the Spark job with no extra service and no network access beyond the stack, and MUST NOT need a Python worker on the executors.

## Acceptance criteria
- **DQ-AC1** Unit: for each Silver rule, a dataset violating only that rule fails exactly the matching expectation.
- **DQ-AC2** Unit: the Gold checks fail on a negative revenue, a duplicated grain and a revenue that differs from Silver, and pass on consistent data.
- **DQ-AC3** Integration: an `error` failure leaves the run `failed`, writes nothing, and the pipeline does not run the next layer; a `warn` failure is recorded and the run succeeds.
- **DQ-AC4** E2E: after one pipeline run, `metadata.quality_results` has rows for `silver` and `gold` suites, all successful.

## Implementation notes
- Table `metadata.quality_results` is created by `infra/postgres/sql/metadata.sql`. Existing database volumes do not re-run init scripts: apply that file once (it is idempotent).

## Verification
Verified in CI on commit `9e4928c` (GitHub Actions run 49178992273): the lint/unit, Go, static and smoke jobs passed, with 9 E2E tests including DQ-AC4 against the real stack.
