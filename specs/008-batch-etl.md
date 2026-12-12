# 008 — Batch ETL integration (retail_raw)

Status: Draft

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
