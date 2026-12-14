# Specifications

Masterflow-Grid follows **spec-driven development**: a spec is written and reviewed
**before** any code, every requirement has an ID and measurable acceptance criteria,
and each criterion maps to an automated test.

## Workflow

1. **Specify** — write or amend the spec (this folder). Status: `Draft` → `Approved`.
2. **Test** — write a failing test per acceptance criterion (reference its ID in the test name/docstring, e.g. `test_BRZ_03_...`).
3. **Implement** — make the tests pass; nothing beyond the spec.
4. **Verify** — run the end-to-end smoke test (spec 009). A spec is `Implemented` only when its criteria pass.
5. Code that contradicts a spec is a bug in the code **or** requires a spec change in the same pull request.

## Index

| # | Spec | Status |
|---|------|--------|
| 000 | [Constitution](constitution.md) | Approved |
| 001 | [Event contract & Go producer](001-event-contract-producer.md) | Implemented |
| 002 | [Bronze layer](002-bronze.md) | Implemented |
| 003 | [Silver layer & business rules](003-silver.md) | Implemented |
| 004 | [Gold layer & serving](004-gold.md) | Implemented |
| 005 | [Orchestration](005-orchestration.md) | Implemented |
| 006 | [Metadata & lineage](006-metadata-lineage.md) | Implemented |
| 007 | [Observability](007-observability.md) | Implemented |
| 008 | [Batch ETL integration (retail_raw)](008-batch-etl.md) | Implemented |
| 009 | [CI & end-to-end verification](009-ci-e2e.md) | Implemented |
| 010 | [Data quality (Great Expectations)](010-data-quality.md) | Implemented |
| 011 | [Roadmap: dimension history, streaming Bronze](011-roadmap.md) | Draft |

Requirement prefixes: `CON` constitution, `EVT` event, `BRZ` bronze, `SLV` silver, `GLD` gold,
`ORC` orchestration, `MET` metadata, `OBS` observability, `BAT` batch ETL, `CI` verification, `DQ` data quality,
`DIM` dimension history, `STR` streaming.
Keywords MUST / SHOULD / MAY follow RFC 2119.
