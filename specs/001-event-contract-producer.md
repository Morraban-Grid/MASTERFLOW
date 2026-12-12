# 001 — Event contract & Go producer

Status: Implemented

## Purpose
Define the retail transaction event and the producer that publishes it to Kafka reliably.

## Event contract (`contracts/transaction.v1.schema.json`, JSON Schema, versioned in git)
| Field | Type | Rules |
|---|---|---|
| event_id | string (UUID) | required, unique per event |
| customer_id | integer | required, > 0 |
| product_id | string | required |
| product_category | string | required |
| quantity | integer | required |
| price | number | required |
| discount_applied | number | required |
| payment_method | string | required |
| store_location | string | required |
| transaction_date | string (RFC 3339 UTC) | required |

Semantic validity (e.g. quantity > 0) is enforced in Silver, **not** by the producer, so dirty data can flow for demonstration.
A Schema Registry is intentionally not used (free-only, minimal footprint); the JSON Schema file is the contract.

## Requirements
- **EVT-01** The producer MUST publish JSON events conforming to the v1 schema to topic `retail.transactions`.
- **EVT-02** It MUST use `acks=all` and key messages by `event_id`.
- **EVT-03** It MUST run N concurrent workers (`PRODUCER_WORKERS`) at a configurable interval.
- **EVT-04** It MUST emit ~5% intentionally invalid records (invalid discount, non-positive quantity/price) controlled by `PRODUCER_DIRTY_RATE`.
- **EVT-05** It MUST shut down gracefully on SIGTERM, flushing in-flight messages.
- **EVT-06** It MUST expose `/metrics` (spec 007).
- **EVT-07** The topic MUST be created explicitly at startup (partitions = 3, retention = 7 days), not by auto-creation.

## Acceptance criteria
- **EVT-AC1** Go unit tests: 10,000 generated events all validate against the JSON Schema.
- **EVT-AC2** Go unit test: the dirty-record rate is within ±2 pp of `PRODUCER_DIRTY_RATE` over 10,000 events.
- **EVT-AC3** E2E: after 30 s, consuming the topic yields ≥ 100 messages with unique `event_id`s.

## Verification
- EVT-AC1, EVT-AC2, EVT-01: `producers/go/internal/event/event_test.go` (`go test ./...`).
- EVT-AC3, EVT-07: verified end-to-end with `docker compose up` (2,484 unique events in 3 partitions, retention 7 days).
- EVT-02/03/05/06: implemented in `producers/go/cmd/producer/main.go`; graceful shutdown confirmed on `docker stop`.
