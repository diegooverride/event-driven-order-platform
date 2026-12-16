# ADR 0002: Idempotent consumer with retry and DLQ

## Status

Accepted (MVP)

## Context

Kafka consumers are at-least-once. Replaying `OrderCreated` must not double-confirm an order. Transient handler failures should retry; permanent failures need an inspectable dead-letter path.

## Decision

1. **Idempotency:** durable uniqueness on `(eventId, consumerName)` in `processed_events`, with an optional Redis `SET NX` cache for fast duplicate detection.
2. **Retry:** in-process retries with short linear backoff up to `CONSUMER_MAX_ATTEMPTS`.
3. **DLQ:** after exhaustion, insert into `dead_letters` and publish to `orders.order-created.dlq` (when Kafka is available).

A deterministic demo hook (`customerId === "force-fail"`) forces handler failure so DLQ can be exercised without inventing production metrics.

## Consequences

- **Pros:** Clear reliability story; duplicates are safe; DLQ is queryable in Postgres even if broker DLQ publish fails.
- **Cons:** In-process retry is not a full retry topic / delayed queue; Redis is best-effort only; no automatic redrive tooling yet.
