# ADR 0001: Transactional outbox for order events

## Status

Accepted (MVP)

## Context

Creating an order must not “lose” the corresponding `OrderCreated` event if the process crashes between the database commit and a Kafka publish. Dual-write (DB + broker) without coordination is a classic source of inconsistent state.

## Decision

Persist the domain write (`orders`) and the event intent (`outbox_messages`) in **one PostgreSQL transaction**. A separate outbox relay polls `PENDING` rows with `SELECT … FOR UPDATE SKIP LOCKED`, publishes to Kafka, then marks rows `PUBLISHED` (or `FAILED` after max attempts).

## Consequences

- **Pros:** At-least-once delivery toward Kafka without distributed transactions; safe under multi-instance relays; interview-defensible reliability story.
- **Cons:** Polling adds latency; requires operational care for stuck `FAILED` rows; not a full CDC/Debezium pipeline.
- **MVP limit:** No exponential backoff scheduler UI; no automatic poison-message quarantine beyond `FAILED` status.
