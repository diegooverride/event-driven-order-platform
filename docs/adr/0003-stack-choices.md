# ADR 0003: NestJS + Postgres + Redis + Redpanda

## Status

Accepted (MVP)

## Context

The showcase must be runnable locally and defensible in senior interviews: TypeScript, clear module boundaries, real messaging—not an in-memory fake presented as production.

## Decision

| Concern | Choice |
|---|---|
| API / modules | NestJS + TypeScript (strict) |
| System of record | PostgreSQL + TypeORM |
| Messaging | Kafka protocol via **Redpanda** in Docker Compose |
| Fast idempotency cache | Redis (optional; Postgres remains authoritative) |
| Logging | `nestjs-pino` + `x-correlation-id` middleware |

TypeORM `synchronize` is enabled for local/demo by default (`TYPEORM_SYNC`); production would replace this with migrations (explicitly out of MVP scope).

## Consequences

- Redpanda keeps Compose lighter than a full Kafka cluster while remaining Kafka-compatible (`kafkajs`).
- Redis absence degrades to Postgres-only idempotency; the API still works.
- No fabricated dashboards or SLOs—observability is structured logs + correlation id only.
