# event-driven-order-platform

Technically honest NestJS showcase of **event-driven order processing**: create order → transactional outbox → Kafka (Redpanda) → idempotent consumer → retry + DLQ.

Built as a senior-portfolio MVP: depth on the reliability path, not a shallow CRUD wrapper.

## Problem

Order systems often fail at the dual-write boundary (database commit vs event publish) and at consumer redelivery. This repository demonstrates a small, runnable slice that addresses those failure modes with patterns you can defend in an interview.

## Status

| Area | State |
|---|---|
| Create order API + validation | Done (MVP) |
| Transactional outbox + relay | Done (MVP) |
| Idempotent consumer | Done (MVP) |
| Retry + DLQ (Postgres + Kafka topic) | Done (simplified) |
| Structured logging + correlation id | Done |
| Unit tests for critical path | Done |
| Docker Compose (Postgres, Redis, Redpanda, API) | Done |
| GitHub Actions lint/test/build | Done |
| Schema migrations (vs `synchronize`) | **Next** |
| Retry topics / delayed redrive tooling | **Next** |
| Metrics / tracing backends | **Not claimed** |

## Architecture (MVP)

```
HTTP POST /orders
    │
    ▼
┌─────────────────────────────┐
│  Postgres transaction       │
│  - insert orders            │
│  - insert outbox_messages   │
└──────────────┬──────────────┘
               │ poll SKIP LOCKED
               ▼
         Outbox relay ──publish──► Kafka topic orders.order-created
                                           │
                                           ▼
                                  OrderCreated consumer
                                    │            │
                          success / idempotent   └── retries exhausted
                                    │                    │
                                    ▼                    ▼
                           orders.CONFIRMED      dead_letters + DLQ topic
```

Key docs:

- [ADR 0001 — Transactional outbox](docs/adr/0001-transactional-outbox.md)
- [ADR 0002 — Idempotent consumer + DLQ](docs/adr/0002-idempotent-consumer-and-dlq.md)
- [ADR 0003 — Stack choices](docs/adr/0003-stack-choices.md)

## Stack

- TypeScript (strict), NestJS 11
- PostgreSQL 16, Redis 7, Redpanda (Kafka API)
- Docker Compose, GitHub Actions
- `nestjs-pino` structured logs

## Run locally

### Prerequisites

- Docker + Docker Compose
- Node.js 22+ (for host-mode API)

### 1) Infrastructure + API (Compose)

```bash
cp .env.example .env
docker compose up --build
```

API: `http://localhost:3000`  
Kafka external listener: `localhost:19092` (when calling brokers from the host)

### 2) Host API against Compose deps

```bash
docker compose up -d postgres redis redpanda redpanda-init
cp .env.example .env
# set KAFKA_BROKERS=localhost:19092 in .env for host process
npm ci
npm run start:dev
```

### Create an order

```bash
curl -sS -X POST http://localhost:3000/orders \
  -H 'content-type: application/json' \
  -H 'x-correlation-id: demo-1' \
  -d '{"customerId":"cust-1","amount":49.9,"currency":"BRL"}'
```

Poll `GET /orders/:id` until `status` becomes `CONFIRMED` (outbox + consumer lag is typically sub-second locally).

### Force DLQ path (demo)

```bash
curl -sS -X POST http://localhost:3000/orders \
  -H 'content-type: application/json' \
  -d '{"customerId":"force-fail","amount":1}'
```

After consumer retries, inspect table `dead_letters` and topic `orders.order-created.dlq`.

## Test

```bash
npm ci
npm test -- --runInBand
npm run lint
npm run build
```

Unit tests cover outbox publish/fail marking, order+outbox transactional create, consumer idempotency, retry→DLQ, and fulfillment transitions. Full broker/DB integration smoke is left to Compose + manual curl in this MVP (honest scope).

## Security

- No secrets in git; use `.env.example` placeholders only.
- Compose defaults (`orders`/`orders`) are for **local demos**, not production.
- Request validation via `class-validator`; unknown fields rejected.
- Logs redact `authorization` / `cookie` headers.

## Honest limitations

- Outbox relay is **polling**, not CDC.
- Consumer retries are **in-process**, not a delayed retry topic.
- TypeORM `synchronize` is for demo bootstrapping — replace with migrations before any real deploy.
- Redis cache is optional; correctness does not depend on it.
- No Prometheus/Grafana dashboards and **no invented SLOs or traffic metrics**.
- Single bounded context (order create → confirm); payments/inventory are out of scope.

## License

UNLICENSED — portfolio showcase by Diego Fernandes de Oliveira.
