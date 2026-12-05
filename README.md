# Surpluss Reliable Webhook Processor

A TypeScript webhook processing service built with NestJS, Next.js, PostgreSQL and concurrent Docker workers.

## Start

```bash
docker compose up --build
```

- Frontend: http://localhost:3000
- API: http://localhost:3001

## Architecture

Webhook requests are persisted before returning HTTP 202. PostgreSQL is the durable queue. Worker containers claim eligible events using row-level locking (`FOR UPDATE SKIP LOCKED`) and leases. Processing attempts are recorded. Retry scheduling uses exponential backoff and a configurable attempt limit. The business effect (`processed_orders`) is protected by a unique event constraint and committed atomically with event completion, so lease recovery cannot duplicate the order row.

## Simulation

Include `data.simulate` with `ok` (default), `fail_then_succeed:N`, `always_fail`, or `slow:N`.

## API

- `POST /webhooks` – ingest an event
- `GET /webhooks` – list events and attempt history
- `POST /webhooks/:eventId/retry` – manually retry a permanently failed event
- `GET /health` – health check

## Correctness notes

The database is the source of truth; worker delivery is at-least-once, while the processed order effect is idempotent by `event_id`. Lease expiration allows another worker to reclaim an abandoned event. The transaction that inserts the processed order and marks the event complete prevents an intermediate committed state between those writes.

## Limitations

The simulation is an assessment harness, not a real downstream integration. A lease heartbeat reduces duplicate concurrent work for long operations; external side effects would require downstream idempotency keys or an outbox/inbox protocol. Run tests with `cd backend && npm test`.
