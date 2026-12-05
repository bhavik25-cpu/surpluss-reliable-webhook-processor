# Surpluss — Reliable Webhook Processor

A TypeScript/NestJS webhook API, PostgreSQL-backed background workers and a Next.js operations console. This repository is intended to start from a clean clone with Docker Compose.

## One-command startup

Requirements: Docker Engine and Docker Compose v2. No local Node.js, npm, or PostgreSQL installation is needed.

```bash
docker compose up --build
```

Compose starts PostgreSQL, the NestJS API, **two independent worker containers**, and the Next.js frontend. PostgreSQL creates the schema on first startup. Open:

- Operations dashboard: http://localhost:3000
- API: http://localhost:3001
- Health check: http://localhost:3001/health

Optional configuration: copy `.env.example` to `.env` before startup to change `MAX_ATTEMPTS`, `BASE_BACKOFF_MS`, or `LEASE_MS`. Defaults work without extra setup. To remove containers and reset persisted data, run `docker compose down -v` (this deletes the database volume).

## Architecture

1. `POST /webhooks` validates the event envelope and persists the first payload in PostgreSQL before returning `202 Accepted`. A unique `event_id` and `ON CONFLICT DO NOTHING` make repeat deliveries safe; later payloads for the same ID are ignored.
2. PostgreSQL is the durable queue. Each worker claims eligible work in a short transaction with `SELECT ... FOR UPDATE SKIP LOCKED`, writes an attempt-history row, increments the attempt sequence, and assigns a time-limited lease. Separate worker containers can claim different events without claiming the same row concurrently.
3. Workers heartbeat leases during long-running work. If a worker is killed, its lease eventually expires and another worker can reclaim the event.
4. The business effect is an insert into `processed_orders`. The insert and transition to `succeeded` are committed in one PostgreSQL transaction. A unique constraint on `processed_orders.event_id` is the final idempotency guard.
5. Failed attempts record their error and finish time. Eligible events are retried with capped exponential backoff until the configured retry budget is exhausted. Manual retry grants a fresh budget but preserves the globally increasing attempt number.

## Libraries and why

- **NestJS** — structured HTTP API, modules and dependency injection.
- **pg** — explicit PostgreSQL transactions, constraints and row-locking; avoids hiding queue-claim semantics behind an ORM.
- **Next.js** — the required operations dashboard.
- **Jest / ts-jest** — TypeScript tests for retry and processing contracts.
- **Docker Compose** — reproducible local orchestration of the database, API, frontend and two workers.

## Correctness guarantees

- The API acknowledges only after the webhook row has been persisted.
- The first payload wins for a repeated `eventId`.
- `SKIP LOCKED` plus row-level claiming prevents two workers from claiming the same pending row in the same claim transaction.
- The unique `processed_orders.event_id` constraint prevents more than one order row for an event, including after a replay.
- The order insert and successful event transition are atomic in PostgreSQL: a crash before commit rolls both back; a crash after commit leaves both committed.
- Attempt history is append-only and records each processing attempt. Manual retry resets the retry-budget counter, not the global attempt sequence.
- Retries stop at the configured maximum; permanent failures remain visible for operator review.

These guarantees apply to the assessment's database-backed business action. They do not make arbitrary external HTTP side effects exactly-once.

## Failure simulation and examples

The processor supports `ok` (default), `fail_then_succeed:N`, `always_fail`, and `slow:N` in `data.simulate`.

```bash
# Successful event
curl -i -X POST localhost:3001/webhooks -H 'content-type: application/json' -d '{"eventId":"evt_ok_1","type":"order.created","data":{"orderId":"ORD-1"}}'

# Same ID submitted concurrently; only one event/order is retained
for i in $(seq 1 10); do curl -s -X POST localhost:3001/webhooks -H 'content-type: application/json' -d '{"eventId":"evt_dup_1","type":"order.created","data":{"orderId":"ORD-DUP"}}' & done; wait

# Fails twice, then succeeds (MAX_ATTEMPTS must be at least 3)
curl -i -X POST localhost:3001/webhooks -H 'content-type: application/json' -d '{"eventId":"evt_retry_1","type":"order.created","data":{"orderId":"ORD-RETRY","simulate":"fail_then_succeed:2"}}'

# Permanent failure
curl -i -X POST localhost:3001/webhooks -H 'content-type: application/json' -d '{"eventId":"evt_fail_1","type":"order.created","data":{"orderId":"ORD-FAIL","simulate":"always_fail"}}'

# Long event for worker-kill/recovery demonstration
curl -i -X POST localhost:3001/webhooks -H 'content-type: application/json' -d '{"eventId":"evt_slow_1","type":"order.created","data":{"orderId":"ORD-SLOW","simulate":"slow:45"}}'
# In another terminal: docker compose logs -f worker-1 worker-2
# Kill the container currently handling the event: docker kill <container-id>

# Manually retry a permanently failed event
curl -i -X POST localhost:3001/events/evt_fail_1/retry
```

Useful database checks:

```bash
docker compose exec postgres psql -U app -d webhook_processor -c "select status,count(*) from webhook_events group by status;"
docker compose exec postgres psql -U app -d webhook_processor -c "select event_id,count(*) from processed_orders group by event_id having count(*) > 1;"
docker compose exec postgres psql -U app -d webhook_processor -c "select * from processing_attempts order by id desc limit 20;"
```

## Tests

Run the backend test suite locally with Node.js:

```bash
cd backend
npm install
npm test
```

The included Jest suite tests exponential backoff and retry exhaustion, verifies manual retry does not reset the global attempt sequence, and asserts the SQL contracts for `SKIP LOCKED` claiming and event-keyed idempotent inserts. These are focused unit/SQL-contract tests; they are **not** a substitute for a live PostgreSQL concurrency or worker-crash integration test.

## Decisions and trade-offs

- PostgreSQL serves as both queue and source of truth. For this assessment's scale, this avoids a database/Redis dual-write problem and keeps recovery inspectable.
- Workers process one event at a time. Throughput can be scaled by adding worker containers.
- Backoff is exponential and capped at five minutes; retry count and lease duration are configurable.
- A heartbeat extends leases during `slow:N`. A forcibly killed worker stops heartbeating; another worker can reclaim after lease expiry.
- The simulated business action is a local database write so it can share a transaction with event completion. If replaced by a remote service, use a stable downstream idempotency key and an outbox/reconciliation design; a PostgreSQL transaction cannot atomically commit a remote HTTP side effect.

## Known limitations and next steps

- The dashboard is a lightweight operations view, not authenticated, paginated, or designed for very large histories.
- Tests currently do not launch two real workers against PostgreSQL. **First next step:** add integration tests using a disposable PostgreSQL instance for concurrent duplicate deliveries, two-worker claiming, and crash-after-business-write recovery; these validate the highest-risk correctness properties.
- Add a 500-event load test and measure ingestion latency, queue delay, and worker throughput before tuning concurrency.
- Add sender signature verification and stricter event schema validation before exposing the endpoint publicly.
- For real external side effects, add outbox delivery and downstream idempotency rather than claiming exactly-once execution across services.
