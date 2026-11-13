# Ledgerly

A double-entry wallet & payments API built with FastAPI, focused on the parts of backend
engineering that are easy to get wrong: **money must never be created, lost or moved twice**,
even under concurrent requests, client retries, crashes and flaky downstream services.

```mermaid
flowchart LR
    C[Client] -->|JWT + Idempotency-Key| API[FastAPI x4 workers]
    API -->|token bucket, Lua| R[(Redis)]
    API -->|"1 DB txn: entries + balances + outbox + idempotency key"| PG[(PostgreSQL)]
    PG -->|"SELECT … FOR UPDATE SKIP LOCKED"| RELAY[Outbox relay]
    RELAY -->|acks=all, idempotent producer| K[[Kafka / Redpanda]]
    K --> DISP[Webhook dispatcher]
    DISP -->|"HMAC-SHA256 signed POST, retries + backoff"| W[Customer endpoint]
    DISP -->|exhausted| DLQ[[DLQ topic]]
    API & RELAY & DISP -->|/metrics| P[Prometheus] --> G[Grafana]
```

## What it does

| Area | Implementation |
|---|---|
| **Double-entry ledger** | Every transaction writes journal entries that sum to zero; balances are a cached projection of the journal. Amounts are integer minor units (no floats). `CHECK` constraints back up application logic. |
| **Concurrency safety** | All accounts in a transaction are locked with `SELECT … FOR UPDATE` in **ascending id order**: a global lock order makes A→B / B→A deadlocks impossible, and the balance check runs under the lock so concurrent spends can't overdraw. |
| **Idempotency** | Stripe-style `Idempotency-Key` header on every money-moving endpoint. A transaction-scoped Postgres advisory lock serializes same-key requests; the key row commits **atomically with the ledger writes**, so retries replay the original response and a reused key with a different body is rejected. |
| **Transactional outbox** | Events are written in the same DB transaction as the money movement (no dual-write problem). A relay publishes them to Kafka using `FOR UPDATE SKIP LOCKED`, so multiple relay replicas can run safely. |
| **Webhooks** | Kafka consumer with manual offset commits fans events out to users' endpoints, signed with `t=…,v1=HMAC-SHA256` (replay-protected). Exponential backoff with jitter, dead-letter topic after N attempts, and a unique `(event_id, endpoint_id)` row that makes Kafka redelivery harmless. Each receiver only sees its own ledger entries. |
| **Auth** | Argon2id password hashing (timing-equalised for unknown emails), short-lived JWT access tokens, **rotating refresh tokens with reuse detection**: replaying an old refresh token revokes the whole token family. RBAC for admin routes. |
| **Rate limiting** | Token bucket implemented as an atomic Redis Lua script (per user, falls back to per IP), with `X-RateLimit-*` and `Retry-After` headers. |
| **Observability** | JSON structured logs with request ids, Prometheus RED metrics (multiprocess-safe across uvicorn workers) + business metrics (postings, replays, outbox backlog, webhook outcomes), provisioned Grafana dashboard, `/healthz` and `/readyz`. |
| **Ops** | Admin reconciliation endpoint that re-derives every balance from the journal and verifies all invariants. Keyset (cursor) pagination over the `(account_id, id)` index. Alembic migrations checked for drift in CI. |

## Verified results

**Test suite**: 31 tests against real Postgres and Redis, including:
- 50 concurrent transfers of 100 against a balance of 2,000 → exactly 20 succeed, 30 get `insufficient_funds`, final balance 0.
- 60 interleaved opposing transfers A↔B → no deadlocks, money conserved, reconciliation clean.
- 20 identical requests in flight with the same `Idempotency-Key` → exactly one posting.
- Refresh token reuse → whole session family revoked.
- Webhook dispatcher: 503 then 200 → delivered on attempt 2, Kafka redelivery skipped, signature verifies; persistent 500 → dead-lettered.

**Load test** (Locust, 100 concurrent users, 60 s, mixed 60% transfers / 40% reads, 4 uvicorn workers on
Docker Desktop on a laptop):

| | Requests | Failures | p50 | p95 | p99 |
|---|---:|---:|---:|---:|---:|
| `POST /transfers` | 14,239 | 0 | 39 ms | 420 ms | 920 ms |
| `GET /accounts/{id}` | 6,910 | 0 | 21 ms | 230 ms | 480 ms |
| **All** | **23,872** (~410 req/s) | 0* | 32 ms | 420 ms | 1.3 s |

\* one `429` on login: all simulated users share one IP, so the per-IP limiter on unauthenticated routes
fired as designed. After the run: 28,748 journal entries, reconciliation `ok`, net currency total `0`,
and all 14,374 outbox events published to Kafka with zero backlog.

## Running it

```bash
make up                      # postgres, redis, redpanda, api, relay, dispatcher, sink, prometheus, grafana
make smoke                   # end-to-end demo: deposit → transfer → kafka → signed webhook → reconcile
make load                    # locust load test
make install && make test    # local test suite (needs postgres + redis from compose)
```

Set `API_PORT=8080` if port 8000 is taken. Swagger UI: `http://localhost:8000/docs` ·
Grafana: `http://localhost:3000` (Ledgerly dashboard) · Prometheus: `http://localhost:9090`.
The demo webhook sink fails 20% of deliveries on purpose (`SINK_FAIL_RATE`) so retries are visible.
Registering as `admin@ledgerly.dev` grants the admin role.

## API

| Method | Path | Notes |
|---|---|---|
| `POST` | `/auth/register`, `/auth/login`, `/auth/refresh`, `/auth/logout` | refresh rotation + reuse detection |
| `GET` | `/auth/me` | |
| `POST/GET` | `/accounts`, `/accounts/{id}` | |
| `GET` | `/accounts/{id}/entries?cursor=&limit=` | keyset pagination |
| `POST` | `/deposits`, `/withdrawals`, `/transfers` | **require `Idempotency-Key`** |
| `POST/GET/DELETE` | `/webhooks`, `/webhooks/{id}/deliveries` | secret shown once |
| `GET` | `/admin/reconciliation`, `/admin/outbox` | admin only |
| `GET` | `/healthz`, `/readyz`, `/metrics` | |

## Design trade-offs

- **Pessimistic row locks over `SERIALIZABLE` + retries.** Contention on a wallet is real (hot
  accounts); explicit ordered locks give predictable latency and no client-visible serialization failures.
- **Stored balance + immutable journal.** Reads are O(1); the journal is the source of truth and
  `/admin/reconciliation` proves the projection matches.
- **System account per currency is a hot row** for deposits/withdrawals. At higher scale this would be
  sharded into N sub-accounts or the external leg would skip locking (it has no balance constraint).
- **At-least-once delivery end to end.** Exactly-once is achieved at the edges: idempotency keys on the
  way in, event-id dedup on the way out.
- **Retries inside the consumer** block that partition while backing off. Fine at this scale; the
  production version would use delayed retry topics.

## Layout

```
app/
  main.py               app factory, lifespan (redis, limiter)
  models.py             SQLAlchemy 2.0 models + constraints
  services/ledger.py    posting engine, locking, reconciliation
  services/idempotency.py
  services/signing.py   webhook HMAC sign/verify
  ratelimit.py          Redis Lua token bucket
  security.py           argon2, JWT
  observability.py      metrics, JSON logs, request-id middleware
  routers/              auth, accounts, payments, webhooks, admin, health
workers/
  outbox_relay.py       Postgres → Kafka
  webhook_dispatcher.py Kafka → signed HTTP, retries, DLQ
migrations/             Alembic
tests/                  pytest (real Postgres/Redis; Kafka/HTTP faked)
loadtest/locustfile.py
ops/                    Prometheus + Grafana provisioning
```
