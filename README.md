# Multi-Tenant Ordered Event Delivery Platform (P4)

A production-oriented multi-tenant webhook/event delivery platform featuring strict per-key ordering, weighted Deficit Round Robin (DRR) fair scheduling, per-endpoint token-bucket rate limits, `429 Retry-After` cooldowns, sliding-window circuit breakers, zero-downtime HMAC signing key rotation, ordered DLQ cascade & replay, zero-loss rolling worker deploys, Prometheus + Grafana observability, and a standalone verification harness.

## Quick Start (Docker Compose)

Starts PostgreSQL 16, Redis 7, the Control/Ingestion API (`:8080`), two Delivery Workers (`worker-1` on `:9101`, `worker-2` on `:9102`), Mock Partner service (`:9000`), Prometheus (`:9090`), and Grafana (`:3000` with pre-provisioned **Per-Tenant Latency & Diagnostics** dashboard):

```bash
docker compose up --build
```

- **API**: http://localhost:8080 (`GET /healthz`, `GET /readyz`, `GET /metrics`)
- **Grafana**: http://localhost:3000 (login: `admin` / `admin`)
- **Prometheus**: http://localhost:9090

To execute a zero-loss rolling worker rollout in Docker Compose:

```bash
python scripts/rolling_deploy.py --workers worker-1:9101,worker-2:9102 --grace-sec 30
```

## Quick Start (Local Python, Zero External Dependencies)

The platform also runs locally using SQLite WAL mode (`sqlite:///./data/events.db`):

```bash
# Terminal 1: API
python -m app.main api --port 8080

# Terminal 2 & 3: Two concurrent workers
python -m app.main worker --worker-id w1 --port 9101
python -m app.main worker --worker-id w2 --port 9102
```

## Running Automated Tests & Verification Harness

Run all unit, concurrency, ordering, fairness, resilience, key-rotation, and rolling-deploy tests:

```bash
python -m unittest discover -s tests -v
```

Run the standalone end-to-end verification harness (`harness/` spins up an API server, two workers, and mock partner servers covering healthy, 10s slow, 40% flapping, 429 Retry-After, key rotation, circuit breaker, rolling deploy, and 100k-event noisy-neighbor scenarios):

```bash
python -m harness.run_all
```

## Key API Endpoints

| Endpoint | Purpose |
|---|---|
| `POST /v1/tenants` | Create/update tenant and scheduling `weight` |
| `POST /v1/endpoints` | Register partner endpoint with rate limit, circuit breaker, and initial `v1` HMAC secret |
| `POST /v1/endpoints/{id}/keys/rotate` | Zero-downtime key rotation (`v1` -> `RETIRING`, `v2` -> `ACTIVE`; sends both signatures) |
| `POST /v1/endpoints/{id}/keys/{ver}/revoke` | Revoke retired signing key after partner cutover |
| `POST /v1/events` & `POST /v1/events/batch` | Accept ordered events (`tenant_id`, `partition_key`, `payload`) |
| `GET /v1/dlq` & `POST /v1/dlq/replay` | Inspect DLQ and replay in strict per-key sequence order |
| `GET /v1/diagnostics/tenants/{id}` | Answer *"Why is tenant X slow right now?"* (latency breakdown, CB/429 state, HoL blocked keys) |
| `GET /metrics`, `/healthz`, `/readyz` | Prometheus exposition, liveness, and readiness probes |

## Known Limits

1. **SQLite WAL single-node lock**: Local mode uses SQLite WAL (`BEGIN IMMEDIATE`), which handles multi-process concurrency well for local testing and moderate load (~500–2,000 deliveries/s), whereas production multi-host scale requires PostgreSQL (`docker-compose.yml`).
2. **At-least-once duplicate window on abrupt crash**: Graceful `SIGTERM` drains in-flight work cleanly. An abrupt `SIGKILL` during the millisecond between partner `200 OK` and database `ack_delivered` will redeliver once upon lease expiry with the **same `X-Delivery-Id`**.
3. **Static partition count (`NUM_PARTITIONS=64`)**: Increasing `NUM_PARTITIONS` requires quiescing or migrating `key_streams.partition_id`.
4. **Shared SQL rate-limit / CB checks**: Under >10k dispatches/sec, moving `endpoint_runtime_state` atomic checks to Redis Lua scripts would further reduce PostgreSQL row-lock contention.

## What I Would Do Next With Another Week

1. **Redis Lua fast path + Pub/Sub wakeups**: Push `endpoint_runtime_state` token buckets and wake-up signals into Redis Lua scripts when `REDIS_URL` is configured to cut idle poll latency to <1ms and reduce DB load.
2. **Partitioned Kafka / NATS JetStream payload log**: Offload raw event payloads from Postgres to an append-only partitioned log while keeping `key_streams` metadata compact.
3. **Adaptive concurrency & per-tenant circuit bulkheads**: Automatically shrink `ENDPOINT_MAX_IN_FLIGHT` using AIMD/Little's Law when partner latency spikes (e.g., 10s slow endpoints).
4. **OpenTelemetry distributed tracing**: Propagate `traceparent` from ingestion through delivery attempts into Tempo/Jaeger alongside Prometheus metrics.
