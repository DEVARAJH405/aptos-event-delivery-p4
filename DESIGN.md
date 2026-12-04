# Design Document: Multi-Tenant Ordered Event Delivery Platform (P4)

## 1. Problem & The Hard Core
The platform delivers order, payment, and shipment events for ~30 tenants to ~200 partner webhook endpoints. Three tensions form the **hard core** of the problem:
1. **Per-key ordering vs. parallel throughput**: Events for a single `(endpoint_id, partition_key)` must arrive in exact sequence (`paid` before `shipped`), yet a slow or failing key must not head-of-line block other keys or endpoints.
2. **Weighted fairness over a shared broker**: A single FIFO queue lets one tenant's 1,000,000-event backlog starve all others. Scheduling must isolate tenants by weight in O(1) relative to queue depth.
3. **Zero-loss rolling deploys & crash recovery**: Workers killed mid-flight (`SIGTERM` or `SIGKILL`) must drain or hand partitions over at exact offsets without losing events or breaking per-key order.

### Consistency Model & Assumptions
- **Delivery guarantee**: **At-least-once delivery** with linearizable per-`(endpoint_id, partition_key)` sequence ordering. Every delivery carries a stable `X-Delivery-Id` generated once at ingestion so retries or crash-window duplicates are idempotently deduplicated by partners.
- **Scale & partitioning**: ~30 tenants, ~200 endpoints, `NUM_PARTITIONS=64` virtual partitions (`crc32(endpoint_id + ":" + partition_key) % 64`).
- **HMAC & clock skew**: Dual-key HMAC-SHA256 verification supports `300s` replay skew by default.

---

## 2. Component Architecture

```
                     +-------------------------+      Redis Pub/Sub Wakeup
   POST /v1/events   |   Ingestion & Control   |--------(events:wakeup)-------+
   POST /v1/dlq/... ->|   Plane API (Flask)     |  GET /v1/diagnostics/tenants |
                     +------------+------------+  GET /metrics, /healthz      |
                                  |                                           |
                                  v                                           |
                     +-------------------------+                              |
                     |  Durable Store (SQL)    |                              |
                     |  Postgres 16 / SQLite   |                              |
                     |  - key_streams (HoL)    |                              |
                     |  - deliveries           |                              |
                     |  - partition_leases     |                              |
                     |  - endpoint_runtime     |                              |
                     |  - signing_keys         |                              |
                     +-----+-------------+-----+                              |
                           |             |                                    |
            +--------------+             +--------------+                     |
            v                                           v                     v
  +-------------------+                       +-------------------+
  | Delivery Worker 1 |  <-- SIGTERM Drain    | Delivery Worker 2 |
  | (Partitions 0,2..)|      & Handover       | (Partitions 1,3..)|
  | - DRR Scheduler   |                       | - DRR Scheduler   |
  | - Limiter / CB    |                       | - Limiter / CB    |
  | - Async HTTP      |                       | - Async HTTP      |
  +---------+---------+                       +---------+---------+
            |                                           |
            +------------------>   <--------------------+
                         Signed HTTP POST
             (X-Delivery-Id, X-Signature: v1=..., v2=...)
                                 |
                                 v
                     [ ~200 Partner Endpoints ]
                                 ^
                                 |
       Prometheus scrapes /metrics (:8080, :9101, :9102) -> Grafana Dashboard
```

---

## 3. Data Model & Key-Stream Head-of-Line State Machine

- **`tenants`**: `(tenant_id PK, weight, created_at)`
- **`endpoints`**: `(endpoint_id PK, tenant_id, url, rate_limit_rps, rate_limit_burst, cb_failure_threshold, cb_window_sec, cb_open_sec, max_attempts)`
- **`signing_keys`**: `((endpoint_id, version) PK, secret, status [ACTIVE|RETIRING|REVOKED])`
- **`events`**: `(event_id PK, tenant_id, partition_key, payload_json, idempotency_key)` with unique `(tenant_id, idempotency_key)`.
- **`key_streams`**: `((endpoint_id, partition_key) PK, tenant_id, partition_id, head_seq, next_seq, head_status [IDLE|READY|IN_FLIGHT|RETRY_WAIT], head_ready_at, leased_by, lease_expires_at)` — indexed by `(tenant_id, head_status, partition_id, head_ready_at)`.
- **`deliveries`**: `(delivery_id PK, event_id, tenant_id, endpoint_id, partition_key, partition_id, seq, status [PENDING|IN_FLIGHT|RETRY_WAIT|DELIVERED|DLQ], attempts, next_attempt_at, created_at, first_attempted_at, delivered_at, last_partner_ms, dlq_batch_id)`.
- **`partition_leases` & `worker_heartbeats`**: coordinate partition ownership across workers.
- **`endpoint_runtime_state`**: `(endpoint_id PK, tokens, last_refill_ts, retry_after_until, cb_state, cb_failures_json, cb_open_until, cb_probe_in_flight)`.

---

## 4. How Consistency, Ordering & Fairness Work

### Per-Key Ordering via Head-of-Line Fencing
1. Ingestion assigns contiguous `seq` per `(endpoint_id, partition_key)` atomically.
2. Workers may **only** claim `seq == key_streams.head_seq` when `head_status IN ('READY', 'RETRY_WAIT')` and `head_ready_at <= now`.
3. `seq = 2` (`shipped`) is structurally unclaimable until `seq = 1` (`paid`) commits `DELIVERED` and advances `head_seq` to `2`.
4. Different keys have independent `key_streams` rows and execute concurrently, capped per endpoint (`ENDPOINT_MAX_IN_FLIGHT=16`) so a 10s slow partner cannot exhaust worker concurrency.
5. After `N` failures (`max_attempts=8`), `move_stream_to_dlq` atomically moves the failing head and all queued tail events (`seq >= head_seq`) for that key to `DLQ` with a shared `dlq_batch_id`. `POST /v1/dlq/replay` rewinds `head_seq` to `min_replayed_seq` so replay delivers in exact original order.

### Weighted Deficit Round Robin (DRR)
Each worker runs DRR across tenants with runnable head streams in its owned partitions, crediting `quantum * weight_t` per round (capped, and reset to `0` when idle) while excluding endpoints currently blocked by `OPEN` circuit breakers or `429 Retry-After`. Because scheduling reads only the indexed `key_streams` HoL table, a 100k-event backlog for Tenant A has O(1) impact on Tenant B's dispatch latency.

### Failure Modes & Handling
| Failure Mode | Mechanism |
|---|---|
| **`SIGTERM` during active traffic** | Worker marks `draining=1`, stops claiming, waits up to `DRAIN_TIMEOUT_SEC` for in-flight HTTP calls to ack/retry, releases unfinished `IN_FLIGHT` leases without incrementing `attempts`, and deletes its `partition_leases` for immediate handover. |
| **Abrupt crash (`SIGKILL`)** | `worker_heartbeats` TTL expires; peers rebalance partitions and `reclaim_expired_deliveries()` resets expired `IN_FLIGHT` deliveries to `READY` with the **same `X-Delivery-Id`**. |
| **HTTP `429 Retry-After`** | `retry_after_until` is stored in shared `endpoint_runtime_state`; all workers skip the endpoint for the full cooldown without affecting sibling endpoints of the same tenant. |
| **Flapping partner (`500` errors)** | Sliding-window failure counter trips `CLOSED -> OPEN` at threshold (5 in 10s) for 30s; `cb_probe_in_flight` lock allows strictly one `HALF_OPEN` probe across all workers. |
| **Key rotation** | `POST /keys/rotate` moves `v1` to `RETIRING` and adds `v2` (`ACTIVE`); workers emit `X-Signature: v1=..., v2=...` until `v1` is revoked. |
| **"Why is tenant B slow?"** | `GET /v1/diagnostics/tenants/{id}` and Grafana break down `queue_wait` vs `partner_http`, HoL blocked keys, token bucket tokens, `Retry-After` remaining, and circuit breaker state. |

---

## 5. Deliberately Left Out & Remaining Risks
- **Kafka / RabbitMQ payload log**: Payload storage uses PostgreSQL/SQLite alongside `key_streams` to keep operational footprint small and transactions atomic; beyond ~20k–50k events/sec, offloading payloads to partitioned Kafka/NATS while keeping Redis/SQL HoL metadata would reduce DB write IOPS.
- **Redis Lua limiter fast path**: Currently `WakeupBus` uses Redis Pub/Sub for instant dispatch notifications while `endpoint_runtime_state` stays transactional in SQL so Postgres/SQLite share identical single-source-of-truth semantics; moving token buckets to Redis Lua is the next scaling step.
- **Automatic DLQ replay**: Kept manual (`POST /v1/dlq/replay`) to prevent poison-pill infinite loops.
