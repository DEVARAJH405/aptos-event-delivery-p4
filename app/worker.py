"""Async delivery worker with partition leasing, DRR scheduling, and graceful SIGTERM drain."""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import httpx

from app.config import Settings
from app.limiter import EndpointLimiter, compute_backoff, parse_retry_after
from app.metrics import CB_STATE_TO_NUM, DeliveryMetrics
from app.scheduler import DeficitRoundRobinScheduler
from app.signing import build_signature_header
from app.storage.base import DeliveryRecord
from app.storage.sql_store import SQLStore
from app.wakeup import WakeupBus

logger = logging.getLogger(__name__)


def _start_worker_http_server(worker: "DeliveryWorker", port: int) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            if self.path == "/healthz":
                body = (
                    f'{{"status":"ok","worker_id":"{worker.worker_id}",'
                    f'"draining":{str(worker.draining).lower()},'
                    f'"in_flight":{len(worker._in_flight_tasks)}}}\n'
                ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/readyz":
                ready = worker.running and not worker.draining
                code = 200 if ready else 503
                body = (
                    f'{{"ready":{str(ready).lower()},"worker_id":"{worker.worker_id}",'
                    f'"owned_partitions":{len(worker.owned_partitions)}}}\n'
                ).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/metrics":
                payload = worker.metrics.render()
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
                self.end_headers()
                self.wfile.write(payload)
            else:
                self.send_response(404)
                self.end_headers()

        def log_message(self, format: str, *args: Any) -> None:
            return

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


class DeliveryWorker:
    """Delivers ordered, signed webhook events using DRR fair scheduling."""

    def __init__(
        self,
        store: SQLStore,
        settings: Settings | None = None,
        metrics: DeliveryMetrics | None = None,
        worker_id: str | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.settings = settings or Settings.from_env()
        self.store = store
        self.metrics = metrics or DeliveryMetrics()
        self.worker_id = (
            worker_id
            or self.settings.worker_id
            or f"worker-{socket.gethostname()}-{os.getpid()}"
        )
        self.limiter = EndpointLimiter(store)
        self.scheduler = DeficitRoundRobinScheduler(
            store=store,
            quantum=self.settings.drr_quantum,
            max_deficit_multiplier=self.settings.drr_max_deficit_multiplier,
        )
        self._transport = transport
        self.owned_partitions: list[int] = []
        self.running = False
        self.draining = False
        self._stop_event: asyncio.Event | None = None
        self._wakeup_event: asyncio.Event | None = None
        self._wakeup_bus = WakeupBus(self.settings.redis_url)
        self._in_flight_tasks: set[asyncio.Task[None]] = set()
        self._endpoint_in_flight: dict[str, int] = {}
        self._http_server: ThreadingHTTPServer | None = None

    def request_shutdown(self) -> None:
        """Initiate graceful drain (called by SIGTERM/SIGINT handler or tests)."""
        if not self.draining:
            logger.info(
                "Graceful shutdown requested; draining in-flight deliveries",
                extra={"worker_id": self.worker_id},
            )
        self.draining = True
        if self._stop_event is not None:
            self._stop_event.set()
        if self._wakeup_event is not None:
            self._wakeup_event.set()

    def install_signal_handlers(self, loop: asyncio.AbstractEventLoop) -> None:
        """Register SIGTERM/SIGINT (and SIGBREAK on Windows) handlers portably."""
        def _handle(signum: int, _frame: Any) -> None:
            loop.call_soon_threadsafe(self.request_shutdown)

        sigs = [signal.SIGTERM, signal.SIGINT]
        if hasattr(signal, "SIGBREAK"):
            sigs.append(signal.SIGBREAK)
        for sig in sigs:
            try:
                signal.signal(sig, _handle)
            except (ValueError, OSError):
                pass

    async def run(self, start_http_server: bool = False) -> None:
        """Main worker loop: rebalance partitions, schedule fair batches, drain on stop."""
        loop = asyncio.get_running_loop()
        self._stop_event = asyncio.Event()
        self._wakeup_event = asyncio.Event()
        self.running = True
        self.draining = False

        wakeup_stop = self._wakeup_bus.start_listener(
            lambda: loop.call_soon_threadsafe(self._wakeup_event.set)
            if self._wakeup_event is not None
            else None
        )

        if start_http_server:
            self._http_server = _start_worker_http_server(
                self, self.settings.worker_metrics_port
            )

        limits = httpx.Limits(max_connections=200, max_keepalive_connections=100)
        client_kwargs: dict[str, Any] = {
            "timeout": httpx.Timeout(self.settings.http_timeout_sec),
            "limits": limits,
        }
        if self._transport is not None:
            client_kwargs["transport"] = self._transport

        last_rebalance = 0.0
        last_gauge_sync = 0.0

        async with httpx.AsyncClient(**client_kwargs) as client:
            while not self.draining:
                now = time.time()
                if now - last_rebalance >= self.settings.rebalance_interval_sec:
                    self.owned_partitions = await asyncio.to_thread(
                        self.store.heartbeat_and_rebalance, self.worker_id, False, now
                    )
                    await asyncio.to_thread(self.store.reclaim_expired_deliveries, now)
                    self.metrics.worker_owned_partitions.labels(
                        worker_id=self.worker_id
                    ).set(len(self.owned_partitions))
                    last_rebalance = now

                if now - last_gauge_sync >= 2.0:
                    await asyncio.to_thread(self._sync_cluster_gauges, now)
                    last_gauge_sync = now

                self.metrics.worker_in_flight.labels(worker_id=self.worker_id).set(
                    len(self._in_flight_tasks)
                )

                free_slots = self.settings.worker_max_concurrency - len(
                    self._in_flight_tasks
                )
                dispatched = 0
                if free_slots > 0 and self.owned_partitions:
                    blocked = await asyncio.to_thread(self.limiter.blocked_endpoints, now)
                    records = await asyncio.to_thread(
                        self.scheduler.next_batch,
                        self.worker_id,
                        self.owned_partitions,
                        blocked,
                        min(free_slots, 16),
                        self._endpoint_in_flight,
                        self.settings.endpoint_max_in_flight,
                        now,
                    )
                    for rec in records:
                        if self.draining:
                            await asyncio.to_thread(
                                self.store.release_delivery, rec.delivery_id, rec.next_attempt_at, now
                            )
                            continue
                        self._spawn_delivery(client, rec)
                        dispatched += 1

                if dispatched == 0 and not self.draining:
                    self._wakeup_event.clear()
                    try:
                        await asyncio.wait_for(
                            self._wakeup_event.wait(), timeout=self.settings.poll_interval_sec
                        )
                    except asyncio.TimeoutError:
                        pass

            # Graceful shutdown sequence
            await self._drain_and_handover()

        if wakeup_stop is not None:
            wakeup_stop.set()
        self.running = False
        if self._http_server is not None:
            self._http_server.shutdown()
            self._http_server.server_close()
            self._http_server = None

    def _spawn_delivery(self, client: httpx.AsyncClient, rec: DeliveryRecord) -> None:
        self._endpoint_in_flight[rec.endpoint_id] = (
            self._endpoint_in_flight.get(rec.endpoint_id, 0) + 1
        )
        task = asyncio.create_task(self._deliver_one(client, rec))
        self._in_flight_tasks.add(task)

        def _cleanup(done_task: asyncio.Task[None]) -> None:
            self._in_flight_tasks.discard(done_task)
            cur = self._endpoint_in_flight.get(rec.endpoint_id, 0)
            if cur <= 1:
                self._endpoint_in_flight.pop(rec.endpoint_id, None)
            else:
                self._endpoint_in_flight[rec.endpoint_id] = cur - 1
            self.metrics.worker_in_flight.labels(worker_id=self.worker_id).set(
                len(self._in_flight_tasks)
            )

        task.add_done_callback(_cleanup)

    async def _drain_and_handover(self) -> None:
        """Stop accepting work, drain in-flight deliveries, release uncompleted leases, hand over partitions."""
        try:
            await asyncio.to_thread(
                self.store.heartbeat_and_rebalance, self.worker_id, True, time.time()
            )
        except Exception:
            logger.exception("Failed to mark worker draining", extra={"worker_id": self.worker_id})

        if self._in_flight_tasks:
            logger.info(
                "Draining %d in-flight delivery tasks (timeout=%.1fs)",
                len(self._in_flight_tasks),
                self.settings.drain_timeout_sec,
                extra={"worker_id": self.worker_id},
            )
            done, pending = await asyncio.wait(
                list(self._in_flight_tasks),
                timeout=self.settings.drain_timeout_sec,
            )
            if pending:
                logger.warning(
                    "Drain timeout reached; cancelling and releasing %d tasks",
                    len(pending),
                    extra={"worker_id": self.worker_id},
                )
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)

        released = await asyncio.to_thread(self.store.release_worker_partitions, self.worker_id)
        self.owned_partitions = []
        self.metrics.worker_owned_partitions.labels(worker_id=self.worker_id).set(0)
        self.metrics.worker_in_flight.labels(worker_id=self.worker_id).set(0)
        logger.info(
            "Worker partition handover complete (%d partitions released)",
            released,
            extra={"worker_id": self.worker_id},
        )

    async def _deliver_one(self, client: httpx.AsyncClient, rec: DeliveryRecord) -> None:
        is_probe = False
        try:
            now = time.time()
            decision, wait_sec = await asyncio.to_thread(
                self.limiter.acquire_slot, rec.endpoint_id, now
            )
            if decision != "ALLOWED" and decision != "ALLOWED_PROBE":
                if decision in ("RATE_LIMITED", "RETRY_AFTER"):
                    self.metrics.rate_limited_total.labels(
                        tenant_id=rec.tenant_id,
                        endpoint_id=rec.endpoint_id,
                        reason=decision.lower(),
                    ).inc()
                backoff_wait = max(0.02, min(wait_sec, 5.0))
                await asyncio.to_thread(
                    self.store.release_delivery,
                    rec.delivery_id,
                    now + backoff_wait,
                    now,
                )
                return

            is_probe = decision == "ALLOWED_PROBE"
            self.metrics.queue_wait_latency.labels(tenant_id=rec.tenant_id).observe(
                max(0.0, now - rec.created_at)
            )

            body = rec.payload_json.encode("utf-8")
            sig_header, sig_ts = build_signature_header(rec.signing_keys, body, timestamp=int(now))
            headers = {
                "Content-Type": "application/json",
                "X-Delivery-Id": rec.delivery_id,
                "X-Event-Id": rec.event_id,
                "X-Tenant-Id": rec.tenant_id,
                "X-Endpoint-Id": rec.endpoint_id,
                "X-Partition-Key": rec.partition_key,
                "X-Sequence": str(rec.seq),
                "X-Attempt": str(rec.attempts + 1),
                "X-Signature-Timestamp": str(sig_ts),
                "X-Signature": sig_header,
            }

            t0 = time.monotonic()
            status_code: int | None = None
            err_msg = ""
            resp: httpx.Response | None = None
            try:
                resp = await client.post(rec.endpoint_url, content=body, headers=headers)
                status_code = resp.status_code
            except httpx.HTTPError as exc:
                err_msg = f"{type(exc).__name__}: {exc}"

            partner_sec = time.monotonic() - t0
            partner_ms = round(partner_sec * 1000.0, 2)
            done_ts = time.time()
            self.metrics.partner_duration.labels(
                tenant_id=rec.tenant_id, endpoint_id=rec.endpoint_id
            ).observe(partner_sec)

            if status_code is not None and 200 <= status_code < 300:
                await asyncio.to_thread(self.limiter.on_success, rec.endpoint_id, done_ts)
                acked = await asyncio.to_thread(
                    self.store.ack_delivered,
                    rec.delivery_id,
                    self.worker_id,
                    status_code,
                    partner_ms,
                    done_ts,
                )
                if acked:
                    self.metrics.delivery_attempts.labels(
                        tenant_id=rec.tenant_id,
                        endpoint_id=rec.endpoint_id,
                        outcome="success",
                    ).inc()
                    self.metrics.e2e_latency.labels(
                        tenant_id=rec.tenant_id, endpoint_id=rec.endpoint_id
                    ).observe(max(0.0, done_ts - rec.created_at))
                return

            if status_code == 429:
                retry_hdr = resp.headers.get("Retry-After") if resp is not None else None
                delay = parse_retry_after(retry_hdr, now=done_ts)
                if delay is None:
                    delay = 1.0
                until = await asyncio.to_thread(
                    self.limiter.on_rate_limited, rec.endpoint_id, delay, done_ts
                )
                await asyncio.to_thread(
                    self.store.schedule_retry,
                    rec.delivery_id,
                    self.worker_id,
                    until,
                    429,
                    f"HTTP 429 Retry-After {delay}s",
                    partner_ms,
                    increment_attempts=False,
                    increment_rate_limit=True,
                )
                self.metrics.delivery_attempts.labels(
                    tenant_id=rec.tenant_id,
                    endpoint_id=rec.endpoint_id,
                    outcome="http_429",
                ).inc()
                self.metrics.rate_limited_total.labels(
                    tenant_id=rec.tenant_id,
                    endpoint_id=rec.endpoint_id,
                    reason="http_429",
                ).inc()
                return

            # Failure (5xx, unexpected 4xx, timeout, or network error)
            if status_code is not None:
                err_msg = f"HTTP {status_code}"
                outcome = "http_5xx" if status_code >= 500 else "http_4xx"
            else:
                outcome = "network_error"

            cb_state = await asyncio.to_thread(
                self.limiter.on_failure, rec.endpoint_id, done_ts
            )
            self.metrics.delivery_attempts.labels(
                tenant_id=rec.tenant_id,
                endpoint_id=rec.endpoint_id,
                outcome=outcome,
            ).inc()
            self.metrics.circuit_state.labels(
                tenant_id=rec.tenant_id, endpoint_id=rec.endpoint_id
            ).set(CB_STATE_TO_NUM.get(cb_state, 0))

            next_attempt_num = rec.attempts + 1
            if next_attempt_num >= rec.max_attempts:
                batch_id, moved = await asyncio.to_thread(
                    self.store.move_stream_to_dlq,
                    rec.delivery_id,
                    status_code,
                    err_msg,
                    partner_ms,
                    done_ts,
                )
                self.metrics.dlq_total.labels(
                    tenant_id=rec.tenant_id, endpoint_id=rec.endpoint_id
                ).inc(moved)
                logger.warning(
                    "Moved key stream to DLQ (batch=%s, count=%d, reason=%s)",
                    batch_id,
                    moved,
                    err_msg,
                    extra={
                        "tenant_id": rec.tenant_id,
                        "endpoint_id": rec.endpoint_id,
                        "partition_key": rec.partition_key,
                        "delivery_id": rec.delivery_id,
                        "seq": rec.seq,
                        "attempt": next_attempt_num,
                    },
                )
            else:
                backoff = compute_backoff(
                    next_attempt_num,
                    self.settings.base_backoff_sec,
                    self.settings.max_backoff_sec,
                )
                await asyncio.to_thread(
                    self.store.schedule_retry,
                    rec.delivery_id,
                    self.worker_id,
                    done_ts + backoff,
                    status_code,
                    err_msg,
                    partner_ms,
                    increment_attempts=True,
                    increment_rate_limit=False,
                )
        except asyncio.CancelledError:
            if is_probe:
                self.limiter.release_probe(rec.endpoint_id, time.time())
            self.store.release_delivery(rec.delivery_id, time.time(), time.time())
            raise
        except Exception:
            logger.exception(
                "Unexpected error delivering event",
                extra={
                    "tenant_id": rec.tenant_id,
                    "endpoint_id": rec.endpoint_id,
                    "delivery_id": rec.delivery_id,
                    "worker_id": self.worker_id,
                },
            )
            if is_probe:
                self.limiter.release_probe(rec.endpoint_id, time.time())
            self.store.release_delivery(rec.delivery_id, time.time(), time.time())

    def _sync_cluster_gauges(self, now: float) -> None:
        try:
            stats = self.store.get_queue_stats(now=now)
            seen_depths: dict[tuple[str, str], int] = {}
            tenants: set[str] = set()
            for row in stats["depths"]:
                tid = row["tenant_id"]
                tenants.add(tid)
                seen_depths[(tid, row["status"])] = int(row["cnt"])
            for ep in stats["endpoints"]:
                tenants.add(ep["tenant_id"])
            for tid in tenants:
                for st in ("PENDING", "RETRY_WAIT", "IN_FLIGHT", "DELIVERED", "DLQ"):
                    self.metrics.queue_depth.labels(tenant_id=tid, status=st).set(
                        seen_depths.get((tid, st), 0)
                    )
            blocked_map = {
                (r["tenant_id"], r["endpoint_id"]): int(r["cnt"])
                for r in stats["blocked_keys"]
            }
            for ep in stats["endpoints"]:
                tid = ep["tenant_id"]
                eid = ep["endpoint_id"]
                self.metrics.blocked_keys.labels(tenant_id=tid, endpoint_id=eid).set(
                    blocked_map.get((tid, eid), 0)
                )
                self.metrics.circuit_state.labels(
                    tenant_id=tid, endpoint_id=eid
                ).set(CB_STATE_TO_NUM.get(ep["cb_state"], 0))
                self.metrics.retry_after_active.labels(
                    tenant_id=tid, endpoint_id=eid
                ).set(ep["retry_after_active"])
        except Exception:
            pass
