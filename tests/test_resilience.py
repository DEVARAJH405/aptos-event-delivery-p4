"""Tests for endpoint token-bucket rate limits, 429 Retry-After, and circuit breaker."""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
import time
import unittest

import httpx

from app.config import Settings
from app.limiter import EndpointLimiter, parse_retry_after
from app.storage.sql_store import SQLStore
from app.worker import DeliveryWorker


class TestResilienceControls(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmpdir.name, "test.db")
        self.settings = Settings(
            database_url=f"sqlite:///{self.db_path}",
            poll_interval_sec=0.02,
            rebalance_interval_sec=0.05,
            base_backoff_sec=0.02,
            max_backoff_sec=0.05,
            max_delivery_attempts=10,
        )
        self.store = SQLStore(self.settings.database_url, self.settings)
        self.store.init_schema()
        self.limiter = EndpointLimiter(self.store)

    def tearDown(self) -> None:
        self.store.close()
        self.tmpdir.cleanup()

    def test_token_bucket_rate_limit_and_refill(self) -> None:
        self.store.register_endpoint(
            "ep-tb",
            "tenant-1",
            "http://mock/tb",
            rate_limit_rps=10.0,
            rate_limit_burst=3.0,
            now=1000.0,
        )
        # Burst of 3 allowed immediately at t=1000.0
        for _ in range(3):
            dec, _ = self.limiter.acquire_slot("ep-tb", now=1000.0)
            self.assertEqual(dec, "ALLOWED")
        # 4th at t=1000.0 is rate-limited
        dec, wait = self.limiter.acquire_slot("ep-tb", now=1000.0)
        self.assertEqual(dec, "RATE_LIMITED")
        self.assertAlmostEqual(wait, 0.1, places=2)
        # After 0.1s (1 token refilled at 10 rps), 1 more is allowed
        dec2, _ = self.limiter.acquire_slot("ep-tb", now=1000.1)
        self.assertEqual(dec2, "ALLOWED")

    def test_parse_retry_after_seconds_and_http_date(self) -> None:
        self.assertEqual(parse_retry_after("30"), 30.0)
        now = 1700000000.0
        future_http_date = "Tue, 14 Nov 2023 22:13:50 GMT"  # 1700000030
        parsed = parse_retry_after(future_http_date, now=now)
        self.assertIsNotNone(parsed)
        self.assertAlmostEqual(parsed, 30.0, places=0)

    async def test_retry_after_blocks_only_target_endpoint(self) -> None:
        """
        Worked example:
        Endpoint E returns 429 with Retry-After: 2. Send no request to E for 2 seconds.
        Other endpoints, including those of the same tenant, are unaffected.
        """
        self.store.register_endpoint("ep-e", "tenant-1", "http://mock/e")
        self.store.register_endpoint("ep-other", "tenant-1", "http://mock/other")

        self.store.ingest_event("tenant-1", "k1", {"msg": "one"})
        self.store.ingest_event("tenant-1", "k1", {"msg": "two"})

        e_requests_ts: list[float] = []
        other_requests_ts: list[float] = []
        e_returned_429_at: float | None = None

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal e_returned_429_at
            now = time.time()
            if request.url.path == "/e":
                e_requests_ts.append(now)
                if e_returned_429_at is None:
                    e_returned_429_at = now
                    return httpx.Response(429, headers={"Retry-After": "1.5"})
                return httpx.Response(200, text="ok")
            other_requests_ts.append(now)
            return httpx.Response(200, text="ok")

        transport = httpx.MockTransport(handler)
        worker = DeliveryWorker(
            self.store, settings=self.settings, worker_id="w1", transport=transport
        )
        task = asyncio.create_task(worker.run(start_http_server=False))

        try:
            # ep-other should succeed almost immediately (well before 1.5s Retry-After)
            for _ in range(40):
                if len(other_requests_ts) >= 2:
                    break
                await asyncio.sleep(0.05)
            self.assertEqual(len(other_requests_ts), 2)

            # During the 1.5s window, ep-e must have received only the initial 429 request
            self.assertEqual(len(e_requests_ts), 1)

            # Wait past 1.5s cooldown; ep-e resumes and delivers both events in order
            for _ in range(60):
                if len(e_requests_ts) >= 3:
                    break
                await asyncio.sleep(0.05)
            self.assertGreaterEqual(len(e_requests_ts), 3)
            self.assertGreaterEqual(e_requests_ts[1] - e_requests_ts[0], 1.4)
        finally:
            worker.request_shutdown()
            await task

    async def test_circuit_breaker_opens_and_closes_on_half_open_probe(self) -> None:
        """
        Worked example:
        Endpoint F fails 5 times in 10 seconds -> open circuit -> after open window,
        send exactly ONE half-open probe -> if it succeeds, close circuit & resume in order.
        """
        self.store.register_endpoint(
            "ep-f",
            "tenant-1",
            "http://mock/f",
            cb_failure_threshold=5,
            cb_window_sec=10.0,
            cb_open_sec=1.2,
            max_attempts=20,
        )
        # Queue 3 ordered events on order-1 and 5 failing keys to trip CB fast
        for i in range(5):
            self.store.ingest_event("tenant-1", f"trip-{i}", {"step": f"trip-{i}"})
        self.store.ingest_event("tenant-1", "order-99", {"step": "first"})
        self.store.ingest_event("tenant-1", "order-99", {"step": "second"})

        fail_all = True
        request_times: list[float] = []
        delivered_order99: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            request_times.append(time.time())
            if fail_all:
                return httpx.Response(500, text="down")
            body = json.loads(request.content.decode("utf-8"))
            if request.headers["X-Partition-Key"] == "order-99":
                delivered_order99.append(body["step"])
            return httpx.Response(200, text="ok")

        transport = httpx.MockTransport(handler)
        worker = DeliveryWorker(
            self.store, settings=self.settings, worker_id="w1", transport=transport
        )
        task = asyncio.create_task(worker.run(start_http_server=False))

        try:
            # Wait for circuit breaker to trip OPEN
            st = None
            for _ in range(80):
                st = self.limiter.get_state("ep-f")
                if st and st.cb_state == "OPEN":
                    break
                await asyncio.sleep(0.05)

            self.assertIsNotNone(st)
            self.assertEqual(st.cb_state, "OPEN")
            count_at_open = len(request_times)

            # While OPEN (say first 0.7s), zero requests should be sent
            await asyncio.sleep(0.7)
            self.assertEqual(len(request_times), count_at_open)

            # Now partner recovers before open window ends -> half-open probe succeeds!
            fail_all = False
            for _ in range(80):
                st = self.limiter.get_state("ep-f")
                if st and st.cb_state == "CLOSED" and len(delivered_order99) == 2:
                    break
                await asyncio.sleep(0.05)

            self.assertEqual(st.cb_state, "CLOSED")
            self.assertEqual(delivered_order99, ["first", "second"])
        finally:
            worker.request_shutdown()
            await task


if __name__ == "__main__":
    unittest.main()
