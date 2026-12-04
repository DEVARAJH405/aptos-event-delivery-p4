"""Tests for per-key ordering, head-of-line isolation, DLQ cascade, and ordered DLQ replay."""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
import unittest

import httpx

from app.config import Settings
from app.storage.sql_store import SQLStore
from app.worker import DeliveryWorker


class TestOrderingAndDLQ(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmpdir.name, "test.db")
        self.settings = Settings(
            database_url=f"sqlite:///{self.db_path}",
            poll_interval_sec=0.02,
            rebalance_interval_sec=0.05,
            base_backoff_sec=0.03,
            max_backoff_sec=0.06,
            max_delivery_attempts=8,
            cb_failure_threshold=100,  # disable CB interference in ordering/DLQ tests
            default_rate_limit_rps=1000.0,
            default_rate_limit_burst=1000.0,
        )
        self.store = SQLStore(self.settings.database_url, self.settings)
        self.store.init_schema()

    def tearDown(self) -> None:
        self.store.close()
        self.tmpdir.cleanup()

    async def test_per_key_order_and_hol_isolation(self) -> None:
        """
        Worked example:
        Order 42 emits paid, then shipped. Partner returns 500 for paid twice, then 200.
        Order 43 events are also queued.
        Expected: Hold shipped for order 42 until paid is delivered. Deliver order 43 in the meantime.
        """
        self.store.register_endpoint(
            "ep-orders", "tenant-1", "http://partner.local/events", cb_failure_threshold=100
        )
        self.store.ingest_event("tenant-1", "order-42", {"order": 42, "step": "paid"})
        self.store.ingest_event("tenant-1", "order-42", {"order": 42, "step": "shipped"})
        self.store.ingest_event("tenant-1", "order-43", {"order": 43, "step": "paid"})
        self.store.ingest_event("tenant-1", "order-43", {"order": 43, "step": "shipped"})

        delivered_events: list[tuple[str, str]] = []
        paid_42_failures = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal paid_42_failures
            body = json.loads(request.content.decode("utf-8"))
            pkey = request.headers["X-Partition-Key"]
            step = body["step"]
            if pkey == "order-42" and step == "paid" and paid_42_failures < 2:
                paid_42_failures += 1
                return httpx.Response(500, text="temporary error")
            delivered_events.append((pkey, step))
            return httpx.Response(200, text="ok")

        transport = httpx.MockTransport(handler)
        worker = DeliveryWorker(
            self.store, settings=self.settings, worker_id="w1", transport=transport
        )
        task = asyncio.create_task(worker.run(start_http_server=False))

        try:
            # Wait for all 4 deliveries
            for _ in range(100):
                if len(delivered_events) >= 4:
                    break
                await asyncio.sleep(0.05)
        finally:
            worker.request_shutdown()
            await task

        self.assertEqual(len(delivered_events), 4)
        order42_steps = [s for k, s in delivered_events if k == "order-42"]
        order43_steps = [s for k, s in delivered_events if k == "order-43"]
        self.assertEqual(order42_steps, ["paid", "shipped"])
        self.assertEqual(order43_steps, ["paid", "shipped"])
        # Order 43 should finish BEFORE order 42's shipped event (delivered while 42 was retrying)
        idx_43_paid = delivered_events.index(("order-43", "paid"))
        idx_42_shipped = delivered_events.index(("order-42", "shipped"))
        self.assertLess(idx_43_paid, idx_42_shipped)

    async def test_dlq_cascade_keeps_order_and_ordered_replay(self) -> None:
        """
        Worked example:
        paid for order 42 fails 8 times (N=8); shipped is behind it.
        Expected: Move both to DLQ in order. Replaying DLQ delivers paid, then shipped.
        """
        self.store.register_endpoint(
            "ep-dlq",
            "tenant-1",
            "http://partner.local/events",
            max_attempts=8,
            cb_failure_threshold=100,
        )
        self.store.ingest_event("tenant-1", "order-42", {"order": 42, "step": "paid"})
        self.store.ingest_event("tenant-1", "order-42", {"order": 42, "step": "shipped"})

        fail_paid = True
        delivered_events: list[str] = []
        paid_attempts = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal paid_attempts
            body = json.loads(request.content.decode("utf-8"))
            step = body["step"]
            if step == "paid" and fail_paid:
                paid_attempts += 1
                return httpx.Response(500, text="broken")
            delivered_events.append(step)
            return httpx.Response(200, text="ok")

        transport = httpx.MockTransport(handler)
        worker = DeliveryWorker(
            self.store, settings=self.settings, worker_id="w1", transport=transport
        )
        task = asyncio.create_task(worker.run(start_http_server=False))

        try:
            # Wait until both events land in DLQ
            dlq_items = []
            for _ in range(120):
                dlq_items = self.store.list_dlq(endpoint_id="ep-dlq", partition_key="order-42")
                if len(dlq_items) == 2:
                    break
                await asyncio.sleep(0.05)

            self.assertEqual(paid_attempts, 8)
            self.assertEqual(len(dlq_items), 2)
            self.assertEqual([d["seq"] for d in dlq_items], [1, 2])
            self.assertEqual(
                [json.loads(d["payload_json"])["step"] for d in dlq_items],
                ["paid", "shipped"],
            )
            self.assertEqual(delivered_events, [])

            # Now partner recovers and we replay DLQ
            fail_paid = False
            replay_res = self.store.replay_dlq(endpoint_id="ep-dlq", partition_key="order-42")
            self.assertEqual(replay_res["replayed"], 2)

            for _ in range(100):
                if len(delivered_events) >= 2:
                    break
                await asyncio.sleep(0.05)

            self.assertEqual(delivered_events, ["paid", "shipped"])
            self.assertEqual(self.store.list_dlq(endpoint_id="ep-dlq"), [])
        finally:
            worker.request_shutdown()
            await task


if __name__ == "__main__":
    unittest.main()
