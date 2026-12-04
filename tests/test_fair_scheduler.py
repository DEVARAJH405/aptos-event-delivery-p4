"""Tests for Deficit Round Robin (DRR) fair scheduling: noisy neighbor & tenant weights."""

from __future__ import annotations

import asyncio
import os
import tempfile
import time
import unittest

import httpx

from app.config import Settings
from app.scheduler import DeficitRoundRobinScheduler
from app.storage.sql_store import SQLStore
from app.worker import DeliveryWorker


class TestFairScheduling(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmpdir.name, "test.db")
        self.settings = Settings(
            database_url=f"sqlite:///{self.db_path}",
            poll_interval_sec=0.01,
            rebalance_interval_sec=0.05,
            drr_quantum=2,
            worker_max_concurrency=32,
            endpoint_max_in_flight=16,
            default_rate_limit_rps=5000.0,
            default_rate_limit_burst=5000.0,
        )
        self.store = SQLStore(self.settings.database_url, self.settings)
        self.store.init_schema()

    def tearDown(self) -> None:
        self.store.close()
        self.tmpdir.cleanup()

    async def test_noisy_neighbor_100k_backlog_does_not_starve_tenant_b(self) -> None:
        """
        Worked example:
        Tenant A has 100,000 queued events. Tenant B sends 10 events. Both have weight 1.
        B's events go out within the next few scheduling rounds (p95 under 2 seconds).
        """
        self.store.upsert_tenant("tenant-a", weight=1)
        self.store.upsert_tenant("tenant-b", weight=1)
        self.store.register_endpoint(
            "ep-a",
            "tenant-a",
            "http://mock/a",
            rate_limit_rps=10000.0,
            rate_limit_burst=10000.0,
        )
        self.store.register_endpoint(
            "ep-b",
            "tenant-b",
            "http://mock/b",
            rate_limit_rps=10000.0,
            rate_limit_burst=10000.0,
        )

        # Seed 100,000 events for tenant-a across 500 keys (200 events/key) in fast batches
        batch = [
            {"partition_key": f"k-{i % 500}", "payload": {"i": i}}
            for i in range(10000)
        ]
        for _ in range(10):
            self.store.ingest_events_batch("tenant-a", batch)

        b_latencies: list[float] = []
        a_delivered = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal a_delivered
            tid = request.headers["X-Tenant-Id"]
            if tid == "tenant-b":
                b_latencies.append(time.time())
            else:
                a_delivered += 1
            return httpx.Response(200, text="ok")

        transport = httpx.MockTransport(handler)
        worker = DeliveryWorker(
            self.store, settings=self.settings, worker_id="w1", transport=transport
        )
        task = asyncio.create_task(worker.run(start_http_server=False))

        try:
            # Let worker start draining A slightly, then send 10 events for B
            await asyncio.sleep(0.15)
            b_accept_ts = time.time()
            self.store.ingest_events_batch(
                "tenant-b",
                [{"partition_key": f"b-key-{i}", "payload": {"i": i}} for i in range(10)],
                now=b_accept_ts,
            )

            for _ in range(100):
                if len(b_latencies) >= 10:
                    break
                await asyncio.sleep(0.05)

            self.assertEqual(len(b_latencies), 10)
            durations = sorted(t - b_accept_ts for t in b_latencies)
            p95 = durations[int(0.95 * (len(durations) - 1))]
            self.assertLess(p95, 2.0, f"Tenant B p95 latency too high: {p95:.3f}s")
            # Confirm A still had huge backlog left (B wasn't waiting behind A!)
            self.assertLess(a_delivered, 50000)
        finally:
            worker.request_shutdown()
            await task

    def test_weighted_drr_3_to_1_ratio(self) -> None:
        """
        Worked example:
        Tenant A has weight 3, Tenant B has weight 1. Both have large backlogs.
        Over scheduling rounds, deliver about 3 A events for every 1 B event.
        """
        self.store.upsert_tenant("tenant-a", weight=3)
        self.store.upsert_tenant("tenant-b", weight=1)
        self.store.register_endpoint("ep-a", "tenant-a", "http://mock/a")
        self.store.register_endpoint("ep-b", "tenant-b", "http://mock/b")

        self.store.ingest_events_batch(
            "tenant-a",
            [{"partition_key": f"a-{i}", "payload": {"i": i}} for i in range(300)],
        )
        self.store.ingest_events_batch(
            "tenant-b",
            [{"partition_key": f"b-{i}", "payload": {"i": i}} for i in range(300)],
        )

        scheduler = DeficitRoundRobinScheduler(self.store, quantum=1)
        owned = list(range(self.settings.num_partitions))
        counts = {"tenant-a": 0, "tenant-b": 0}
        for _ in range(20):
            batch = scheduler.next_batch(
                worker_id="w1",
                owned_partitions=owned,
                blocked_endpoints=set(),
                max_items=8,
            )
            for rec in batch:
                counts[rec.tenant_id] += 1
                self.store.ack_delivered(rec.delivery_id, "w1", 200, 1.0)

        ratio = counts["tenant-a"] / max(1, counts["tenant-b"])
        self.assertEqual(counts["tenant-a"] + counts["tenant-b"], 160)
        self.assertGreaterEqual(ratio, 2.7)
        self.assertLessEqual(ratio, 3.3)


if __name__ == "__main__":
    unittest.main()
