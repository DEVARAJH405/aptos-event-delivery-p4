"""Tests for Control Plane API, Health, Prometheus Metrics, and Tenant Diagnostics."""

from __future__ import annotations

import os
import tempfile
import time
import unittest

from app.api import create_app
from app.config import Settings
from app.metrics import DeliveryMetrics
from app.storage.sql_store import SQLStore


class TestApiAndDiagnostics(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmpdir.name, "api.db")
        self.settings = Settings(database_url=f"sqlite:///{self.db_path}")
        self.store = SQLStore(self.settings.database_url, self.settings)
        self.store.init_schema()
        self.metrics = DeliveryMetrics()
        self.app = create_app(store=self.store, settings=self.settings, metrics=self.metrics)
        self.client = self.app.test_client()

    def tearDown(self) -> None:
        self.store.close()
        self.tmpdir.cleanup()

    def test_health_ready_and_metrics(self) -> None:
        self.assertEqual(self.client.get("/healthz").status_code, 200)
        self.assertEqual(self.client.get("/readyz").status_code, 200)
        resp = self.client.get("/metrics")
        self.assertEqual(resp.status_code, 200)
        self.assertIn(b"delivery_events_accepted_total", resp.data)

    def test_full_api_lifecycle_and_diagnostics_root_causes(self) -> None:
        # Register tenant B and two endpoints
        r = self.client.post("/v1/tenants", json={"tenant_id": "tenant-b", "weight": 2})
        self.assertEqual(r.status_code, 200)

        r = self.client.post(
            "/v1/endpoints",
            json={
                "endpoint_id": "ep-b1",
                "tenant_id": "tenant-b",
                "url": "http://partner-b/hook",
                "cb_failure_threshold": 2,
                "cb_open_sec": 30.0,
            },
        )
        self.assertEqual(r.status_code, 201)
        self.assertEqual(r.get_json()["signing_key"]["version"], "v1")

        # Rotate key via API
        rot = self.client.post("/v1/endpoints/ep-b1/keys/rotate", json={})
        self.assertEqual(rot.status_code, 200)
        versions = {k["version"]: k["status"] for k in rot.get_json()["keys"]}
        self.assertEqual(versions, {"v1": "RETIRING", "v2": "ACTIVE"})

        # Ingest ordered events with idempotency key
        ev1 = self.client.post(
            "/v1/events",
            json={
                "tenant_id": "tenant-b",
                "partition_key": "order-100",
                "event_type": "order.paid",
                "payload": {"amount": 50},
                "idempotency_key": "idem-100-1",
            },
        )
        self.assertEqual(ev1.status_code, 202)
        self.assertFalse(ev1.get_json()["duplicate"])

        ev1_dup = self.client.post(
            "/v1/events",
            json={
                "tenant_id": "tenant-b",
                "partition_key": "order-100",
                "payload": {"amount": 50},
                "idempotency_key": "idem-100-1",
            },
        )
        self.assertEqual(ev1_dup.status_code, 202)
        self.assertTrue(ev1_dup.get_json()["duplicate"])

        ev2 = self.client.post(
            "/v1/events",
            json={
                "tenant_id": "tenant-b",
                "partition_key": "order-100",
                "event_type": "order.shipped",
                "payload": {"tracking": "TRK1"},
            },
        )
        self.assertEqual(ev2.status_code, 202)

        # Simulate circuit trip + 429 Retry-After + HoL retry wait on ep-b1
        now = time.time()
        self.store.record_endpoint_failure("ep-b1", now=now)
        self.store.record_endpoint_failure("ep-b1", now=now)
        self.store.record_endpoint_retry_after("ep-b1", 25.0, now=now)

        claimed = self.store.claim_next_for_tenant("tenant-b", "w1", list(range(64)), set(), now=now)
        self.assertIsNotNone(claimed)
        self.store.schedule_retry(
            claimed.delivery_id, "w1", now + 10.0, 500, "HTTP 500", 1200.0
        )

        # Query diagnostics: answers "Why is tenant B slow right now?"
        diag = self.client.get("/v1/diagnostics/tenants/tenant-b")
        self.assertEqual(diag.status_code, 200)
        data = diag.get_json()
        joined = " | ".join(data["diagnosis"])
        self.assertIn("circuit is OPEN", joined)
        self.assertIn("Retry-After", joined)
        self.assertIn("head-of-line blocked", joined)
        self.assertEqual(len(data["head_of_line_blocked_keys"]), 1)


if __name__ == "__main__":
    unittest.main()
