"""Workload & event stream generators communicating strictly via the public HTTP API."""

from __future__ import annotations

import time
from typing import Any

import httpx


class LoadGenerator:
    """Drives tenants, endpoints, ordered event streams, and floods via HTTP API."""

    def __init__(self, api_base_url: str, timeout: float = 30.0) -> None:
        self.api_base_url = api_base_url.rstrip("/")
        self.client = httpx.Client(base_url=self.api_base_url, timeout=timeout)

    def close(self) -> None:
        self.client.close()

    def create_tenant(self, tenant_id: str, weight: int = 1) -> dict[str, Any]:
        r = self.client.post("/v1/tenants", json={"tenant_id": tenant_id, "weight": weight})
        r.raise_for_status()
        return r.json()

    def register_endpoint(self, **kwargs: Any) -> dict[str, Any]:
        r = self.client.post("/v1/endpoints", json=kwargs)
        r.raise_for_status()
        return r.json()

    def send_event(
        self,
        tenant_id: str,
        partition_key: str,
        payload: Any,
        event_type: str = "order.event",
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        r = self.client.post(
            "/v1/events",
            json={
                "tenant_id": tenant_id,
                "partition_key": partition_key,
                "event_type": event_type,
                "payload": payload,
                "idempotency_key": idempotency_key,
            },
        )
        r.raise_for_status()
        return r.json()

    def send_batch(
        self, tenant_id: str, events: list[dict[str, Any]], chunk_size: int = 5000
    ) -> list[dict[str, Any]]:
        all_results: list[dict[str, Any]] = []
        for idx in range(0, len(events), chunk_size):
            chunk = events[idx : idx + chunk_size]
            r = self.client.post(
                "/v1/events/batch",
                json={"tenant_id": tenant_id, "events": chunk},
                timeout=60.0,
            )
            r.raise_for_status()
            all_results.extend(r.json()["results"])
        return all_results

    def generate_ordered_streams(
        self,
        tenant_id: str,
        num_keys: int,
        steps: list[str] | None = None,
        key_prefix: str = "order",
    ) -> dict[str, Any]:
        """Generate ordered multi-step lifecycle events per key."""
        lifecycle = steps or ["created", "paid", "packed", "shipped"]
        events: list[dict[str, Any]] = []
        for step_idx, step_name in enumerate(lifecycle):
            for k in range(num_keys):
                events.append(
                    {
                        "partition_key": f"{key_prefix}-{k}",
                        "event_type": f"order.{step_name}",
                        "payload": {"key_idx": k, "step_idx": step_idx, "step": step_name},
                    }
                )
        accept_ts = time.time()
        results = self.send_batch(tenant_id, events)
        return {
            "accept_ts": accept_ts,
            "expected_count": len(events),
            "results": results,
        }

    def flood_events(
        self, tenant_id: str, total_events: int, num_keys: int = 500
    ) -> dict[str, Any]:
        """Flood `total_events` across `num_keys` for noisy-neighbor / weight tests."""
        events = [
            {
                "partition_key": f"flood-k-{i % num_keys}",
                "event_type": "flood.tick",
                "payload": {"seq_num": i},
            }
            for i in range(total_events)
        ]
        t0 = time.time()
        results = self.send_batch(tenant_id, events, chunk_size=10000)
        return {"elapsed_ingest_sec": round(time.time() - t0, 3), "count": len(results)}
