"""Weighted Deficit Round Robin (DRR) fair scheduler across tenants."""

from __future__ import annotations

import time

from app.storage.base import DeliveryRecord
from app.storage.sql_store import SQLStore


class DeficitRoundRobinScheduler:
    """
    Schedules head-of-line deliveries across tenants using Deficit Round Robin (DRR).

    Prevents a noisy-neighbor tenant with a large backlog from starving other tenants,
    while honoring per-tenant weights over time.
    """

    def __init__(
        self,
        store: SQLStore,
        quantum: int = 2,
        max_deficit_multiplier: int = 4,
    ) -> None:
        self.store = store
        self.quantum = max(1, int(quantum))
        self.max_deficit_multiplier = max(1, int(max_deficit_multiplier))
        self._deficits: dict[str, float] = {}
        self._cursor_idx: int = 0

    def next_batch(
        self,
        worker_id: str,
        owned_partitions: list[int],
        blocked_endpoints: set[str],
        max_items: int,
        endpoint_in_flight: dict[str, int] | None = None,
        endpoint_max_in_flight: int = 16,
        now: float | None = None,
    ) -> list[DeliveryRecord]:
        """Claim up to `max_items` deliveries fairly across runnable tenants."""
        if max_items <= 0 or not owned_partitions:
            return []

        ts = now if now is not None else time.time()
        effective_blocked = set(blocked_endpoints)
        local_ep_inflight = dict(endpoint_in_flight or {})
        for eid, cnt in local_ep_inflight.items():
            if cnt >= endpoint_max_in_flight:
                effective_blocked.add(eid)

        runnable = self.store.get_runnable_tenants(
            owned_partitions, effective_blocked, now=ts
        )
        if not runnable:
            self._deficits.clear()
            return []

        runnable_ids = {tid for tid, _ in runnable}
        # Reset deficit for any tenant that became idle so it cannot hoard credits
        for tid in list(self._deficits.keys()):
            if tid not in runnable_ids:
                del self._deficits[tid]

        # Rotate starting index fairly
        n = len(runnable)
        start = self._cursor_idx % n
        ordered = runnable[start:] + runnable[:start]

        # Credit each active tenant by quantum * weight
        for tid, weight in ordered:
            w = max(1, int(weight))
            cap = float(w * self.quantum * self.max_deficit_multiplier)
            self._deficits[tid] = min(cap, self._deficits.get(tid, 0.0) + w * self.quantum)

        claimed: list[DeliveryRecord] = []
        exhausted: set[str] = set()

        while len(claimed) < max_items and len(exhausted) < len(ordered):
            made_progress = False
            for tid, _weight in ordered:
                if len(claimed) >= max_items:
                    break
                if tid in exhausted:
                    continue
                if self._deficits.get(tid, 0.0) < 1.0:
                    continue

                record = self.store.claim_next_for_tenant(
                    tenant_id=tid,
                    worker_id=worker_id,
                    owned_partitions=owned_partitions,
                    blocked_endpoints=effective_blocked,
                    now=ts,
                )
                if record is None:
                    self._deficits[tid] = 0.0
                    exhausted.add(tid)
                    continue

                self._deficits[tid] -= 1.0
                claimed.append(record)
                made_progress = True

                eid = record.endpoint_id
                local_ep_inflight[eid] = local_ep_inflight.get(eid, 0) + 1
                if local_ep_inflight[eid] >= endpoint_max_in_flight:
                    effective_blocked.add(eid)

            if not made_progress:
                # Either all non-exhausted tenants dropped below deficit 1.0
                # (add another quantum round if we still have capacity and non-exhausted tenants)
                remaining = [(tid, w) for tid, w in ordered if tid not in exhausted]
                if not remaining:
                    break
                for tid, w in remaining:
                    w = max(1, int(w))
                    cap = float(w * self.quantum * self.max_deficit_multiplier)
                    self._deficits[tid] = min(cap, self._deficits.get(tid, 0.0) + w * self.quantum)

        self._cursor_idx = (start + 1) % n
        return claimed
