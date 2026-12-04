"""Per-endpoint rate limiting, Retry-After parsing, backoff/jitter, and circuit breaker."""

from __future__ import annotations

import email.utils
import random
import time
from typing import Any

from app.storage.sql_store import SQLStore


def parse_retry_after(header_value: str | None, now: float | None = None) -> float | None:
    """Parse HTTP Retry-After header (seconds integer/float or RFC 7231 HTTP-date)."""
    if not header_value:
        return None
    raw = header_value.strip()
    if not raw:
        return None
    try:
        secs = float(raw)
        return max(0.0, secs)
    except ValueError:
        pass
    try:
        dt = email.utils.parsedate_to_datetime(raw)
        if dt is not None:
            ts_now = now if now is not None else time.time()
            return max(0.0, dt.timestamp() - ts_now)
    except Exception:
        return None
    return None


def compute_backoff(
    attempt: int,
    base_backoff_sec: float,
    max_backoff_sec: float,
    rng: random.Random | None = None,
) -> float:
    """Compute exponential backoff with equal jitter in [0.5 * cap, 1.0 * cap]."""
    exp = min(max_backoff_sec, base_backoff_sec * (2 ** max(0, attempt - 1)))
    rand = rng.uniform(0.5, 1.0) if rng is not None else random.uniform(0.5, 1.0)
    return round(exp * rand, 4)


class EndpointLimiter:
    """Coordinates distributed token bucket, 429 Retry-After, and circuit breaker via store."""

    def __init__(self, store: SQLStore) -> None:
        self.store = store

    def blocked_endpoints(self, now: float | None = None) -> set[str]:
        return self.store.list_blocked_endpoints(now=now)

    def acquire_slot(self, endpoint_id: str, now: float | None = None) -> tuple[str, float]:
        return self.store.try_acquire_endpoint_slot(endpoint_id, now=now)

    def on_success(self, endpoint_id: str, now: float | None = None) -> str:
        return self.store.record_endpoint_success(endpoint_id, now=now)

    def on_failure(self, endpoint_id: str, now: float | None = None) -> str:
        return self.store.record_endpoint_failure(endpoint_id, now=now)

    def on_rate_limited(
        self, endpoint_id: str, retry_after_sec: float, now: float | None = None
    ) -> float:
        return self.store.record_endpoint_retry_after(
            endpoint_id, retry_after_sec, now=now
        )

    def release_probe(self, endpoint_id: str, now: float | None = None) -> None:
        self.store.release_probe_lock(endpoint_id, now=now)

    def get_state(self, endpoint_id: str) -> Any:
        return self.store.get_endpoint_runtime_state(endpoint_id)
