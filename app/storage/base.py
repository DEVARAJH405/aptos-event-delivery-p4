"""Domain models and deterministic partitioning helpers."""

from __future__ import annotations

import zlib
from dataclasses import dataclass, field


def partition_for_key(endpoint_id: str, partition_key: str, num_partitions: int) -> int:
    """Deterministically map (endpoint_id, partition_key) to a virtual partition [0, N)."""
    raw = f"{endpoint_id}:{partition_key}".encode("utf-8")
    return zlib.crc32(raw) % num_partitions


@dataclass
class TenantRecord:
    tenant_id: str
    weight: int
    created_at: float


@dataclass
class EndpointRecord:
    endpoint_id: str
    tenant_id: str
    url: str
    active: bool
    rate_limit_rps: float
    rate_limit_burst: float
    cb_failure_threshold: int
    cb_window_sec: float
    cb_open_sec: float
    max_attempts: int
    created_at: float


@dataclass
class SigningKeyRecord:
    endpoint_id: str
    version: str
    secret: str
    status: str  # ACTIVE | RETIRING | REVOKED
    created_at: float
    revoked_at: float | None = None


@dataclass
class DeliveryRecord:
    delivery_id: str
    event_id: str
    tenant_id: str
    endpoint_id: str
    endpoint_url: str
    partition_key: str
    partition_id: int
    seq: int
    event_type: str
    payload_json: str
    status: str
    attempts: int
    rate_limit_hits: int
    next_attempt_at: float
    created_at: float
    first_attempted_at: float | None
    max_attempts: int
    signing_keys: list[tuple[str, str]] = field(default_factory=list)


@dataclass
class EndpointRuntimeState:
    endpoint_id: str
    tokens: float
    last_refill_ts: float
    retry_after_until: float
    cb_state: str  # CLOSED | OPEN | HALF_OPEN
    cb_failures: list[float]
    cb_open_until: float
    cb_probe_in_flight: bool
    cb_trip_count: int
    updated_at: float
