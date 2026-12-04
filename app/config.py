"""Configuration for the multi-tenant event delivery platform."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass
class Settings:
    """Runtime settings loaded from environment variables or explicit overrides."""

    database_url: str = os.getenv("DATABASE_URL", "sqlite:///./data/events.db")
    redis_url: str = os.getenv("REDIS_URL", "")

    # Partitioning and worker leases
    num_partitions: int = int(os.getenv("NUM_PARTITIONS", "64"))
    partition_lease_ttl_sec: float = float(os.getenv("PARTITION_LEASE_TTL_SEC", "10.0"))
    delivery_lease_ttl_sec: float = float(os.getenv("DELIVERY_LEASE_TTL_SEC", "30.0"))
    rebalance_interval_sec: float = float(os.getenv("REBALANCE_INTERVAL_SEC", "0.5"))

    # Worker concurrency and graceful shutdown
    worker_id: str = os.getenv("WORKER_ID", "")
    worker_max_concurrency: int = int(os.getenv("WORKER_MAX_CONCURRENCY", "64"))
    endpoint_max_in_flight: int = int(os.getenv("ENDPOINT_MAX_IN_FLIGHT", "32"))
    poll_interval_sec: float = float(os.getenv("POLL_INTERVAL_SEC", "0.05"))
    drain_timeout_sec: float = float(os.getenv("DRAIN_TIMEOUT_SEC", "15.0"))
    http_timeout_sec: float = float(os.getenv("HTTP_TIMEOUT_SEC", "12.0"))

    # Fair scheduling (Deficit Round Robin)
    drr_quantum: int = int(os.getenv("DRR_QUANTUM", "2"))
    drr_max_deficit_multiplier: int = int(os.getenv("DRR_MAX_DEFICIT_MULTIPLIER", "4"))

    # Retries and DLQ
    max_delivery_attempts: int = int(os.getenv("MAX_DELIVERY_ATTEMPTS", "8"))
    base_backoff_sec: float = float(os.getenv("BASE_BACKOFF_SEC", "0.5"))
    max_backoff_sec: float = float(os.getenv("MAX_BACKOFF_SEC", "30.0"))

    # Endpoint defaults: rate limiting and circuit breaker
    default_rate_limit_rps: float = float(os.getenv("DEFAULT_RATE_LIMIT_RPS", "50.0"))
    default_rate_limit_burst: float = float(os.getenv("DEFAULT_RATE_LIMIT_BURST", "100.0"))
    cb_failure_threshold: int = int(os.getenv("CB_FAILURE_THRESHOLD", "5"))
    cb_window_sec: float = float(os.getenv("CB_WINDOW_SEC", "10.0"))
    cb_open_sec: float = float(os.getenv("CB_OPEN_SEC", "30.0"))

    # API & worker HTTP ports
    api_host: str = os.getenv("API_HOST", "0.0.0.0")
    api_port: int = int(os.getenv("API_PORT", "8080"))
    worker_metrics_port: int = int(os.getenv("WORKER_METRICS_PORT", "9101"))

    @classmethod
    def from_env(cls) -> "Settings":
        """Build a fresh Settings instance reflecting current os.environ."""
        return cls(
            database_url=os.getenv("DATABASE_URL", "sqlite:///./data/events.db"),
            redis_url=os.getenv("REDIS_URL", ""),
            num_partitions=int(os.getenv("NUM_PARTITIONS", "64")),
            partition_lease_ttl_sec=float(os.getenv("PARTITION_LEASE_TTL_SEC", "10.0")),
            delivery_lease_ttl_sec=float(os.getenv("DELIVERY_LEASE_TTL_SEC", "30.0")),
            rebalance_interval_sec=float(os.getenv("REBALANCE_INTERVAL_SEC", "0.5")),
            worker_id=os.getenv("WORKER_ID", ""),
            worker_max_concurrency=int(os.getenv("WORKER_MAX_CONCURRENCY", "64")),
            endpoint_max_in_flight=int(os.getenv("ENDPOINT_MAX_IN_FLIGHT", "32")),
            poll_interval_sec=float(os.getenv("POLL_INTERVAL_SEC", "0.05")),
            drain_timeout_sec=float(os.getenv("DRAIN_TIMEOUT_SEC", "15.0")),
            http_timeout_sec=float(os.getenv("HTTP_TIMEOUT_SEC", "12.0")),
            drr_quantum=int(os.getenv("DRR_QUANTUM", "2")),
            drr_max_deficit_multiplier=int(os.getenv("DRR_MAX_DEFICIT_MULTIPLIER", "4")),
            max_delivery_attempts=int(os.getenv("MAX_DELIVERY_ATTEMPTS", "8")),
            base_backoff_sec=float(os.getenv("BASE_BACKOFF_SEC", "0.5")),
            max_backoff_sec=float(os.getenv("MAX_BACKOFF_SEC", "30.0")),
            default_rate_limit_rps=float(os.getenv("DEFAULT_RATE_LIMIT_RPS", "50.0")),
            default_rate_limit_burst=float(os.getenv("DEFAULT_RATE_LIMIT_BURST", "100.0")),
            cb_failure_threshold=int(os.getenv("CB_FAILURE_THRESHOLD", "5")),
            cb_window_sec=float(os.getenv("CB_WINDOW_SEC", "10.0")),
            cb_open_sec=float(os.getenv("CB_OPEN_SEC", "30.0")),
            api_host=os.getenv("API_HOST", "0.0.0.0"),
            api_port=int(os.getenv("API_PORT", "8080")),
            worker_metrics_port=int(os.getenv("WORKER_METRICS_PORT", "9101")),
        )
