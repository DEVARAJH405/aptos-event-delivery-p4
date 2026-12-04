"""Prometheus observability metrics for the event delivery platform."""

from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest


class DeliveryMetrics:
    """Encapsulates Prometheus metrics so isolated registries can be used in tests."""

    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry or CollectorRegistry(auto_describe=True)

        self.events_accepted = Counter(
            "delivery_events_accepted_total",
            "Total events accepted per tenant",
            ["tenant_id"],
            registry=self.registry,
        )
        self.delivery_attempts = Counter(
            "delivery_attempts_total",
            "Delivery attempts by tenant, endpoint, and outcome",
            ["tenant_id", "endpoint_id", "outcome"],
            registry=self.registry,
        )
        self.e2e_latency = Histogram(
            "delivery_e2e_latency_seconds",
            "End-to-end latency from accept to successful delivery",
            ["tenant_id", "endpoint_id"],
            buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0),
            registry=self.registry,
        )
        self.queue_wait_latency = Histogram(
            "delivery_queue_wait_seconds",
            "Queue wait time from accept to dispatch",
            ["tenant_id"],
            buckets=(0.005, 0.02, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 15.0, 30.0),
            registry=self.registry,
        )
        self.partner_duration = Histogram(
            "delivery_partner_duration_seconds",
            "HTTP round-trip duration to partner endpoint",
            ["tenant_id", "endpoint_id"],
            buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 15.0),
            registry=self.registry,
        )
        self.queue_depth = Gauge(
            "delivery_queue_depth",
            "Current delivery count per tenant and status",
            ["tenant_id", "status"],
            registry=self.registry,
        )
        self.blocked_keys = Gauge(
            "delivery_blocked_keys",
            "Number of partition keys head-of-line blocked",
            ["tenant_id", "endpoint_id"],
            registry=self.registry,
        )
        self.circuit_state = Gauge(
            "delivery_endpoint_circuit_state",
            "Endpoint circuit breaker state (0=CLOSED, 1=HALF_OPEN, 2=OPEN)",
            ["tenant_id", "endpoint_id"],
            registry=self.registry,
        )
        self.retry_after_active = Gauge(
            "delivery_endpoint_retry_after_active",
            "Whether endpoint is in 429 Retry-After cooldown (0/1)",
            ["tenant_id", "endpoint_id"],
            registry=self.registry,
        )
        self.rate_limited_total = Counter(
            "delivery_endpoint_rate_limited_total",
            "Events deferred due to token bucket or 429 Retry-After",
            ["tenant_id", "endpoint_id", "reason"],
            registry=self.registry,
        )
        self.dlq_total = Counter(
            "delivery_dlq_total",
            "Total deliveries moved to DLQ",
            ["tenant_id", "endpoint_id"],
            registry=self.registry,
        )
        self.dlq_replayed_total = Counter(
            "delivery_dlq_replayed_total",
            "Total deliveries replayed from DLQ",
            ["tenant_id", "endpoint_id"],
            registry=self.registry,
        )
        self.worker_in_flight = Gauge(
            "worker_in_flight",
            "Number of currently in-flight deliveries on a worker",
            ["worker_id"],
            registry=self.registry,
        )
        self.worker_owned_partitions = Gauge(
            "worker_owned_partitions",
            "Number of partitions currently leased by a worker",
            ["worker_id"],
            registry=self.registry,
        )

    def render(self) -> bytes:
        """Render metrics in Prometheus text exposition format."""
        return generate_latest(self.registry)


CB_STATE_TO_NUM = {"CLOSED": 0, "HALF_OPEN": 1, "OPEN": 2}
