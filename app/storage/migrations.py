"""Database schema definitions compatible with PostgreSQL and SQLite."""

from __future__ import annotations

SCHEMA_STATEMENTS = [
    """
    CREATE TABLE IF NOT EXISTS tenants (
        tenant_id TEXT PRIMARY KEY,
        weight INTEGER NOT NULL DEFAULT 1,
        created_at DOUBLE PRECISION NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS endpoints (
        endpoint_id TEXT PRIMARY KEY,
        tenant_id TEXT NOT NULL,
        url TEXT NOT NULL,
        active INTEGER NOT NULL DEFAULT 1,
        rate_limit_rps DOUBLE PRECISION NOT NULL DEFAULT 50.0,
        rate_limit_burst DOUBLE PRECISION NOT NULL DEFAULT 100.0,
        cb_failure_threshold INTEGER NOT NULL DEFAULT 5,
        cb_window_sec DOUBLE PRECISION NOT NULL DEFAULT 10.0,
        cb_open_sec DOUBLE PRECISION NOT NULL DEFAULT 30.0,
        max_attempts INTEGER NOT NULL DEFAULT 8,
        created_at DOUBLE PRECISION NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_endpoints_tenant ON endpoints (tenant_id, active)",
    """
    CREATE TABLE IF NOT EXISTS signing_keys (
        endpoint_id TEXT NOT NULL,
        version TEXT NOT NULL,
        secret TEXT NOT NULL,
        status TEXT NOT NULL,
        created_at DOUBLE PRECISION NOT NULL,
        revoked_at DOUBLE PRECISION,
        PRIMARY KEY (endpoint_id, version)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_keys_endpoint_status ON signing_keys (endpoint_id, status, created_at)",
    """
    CREATE TABLE IF NOT EXISTS events (
        event_id TEXT PRIMARY KEY,
        tenant_id TEXT NOT NULL,
        partition_key TEXT NOT NULL,
        event_type TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        idempotency_key TEXT,
        created_at DOUBLE PRECISION NOT NULL
    )
    """,
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_events_idemp ON events (tenant_id, idempotency_key)",
    """
    CREATE TABLE IF NOT EXISTS key_streams (
        endpoint_id TEXT NOT NULL,
        partition_key TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        partition_id INTEGER NOT NULL,
        head_seq INTEGER NOT NULL,
        next_seq INTEGER NOT NULL,
        head_status TEXT NOT NULL,
        head_ready_at DOUBLE PRECISION,
        leased_by TEXT,
        lease_expires_at DOUBLE PRECISION,
        PRIMARY KEY (endpoint_id, partition_key)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ks_sched ON key_streams (tenant_id, head_status, partition_id, head_ready_at)",
    "CREATE INDEX IF NOT EXISTS idx_ks_lease ON key_streams (head_status, lease_expires_at)",
    """
    CREATE TABLE IF NOT EXISTS deliveries (
        delivery_id TEXT PRIMARY KEY,
        event_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        endpoint_id TEXT NOT NULL,
        partition_key TEXT NOT NULL,
        partition_id INTEGER NOT NULL,
        seq INTEGER NOT NULL,
        event_type TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        status TEXT NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,
        rate_limit_hits INTEGER NOT NULL DEFAULT 0,
        next_attempt_at DOUBLE PRECISION NOT NULL,
        leased_by TEXT,
        lease_expires_at DOUBLE PRECISION,
        created_at DOUBLE PRECISION NOT NULL,
        first_attempted_at DOUBLE PRECISION,
        delivered_at DOUBLE PRECISION,
        last_status_code INTEGER,
        last_error TEXT,
        last_partner_ms DOUBLE PRECISION,
        dlq_batch_id TEXT,
        dlq_reason TEXT,
        dlq_at DOUBLE PRECISION,
        UNIQUE (endpoint_id, partition_key, seq)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_del_stream ON deliveries (endpoint_id, partition_key, seq)",
    "CREATE INDEX IF NOT EXISTS idx_del_tenant_status ON deliveries (tenant_id, status)",
    "CREATE INDEX IF NOT EXISTS idx_del_dlq ON deliveries (status, tenant_id, endpoint_id, partition_key, seq)",
    """
    CREATE TABLE IF NOT EXISTS partition_leases (
        partition_id INTEGER PRIMARY KEY,
        owner_id TEXT NOT NULL,
        lease_expires_at DOUBLE PRECISION NOT NULL,
        updated_at DOUBLE PRECISION NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS worker_heartbeats (
        worker_id TEXT PRIMARY KEY,
        last_seen_at DOUBLE PRECISION NOT NULL,
        draining INTEGER NOT NULL DEFAULT 0
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS endpoint_runtime_state (
        endpoint_id TEXT PRIMARY KEY,
        tokens DOUBLE PRECISION NOT NULL,
        last_refill_ts DOUBLE PRECISION NOT NULL,
        retry_after_until DOUBLE PRECISION NOT NULL DEFAULT 0.0,
        cb_state TEXT NOT NULL DEFAULT 'CLOSED',
        cb_failures_json TEXT NOT NULL DEFAULT '[]',
        cb_open_until DOUBLE PRECISION NOT NULL DEFAULT 0.0,
        cb_probe_in_flight INTEGER NOT NULL DEFAULT 0,
        cb_trip_count INTEGER NOT NULL DEFAULT 0,
        updated_at DOUBLE PRECISION NOT NULL
    )
    """,
]
