"""SQL storage backend supporting SQLite (WAL) and PostgreSQL."""

from __future__ import annotations

import json
import os
import random
import secrets
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from typing import Any, Iterator
from urllib.parse import urlparse

from app.config import Settings

from .base import (
    DeliveryRecord,
    EndpointRecord,
    EndpointRuntimeState,
    SigningKeyRecord,
    TenantRecord,
    partition_for_key,
)
from .migrations import SCHEMA_STATEMENTS


def _percentile(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    idx = (len(ordered) - 1) * pct
    lo = int(idx)
    hi = min(lo + 1, len(ordered) - 1)
    frac = idx - lo
    return round(ordered[lo] * (1.0 - frac) + ordered[hi] * frac, 4)


class SQLStore:
    """Thread- and multi-process-safe store backed by SQLite WAL or PostgreSQL."""

    def __init__(self, database_url: str, settings: Settings | None = None) -> None:
        self.database_url = database_url
        self.settings = settings or Settings.from_env()
        self.is_postgres = database_url.startswith("postgresql://") or database_url.startswith(
            "postgres://"
        )
        self._lock = threading.RLock()
        self._local = threading.local()
        self._all_conns: list[Any] = []

        if not self.is_postgres:
            self._sqlite_path = self._parse_sqlite_path(database_url)
            if self._sqlite_path != ":memory:":
                parent = os.path.dirname(os.path.abspath(self._sqlite_path))
                os.makedirs(parent, exist_ok=True)
            self._shared_sqlite_conn: sqlite3.Connection | None = None
            if self._sqlite_path == ":memory:":
                self._shared_sqlite_conn = self._open_sqlite_conn()
                self._all_conns.append(self._shared_sqlite_conn)
        else:
            self._sqlite_path = ""
            self._shared_sqlite_conn = None

    @staticmethod
    def _parse_sqlite_path(url: str) -> str:
        if url.startswith("sqlite:///"):
            return url[len("sqlite:///") :]
        if url.startswith("sqlite://"):
            return url[len("sqlite://") :]
        return url

    def _open_sqlite_conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self._sqlite_path,
            timeout=15.0,
            isolation_level=None,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA busy_timeout=15000")
        conn.execute("PRAGMA foreign_keys=OFF")
        return conn

    def _get_conn(self) -> Any:
        if not self.is_postgres:
            if self._shared_sqlite_conn is not None:
                return self._shared_sqlite_conn
            conn = getattr(self._local, "conn", None)
            if conn is None:
                conn = self._open_sqlite_conn()
                self._local.conn = conn
                with self._lock:
                    self._all_conns.append(conn)
            return conn

        import psycopg
        from psycopg.rows import dict_row

        conn = getattr(self._local, "conn", None)
        if conn is None or conn.closed:
            conn = psycopg.connect(self.database_url, row_factory=dict_row, autocommit=False)
            self._local.conn = conn
            with self._lock:
                self._all_conns.append(conn)
        return conn

    def close(self) -> None:
        with self._lock:
            for conn in self._all_conns:
                try:
                    conn.close()
                except Exception:
                    pass
            self._all_conns.clear()
            self._shared_sqlite_conn = None
            self._local = threading.local()

    def _adapt_sql(self, sql: str) -> str:
        if self.is_postgres:
            return sql.replace("?", "%s")
        return sql

    def _execute(self, conn: Any, sql: str, params: tuple[Any, ...] = ()) -> Any:
        adapted = self._adapt_sql(sql)
        cur = conn.cursor()
        cur.execute(adapted, params)
        return cur

    @contextmanager
    def _tx(self, write: bool = True) -> Iterator[Any]:
        """Run a transaction with retry on transient SQLite lock contention."""
        if not self.is_postgres:
            with self._lock:
                conn = self._get_conn()
                attempts = 0
                while True:
                    try:
                        conn.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                        break
                    except sqlite3.OperationalError as exc:
                        attempts += 1
                        if "locked" in str(exc).lower() and attempts < 40:
                            time.sleep(random.uniform(0.002, 0.015))
                            continue
                        raise
                try:
                    yield conn
                    conn.execute("COMMIT")
                except Exception:
                    try:
                        conn.execute("ROLLBACK")
                    except Exception:
                        pass
                    raise
        else:
            conn = self._get_conn()
            try:
                yield conn
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    def init_schema(self) -> None:
        with self._tx(write=True) as conn:
            if self.is_postgres:
                self._execute(conn, "SELECT pg_advisory_xact_lock(424242)")
            for stmt in SCHEMA_STATEMENTS:
                self._execute(conn, stmt)

    # ------------------------------------------------------------------
    # Tenants, Endpoints & Signing Keys
    # ------------------------------------------------------------------

    def upsert_tenant(
        self, tenant_id: str, weight: int = 1, now: float | None = None
    ) -> TenantRecord:
        ts = now if now is not None else time.time()
        weight = max(1, int(weight))
        with self._tx(write=True) as conn:
            self._execute(
                conn,
                """
                INSERT INTO tenants (tenant_id, weight, created_at)
                VALUES (?, ?, ?)
                ON CONFLICT (tenant_id) DO UPDATE SET weight = excluded.weight
                """,
                (tenant_id, weight, ts),
            )
            row = self._execute(
                conn, "SELECT tenant_id, weight, created_at FROM tenants WHERE tenant_id = ?", (tenant_id,)
            ).fetchone()
            return TenantRecord(
                tenant_id=row["tenant_id"], weight=row["weight"], created_at=row["created_at"]
            )

    def get_tenant(self, tenant_id: str) -> TenantRecord | None:
        with self._tx(write=False) as conn:
            row = self._execute(
                conn, "SELECT tenant_id, weight, created_at FROM tenants WHERE tenant_id = ?", (tenant_id,)
            ).fetchone()
            if not row:
                return None
            return TenantRecord(
                tenant_id=row["tenant_id"], weight=row["weight"], created_at=row["created_at"]
            )

    def list_tenants(self) -> list[TenantRecord]:
        with self._tx(write=False) as conn:
            rows = self._execute(
                conn, "SELECT tenant_id, weight, created_at FROM tenants ORDER BY tenant_id ASC"
            ).fetchall()
            return [
                TenantRecord(tenant_id=r["tenant_id"], weight=r["weight"], created_at=r["created_at"])
                for r in rows
            ]

    def register_endpoint(
        self,
        endpoint_id: str,
        tenant_id: str,
        url: str,
        *,
        rate_limit_rps: float | None = None,
        rate_limit_burst: float | None = None,
        cb_failure_threshold: int | None = None,
        cb_window_sec: float | None = None,
        cb_open_sec: float | None = None,
        max_attempts: int | None = None,
        signing_secret: str | None = None,
        active: bool = True,
        now: float | None = None,
    ) -> tuple[EndpointRecord, SigningKeyRecord]:
        ts = now if now is not None else time.time()
        rps = float(rate_limit_rps if rate_limit_rps is not None else self.settings.default_rate_limit_rps)
        burst = float(
            rate_limit_burst if rate_limit_burst is not None else self.settings.default_rate_limit_burst
        )
        cb_thresh = int(
            cb_failure_threshold
            if cb_failure_threshold is not None
            else self.settings.cb_failure_threshold
        )
        cb_win = float(cb_window_sec if cb_window_sec is not None else self.settings.cb_window_sec)
        cb_open = float(cb_open_sec if cb_open_sec is not None else self.settings.cb_open_sec)
        attempts_max = int(
            max_attempts if max_attempts is not None else self.settings.max_delivery_attempts
        )

        with self._tx(write=True) as conn:
            # Ensure tenant exists
            self._execute(
                conn,
                """
                INSERT INTO tenants (tenant_id, weight, created_at)
                VALUES (?, 1, ?)
                ON CONFLICT (tenant_id) DO NOTHING
                """,
                (tenant_id, ts),
            )
            self._execute(
                conn,
                """
                INSERT INTO endpoints (
                    endpoint_id, tenant_id, url, active,
                    rate_limit_rps, rate_limit_burst,
                    cb_failure_threshold, cb_window_sec, cb_open_sec,
                    max_attempts, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (endpoint_id) DO UPDATE SET
                    tenant_id = excluded.tenant_id,
                    url = excluded.url,
                    active = excluded.active,
                    rate_limit_rps = excluded.rate_limit_rps,
                    rate_limit_burst = excluded.rate_limit_burst,
                    cb_failure_threshold = excluded.cb_failure_threshold,
                    cb_window_sec = excluded.cb_window_sec,
                    cb_open_sec = excluded.cb_open_sec,
                    max_attempts = excluded.max_attempts
                """,
                (
                    endpoint_id,
                    tenant_id,
                    url,
                    1 if active else 0,
                    rps,
                    burst,
                    cb_thresh,
                    cb_win,
                    cb_open,
                    attempts_max,
                    ts,
                ),
            )
            self._execute(
                conn,
                """
                INSERT INTO endpoint_runtime_state (
                    endpoint_id, tokens, last_refill_ts, retry_after_until,
                    cb_state, cb_failures_json, cb_open_until, cb_probe_in_flight,
                    cb_trip_count, updated_at
                ) VALUES (?, ?, ?, 0.0, 'CLOSED', '[]', 0.0, 0, 0, ?)
                ON CONFLICT (endpoint_id) DO NOTHING
                """,
                (endpoint_id, burst, ts, ts),
            )

            existing_keys = self._execute(
                conn,
                """
                SELECT endpoint_id, version, secret, status, created_at, revoked_at
                FROM signing_keys
                WHERE endpoint_id = ? AND status IN ('ACTIVE', 'RETIRING')
                ORDER BY created_at ASC
                """,
                (endpoint_id,),
            ).fetchall()

            if not existing_keys:
                secret = signing_secret or secrets.token_hex(24)
                self._execute(
                    conn,
                    """
                    INSERT INTO signing_keys (endpoint_id, version, secret, status, created_at)
                    VALUES (?, 'v1', ?, 'ACTIVE', ?)
                    """,
                    (endpoint_id, secret, ts),
                )
                key_rec = SigningKeyRecord(
                    endpoint_id=endpoint_id,
                    version="v1",
                    secret=secret,
                    status="ACTIVE",
                    created_at=ts,
                )
            else:
                k = existing_keys[-1]
                key_rec = SigningKeyRecord(
                    endpoint_id=k["endpoint_id"],
                    version=k["version"],
                    secret=k["secret"],
                    status=k["status"],
                    created_at=k["created_at"],
                    revoked_at=k["revoked_at"],
                )

            ep_row = self._execute(
                conn, "SELECT * FROM endpoints WHERE endpoint_id = ?", (endpoint_id,)
            ).fetchone()
            return self._row_to_endpoint(ep_row), key_rec

    @staticmethod
    def _row_to_endpoint(row: Any) -> EndpointRecord:
        return EndpointRecord(
            endpoint_id=row["endpoint_id"],
            tenant_id=row["tenant_id"],
            url=row["url"],
            active=bool(row["active"]),
            rate_limit_rps=float(row["rate_limit_rps"]),
            rate_limit_burst=float(row["rate_limit_burst"]),
            cb_failure_threshold=int(row["cb_failure_threshold"]),
            cb_window_sec=float(row["cb_window_sec"]),
            cb_open_sec=float(row["cb_open_sec"]),
            max_attempts=int(row["max_attempts"]),
            created_at=float(row["created_at"]),
        )

    def get_endpoint(self, endpoint_id: str) -> EndpointRecord | None:
        with self._tx(write=False) as conn:
            row = self._execute(
                conn, "SELECT * FROM endpoints WHERE endpoint_id = ?", (endpoint_id,)
            ).fetchone()
            return self._row_to_endpoint(row) if row else None

    def list_endpoints(self, tenant_id: str | None = None) -> list[EndpointRecord]:
        with self._tx(write=False) as conn:
            if tenant_id:
                rows = self._execute(
                    conn,
                    "SELECT * FROM endpoints WHERE tenant_id = ? ORDER BY endpoint_id ASC",
                    (tenant_id,),
                ).fetchall()
            else:
                rows = self._execute(
                    conn, "SELECT * FROM endpoints ORDER BY tenant_id ASC, endpoint_id ASC"
                ).fetchall()
            return [self._row_to_endpoint(r) for r in rows]

    def rotate_endpoint_key(
        self,
        endpoint_id: str,
        new_version: str | None = None,
        secret: str | None = None,
        now: float | None = None,
    ) -> list[SigningKeyRecord]:
        """Rotate signing key: existing ACTIVE becomes RETIRING, new version becomes ACTIVE."""
        ts = now if now is not None else time.time()
        with self._tx(write=True) as conn:
            ep = self._execute(
                conn, "SELECT endpoint_id FROM endpoints WHERE endpoint_id = ?", (endpoint_id,)
            ).fetchone()
            if not ep:
                raise KeyError(f"Unknown endpoint: {endpoint_id}")

            existing = self._execute(
                conn,
                "SELECT version FROM signing_keys WHERE endpoint_id = ?",
                (endpoint_id,),
            ).fetchall()
            versions = {r["version"] for r in existing}
            if new_version is None:
                idx = len(versions) + 1
                while f"v{idx}" in versions:
                    idx += 1
                new_version = f"v{idx}"
            elif new_version in versions:
                raise ValueError(f"Key version {new_version} already exists for {endpoint_id}")

            self._execute(
                conn,
                """
                UPDATE signing_keys
                SET status = 'RETIRING'
                WHERE endpoint_id = ? AND status = 'ACTIVE'
                """,
                (endpoint_id,),
            )
            new_secret = secret or secrets.token_hex(24)
            self._execute(
                conn,
                """
                INSERT INTO signing_keys (endpoint_id, version, secret, status, created_at)
                VALUES (?, ?, ?, 'ACTIVE', ?)
                """,
                (endpoint_id, new_version, new_secret, ts),
            )
            return self._fetch_keys_in_conn(conn, endpoint_id)

    def rotate_tenant_keys(
        self, tenant_id: str, now: float | None = None
    ) -> dict[str, list[SigningKeyRecord]]:
        endpoints = self.list_endpoints(tenant_id=tenant_id)
        result: dict[str, list[SigningKeyRecord]] = {}
        for ep in endpoints:
            result[ep.endpoint_id] = self.rotate_endpoint_key(ep.endpoint_id, now=now)
        return result

    def revoke_endpoint_key(
        self, endpoint_id: str, version: str, now: float | None = None
    ) -> list[SigningKeyRecord]:
        ts = now if now is not None else time.time()
        with self._tx(write=True) as conn:
            rows = self._execute(
                conn,
                """
                SELECT version, status FROM signing_keys
                WHERE endpoint_id = ? AND status IN ('ACTIVE', 'RETIRING')
                """,
                (endpoint_id,),
            ).fetchall()
            remaining = [r for r in rows if r["version"] != version]
            if not any(r["status"] == "ACTIVE" for r in remaining):
                raise ValueError("Cannot revoke the only ACTIVE signing key; rotate first")

            cur = self._execute(
                conn,
                """
                UPDATE signing_keys
                SET status = 'REVOKED', revoked_at = ?
                WHERE endpoint_id = ? AND version = ?
                """,
                (ts, endpoint_id, version),
            )
            if cur.rowcount == 0:
                raise KeyError(f"Key {version} not found for endpoint {endpoint_id}")
            return self._fetch_keys_in_conn(conn, endpoint_id)

    def _fetch_keys_in_conn(self, conn: Any, endpoint_id: str) -> list[SigningKeyRecord]:
        rows = self._execute(
            conn,
            """
            SELECT endpoint_id, version, secret, status, created_at, revoked_at
            FROM signing_keys
            WHERE endpoint_id = ?
            ORDER BY created_at ASC, version ASC
            """,
            (endpoint_id,),
        ).fetchall()
        return [
            SigningKeyRecord(
                endpoint_id=r["endpoint_id"],
                version=r["version"],
                secret=r["secret"],
                status=r["status"],
                created_at=float(r["created_at"]),
                revoked_at=float(r["revoked_at"]) if r["revoked_at"] is not None else None,
            )
            for r in rows
        ]

    def list_keys(self, endpoint_id: str) -> list[SigningKeyRecord]:
        with self._tx(write=False) as conn:
            return self._fetch_keys_in_conn(conn, endpoint_id)

    def get_valid_signing_keys(self, endpoint_id: str) -> list[tuple[str, str]]:
        with self._tx(write=False) as conn:
            rows = self._execute(
                conn,
                """
                SELECT version, secret
                FROM signing_keys
                WHERE endpoint_id = ? AND status IN ('ACTIVE', 'RETIRING')
                ORDER BY created_at ASC, version ASC
                """,
                (endpoint_id,),
            ).fetchall()
            return [(r["version"], r["secret"]) for r in rows]

    # ------------------------------------------------------------------
    # Event Ingestion (Single & Batch)
    # ------------------------------------------------------------------

    def ingest_event(
        self,
        tenant_id: str,
        partition_key: str,
        payload: Any,
        event_type: str = "event",
        event_id: str | None = None,
        idempotency_key: str | None = None,
        now: float | None = None,
    ) -> dict[str, Any]:
        result = self.ingest_events_batch(
            tenant_id=tenant_id,
            events=[
                {
                    "event_id": event_id,
                    "partition_key": partition_key,
                    "event_type": event_type,
                    "payload": payload,
                    "idempotency_key": idempotency_key,
                }
            ],
            now=now,
        )
        return result["results"][0]

    def ingest_events_batch(
        self,
        tenant_id: str,
        events: list[dict[str, Any]],
        now: float | None = None,
    ) -> dict[str, Any]:
        """Atomically persist a batch of events and fan out per-key ordered deliveries."""
        ts = now if now is not None else time.time()
        results: list[dict[str, Any]] = []

        with self._tx(write=True) as conn:
            ep_rows = self._execute(
                conn,
                "SELECT endpoint_id FROM endpoints WHERE tenant_id = ? AND active = 1 ORDER BY endpoint_id ASC",
                (tenant_id,),
            ).fetchall()
            endpoint_ids = [r["endpoint_id"] for r in ep_rows]
            if not endpoint_ids:
                raise ValueError(f"Tenant {tenant_id} has no active subscribed endpoints")

            # Cache key_stream state within this transaction for fast batch ingestion
            stream_cache: dict[tuple[str, str], dict[str, Any]] = {}
            event_rows: list[tuple[Any, ...]] = []
            delivery_rows: list[tuple[Any, ...]] = []
            ks_insert_rows: list[tuple[Any, ...]] = []
            ks_update_idle_rows: list[tuple[Any, ...]] = []
            ks_update_tail_rows: list[tuple[Any, ...]] = []

            for item in events:
                pkey = str(item["partition_key"])
                etype = str(item.get("event_type") or "event")
                payload_obj = item.get("payload", {})
                payload_json = (
                    payload_obj
                    if isinstance(payload_obj, str)
                    else json.dumps(payload_obj, separators=(",", ":"), sort_keys=True)
                )
                idem = item.get("idempotency_key")
                ev_id = item.get("event_id") or str(uuid.uuid4())
                ev_ts = float(item.get("created_at", ts))

                if idem is not None:
                    existing_ev = self._execute(
                        conn,
                        """
                        SELECT event_id FROM events
                        WHERE tenant_id = ? AND idempotency_key = ?
                        """,
                        (tenant_id, idem),
                    ).fetchone()
                    if existing_ev:
                        existing_dels = self._execute(
                            conn,
                            """
                            SELECT delivery_id, endpoint_id, seq, status
                            FROM deliveries WHERE event_id = ?
                            ORDER BY endpoint_id ASC
                            """,
                            (existing_ev["event_id"],),
                        ).fetchall()
                        results.append(
                            {
                                "event_id": existing_ev["event_id"],
                                "duplicate": True,
                                "deliveries": [dict(d) for d in existing_dels],
                            }
                        )
                        continue

                event_rows.append(
                    (ev_id, tenant_id, pkey, etype, payload_json, idem, ev_ts)
                )

                ev_deliveries: list[dict[str, Any]] = []
                for eid in endpoint_ids:
                    cache_key = (eid, pkey)
                    st = stream_cache.get(cache_key)
                    if st is None:
                        row = self._execute(
                            conn,
                            """
                            SELECT head_seq, next_seq, head_status, head_ready_at, partition_id
                            FROM key_streams
                            WHERE endpoint_id = ? AND partition_key = ?
                            """
                            + (" FOR UPDATE" if self.is_postgres else ""),
                            (eid, pkey),
                        ).fetchone()
                        if row is None:
                            pid = partition_for_key(eid, pkey, self.settings.num_partitions)
                            st = {
                                "exists": False,
                                "initial_exists": False,
                                "became_ready": False,
                                "head_seq": 1,
                                "next_seq": 1,
                                "head_status": "IDLE",
                                "head_ready_at": None,
                                "partition_id": pid,
                            }
                        else:
                            st = {
                                "exists": True,
                                "initial_exists": True,
                                "became_ready": False,
                                "head_seq": int(row["head_seq"]),
                                "next_seq": int(row["next_seq"]),
                                "head_status": row["head_status"],
                                "head_ready_at": row["head_ready_at"],
                                "partition_id": int(row["partition_id"]),
                            }
                        stream_cache[cache_key] = st

                    seq = st["next_seq"]
                    st["next_seq"] = seq + 1
                    pid = st["partition_id"]
                    del_id = str(uuid.uuid4())

                    if not st["exists"]:
                        st["exists"] = True
                        st["head_seq"] = seq
                        st["head_status"] = "READY"
                        st["head_ready_at"] = ev_ts
                    elif st["head_status"] == "IDLE":
                        st["became_ready"] = True
                        st["head_seq"] = seq
                        st["head_status"] = "READY"
                        st["head_ready_at"] = ev_ts

                    delivery_rows.append(
                        (
                            del_id,
                            ev_id,
                            tenant_id,
                            eid,
                            pkey,
                            pid,
                            seq,
                            etype,
                            payload_json,
                            ev_ts,
                            ev_ts,
                        )
                    )
                    ev_deliveries.append(
                        {
                            "delivery_id": del_id,
                            "endpoint_id": eid,
                            "partition_key": pkey,
                            "seq": seq,
                            "status": "PENDING",
                        }
                    )

                results.append(
                    {
                        "event_id": ev_id,
                        "duplicate": False,
                        "deliveries": ev_deliveries,
                    }
                )

            for (eid, pkey), st in stream_cache.items():
                if not st["initial_exists"]:
                    ks_insert_rows.append(
                        (
                            eid,
                            pkey,
                            tenant_id,
                            st["partition_id"],
                            st["head_seq"],
                            st["next_seq"],
                            st["head_ready_at"],
                        )
                    )
                elif st["became_ready"]:
                    ks_update_idle_rows.append(
                        (st["head_seq"], st["next_seq"], st["head_ready_at"], eid, pkey)
                    )
                else:
                    ks_update_tail_rows.append((st["next_seq"], eid, pkey))

            cur = conn.cursor()
            if event_rows:
                cur.executemany(
                    self._adapt_sql(
                        """
                        INSERT INTO events (
                            event_id, tenant_id, partition_key, event_type,
                            payload_json, idempotency_key, created_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?)
                        """
                    ),
                    event_rows,
                )
            if ks_insert_rows:
                cur.executemany(
                    self._adapt_sql(
                        """
                        INSERT INTO key_streams (
                            endpoint_id, partition_key, tenant_id, partition_id,
                            head_seq, next_seq, head_status, head_ready_at
                        ) VALUES (?, ?, ?, ?, ?, ?, 'READY', ?)
                        """
                    ),
                    ks_insert_rows,
                )
            if ks_update_idle_rows:
                cur.executemany(
                    self._adapt_sql(
                        """
                        UPDATE key_streams
                        SET head_seq = ?, next_seq = ?, head_status = 'READY', head_ready_at = ?
                        WHERE endpoint_id = ? AND partition_key = ?
                        """
                    ),
                    ks_update_idle_rows,
                )
            if ks_update_tail_rows:
                cur.executemany(
                    self._adapt_sql(
                        """
                        UPDATE key_streams
                        SET next_seq = ?
                        WHERE endpoint_id = ? AND partition_key = ?
                        """
                    ),
                    ks_update_tail_rows,
                )
            if delivery_rows:
                cur.executemany(
                    self._adapt_sql(
                        """
                        INSERT INTO deliveries (
                            delivery_id, event_id, tenant_id, endpoint_id,
                            partition_key, partition_id, seq, event_type,
                            payload_json, status, attempts, rate_limit_hits,
                            next_attempt_at, created_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', 0, 0, ?, ?)
                        """
                    ),
                    delivery_rows,
                )

        return {"accepted": sum(1 for r in results if not r["duplicate"]), "results": results}

    # ------------------------------------------------------------------
    # Partition Leasing, Rebalancing & Crash Recovery
    # ------------------------------------------------------------------

    def heartbeat_and_rebalance(
        self, worker_id: str, draining: bool = False, now: float | None = None
    ) -> list[int]:
        """Register worker heartbeat, prune dead workers, and claim fair share of partitions."""
        ts = now if now is not None else time.time()
        ttl = self.settings.partition_lease_ttl_sec
        num_parts = self.settings.num_partitions
        lease_exp = ts + ttl

        with self._tx(write=True) as conn:
            self._execute(
                conn,
                """
                INSERT INTO worker_heartbeats (worker_id, last_seen_at, draining)
                VALUES (?, ?, ?)
                ON CONFLICT (worker_id) DO UPDATE SET
                    last_seen_at = excluded.last_seen_at,
                    draining = excluded.draining
                """,
                (worker_id, ts, 1 if draining else 0),
            )
            # Remove stale workers whose heartbeat expired
            self._execute(
                conn,
                "DELETE FROM worker_heartbeats WHERE last_seen_at < ?",
                (ts - ttl,),
            )

            if draining:
                return []

            active_rows = self._execute(
                conn,
                """
                SELECT worker_id FROM worker_heartbeats
                WHERE draining = 0 AND last_seen_at >= ?
                ORDER BY worker_id ASC
                """,
                (ts - ttl,),
            ).fetchall()
            active_workers = [r["worker_id"] for r in active_rows]
            if worker_id not in active_workers:
                active_workers.append(worker_id)
                active_workers.sort()

            # Compute desired deterministic partition assignment across active workers
            worker_count = len(active_workers)
            desired_owner = {
                pid: active_workers[pid % worker_count] for pid in range(num_parts)
            }

            current_rows = self._execute(
                conn,
                "SELECT partition_id, owner_id, lease_expires_at FROM partition_leases",
            ).fetchall()
            current = {int(r["partition_id"]): r for r in current_rows}

            owned: list[int] = []
            for pid in range(num_parts):
                cur = current.get(pid)
                target = desired_owner[pid]
                if target == worker_id:
                    # Claim if unowned, expired, or owner is no longer active (or rebalance cleanly)
                    can_take = (
                        cur is None
                        or cur["owner_id"] == worker_id
                        or float(cur["lease_expires_at"]) <= ts
                        or cur["owner_id"] not in active_workers
                        or desired_owner[pid] != cur["owner_id"]
                    )
                    if can_take:
                        self._execute(
                            conn,
                            """
                            INSERT INTO partition_leases (partition_id, owner_id, lease_expires_at, updated_at)
                            VALUES (?, ?, ?, ?)
                            ON CONFLICT (partition_id) DO UPDATE SET
                                owner_id = excluded.owner_id,
                                lease_expires_at = excluded.lease_expires_at,
                                updated_at = excluded.updated_at
                            """,
                            (pid, worker_id, lease_exp, ts),
                        )
                        owned.append(pid)
                elif cur is not None and cur["owner_id"] == worker_id:
                    # Hand over partition to another active worker by releasing lease
                    self._execute(
                        conn,
                        "DELETE FROM partition_leases WHERE partition_id = ? AND owner_id = ?",
                        (pid, worker_id),
                    )
            return owned

    def release_worker_partitions(self, worker_id: str) -> int:
        with self._tx(write=True) as conn:
            cur = self._execute(
                conn, "DELETE FROM partition_leases WHERE owner_id = ?", (worker_id,)
            )
            self._execute(
                conn, "DELETE FROM worker_heartbeats WHERE worker_id = ?", (worker_id,)
            )
            return int(cur.rowcount or 0)

    def reclaim_expired_deliveries(self, now: float | None = None) -> int:
        """Recover IN_FLIGHT head deliveries whose worker lease expired (e.g. SIGKILL crash)."""
        ts = now if now is not None else time.time()
        with self._tx(write=True) as conn:
            expired = self._execute(
                conn,
                """
                SELECT endpoint_id, partition_key, head_seq
                FROM key_streams
                WHERE head_status = 'IN_FLIGHT' AND lease_expires_at <= ?
                """,
                (ts,),
            ).fetchall()
            count = 0
            for row in expired:
                eid = row["endpoint_id"]
                pkey = row["partition_key"]
                seq = int(row["head_seq"])
                self._execute(
                    conn,
                    """
                    UPDATE deliveries
                    SET status = 'PENDING', leased_by = NULL, lease_expires_at = NULL
                    WHERE endpoint_id = ? AND partition_key = ? AND seq = ? AND status = 'IN_FLIGHT'
                    """,
                    (eid, pkey, seq),
                )
                self._execute(
                    conn,
                    """
                    UPDATE key_streams
                    SET head_status = 'READY', head_ready_at = ?, leased_by = NULL, lease_expires_at = NULL
                    WHERE endpoint_id = ? AND partition_key = ? AND head_status = 'IN_FLIGHT'
                    """,
                    (ts, eid, pkey),
                )
                count += 1
            return count

    # ------------------------------------------------------------------
    # Fair Scheduling & Delivery Leasing
    # ------------------------------------------------------------------

    def get_runnable_tenants(
        self,
        owned_partitions: list[int],
        blocked_endpoints: set[str],
        now: float | None = None,
    ) -> list[tuple[str, int]]:
        """Return (tenant_id, weight) for tenants with >= 1 eligible head stream in owned partitions."""
        if not owned_partitions:
            return []
        ts = now if now is not None else time.time()
        part_placeholders = ",".join(["?"] * len(owned_partitions))
        ep_clause = ""
        params: list[Any] = [ts, *owned_partitions]
        if blocked_endpoints:
            ep_placeholders = ",".join(["?"] * len(blocked_endpoints))
            ep_clause = f"AND ks.endpoint_id NOT IN ({ep_placeholders})"
            params.extend(sorted(blocked_endpoints))

        with self._tx(write=False) as conn:
            tenants = self._execute(
                conn, "SELECT tenant_id, weight FROM tenants ORDER BY tenant_id ASC"
            ).fetchall()
            runnable: list[tuple[str, int]] = []
            for t in tenants:
                tid = t["tenant_id"]
                row = self._execute(
                    conn,
                    f"""
                    SELECT 1 FROM key_streams ks
                    WHERE ks.tenant_id = ?
                      AND ks.head_status IN ('READY', 'RETRY_WAIT')
                      AND ks.head_ready_at <= ?
                      AND ks.partition_id IN ({part_placeholders})
                      {ep_clause}
                    LIMIT 1
                    """,
                    tuple([tid, *params]),
                ).fetchone()
                if row is not None:
                    runnable.append((tid, int(t["weight"])))
            return runnable

    def claim_next_for_tenant(
        self,
        tenant_id: str,
        worker_id: str,
        owned_partitions: list[int],
        blocked_endpoints: set[str],
        now: float | None = None,
    ) -> DeliveryRecord | None:
        """Atomically claim the next ready head-of-line delivery for `tenant_id`."""
        if not owned_partitions:
            return None
        ts = now if now is not None else time.time()
        lease_exp = ts + self.settings.delivery_lease_ttl_sec
        part_placeholders = ",".join(["?"] * len(owned_partitions))
        ep_clause = ""
        params: list[Any] = [tenant_id, ts, *owned_partitions]
        if blocked_endpoints:
            ep_placeholders = ",".join(["?"] * len(blocked_endpoints))
            ep_clause = f"AND ks.endpoint_id NOT IN ({ep_placeholders})"
            params.extend(sorted(blocked_endpoints))

        with self._tx(write=True) as conn:
            ks = self._execute(
                conn,
                f"""
                SELECT ks.endpoint_id, ks.partition_key, ks.head_seq, ks.partition_id
                FROM key_streams ks
                WHERE ks.tenant_id = ?
                  AND ks.head_status IN ('READY', 'RETRY_WAIT')
                  AND ks.head_ready_at <= ?
                  AND ks.partition_id IN ({part_placeholders})
                  {ep_clause}
                ORDER BY ks.head_ready_at ASC, ks.head_seq ASC
                LIMIT 1
                """
                + (" FOR UPDATE SKIP LOCKED" if self.is_postgres else ""),
                tuple(params),
            ).fetchone()
            if ks is None:
                return None

            eid = ks["endpoint_id"]
            pkey = ks["partition_key"]
            seq = int(ks["head_seq"])

            del_row = self._execute(
                conn,
                """
                SELECT d.*, e.url AS endpoint_url, e.max_attempts AS ep_max_attempts
                FROM deliveries d
                JOIN endpoints e ON e.endpoint_id = d.endpoint_id
                WHERE d.endpoint_id = ? AND d.partition_key = ? AND d.seq = ?
                  AND d.status IN ('PENDING', 'RETRY_WAIT')
                """,
                (eid, pkey, seq),
            ).fetchone()

            if del_row is None:
                # Defensive self-heal if head_seq pointed past a terminal row
                self._advance_stream_head_in_conn(conn, eid, pkey, seq + 1)
                return None

            self._execute(
                conn,
                """
                UPDATE key_streams
                SET head_status = 'IN_FLIGHT', leased_by = ?, lease_expires_at = ?
                WHERE endpoint_id = ? AND partition_key = ? AND head_seq = ?
                """,
                (worker_id, lease_exp, eid, pkey, seq),
            )
            self._execute(
                conn,
                """
                UPDATE deliveries
                SET status = 'IN_FLIGHT',
                    leased_by = ?,
                    lease_expires_at = ?,
                    first_attempted_at = COALESCE(first_attempted_at, ?)
                WHERE delivery_id = ?
                """,
                (worker_id, lease_exp, ts, del_row["delivery_id"]),
            )
            key_rows = self._execute(
                conn,
                """
                SELECT version, secret FROM signing_keys
                WHERE endpoint_id = ? AND status IN ('ACTIVE', 'RETIRING')
                ORDER BY created_at ASC, version ASC
                """,
                (eid,),
            ).fetchall()

            return DeliveryRecord(
                delivery_id=del_row["delivery_id"],
                event_id=del_row["event_id"],
                tenant_id=del_row["tenant_id"],
                endpoint_id=eid,
                endpoint_url=del_row["endpoint_url"],
                partition_key=pkey,
                partition_id=int(del_row["partition_id"]),
                seq=seq,
                event_type=del_row["event_type"],
                payload_json=del_row["payload_json"],
                status="IN_FLIGHT",
                attempts=int(del_row["attempts"]),
                rate_limit_hits=int(del_row["rate_limit_hits"]),
                next_attempt_at=float(del_row["next_attempt_at"]),
                created_at=float(del_row["created_at"]),
                first_attempted_at=float(del_row["first_attempted_at"] or ts),
                max_attempts=int(del_row["ep_max_attempts"]),
                signing_keys=[(k["version"], k["secret"]) for k in key_rows],
            )

    def _advance_stream_head_in_conn(
        self, conn: Any, endpoint_id: str, partition_key: str, min_seq: int
    ) -> None:
        next_row = self._execute(
            conn,
            """
            SELECT seq, status, next_attempt_at
            FROM deliveries
            WHERE endpoint_id = ? AND partition_key = ?
              AND seq >= ? AND status IN ('PENDING', 'RETRY_WAIT')
            ORDER BY seq ASC
            LIMIT 1
            """,
            (endpoint_id, partition_key, min_seq),
        ).fetchone()
        if next_row is None:
            ks_row = self._execute(
                conn,
                "SELECT next_seq FROM key_streams WHERE endpoint_id = ? AND partition_key = ?",
                (endpoint_id, partition_key),
            ).fetchone()
            next_seq = int(ks_row["next_seq"]) if ks_row else min_seq
            self._execute(
                conn,
                """
                UPDATE key_streams
                SET head_seq = ?, head_status = 'IDLE', head_ready_at = NULL,
                    leased_by = NULL, lease_expires_at = NULL
                WHERE endpoint_id = ? AND partition_key = ?
                """,
                (next_seq, endpoint_id, partition_key),
            )
        else:
            new_head_status = "READY" if next_row["status"] == "PENDING" else "RETRY_WAIT"
            self._execute(
                conn,
                """
                UPDATE key_streams
                SET head_seq = ?, head_status = ?, head_ready_at = ?,
                    leased_by = NULL, lease_expires_at = NULL
                WHERE endpoint_id = ? AND partition_key = ?
                """,
                (
                    int(next_row["seq"]),
                    new_head_status,
                    float(next_row["next_attempt_at"]),
                    endpoint_id,
                    partition_key,
                ),
            )

    def ack_delivered(
        self,
        delivery_id: str,
        worker_id: str,
        status_code: int,
        partner_ms: float,
        now: float | None = None,
    ) -> bool:
        ts = now if now is not None else time.time()
        with self._tx(write=True) as conn:
            row = self._execute(
                conn,
                """
                SELECT endpoint_id, partition_key, seq, attempts, leased_by
                FROM deliveries WHERE delivery_id = ? AND status = 'IN_FLIGHT'
                """,
                (delivery_id,),
            ).fetchone()
            if row is None:
                return False
            self._execute(
                conn,
                """
                UPDATE deliveries
                SET status = 'DELIVERED',
                    attempts = attempts + 1,
                    delivered_at = ?,
                    last_status_code = ?,
                    last_error = NULL,
                    last_partner_ms = ?,
                    leased_by = NULL,
                    lease_expires_at = NULL
                WHERE delivery_id = ?
                """,
                (ts, status_code, partner_ms, delivery_id),
            )
            self._advance_stream_head_in_conn(
                conn, row["endpoint_id"], row["partition_key"], int(row["seq"]) + 1
            )
            return True

    def schedule_retry(
        self,
        delivery_id: str,
        worker_id: str,
        retry_at: float,
        status_code: int | None,
        error: str,
        partner_ms: float,
        *,
        increment_attempts: bool = True,
        increment_rate_limit: bool = False,
    ) -> None:
        with self._tx(write=True) as conn:
            row = self._execute(
                conn,
                "SELECT endpoint_id, partition_key, seq FROM deliveries WHERE delivery_id = ?",
                (delivery_id,),
            ).fetchone()
            if row is None:
                return
            att_inc = 1 if increment_attempts else 0
            rl_inc = 1 if increment_rate_limit else 0
            self._execute(
                conn,
                """
                UPDATE deliveries
                SET status = 'RETRY_WAIT',
                    attempts = attempts + ?,
                    rate_limit_hits = rate_limit_hits + ?,
                    next_attempt_at = ?,
                    last_status_code = ?,
                    last_error = ?,
                    last_partner_ms = ?,
                    leased_by = NULL,
                    lease_expires_at = NULL
                WHERE delivery_id = ?
                """,
                (att_inc, rl_inc, retry_at, status_code, error[:500], partner_ms, delivery_id),
            )
            self._execute(
                conn,
                """
                UPDATE key_streams
                SET head_status = 'RETRY_WAIT',
                    head_ready_at = ?,
                    leased_by = NULL,
                    lease_expires_at = NULL
                WHERE endpoint_id = ? AND partition_key = ? AND head_seq = ?
                """,
                (retry_at, row["endpoint_id"], row["partition_key"], int(row["seq"])),
            )

    def release_delivery(
        self,
        delivery_id: str,
        next_attempt_at: float | None = None,
        now: float | None = None,
    ) -> None:
        ts = now if now is not None else time.time()
        ready_at = next_attempt_at if next_attempt_at is not None else ts
        with self._tx(write=True) as conn:
            row = self._execute(
                conn,
                "SELECT endpoint_id, partition_key, seq, attempts FROM deliveries WHERE delivery_id = ? AND status = 'IN_FLIGHT'",
                (delivery_id,),
            ).fetchone()
            if row is None:
                return
            new_status = "RETRY_WAIT" if int(row["attempts"]) > 0 else "PENDING"
            head_status = "RETRY_WAIT" if int(row["attempts"]) > 0 else "READY"
            self._execute(
                conn,
                """
                UPDATE deliveries
                SET status = ?, next_attempt_at = ?, leased_by = NULL, lease_expires_at = NULL
                WHERE delivery_id = ?
                """,
                (new_status, ready_at, delivery_id),
            )
            self._execute(
                conn,
                """
                UPDATE key_streams
                SET head_status = ?, head_ready_at = ?, leased_by = NULL, lease_expires_at = NULL
                WHERE endpoint_id = ? AND partition_key = ? AND head_seq = ?
                """,
                (head_status, ready_at, row["endpoint_id"], row["partition_key"], int(row["seq"])),
            )

    def move_stream_to_dlq(
        self,
        delivery_id: str,
        status_code: int | None,
        error: str,
        partner_ms: float,
        now: float | None = None,
    ) -> tuple[str, int]:
        """Move head delivery and all subsequent queued events for (endpoint_id, partition_key) to DLQ."""
        ts = now if now is not None else time.time()
        batch_id = str(uuid.uuid4())
        with self._tx(write=True) as conn:
            row = self._execute(
                conn,
                "SELECT endpoint_id, partition_key, seq FROM deliveries WHERE delivery_id = ?",
                (delivery_id,),
            ).fetchone()
            if row is None:
                return batch_id, 0
            eid = row["endpoint_id"]
            pkey = row["partition_key"]
            seq = int(row["seq"])

            # Update failing head record first with failure details
            self._execute(
                conn,
                """
                UPDATE deliveries
                SET attempts = attempts + 1,
                    last_status_code = ?,
                    last_error = ?,
                    last_partner_ms = ?
                WHERE delivery_id = ?
                """,
                (status_code, error[:500], partner_ms, delivery_id),
            )

            # Cascade DLQ to head and every subsequent queued event for this key in order
            cur = self._execute(
                conn,
                """
                UPDATE deliveries
                SET status = 'DLQ',
                    leased_by = NULL,
                    lease_expires_at = NULL,
                    dlq_batch_id = ?,
                    dlq_reason = ?,
                    dlq_at = ?
                WHERE endpoint_id = ? AND partition_key = ?
                  AND seq >= ? AND status IN ('IN_FLIGHT', 'PENDING', 'RETRY_WAIT')
                """,
                (batch_id, error[:500], ts, eid, pkey, seq),
            )
            moved = int(cur.rowcount or 0)
            self._advance_stream_head_in_conn(conn, eid, pkey, seq + 1)
            return batch_id, moved

    # ------------------------------------------------------------------
    # DLQ Listing & Ordered Replay
    # ------------------------------------------------------------------

    def list_dlq(
        self,
        tenant_id: str | None = None,
        endpoint_id: str | None = None,
        partition_key: str | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        clauses = ["status = 'DLQ'"]
        params: list[Any] = []
        if tenant_id:
            clauses.append("tenant_id = ?")
            params.append(tenant_id)
        if endpoint_id:
            clauses.append("endpoint_id = ?")
            params.append(endpoint_id)
        if partition_key:
            clauses.append("partition_key = ?")
            params.append(partition_key)
        params.append(limit)
        where_sql = " AND ".join(clauses)
        with self._tx(write=False) as conn:
            rows = self._execute(
                conn,
                f"""
                SELECT delivery_id, event_id, tenant_id, endpoint_id, partition_key,
                       seq, event_type, payload_json, attempts, last_status_code,
                       last_error, dlq_batch_id, dlq_reason, dlq_at, created_at
                FROM deliveries
                WHERE {where_sql}
                ORDER BY endpoint_id ASC, partition_key ASC, seq ASC
                LIMIT ?
                """,
                tuple(params),
            ).fetchall()
            return [dict(r) for r in rows]

    def replay_dlq(
        self,
        tenant_id: str | None = None,
        endpoint_id: str | None = None,
        partition_key: str | None = None,
        dlq_batch_id: str | None = None,
        now: float | None = None,
    ) -> dict[str, Any]:
        """Replay matching DLQ deliveries while preserving strict per-key sequence order."""
        ts = now if now is not None else time.time()
        clauses = ["status = 'DLQ'"]
        params: list[Any] = []
        if tenant_id:
            clauses.append("tenant_id = ?")
            params.append(tenant_id)
        if endpoint_id:
            clauses.append("endpoint_id = ?")
            params.append(endpoint_id)
        if partition_key:
            clauses.append("partition_key = ?")
            params.append(partition_key)
        if dlq_batch_id:
            clauses.append("dlq_batch_id = ?")
            params.append(dlq_batch_id)
        where_sql = " AND ".join(clauses)

        with self._tx(write=True) as conn:
            rows = self._execute(
                conn,
                f"""
                SELECT delivery_id, endpoint_id, partition_key, seq
                FROM deliveries
                WHERE {where_sql}
                ORDER BY endpoint_id ASC, partition_key ASC, seq ASC
                """,
                tuple(params),
            ).fetchall()
            if not rows:
                return {"replayed": 0, "delivery_ids": []}

            streams_min_seq: dict[tuple[str, str], int] = {}
            delivery_ids: list[str] = []
            for r in rows:
                did = r["delivery_id"]
                eid = r["endpoint_id"]
                pkey = r["partition_key"]
                seq = int(r["seq"])
                delivery_ids.append(did)
                key = (eid, pkey)
                if key not in streams_min_seq or seq < streams_min_seq[key]:
                    streams_min_seq[key] = seq

                self._execute(
                    conn,
                    """
                    UPDATE deliveries
                    SET status = 'PENDING',
                        attempts = 0,
                        rate_limit_hits = 0,
                        next_attempt_at = ?,
                        leased_by = NULL,
                        lease_expires_at = NULL,
                        last_error = NULL,
                        dlq_batch_id = NULL,
                        dlq_reason = NULL,
                        dlq_at = NULL
                    WHERE delivery_id = ?
                    """,
                    (ts, did),
                )

            for (eid, pkey), min_seq in streams_min_seq.items():
                ks = self._execute(
                    conn,
                    "SELECT head_seq, head_status FROM key_streams WHERE endpoint_id = ? AND partition_key = ?",
                    (eid, pkey),
                ).fetchone()
                if ks is None:
                    continue
                cur_head = int(ks["head_seq"])
                if ks["head_status"] == "IDLE" or min_seq < cur_head:
                    # Rewind head_seq to earliest replayed seq so strict order holds
                    if ks["head_status"] != "IN_FLIGHT":
                        self._execute(
                            conn,
                            """
                            UPDATE key_streams
                            SET head_seq = ?, head_status = 'READY', head_ready_at = ?,
                                leased_by = NULL, lease_expires_at = NULL
                            WHERE endpoint_id = ? AND partition_key = ?
                            """,
                            (min_seq, ts, eid, pkey),
                        )

            return {"replayed": len(delivery_ids), "delivery_ids": delivery_ids}

    # ------------------------------------------------------------------
    # Endpoint Rate Limit, Retry-After & Circuit Breaker State
    # ------------------------------------------------------------------

    def list_blocked_endpoints(self, now: float | None = None) -> set[str]:
        """Return endpoint IDs currently blocked by Retry-After or OPEN/probing circuit breaker."""
        ts = now if now is not None else time.time()
        with self._tx(write=False) as conn:
            rows = self._execute(
                conn,
                """
                SELECT endpoint_id
                FROM endpoint_runtime_state
                WHERE retry_after_until > ?
                   OR (cb_state = 'OPEN' AND cb_open_until > ?)
                   OR (cb_state = 'HALF_OPEN' AND cb_probe_in_flight = 1)
                """,
                (ts, ts),
            ).fetchall()
            return {r["endpoint_id"] for r in rows}

    def try_acquire_endpoint_slot(
        self, endpoint_id: str, now: float | None = None
    ) -> tuple[str, float]:
        """
        Atomically check Retry-After, Circuit Breaker, and Token Bucket for an endpoint.

        Returns `(decision, wait_seconds)` where `decision` is one of:
        - `ALLOWED`
        - `ALLOWED_PROBE`
        - `RETRY_AFTER`
        - `CIRCUIT_OPEN`
        - `PROBE_IN_FLIGHT`
        - `RATE_LIMITED`
        """
        ts = now if now is not None else time.time()
        with self._tx(write=True) as conn:
            ep = self._execute(
                conn,
                "SELECT rate_limit_rps, rate_limit_burst FROM endpoints WHERE endpoint_id = ?",
                (endpoint_id,),
            ).fetchone()
            if ep is None:
                return "CIRCUIT_OPEN", 5.0
            rps = float(ep["rate_limit_rps"])
            burst = float(ep["rate_limit_burst"])

            st = self._execute(
                conn,
                "SELECT * FROM endpoint_runtime_state WHERE endpoint_id = ?"
                + (" FOR UPDATE" if self.is_postgres else ""),
                (endpoint_id,),
            ).fetchone()
            if st is None:
                self._execute(
                    conn,
                    """
                    INSERT INTO endpoint_runtime_state (
                        endpoint_id, tokens, last_refill_ts, retry_after_until,
                        cb_state, cb_failures_json, cb_open_until, cb_probe_in_flight,
                        cb_trip_count, updated_at
                    ) VALUES (?, ?, ?, 0.0, 'CLOSED', '[]', 0.0, 0, 0, ?)
                    """,
                    (endpoint_id, burst, ts, ts),
                )
                tokens = burst
                last_refill = ts
                retry_after = 0.0
                cb_state = "CLOSED"
                cb_open_until = 0.0
                probe_in_flight = 0
            else:
                tokens = float(st["tokens"])
                last_refill = float(st["last_refill_ts"])
                retry_after = float(st["retry_after_until"])
                cb_state = st["cb_state"]
                cb_open_until = float(st["cb_open_until"])
                probe_in_flight = int(st["cb_probe_in_flight"])

            if retry_after > ts:
                return "RETRY_AFTER", retry_after - ts

            is_probe = False
            if cb_state == "OPEN":
                if ts < cb_open_until:
                    return "CIRCUIT_OPEN", cb_open_until - ts
                # Transition OPEN -> HALF_OPEN and claim the single probe slot
                cb_state = "HALF_OPEN"
                probe_in_flight = 1
                is_probe = True
            elif cb_state == "HALF_OPEN":
                if probe_in_flight:
                    return "PROBE_IN_FLIGHT", 0.25
                probe_in_flight = 1
                is_probe = True

            elapsed = max(0.0, ts - last_refill)
            tokens = min(burst, tokens + elapsed * rps)
            if tokens < 1.0:
                wait_sec = (1.0 - tokens) / max(rps, 0.001)
                self._execute(
                    conn,
                    """
                    UPDATE endpoint_runtime_state
                    SET tokens = ?, last_refill_ts = ?, updated_at = ?
                    WHERE endpoint_id = ?
                    """,
                    (tokens, ts, ts, endpoint_id),
                )
                return "RATE_LIMITED", wait_sec

            tokens -= 1.0
            self._execute(
                conn,
                """
                UPDATE endpoint_runtime_state
                SET tokens = ?, last_refill_ts = ?, cb_state = ?,
                    cb_probe_in_flight = ?, updated_at = ?
                WHERE endpoint_id = ?
                """,
                (tokens, ts, cb_state, probe_in_flight, ts, endpoint_id),
            )
            return ("ALLOWED_PROBE" if is_probe else "ALLOWED"), 0.0

    def record_endpoint_success(self, endpoint_id: str, now: float | None = None) -> str:
        ts = now if now is not None else time.time()
        with self._tx(write=True) as conn:
            st = self._execute(
                conn,
                "SELECT cb_state FROM endpoint_runtime_state WHERE endpoint_id = ?",
                (endpoint_id,),
            ).fetchone()
            if st is None:
                return "CLOSED"
            prev_state = st["cb_state"]
            if prev_state in ("HALF_OPEN", "OPEN"):
                self._execute(
                    conn,
                    """
                    UPDATE endpoint_runtime_state
                    SET cb_state = 'CLOSED',
                        cb_failures_json = '[]',
                        cb_open_until = 0.0,
                        cb_probe_in_flight = 0,
                        updated_at = ?
                    WHERE endpoint_id = ?
                    """,
                    (ts, endpoint_id),
                )
                return "CLOSED"
            return "CLOSED"

    def record_endpoint_failure(self, endpoint_id: str, now: float | None = None) -> str:
        ts = now if now is not None else time.time()
        with self._tx(write=True) as conn:
            ep = self._execute(
                conn,
                "SELECT cb_failure_threshold, cb_window_sec, cb_open_sec FROM endpoints WHERE endpoint_id = ?",
                (endpoint_id,),
            ).fetchone()
            if ep is None:
                return "CLOSED"
            threshold = int(ep["cb_failure_threshold"])
            window_sec = float(ep["cb_window_sec"])
            open_sec = float(ep["cb_open_sec"])

            st = self._execute(
                conn,
                "SELECT cb_state, cb_failures_json, cb_trip_count FROM endpoint_runtime_state WHERE endpoint_id = ?",
                (endpoint_id,),
            ).fetchone()
            if st is None:
                return "CLOSED"

            cb_state = st["cb_state"]
            failures: list[float] = json.loads(st["cb_failures_json"] or "[]")
            trip_count = int(st["cb_trip_count"])

            if cb_state == "HALF_OPEN":
                new_state = "OPEN"
                open_until = ts + open_sec
                self._execute(
                    conn,
                    """
                    UPDATE endpoint_runtime_state
                    SET cb_state = 'OPEN',
                        cb_open_until = ?,
                        cb_probe_in_flight = 0,
                        cb_trip_count = ?,
                        updated_at = ?
                    WHERE endpoint_id = ?
                    """,
                    (open_until, trip_count + 1, ts, endpoint_id),
                )
                return new_state

            failures = [f for f in failures if f >= ts - window_sec]
            failures.append(ts)
            if len(failures) >= threshold:
                new_state = "OPEN"
                open_until = ts + open_sec
                self._execute(
                    conn,
                    """
                    UPDATE endpoint_runtime_state
                    SET cb_state = 'OPEN',
                        cb_failures_json = ?,
                        cb_open_until = ?,
                        cb_probe_in_flight = 0,
                        cb_trip_count = ?,
                        updated_at = ?
                    WHERE endpoint_id = ?
                    """,
                    (json.dumps(failures), open_until, trip_count + 1, ts, endpoint_id),
                )
                return new_state

            self._execute(
                conn,
                """
                UPDATE endpoint_runtime_state
                SET cb_failures_json = ?, cb_probe_in_flight = 0, updated_at = ?
                WHERE endpoint_id = ?
                """,
                (json.dumps(failures), ts, endpoint_id),
            )
            return cb_state

    def record_endpoint_retry_after(
        self, endpoint_id: str, delay_sec: float, now: float | None = None
    ) -> float:
        ts = now if now is not None else time.time()
        until = ts + max(0.1, float(delay_sec))
        with self._tx(write=True) as conn:
            self._execute(
                conn,
                """
                UPDATE endpoint_runtime_state
                SET retry_after_until = CASE
                        WHEN retry_after_until > ? THEN retry_after_until
                        ELSE ?
                    END,
                    cb_probe_in_flight = 0,
                    updated_at = ?
                WHERE endpoint_id = ?
                """,
                (until, until, ts, endpoint_id),
            )
            return until

    def release_probe_lock(self, endpoint_id: str, now: float | None = None) -> None:
        ts = now if now is not None else time.time()
        with self._tx(write=True) as conn:
            self._execute(
                conn,
                "UPDATE endpoint_runtime_state SET cb_probe_in_flight = 0, updated_at = ? WHERE endpoint_id = ?",
                (ts, endpoint_id),
            )

    def get_endpoint_runtime_state(self, endpoint_id: str) -> EndpointRuntimeState | None:
        with self._tx(write=False) as conn:
            st = self._execute(
                conn,
                "SELECT * FROM endpoint_runtime_state WHERE endpoint_id = ?",
                (endpoint_id,),
            ).fetchone()
            if st is None:
                return None
            return EndpointRuntimeState(
                endpoint_id=st["endpoint_id"],
                tokens=float(st["tokens"]),
                last_refill_ts=float(st["last_refill_ts"]),
                retry_after_until=float(st["retry_after_until"]),
                cb_state=st["cb_state"],
                cb_failures=json.loads(st["cb_failures_json"] or "[]"),
                cb_open_until=float(st["cb_open_until"]),
                cb_probe_in_flight=bool(st["cb_probe_in_flight"]),
                cb_trip_count=int(st["cb_trip_count"]),
                updated_at=float(st["updated_at"]),
            )

    # ------------------------------------------------------------------
    # Inspection, Metrics & Tenant Diagnostics
    # ------------------------------------------------------------------

    def get_delivery(self, delivery_id: str) -> dict[str, Any] | None:
        with self._tx(write=False) as conn:
            row = self._execute(
                conn, "SELECT * FROM deliveries WHERE delivery_id = ?", (delivery_id,)
            ).fetchone()
            return dict(row) if row else None

    def list_deliveries(
        self,
        tenant_id: str | None = None,
        endpoint_id: str | None = None,
        partition_key: str | None = None,
        status: str | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        clauses = ["1=1"]
        params: list[Any] = []
        if tenant_id:
            clauses.append("tenant_id = ?")
            params.append(tenant_id)
        if endpoint_id:
            clauses.append("endpoint_id = ?")
            params.append(endpoint_id)
        if partition_key:
            clauses.append("partition_key = ?")
            params.append(partition_key)
        if status:
            clauses.append("status = ?")
            params.append(status)
        params.append(limit)
        with self._tx(write=False) as conn:
            rows = self._execute(
                conn,
                f"""
                SELECT * FROM deliveries
                WHERE {' AND '.join(clauses)}
                ORDER BY created_at DESC, seq ASC
                LIMIT ?
                """,
                tuple(params),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_queue_stats(self, now: float | None = None) -> dict[str, Any]:
        ts = now if now is not None else time.time()
        with self._tx(write=False) as conn:
            depth_rows = self._execute(
                conn,
                """
                SELECT tenant_id, status, COUNT(*) AS cnt
                FROM deliveries
                GROUP BY tenant_id, status
                """,
            ).fetchall()
            blocked_rows = self._execute(
                conn,
                """
                SELECT tenant_id, endpoint_id, COUNT(*) AS cnt
                FROM key_streams
                WHERE head_status IN ('RETRY_WAIT', 'IN_FLIGHT')
                  AND next_seq > head_seq + 1
                GROUP BY tenant_id, endpoint_id
                """,
            ).fetchall()
            ep_rows = self._execute(
                conn,
                """
                SELECT e.tenant_id, e.endpoint_id, r.cb_state, r.retry_after_until
                FROM endpoints e
                LEFT JOIN endpoint_runtime_state r ON r.endpoint_id = e.endpoint_id
                """,
            ).fetchall()
            return {
                "depths": [dict(r) for r in depth_rows],
                "blocked_keys": [dict(r) for r in blocked_rows],
                "endpoints": [
                    {
                        "tenant_id": r["tenant_id"],
                        "endpoint_id": r["endpoint_id"],
                        "cb_state": r["cb_state"] or "CLOSED",
                        "retry_after_active": 1 if (r["retry_after_until"] or 0.0) > ts else 0,
                    }
                    for r in ep_rows
                ],
            }

    def get_tenant_diagnostics(
        self, tenant_id: str, now: float | None = None
    ) -> dict[str, Any]:
        """Answer 'Why is tenant X slow right now?' with concrete root-cause breakdown."""
        ts = now if now is not None else time.time()
        with self._tx(write=False) as conn:
            tenant = self._execute(
                conn, "SELECT tenant_id, weight FROM tenants WHERE tenant_id = ?", (tenant_id,)
            ).fetchone()
            if tenant is None:
                raise KeyError(f"Unknown tenant: {tenant_id}")

            status_rows = self._execute(
                conn,
                """
                SELECT status, COUNT(*) AS cnt, MIN(created_at) AS oldest_ts
                FROM deliveries
                WHERE tenant_id = ?
                GROUP BY status
                """,
                (tenant_id,),
            ).fetchall()
            counts = {r["status"]: int(r["cnt"]) for r in status_rows}
            oldest_pending_age_sec = 0.0
            for r in status_rows:
                if r["status"] in ("PENDING", "RETRY_WAIT", "IN_FLIGHT") and r["oldest_ts"]:
                    oldest_pending_age_sec = max(
                        oldest_pending_age_sec, ts - float(r["oldest_ts"])
                    )

            recent_rows = self._execute(
                conn,
                """
                SELECT created_at, first_attempted_at, delivered_at, last_partner_ms
                FROM deliveries
                WHERE tenant_id = ? AND status = 'DELIVERED'
                ORDER BY delivered_at DESC
                LIMIT 500
                """,
                (tenant_id,),
            ).fetchall()

            e2e_list: list[float] = []
            wait_list: list[float] = []
            partner_list: list[float] = []
            for r in recent_rows:
                if r["delivered_at"] is not None:
                    e2e_list.append(max(0.0, float(r["delivered_at"]) - float(r["created_at"])))
                if r["first_attempted_at"] is not None:
                    wait_list.append(
                        max(0.0, float(r["first_attempted_at"]) - float(r["created_at"]))
                    )
                if r["last_partner_ms"] is not None:
                    partner_list.append(float(r["last_partner_ms"]) / 1000.0)

            ep_rows = self._execute(
                conn,
                """
                SELECT e.endpoint_id, e.url, e.rate_limit_rps, e.rate_limit_burst,
                       r.tokens, r.last_refill_ts, r.retry_after_until,
                       r.cb_state, r.cb_open_until, r.cb_trip_count
                FROM endpoints e
                LEFT JOIN endpoint_runtime_state r ON r.endpoint_id = e.endpoint_id
                WHERE e.tenant_id = ?
                ORDER BY e.endpoint_id ASC
                """,
                (tenant_id,),
            ).fetchall()

            blocked_key_rows = self._execute(
                conn,
                """
                SELECT endpoint_id, partition_key, head_seq, next_seq, head_status, head_ready_at
                FROM key_streams
                WHERE tenant_id = ? AND head_status IN ('RETRY_WAIT', 'IN_FLIGHT')
                  AND next_seq > head_seq + 1
                LIMIT 50
                """,
                (tenant_id,),
            ).fetchall()

            other_backlog_rows = self._execute(
                conn,
                """
                SELECT tenant_id, COUNT(*) AS pending_cnt
                FROM deliveries
                WHERE tenant_id != ? AND status IN ('PENDING', 'RETRY_WAIT')
                GROUP BY tenant_id
                ORDER BY pending_cnt DESC
                LIMIT 5
                """,
                (tenant_id,),
            ).fetchall()

            workers = self._execute(
                conn,
                "SELECT worker_id, last_seen_at, draining FROM worker_heartbeats ORDER BY worker_id ASC",
            ).fetchall()

        diagnosis: list[str] = []
        endpoints_report: list[dict[str, Any]] = []
        for ep in ep_rows:
            retry_rem = max(0.0, float(ep["retry_after_until"] or 0.0) - ts)
            cb_state = ep["cb_state"] or "CLOSED"
            cb_rem = max(0.0, float(ep["cb_open_until"] or 0.0) - ts) if cb_state == "OPEN" else 0.0
            elapsed = max(0.0, ts - float(ep["last_refill_ts"] or ts))
            tokens_est = min(
                float(ep["rate_limit_burst"]),
                float(ep["tokens"] or 0.0) + elapsed * float(ep["rate_limit_rps"]),
            )
            ep_info = {
                "endpoint_id": ep["endpoint_id"],
                "url": ep["url"],
                "cb_state": cb_state,
                "cb_open_remaining_sec": round(cb_rem, 2),
                "cb_trip_count": int(ep["cb_trip_count"] or 0),
                "retry_after_remaining_sec": round(retry_rem, 2),
                "tokens_available": round(tokens_est, 2),
                "rate_limit_rps": float(ep["rate_limit_rps"]),
            }
            endpoints_report.append(ep_info)
            if cb_state == "OPEN":
                diagnosis.append(
                    f"Endpoint {ep['endpoint_id']} circuit is OPEN ({cb_rem:.1f}s remaining)"
                )
            elif cb_state == "HALF_OPEN":
                diagnosis.append(f"Endpoint {ep['endpoint_id']} circuit is HALF_OPEN (probing)")
            if retry_rem > 0:
                diagnosis.append(
                    f"Endpoint {ep['endpoint_id']} is in 429 Retry-After cooldown ({retry_rem:.1f}s remaining)"
                )
            if tokens_est < 1.0:
                diagnosis.append(
                    f"Endpoint {ep['endpoint_id']} token bucket depleted ({tokens_est:.2f} tokens, {ep['rate_limit_rps']} rps)"
                )

        if blocked_key_rows:
            diagnosis.append(
                f"{len(blocked_key_rows)} partition key(s) head-of-line blocked behind retrying head event(s)"
            )
        p95_partner = _percentile(partner_list, 0.95)
        if p95_partner is not None and p95_partner >= 1.0:
            diagnosis.append(f"Slow downstream partner HTTP responses (p95={p95_partner:.2f}s)")
        p95_wait = _percentile(wait_list, 0.95)
        if p95_wait is not None and p95_wait >= 1.0:
            diagnosis.append(f"Elevated queue wait before dispatch (p95={p95_wait:.2f}s)")
        if counts.get("DLQ", 0) > 0:
            diagnosis.append(f"{counts['DLQ']} delivery(ies) currently in DLQ")
        active_workers = [w for w in workers if not w["draining"] and float(w["last_seen_at"]) >= ts - self.settings.partition_lease_ttl_sec]
        if not active_workers:
            diagnosis.append("No active healthy workers detected")
        if not diagnosis:
            diagnosis.append("Healthy: no active bottlenecks detected")

        return {
            "tenant_id": tenant_id,
            "weight": int(tenant["weight"]),
            "queue_counts": {
                "PENDING": counts.get("PENDING", 0),
                "RETRY_WAIT": counts.get("RETRY_WAIT", 0),
                "IN_FLIGHT": counts.get("IN_FLIGHT", 0),
                "DELIVERED": counts.get("DELIVERED", 0),
                "DLQ": counts.get("DLQ", 0),
            },
            "oldest_pending_age_sec": round(oldest_pending_age_sec, 3),
            "latency_seconds": {
                "sample_size": len(e2e_list),
                "e2e_p50": _percentile(e2e_list, 0.50),
                "e2e_p95": _percentile(e2e_list, 0.95),
                "queue_wait_p50": _percentile(wait_list, 0.50),
                "queue_wait_p95": _percentile(wait_list, 0.95),
                "partner_http_p50": _percentile(partner_list, 0.50),
                "partner_http_p95": _percentile(partner_list, 0.95),
            },
            "endpoints": endpoints_report,
            "head_of_line_blocked_keys": [dict(r) for r in blocked_key_rows],
            "other_tenant_backlogs": [dict(r) for r in other_backlog_rows],
            "active_workers": [w["worker_id"] for w in active_workers],
            "diagnosis": diagnosis,
        }


def create_store(settings: Settings | None = None) -> SQLStore:
    """Factory creating and initializing a SQLStore from Settings."""
    cfg = settings or Settings.from_env()
    store = SQLStore(cfg.database_url, settings=cfg)
    store.init_schema()
    return store
