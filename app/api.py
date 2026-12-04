"""HTTP Control Plane, Event Ingestion, DLQ, Diagnostics, and Metrics API."""

from __future__ import annotations

import logging
import time
from typing import Any

from flask import Flask, Response, jsonify, request

from app.config import Settings
from app.logging_utils import configure_logging
from app.metrics import CB_STATE_TO_NUM, DeliveryMetrics
from app.storage.sql_store import SQLStore, create_store
from app.wakeup import WakeupBus

logger = logging.getLogger(__name__)


def create_app(
    store: SQLStore | None = None,
    settings: Settings | None = None,
    metrics: DeliveryMetrics | None = None,
) -> Flask:
    """Create and configure the Flask API application."""
    cfg = settings or Settings.from_env()
    db = store or create_store(cfg)
    prom = metrics or DeliveryMetrics()
    wakeup = WakeupBus(cfg.redis_url)

    app = Flask(__name__)
    app.config["STORE"] = db
    app.config["SETTINGS"] = cfg
    app.config["METRICS"] = prom

    def _sync_metrics() -> None:
        now = time.time()
        stats = db.get_queue_stats(now=now)
        seen_depths: dict[tuple[str, str], int] = {}
        tenants: set[str] = set()
        for row in stats["depths"]:
            tid = row["tenant_id"]
            tenants.add(tid)
            seen_depths[(tid, row["status"])] = int(row["cnt"])
        for ep in stats["endpoints"]:
            tenants.add(ep["tenant_id"])
        for tid in tenants:
            for st in ("PENDING", "RETRY_WAIT", "IN_FLIGHT", "DELIVERED", "DLQ"):
                prom.queue_depth.labels(tenant_id=tid, status=st).set(
                    seen_depths.get((tid, st), 0)
                )
        blocked_map = {
            (r["tenant_id"], r["endpoint_id"]): int(r["cnt"])
            for r in stats["blocked_keys"]
        }
        for ep in stats["endpoints"]:
            tid = ep["tenant_id"]
            eid = ep["endpoint_id"]
            prom.blocked_keys.labels(tenant_id=tid, endpoint_id=eid).set(
                blocked_map.get((tid, eid), 0)
            )
            prom.circuit_state.labels(tenant_id=tid, endpoint_id=eid).set(
                CB_STATE_TO_NUM.get(ep["cb_state"], 0)
            )
            prom.retry_after_active.labels(tenant_id=tid, endpoint_id=eid).set(
                ep["retry_after_active"]
            )

    @app.get("/healthz")
    def healthz() -> tuple[Response, int]:
        return jsonify({"status": "ok"}), 200

    @app.get("/readyz")
    def readyz() -> tuple[Response, int]:
        try:
            db.list_tenants()
            return jsonify({"ready": True}), 200
        except Exception as exc:
            return jsonify({"ready": False, "error": str(exc)}), 503

    @app.get("/metrics")
    def metrics_endpoint() -> Response:
        _sync_metrics()
        return Response(
            prom.render(),
            status=200,
            mimetype="text/plain; version=0.0.4; charset=utf-8",
        )

    @app.post("/v1/tenants")
    def upsert_tenant() -> tuple[Response, int]:
        body = request.get_json(force=True, silent=True) or {}
        tenant_id = body.get("tenant_id")
        if not tenant_id:
            return jsonify({"error": "tenant_id is required"}), 400
        weight = int(body.get("weight", 1))
        rec = db.upsert_tenant(tenant_id=str(tenant_id), weight=weight)
        return (
            jsonify(
                {
                    "tenant_id": rec.tenant_id,
                    "weight": rec.weight,
                    "created_at": rec.created_at,
                }
            ),
            200,
        )

    @app.get("/v1/tenants")
    def list_tenants() -> tuple[Response, int]:
        items = db.list_tenants()
        return (
            jsonify(
                {
                    "tenants": [
                        {
                            "tenant_id": t.tenant_id,
                            "weight": t.weight,
                            "created_at": t.created_at,
                        }
                        for t in items
                    ]
                }
            ),
            200,
        )

    @app.post("/v1/endpoints")
    def register_endpoint() -> tuple[Response, int]:
        body = request.get_json(force=True, silent=True) or {}
        endpoint_id = body.get("endpoint_id")
        tenant_id = body.get("tenant_id")
        url = body.get("url")
        if not endpoint_id or not tenant_id or not url:
            return jsonify({"error": "endpoint_id, tenant_id, and url are required"}), 400

        ep, key = db.register_endpoint(
            endpoint_id=str(endpoint_id),
            tenant_id=str(tenant_id),
            url=str(url),
            rate_limit_rps=body.get("rate_limit_rps"),
            rate_limit_burst=body.get("rate_limit_burst"),
            cb_failure_threshold=body.get("cb_failure_threshold"),
            cb_window_sec=body.get("cb_window_sec"),
            cb_open_sec=body.get("cb_open_sec"),
            max_attempts=body.get("max_attempts"),
            signing_secret=body.get("signing_secret"),
            active=bool(body.get("active", True)),
        )
        return (
            jsonify(
                {
                    "endpoint": {
                        "endpoint_id": ep.endpoint_id,
                        "tenant_id": ep.tenant_id,
                        "url": ep.url,
                        "active": ep.active,
                        "rate_limit_rps": ep.rate_limit_rps,
                        "rate_limit_burst": ep.rate_limit_burst,
                        "cb_failure_threshold": ep.cb_failure_threshold,
                        "cb_window_sec": ep.cb_window_sec,
                        "cb_open_sec": ep.cb_open_sec,
                        "max_attempts": ep.max_attempts,
                    },
                    "signing_key": {
                        "version": key.version,
                        "secret": key.secret,
                        "status": key.status,
                    },
                }
            ),
            201,
        )

    @app.get("/v1/endpoints")
    def list_endpoints() -> tuple[Response, int]:
        tenant_id = request.args.get("tenant_id")
        eps = db.list_endpoints(tenant_id=tenant_id)
        return (
            jsonify(
                {
                    "endpoints": [
                        {
                            "endpoint_id": ep.endpoint_id,
                            "tenant_id": ep.tenant_id,
                            "url": ep.url,
                            "active": ep.active,
                            "rate_limit_rps": ep.rate_limit_rps,
                            "rate_limit_burst": ep.rate_limit_burst,
                            "cb_failure_threshold": ep.cb_failure_threshold,
                            "cb_window_sec": ep.cb_window_sec,
                            "cb_open_sec": ep.cb_open_sec,
                            "max_attempts": ep.max_attempts,
                        }
                        for ep in eps
                    ]
                }
            ),
            200,
        )

    @app.get("/v1/endpoints/<endpoint_id>/keys")
    def list_endpoint_keys(endpoint_id: str) -> tuple[Response, int]:
        keys = db.list_keys(endpoint_id)
        return (
            jsonify(
                {
                    "endpoint_id": endpoint_id,
                    "keys": [
                        {
                            "version": k.version,
                            "secret": k.secret,
                            "status": k.status,
                            "created_at": k.created_at,
                            "revoked_at": k.revoked_at,
                        }
                        for k in keys
                    ],
                }
            ),
            200,
        )

    @app.post("/v1/endpoints/<endpoint_id>/keys/rotate")
    def rotate_endpoint_key(endpoint_id: str) -> tuple[Response, int]:
        body = request.get_json(force=True, silent=True) or {}
        try:
            keys = db.rotate_endpoint_key(
                endpoint_id,
                new_version=body.get("version"),
                secret=body.get("secret"),
            )
        except KeyError as exc:
            return jsonify({"error": str(exc)}), 404
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400
        return (
            jsonify(
                {
                    "endpoint_id": endpoint_id,
                    "keys": [
                        {
                            "version": k.version,
                            "secret": k.secret,
                            "status": k.status,
                            "created_at": k.created_at,
                        }
                        for k in keys
                    ],
                }
            ),
            200,
        )

    @app.post("/v1/endpoints/<endpoint_id>/keys/<version>/revoke")
    def revoke_endpoint_key(endpoint_id: str, version: str) -> tuple[Response, int]:
        try:
            keys = db.revoke_endpoint_key(endpoint_id, version)
        except KeyError as exc:
            return jsonify({"error": str(exc)}), 404
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400
        return (
            jsonify(
                {
                    "endpoint_id": endpoint_id,
                    "keys": [
                        {
                            "version": k.version,
                            "status": k.status,
                            "revoked_at": k.revoked_at,
                        }
                        for k in keys
                    ],
                }
            ),
            200,
        )

    @app.post("/v1/tenants/<tenant_id>/keys/rotate")
    def rotate_tenant_keys(tenant_id: str) -> tuple[Response, int]:
        rotated = db.rotate_tenant_keys(tenant_id)
        return (
            jsonify(
                {
                    "tenant_id": tenant_id,
                    "endpoints": {
                        eid: [
                            {
                                "version": k.version,
                                "secret": k.secret,
                                "status": k.status,
                            }
                            for k in klist
                        ]
                        for eid, klist in rotated.items()
                    },
                }
            ),
            200,
        )

    @app.post("/v1/events")
    def ingest_event() -> tuple[Response, int]:
        body = request.get_json(force=True, silent=True) or {}
        tenant_id = body.get("tenant_id")
        partition_key = body.get("partition_key")
        if not tenant_id or not partition_key:
            return jsonify({"error": "tenant_id and partition_key are required"}), 400
        try:
            res = db.ingest_event(
                tenant_id=str(tenant_id),
                partition_key=str(partition_key),
                payload=body.get("payload", {}),
                event_type=str(body.get("event_type", "event")),
                event_id=body.get("event_id"),
                idempotency_key=body.get("idempotency_key"),
            )
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400
        if not res["duplicate"]:
            prom.events_accepted.labels(tenant_id=str(tenant_id)).inc()
            wakeup.notify(str(tenant_id))
        return jsonify(res), 202

    @app.post("/v1/events/batch")
    def ingest_events_batch() -> tuple[Response, int]:
        body = request.get_json(force=True, silent=True) or {}
        tenant_id = body.get("tenant_id")
        events = body.get("events")
        if not tenant_id or not isinstance(events, list) or not events:
            return jsonify({"error": "tenant_id and non-empty events list are required"}), 400
        try:
            res = db.ingest_events_batch(tenant_id=str(tenant_id), events=events)
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400
        if res["accepted"] > 0:
            prom.events_accepted.labels(tenant_id=str(tenant_id)).inc(res["accepted"])
            wakeup.notify(str(tenant_id))
        return jsonify(res), 202

    @app.get("/v1/deliveries")
    def list_deliveries() -> tuple[Response, int]:
        items = db.list_deliveries(
            tenant_id=request.args.get("tenant_id"),
            endpoint_id=request.args.get("endpoint_id"),
            partition_key=request.args.get("partition_key"),
            status=request.args.get("status"),
            limit=int(request.args.get("limit", "200")),
        )
        return jsonify({"deliveries": items}), 200

    @app.get("/v1/deliveries/<delivery_id>")
    def get_delivery(delivery_id: str) -> tuple[Response, int]:
        item = db.get_delivery(delivery_id)
        if item is None:
            return jsonify({"error": "Not found"}), 404
        return jsonify(item), 200

    @app.get("/v1/dlq")
    def list_dlq() -> tuple[Response, int]:
        items = db.list_dlq(
            tenant_id=request.args.get("tenant_id"),
            endpoint_id=request.args.get("endpoint_id"),
            partition_key=request.args.get("partition_key"),
            limit=int(request.args.get("limit", "200")),
        )
        return jsonify({"dlq": items}), 200

    @app.post("/v1/dlq/replay")
    def replay_dlq() -> tuple[Response, int]:
        body = request.get_json(force=True, silent=True) or {}
        res = db.replay_dlq(
            tenant_id=body.get("tenant_id"),
            endpoint_id=body.get("endpoint_id"),
            partition_key=body.get("partition_key"),
            dlq_batch_id=body.get("dlq_batch_id"),
        )
        return jsonify(res), 200

    @app.get("/v1/diagnostics/tenants/<tenant_id>")
    def tenant_diagnostics(tenant_id: str) -> tuple[Response, int]:
        try:
            report = db.get_tenant_diagnostics(tenant_id)
        except KeyError as exc:
            return jsonify({"error": str(exc)}), 404
        return jsonify(report), 200

    return app


def create_wsgi_app() -> Flask:
    """WSGI entrypoint for gunicorn in production containers."""
    configure_logging()
    return create_app()
