"""Mock partner HTTP servers simulating healthy, slow, flapping, and 429 endpoints."""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import random
import threading
import time
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any


def verify_hmac_header(
    sig_header: str,
    ts_header: str,
    body: bytes,
    trusted_secrets: dict[str, str],
) -> tuple[bool, str | None]:
    """Independent partner-side HMAC-SHA256 verifier (no imports from app/)."""
    if not sig_header or not ts_header:
        return False, None
    parsed: dict[str, str] = {}
    for part in sig_header.split(","):
        part = part.strip()
        if "=" in part:
            k, v = part.split("=", 1)
            parsed[k.strip()] = v.strip()
    prefix = f"{ts_header}.".encode("utf-8")
    for ver, secret in trusted_secrets.items():
        got = parsed.get(ver)
        if not got:
            continue
        expected = hmac.new(secret.encode("utf-8"), prefix + body, hashlib.sha256).hexdigest()
        if hmac.compare_digest(got, expected):
            return True, ver
    return False, None


@dataclass
class PartnerBehavior:
    mode: str = "healthy"  # healthy | slow | flapping | ratelimited | down
    delay_sec: float = 0.0
    fail_rate: float = 0.0
    retry_after_sec: float = 5.0
    rate_limit_every_n: int = 0
    rate_limit_once: bool = False
    rate_limit_burst_window_sec: float = 0.15
    trusted_secrets: dict[str, str] = field(default_factory=dict)
    require_signature: bool = False
    _req_counter: int = 0
    _rate_limited_until: float | None = None
    _rate_limited_done: bool = False


class MockPartnerRegistry:
    """Thread-safe state store for mock partner endpoints and received deliveries."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.behaviors: dict[str, PartnerBehavior] = {
            "/healthy": PartnerBehavior(mode="healthy"),
            "/slow": PartnerBehavior(mode="slow", delay_sec=10.0),
            "/flapping": PartnerBehavior(mode="flapping", fail_rate=0.40),
            "/ratelimited": PartnerBehavior(
                mode="ratelimited", retry_after_sec=3.0, rate_limit_once=True
            ),
            "/down": PartnerBehavior(mode="down"),
        }
        self.deliveries: list[dict[str, Any]] = []
        self.request_log: list[dict[str, Any]] = []
        self._rng = random.Random(42)

    def configure(self, path: str, cfg: dict[str, Any]) -> None:
        with self.lock:
            b = self.behaviors.get(path, PartnerBehavior())
            if "mode" in cfg:
                b.mode = str(cfg["mode"])
            if "delay_sec" in cfg:
                b.delay_sec = float(cfg["delay_sec"])
            if "fail_rate" in cfg:
                b.fail_rate = float(cfg["fail_rate"])
            if "retry_after_sec" in cfg:
                b.retry_after_sec = float(cfg["retry_after_sec"])
            if "rate_limit_every_n" in cfg:
                b.rate_limit_every_n = int(cfg["rate_limit_every_n"])
            if "rate_limit_once" in cfg:
                b.rate_limit_once = bool(cfg["rate_limit_once"])
                b._rate_limited_done = False
            if "trusted_secrets" in cfg:
                b.trusted_secrets = dict(cfg["trusted_secrets"])
            if "require_signature" in cfg:
                b.require_signature = bool(cfg["require_signature"])
            b._req_counter = 0
            self.behaviors[path] = b

    def reset(self) -> None:
        with self.lock:
            self.deliveries.clear()
            self.request_log.clear()
            for b in self.behaviors.values():
                b._req_counter = 0
                b._rate_limited_done = False

    def handle_webhook(
        self, path: str, headers: dict[str, str], raw_body: bytes
    ) -> tuple[int, dict[str, str], bytes]:
        arrival_ts = time.time()
        delay = 0.0
        resp_status = 200
        resp_headers: dict[str, str] = {}

        with self.lock:
            b = self.behaviors.get(path) or PartnerBehavior(mode="healthy")
            b._req_counter += 1
            req_num = b._req_counter

            sig_valid = True
            matched_key = None
            if b.trusted_secrets:
                sig_valid, matched_key = verify_hmac_header(
                    headers.get("X-Signature", ""),
                    headers.get("X-Signature-Timestamp", ""),
                    raw_body,
                    b.trusted_secrets,
                )

            if b.require_signature and not sig_valid:
                resp_status = 401
            elif b.mode == "down":
                resp_status = 500
            elif b.mode == "slow":
                delay = b.delay_sec
                resp_status = 200
            elif b.mode == "flapping":
                if self._rng.random() < b.fail_rate:
                    resp_status = 500
                else:
                    resp_status = 200
            elif b.mode == "ratelimited":
                if b.rate_limit_once:
                    if not b._rate_limited_done:
                        b._rate_limited_done = True
                        b._rate_limited_until = arrival_ts + b.rate_limit_burst_window_sec
                        resp_status = 429
                        resp_headers["Retry-After"] = str(b.retry_after_sec)
                    elif b._rate_limited_until is not None and arrival_ts <= b._rate_limited_until:
                        resp_status = 429
                        resp_headers["Retry-After"] = str(b.retry_after_sec)
                    else:
                        resp_status = 200
                elif b.rate_limit_every_n > 0 and req_num % b.rate_limit_every_n == 1:
                    resp_status = 429
                    resp_headers["Retry-After"] = str(b.retry_after_sec)
                else:
                    resp_status = 200

            self.request_log.append(
                {
                    "path": path,
                    "ts": arrival_ts,
                    "status": resp_status,
                    "delivery_id": headers.get("X-Delivery-Id"),
                    "endpoint_id": headers.get("X-Endpoint-Id"),
                    "tenant_id": headers.get("X-Tenant-Id"),
                    "partition_key": headers.get("X-Partition-Key"),
                    "seq": int(headers.get("X-Sequence", "0") or 0),
                    "sig_valid": sig_valid,
                    "matched_key": matched_key,
                }
            )

        if delay > 0:
            time.sleep(delay)

        done_ts = time.time()
        if 200 <= resp_status < 300:
            payload = json.loads(raw_body.decode("utf-8")) if raw_body else {}
            with self.lock:
                self.deliveries.append(
                    {
                        "path": path,
                        "arrival_ts": arrival_ts,
                        "delivered_ts": done_ts,
                        "delivery_id": headers.get("X-Delivery-Id"),
                        "event_id": headers.get("X-Event-Id"),
                        "tenant_id": headers.get("X-Tenant-Id"),
                        "endpoint_id": headers.get("X-Endpoint-Id"),
                        "partition_key": headers.get("X-Partition-Key"),
                        "seq": int(headers.get("X-Sequence", "0") or 0),
                        "attempt": int(headers.get("X-Attempt", "0") or 0),
                        "signature_header": headers.get("X-Signature", ""),
                        "sig_valid": sig_valid,
                        "matched_key": matched_key,
                        "payload": payload,
                    }
                )
            return resp_status, resp_headers, b"ok"

        return resp_status, resp_headers, f"simulated {resp_status}".encode("utf-8")


class MockPartnerServer:
    """HTTP server wrapping MockPartnerRegistry."""

    def __init__(self, host: str = "127.0.0.1", port: int = 0) -> None:
        self.host = host
        self.port = port
        self.registry = MockPartnerRegistry()
        self._server: ThreadingHTTPServer | None = None

    def start(self) -> int:
        registry = self.registry

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_GET(self) -> None:  # noqa: N802
                if self.path == "/healthz":
                    self._send_json(200, {"status": "ok"})
                elif self.path == "/_admin/stats":
                    with registry.lock:
                        data = {
                            "deliveries_count": len(registry.deliveries),
                            "requests_count": len(registry.request_log),
                        }
                    self._send_json(200, data)
                elif self.path == "/_admin/deliveries":
                    with registry.lock:
                        data = {
                            "deliveries": list(registry.deliveries),
                            "request_log": list(registry.request_log),
                        }
                    self._send_json(200, data)
                else:
                    self._send_json(404, {"error": "not found"})

            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)

                if self.path == "/_admin/reset":
                    registry.reset()
                    self._send_json(200, {"reset": True})
                    return
                if self.path == "/_admin/config":
                    cfg = json.loads(raw.decode("utf-8"))
                    target_path = cfg.get("path", "/healthy")
                    registry.configure(target_path, cfg)
                    self._send_json(200, {"configured": target_path})
                    return

                hdrs = {k: v for k, v in self.headers.items()}
                status, extra_hdrs, resp_body = registry.handle_webhook(self.path, hdrs, raw)
                try:
                    self.send_response(status)
                    self.send_header("Content-Length", str(len(resp_body)))
                    for hk, hv in extra_hdrs.items():
                        self.send_header(hk, hv)
                    self.end_headers()
                    self.wfile.write(resp_body)
                except OSError:
                    pass

            def _send_json(self, code: int, obj: Any) -> None:
                body = json.dumps(obj).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args: Any) -> None:
                return

        self._server = ThreadingHTTPServer((self.host, self.port), Handler)
        self.port = self._server.server_address[1]
        thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        thread.start()
        return self.port

    def serve_forever(self) -> None:
        if self._server is None:
            self.start()
        assert self._server is not None
        try:
            while True:
                time.sleep(1.0)
        except KeyboardInterrupt:
            self.stop()

    def stop(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None


def main() -> None:
    parser = argparse.ArgumentParser(description="Mock partner HTTP server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=9000)
    args = parser.parse_args()
    srv = MockPartnerServer(host=args.host, port=args.port)
    port = srv.start()
    print(f"MockPartnerServer listening on {args.host}:{port}", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
