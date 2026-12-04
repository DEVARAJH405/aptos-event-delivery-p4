"""Multi-worker ordering and rolling-deploy (SIGTERM mid-flight) integration tests."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from app.config import Settings
from app.storage.sql_store import SQLStore


class _MockWebhookCollector:
    """Thread-safe localhost HTTP receiver recording every delivery in arrival order."""

    def __init__(self, delay_sec: float = 0.0) -> None:
        self.delay_sec = delay_sec
        self.lock = threading.Lock()
        self.received: list[dict] = []
        self._server: ThreadingHTTPServer | None = None
        self.port: int = 0

    def start(self) -> int:
        collector = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                if collector.delay_sec > 0:
                    time.sleep(collector.delay_sec)
                entry = {
                    "delivery_id": self.headers.get("X-Delivery-Id"),
                    "event_id": self.headers.get("X-Event-Id"),
                    "tenant_id": self.headers.get("X-Tenant-Id"),
                    "endpoint_id": self.headers.get("X-Endpoint-Id"),
                    "partition_key": self.headers.get("X-Partition-Key"),
                    "seq": int(self.headers.get("X-Sequence", "0")),
                    "attempt": int(self.headers.get("X-Attempt", "0")),
                    "payload": json.loads(raw.decode("utf-8")),
                    "ts": time.time(),
                }
                with collector.lock:
                    collector.received.append(entry)
                body = b"ok"
                try:
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                except OSError:
                    pass

            def log_message(self, format: str, *args) -> None:
                return

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self._server.server_address[1]
        t = threading.Thread(target=self._server.serve_forever, daemon=True)
        t.start()
        return self.port

    def stop(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None


class TestMultiWorkerAndRollingDeploy(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmpdir.name, "cluster.db")
        self.db_url = f"sqlite:///{self.db_path}"
        self.settings = Settings(database_url=self.db_url)
        self.store = SQLStore(self.db_url, self.settings)
        self.store.init_schema()
        self.procs: list[subprocess.Popen] = []

    def tearDown(self) -> None:
        for p in self.procs:
            if p.poll() is None:
                p.kill()
                p.wait(timeout=5)
        self.store.close()
        self.tmpdir.cleanup()

    def _spawn_worker(
        self, worker_id: str, metrics_port: int, extra_env: dict[str, str] | None = None
    ) -> subprocess.Popen:
        env = os.environ.copy()
        env["DATABASE_URL"] = self.db_url
        env["WORKER_ID"] = worker_id
        env["POLL_INTERVAL_SEC"] = "0.02"
        env["REBALANCE_INTERVAL_SEC"] = "0.1"
        env["PARTITION_LEASE_TTL_SEC"] = "3.0"
        env["DELIVERY_LEASE_TTL_SEC"] = "4.0"
        env["DRAIN_TIMEOUT_SEC"] = "5.0"
        env["WORKER_MAX_CONCURRENCY"] = "32"
        env["ENDPOINT_MAX_IN_FLIGHT"] = "24"
        env["DEFAULT_RATE_LIMIT_RPS"] = "1000"
        env["DEFAULT_RATE_LIMIT_BURST"] = "1000"
        if extra_env:
            env.update(extra_env)

        repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        kwargs: dict = {
            "cwd": repo_root,
            "env": env,
            "stdout": subprocess.DEVNULL,
            "stderr": subprocess.DEVNULL,
        }
        if os.name == "nt":
            kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
        proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "app.main",
                "worker",
                "--worker-id",
                worker_id,
                "--port",
                str(metrics_port),
                "--no-http",
            ],
            **kwargs,
        )
        self.procs.append(proc)
        return proc

    @staticmethod
    def _graceful_stop(proc: subprocess.Popen, timeout: float = 10.0) -> None:
        if proc.poll() is not None:
            return
        if os.name == "nt":
            proc.send_signal(signal.CTRL_BREAK_EVENT)
        else:
            proc.send_signal(signal.SIGTERM)
        proc.wait(timeout=timeout)

    def test_two_workers_preserve_per_key_order(self) -> None:
        collector = _MockWebhookCollector(delay_sec=0.01)
        port = collector.start()
        try:
            self.store.register_endpoint(
                "ep-multi",
                "tenant-1",
                f"http://127.0.0.1:{port}/webhook",
                rate_limit_rps=5000.0,
                rate_limit_burst=5000.0,
            )
            num_keys = 20
            per_key = 8
            events = []
            for seq_idx in range(per_key):
                for k in range(num_keys):
                    events.append(
                        {
                            "partition_key": f"order-{k}",
                            "payload": {"k": k, "step": seq_idx},
                        }
                    )
            self.store.ingest_events_batch("tenant-1", events)

            w1 = self._spawn_worker("w1", 9201)
            w2 = self._spawn_worker("w2", 9202)

            total_expected = num_keys * per_key
            deadline = time.time() + 25.0
            while time.time() < deadline:
                with collector.lock:
                    if len(collector.received) >= total_expected:
                        break
                time.sleep(0.05)

            self._graceful_stop(w1)
            self._graceful_stop(w2)

            with collector.lock:
                received = list(collector.received)

            self.assertEqual(len(received), total_expected)
            by_key: dict[str, list[int]] = {}
            for item in received:
                by_key.setdefault(item["partition_key"], []).append(item["payload"]["step"])
            self.assertEqual(len(by_key), num_keys)
            for k, steps in by_key.items():
                self.assertEqual(steps, list(range(per_key)), f"Out-of-order for {k}: {steps}")
        finally:
            collector.stop()

    def test_rolling_deploy_mid_traffic_zero_loss_same_delivery_id(self) -> None:
        """
        Worked example:
        Worker W1 receives graceful shutdown (SIGTERM / CTRL_BREAK) while delivering ~20 events.
        W1 stops taking new work, drains in-flight events, acknowledges only delivered ones,
        hands partitions over, and exits. W2/W3 take over at the exact offset.
        Zero events lost; any duplicate carries the same delivery_id; order preserved.
        """
        collector = _MockWebhookCollector(delay_sec=0.12)
        port = collector.start()
        try:
            self.store.register_endpoint(
                "ep-roll",
                "tenant-1",
                f"http://127.0.0.1:{port}/webhook",
                rate_limit_rps=5000.0,
                rate_limit_burst=5000.0,
            )
            num_keys = 25
            per_key = 4
            batch = []
            for step in range(per_key):
                for k in range(num_keys):
                    batch.append(
                        {"partition_key": f"order-{k}", "payload": {"k": k, "step": step}}
                    )
            ingest_res = self.store.ingest_events_batch("tenant-1", batch)
            expected_delivery_ids = {
                r["deliveries"][0]["delivery_id"] for r in ingest_res["results"]
            }
            total_expected = num_keys * per_key

            w1 = self._spawn_worker("w1", 9211)
            w2 = self._spawn_worker("w2", 9212)

            deadline = time.time() + 10.0
            while time.time() < deadline:
                with collector.lock:
                    cnt = len(collector.received)
                if cnt >= 12:
                    break
                time.sleep(0.05)

            # Trigger rolling deploy: gracefully stop W1 mid-traffic!
            self._graceful_stop(w1, timeout=12.0)

            # Spawn replacement worker W3 while W2 keeps running
            w3 = self._spawn_worker("w3", 9213)

            deadline = time.time() + 30.0
            while time.time() < deadline:
                with collector.lock:
                    unique_ids = {r["delivery_id"] for r in collector.received}
                    if len(unique_ids) >= total_expected:
                        break
                time.sleep(0.05)

            self._graceful_stop(w2)
            self._graceful_stop(w3)

            with collector.lock:
                received = list(collector.received)

            received_ids = {r["delivery_id"] for r in received}
            self.assertEqual(
                received_ids,
                expected_delivery_ids,
                f"Missing deliveries: {len(expected_delivery_ids - received_ids)}",
            )

            # Check per-key ordering (deduped by delivery_id in case of at-least-once overlap)
            by_key: dict[str, list[int]] = {}
            seen_dids: set[str] = set()
            for r in received:
                if r["delivery_id"] in seen_dids:
                    continue
                seen_dids.add(r["delivery_id"])
                by_key.setdefault(r["partition_key"], []).append(r["payload"]["step"])
            for k, steps in by_key.items():
                self.assertEqual(steps, list(range(per_key)), f"Out-of-order {k}: {steps}")
        finally:
            collector.stop()

    def test_abrupt_worker_kill_recovers_via_lease_expiry(self) -> None:
        """Even if a worker is abruptly killed (SIGKILL), expired leases recover with same delivery_id."""
        collector = _MockWebhookCollector(delay_sec=0.15)
        port = collector.start()
        try:
            self.store.register_endpoint(
                "ep-kill",
                "tenant-1",
                f"http://127.0.0.1:{port}/webhook",
                rate_limit_rps=5000.0,
                rate_limit_burst=5000.0,
            )
            batch = [
                {"partition_key": f"order-{k}", "payload": {"k": k, "step": step}}
                for step in range(3)
                for k in range(15)
            ]
            ingest_res = self.store.ingest_events_batch("tenant-1", batch)
            expected_ids = {r["deliveries"][0]["delivery_id"] for r in ingest_res["results"]}

            fast_lease = {"PARTITION_LEASE_TTL_SEC": "1.5", "DELIVERY_LEASE_TTL_SEC": "1.5"}
            w1 = self._spawn_worker("w1", 9221, extra_env=fast_lease)
            w2 = self._spawn_worker("w2", 9222, extra_env=fast_lease)

            deadline = time.time() + 10.0
            while time.time() < deadline:
                with collector.lock:
                    if len(collector.received) >= 8:
                        break
                time.sleep(0.05)

            # Abrupt SIGKILL on W1!
            w1.kill()
            w1.wait(timeout=5)

            deadline = time.time() + 25.0
            while time.time() < deadline:
                with collector.lock:
                    if len({r["delivery_id"] for r in collector.received}) >= len(expected_ids):
                        break
                time.sleep(0.05)

            self._graceful_stop(w2)
            with collector.lock:
                received = list(collector.received)

            self.assertEqual({r["delivery_id"] for r in received}, expected_ids)
        finally:
            collector.stop()


if __name__ == "__main__":
    unittest.main()
