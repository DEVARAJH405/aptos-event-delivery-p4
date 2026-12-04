"""End-to-end verification harness running live API, 2+ workers, and mock partners."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import tempfile
import time
from typing import Any

import httpx

from harness.checker import (
    CheckResult,
    check_p95_latency,
    check_per_key_ordering,
    check_retry_after_compliance,
    check_signatures,
    check_zero_loss_and_delivery_ids,
)
from harness.generator import LoadGenerator
from harness.mock_partners import MockPartnerServer


def _graceful_stop(proc: subprocess.Popen, timeout: float = 12.0) -> None:
    if proc.poll() is not None:
        return
    if os.name == "nt":
        proc.send_signal(signal.CTRL_BREAK_EVENT)
    else:
        proc.send_signal(signal.SIGTERM)
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def _wait_http_ok(url: str, timeout: float = 15.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            r = httpx.get(url, timeout=2.0)
            if r.status_code == 200:
                return
        except Exception:
            pass
        time.sleep(0.1)
    raise RuntimeError(f"Service did not become ready at {url}")


def main() -> int:
    tmpdir = tempfile.TemporaryDirectory()
    db_path = os.path.join(tmpdir.name, "harness.db")
    db_url = f"sqlite:///{db_path}"
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

    partner = MockPartnerServer(host="127.0.0.1", port=0)
    partner_port = partner.start()
    partner_base = f"http://127.0.0.1:{partner_port}"
    api_port = 18080
    api_base = f"http://127.0.0.1:{api_port}"

    base_env = os.environ.copy()
    base_env.update(
        {
            "DATABASE_URL": db_url,
            "API_HOST": "127.0.0.1",
            "API_PORT": str(api_port),
            "POLL_INTERVAL_SEC": "0.02",
            "REBALANCE_INTERVAL_SEC": "0.2",
            "PARTITION_LEASE_TTL_SEC": "4.0",
            "DELIVERY_LEASE_TTL_SEC": "6.0",
            "DRAIN_TIMEOUT_SEC": "8.0",
            "WORKER_MAX_CONCURRENCY": "64",
            "ENDPOINT_MAX_IN_FLIGHT": "32",
            "BASE_BACKOFF_SEC": "0.05",
            "MAX_BACKOFF_SEC": "0.2",
            "DEFAULT_RATE_LIMIT_RPS": "2000",
            "DEFAULT_RATE_LIMIT_BURST": "2000",
        }
    )

    spawn_kwargs: dict[str, Any] = {
        "cwd": repo_root,
        "env": base_env,
        "stdout": subprocess.DEVNULL,
        "stderr": subprocess.DEVNULL,
    }
    if os.name == "nt":
        spawn_kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP

    procs: list[subprocess.Popen] = []
    results: list[CheckResult] = []
    gen: LoadGenerator | None = None

    try:
        api_proc = subprocess.Popen(
            [sys.executable, "-m", "app.main", "api", "--port", str(api_port)],
            **spawn_kwargs,
        )
        procs.append(api_proc)
        _wait_http_ok(f"{api_base}/readyz")

        w1 = subprocess.Popen(
            [sys.executable, "-m", "app.main", "worker", "--worker-id", "w1", "--port", "19101"],
            **spawn_kwargs,
        )
        w2 = subprocess.Popen(
            [sys.executable, "-m", "app.main", "worker", "--worker-id", "w2", "--port", "19102"],
            **spawn_kwargs,
        )
        procs.extend([w1, w2])
        _wait_http_ok("http://127.0.0.1:19101/readyz")
        _wait_http_ok("http://127.0.0.1:19102/readyz")

        gen = LoadGenerator(api_base)

        # ------------------------------------------------------------------
        # Scenario 1: Mixed partners (healthy, slow 10s, flapping 40%, 429)
        # ------------------------------------------------------------------
        print("[1/6] Running mixed-partner ordering & resilience scenario...", flush=True)
        gen.create_tenant("t-mix", weight=1)
        k_healthy = gen.register_endpoint(
            endpoint_id="ep-healthy",
            tenant_id="t-mix",
            url=f"{partner_base}/healthy",
            signing_secret="sec-h-v1",
        )["signing_key"]["secret"]
        k_slow = gen.register_endpoint(
            endpoint_id="ep-slow",
            tenant_id="t-mix",
            url=f"{partner_base}/slow",
            signing_secret="sec-s-v1",
        )["signing_key"]["secret"]
        k_flap = gen.register_endpoint(
            endpoint_id="ep-flap",
            tenant_id="t-mix",
            url=f"{partner_base}/flapping",
            cb_failure_threshold=50,  # test 40% flapping retries without premature DLQ
            max_attempts=15,
            signing_secret="sec-f-v1",
        )["signing_key"]["secret"]
        k_rl = gen.register_endpoint(
            endpoint_id="ep-rl",
            tenant_id="t-mix",
            url=f"{partner_base}/ratelimited",
            signing_secret="sec-r-v1",
        )["signing_key"]["secret"]

        partner.registry.configure(
            "/healthy", {"mode": "healthy", "trusted_secrets": {"v1": k_healthy}, "require_signature": True}
        )
        partner.registry.configure(
            "/slow", {"mode": "slow", "delay_sec": 10.0, "trusted_secrets": {"v1": k_slow}, "require_signature": True}
        )
        partner.registry.configure(
            "/flapping", {"mode": "flapping", "fail_rate": 0.40, "trusted_secrets": {"v1": k_flap}, "require_signature": True}
        )
        partner.registry.configure(
            "/ratelimited", {"mode": "ratelimited", "retry_after_sec": 2.0, "rate_limit_once": True, "trusted_secrets": {"v1": k_rl}, "require_signature": True}
        )

        stream_res = gen.generate_ordered_streams("t-mix", num_keys=4, steps=["created", "paid", "shipped"])
        expected_mix_ids = {
            d["delivery_id"]
            for r in stream_res["results"]
            for d in r["deliveries"]
        }

        deadline = time.time() + 45.0
        while time.time() < deadline:
            with partner.registry.lock:
                got_ids = {d["delivery_id"] for d in partner.registry.deliveries if d["tenant_id"] == "t-mix"}
            if got_ids >= expected_mix_ids:
                break
            time.sleep(0.2)

        with partner.registry.lock:
            mix_deliveries = [d for d in partner.registry.deliveries if d["tenant_id"] == "t-mix"]
            mix_reqs = list(partner.registry.request_log)

        results.append(check_per_key_ordering(mix_deliveries))
        results.append(check_zero_loss_and_delivery_ids(expected_mix_ids, mix_deliveries))
        results.append(check_signatures(mix_deliveries))
        results.append(check_retry_after_compliance(mix_reqs, "/ratelimited", cooldown_sec=2.0))

        # ------------------------------------------------------------------
        # Scenario 2: Key rotation during active deliveries
        # ------------------------------------------------------------------
        print("[2/6] Running zero-downtime key rotation scenario...", flush=True)
        rot_resp = httpx.post(f"{api_base}/v1/endpoints/ep-healthy/keys/rotate", json={"secret": "sec-h-v2"}).json()
        assert len(rot_resp["keys"]) == 2
        # Partner only knows v2 (or only v1) — both work! Test partner switched to v2 only:
        partner.registry.configure(
            "/healthy", {"mode": "healthy", "trusted_secrets": {"v2": "sec-h-v2"}, "require_signature": True}
        )
        rot_ev = gen.send_event("t-mix", "rot-order-1", {"step": "rotated"})
        rot_did = [d["delivery_id"] for d in rot_ev["deliveries"] if d["endpoint_id"] == "ep-healthy"][0]

        deadline = time.time() + 10.0
        rot_del = None
        while time.time() < deadline:
            with partner.registry.lock:
                matches = [d for d in partner.registry.deliveries if d["delivery_id"] == rot_did]
            if matches:
                rot_del = matches[0]
                break
            time.sleep(0.05)

        rot_ok = (
            rot_del is not None
            and "v1=" in rot_del["signature_header"]
            and "v2=" in rot_del["signature_header"]
            and rot_del["sig_valid"]
        )
        results.append(
            CheckResult(
                name="key_rotation_dual_signatures",
                passed=rot_ok,
                details=f"header_has_v1_v2={rot_ok}",
            )
        )

        # ------------------------------------------------------------------
        # Scenario 3: Circuit breaker 5 failures in 10s -> open -> probe -> close
        #             (and verify healthy sibling endpoint is unaffected)
        # ------------------------------------------------------------------
        print("[3/6] Running circuit breaker trip & half-open recovery scenario...", flush=True)
        gen.create_tenant("t-cb", weight=1)
        gen.register_endpoint(
            endpoint_id="ep-cb",
            tenant_id="t-cb",
            url=f"{partner_base}/cb",
            cb_failure_threshold=5,
            cb_window_sec=10.0,
            cb_open_sec=2.0,
            max_attempts=15,
        )
        gen.register_endpoint(
            endpoint_id="ep-cb-healthy",
            tenant_id="t-cb",
            url=f"{partner_base}/healthy",
        )
        partner.registry.configure("/cb", {"mode": "down"})
        partner.registry.configure("/healthy", {"mode": "healthy", "trusted_secrets": {}, "require_signature": False})
        cb_evs = gen.generate_ordered_streams("t-cb", num_keys=5, steps=["s1"], key_prefix="cb")
        cb_ids = {
            d["delivery_id"]
            for r in cb_evs["results"]
            for d in r["deliveries"]
            if d["endpoint_id"] == "ep-cb"
        }
        cb_healthy_ids = {
            d["delivery_id"]
            for r in cb_evs["results"]
            for d in r["deliveries"]
            if d["endpoint_id"] == "ep-cb-healthy"
        }

        cb_tripped = False
        healthy_unaffected = False
        for _ in range(80):
            diag = httpx.get(f"{api_base}/v1/diagnostics/tenants/t-cb").json()
            ep_states = {ep["endpoint_id"]: ep["cb_state"] for ep in diag["endpoints"]}
            with partner.registry.lock:
                got_h = {d["delivery_id"] for d in partner.registry.deliveries if d["endpoint_id"] == "ep-cb-healthy"}
            if got_h >= cb_healthy_ids:
                healthy_unaffected = True
            if ep_states.get("ep-cb") == "OPEN" and ep_states.get("ep-cb-healthy") == "CLOSED":
                cb_tripped = True
                if healthy_unaffected:
                    break
            time.sleep(0.1)

        # Recover endpoint and wait for half-open probe -> CLOSED -> all delivered
        partner.registry.configure("/cb", {"mode": "healthy"})
        cb_closed = False
        for _ in range(120):
            diag = httpx.get(f"{api_base}/v1/diagnostics/tenants/t-cb").json()
            ep_states = {ep["endpoint_id"]: ep["cb_state"] for ep in diag["endpoints"]}
            with partner.registry.lock:
                got_cb = {d["delivery_id"] for d in partner.registry.deliveries if d["endpoint_id"] == "ep-cb"}
            if ep_states.get("ep-cb") == "CLOSED" and got_cb >= cb_ids:
                cb_closed = True
                break
            time.sleep(0.1)

        results.append(
            CheckResult(
                name="circuit_breaker_trip_and_recover",
                passed=cb_tripped and healthy_unaffected and cb_closed,
                details=f"tripped={cb_tripped}, healthy_unaffected={healthy_unaffected}, recovered_closed={cb_closed}",
            )
        )

        # ------------------------------------------------------------------
        # Scenario 4: Rolling deploy mid-traffic
        # ------------------------------------------------------------------
        print("[4/6] Running mid-traffic rolling deploy scenario...", flush=True)
        gen.create_tenant("t-roll", weight=1)
        gen.register_endpoint(
            endpoint_id="ep-roll",
            tenant_id="t-roll",
            url=f"{partner_base}/roll",
        )
        partner.registry.configure("/roll", {"mode": "slow", "delay_sec": 0.15})
        roll_res = gen.generate_ordered_streams(
            "t-roll", num_keys=20, steps=["a", "b", "c", "d"], key_prefix="roll"
        )
        roll_ids = {d["delivery_id"] for r in roll_res["results"] for d in r["deliveries"]}

        # Wait until some traffic is delivered, then gracefully roll w1 -> w3
        for _ in range(60):
            with partner.registry.lock:
                cnt = sum(1 for d in partner.registry.deliveries if d["tenant_id"] == "t-roll")
            if cnt >= 10:
                break
            time.sleep(0.05)

        _graceful_stop(w1, timeout=12.0)
        w3 = subprocess.Popen(
            [sys.executable, "-m", "app.main", "worker", "--worker-id", "w3", "--port", "19103"],
            **spawn_kwargs,
        )
        procs.append(w3)
        _wait_http_ok("http://127.0.0.1:19103/readyz")

        deadline = time.time() + 30.0
        while time.time() < deadline:
            with partner.registry.lock:
                got_roll = {d["delivery_id"] for d in partner.registry.deliveries if d["tenant_id"] == "t-roll"}
            if got_roll >= roll_ids:
                break
            time.sleep(0.1)

        with partner.registry.lock:
            roll_deliveries = [d for d in partner.registry.deliveries if d["tenant_id"] == "t-roll"]
        results.append(check_zero_loss_and_delivery_ids(roll_ids, roll_deliveries))
        results.append(check_per_key_ordering(roll_deliveries))

        # ------------------------------------------------------------------
        # Scenario 5: Noisy neighbor (100,000 events for Tenant A, 10 for Tenant B)
        # ------------------------------------------------------------------
        print("[5/6] Running noisy-neighbor 100,000-event flood scenario...", flush=True)
        gen.create_tenant("t-noisy-a", weight=1)
        gen.create_tenant("t-quiet-b", weight=1)
        gen.register_endpoint(
            endpoint_id="ep-noisy-a",
            tenant_id="t-noisy-a",
            url=f"{partner_base}/healthy",
            rate_limit_rps=5000.0,
            rate_limit_burst=5000.0,
        )
        gen.register_endpoint(
            endpoint_id="ep-quiet-b",
            tenant_id="t-quiet-b",
            url=f"{partner_base}/healthy",
            rate_limit_rps=5000.0,
            rate_limit_burst=5000.0,
        )
        partner.registry.configure("/healthy", {"mode": "healthy", "trusted_secrets": {}, "require_signature": False})

        flood_info = gen.flood_events("t-noisy-a", total_events=100_000, num_keys=500)
        print(f"      Seeded 100,000 events for t-noisy-a in {flood_info['elapsed_ingest_sec']}s", flush=True)

        b_res = gen.generate_ordered_streams("t-quiet-b", num_keys=10, steps=["only"], key_prefix="qb")
        b_accept = b_res["accept_ts"]
        b_ids = {d["delivery_id"] for r in b_res["results"] for d in r["deliveries"]}

        deadline = time.time() + 15.0
        while time.time() < deadline:
            with partner.registry.lock:
                got_b = {d["delivery_id"] for d in partner.registry.deliveries if d["tenant_id"] == "t-quiet-b"}
            if got_b >= b_ids:
                break
            time.sleep(0.05)

        with partner.registry.lock:
            b_deliveries = [d for d in partner.registry.deliveries if d["tenant_id"] == "t-quiet-b"]
        results.append(check_p95_latency(b_accept, b_deliveries, max_p95_sec=2.0))

        # Check diagnostics endpoint works under load
        diag_a = httpx.get(f"{api_base}/v1/diagnostics/tenants/t-noisy-a").json()
        diag_b = httpx.get(f"{api_base}/v1/diagnostics/tenants/t-quiet-b").json()
        print(f"      Diagnostics t-noisy-a pending={diag_a['queue_counts']['PENDING']}, t-quiet-b diagnosis={diag_b['diagnosis']}", flush=True)

        # ------------------------------------------------------------------
        # Scenario 6: Weighted DRR 3:1 across live workers
        # ------------------------------------------------------------------
        print("[6/6] Running weighted 3:1 DRR fairness scenario...", flush=True)
        gen.create_tenant("t-w3", weight=3)
        gen.create_tenant("t-w1", weight=1)
        gen.register_endpoint(
            endpoint_id="ep-w3",
            tenant_id="t-w3",
            url=f"{partner_base}/healthy",
            rate_limit_rps=5000.0,
            rate_limit_burst=5000.0,
        )
        gen.register_endpoint(
            endpoint_id="ep-w1",
            tenant_id="t-w1",
            url=f"{partner_base}/healthy",
            rate_limit_rps=5000.0,
            rate_limit_burst=5000.0,
        )
        gen.flood_events("t-w3", total_events=1200, num_keys=120)
        gen.flood_events("t-w1", total_events=1200, num_keys=120)

        with partner.registry.lock:
            c3_start = sum(1 for d in partner.registry.deliveries if d["tenant_id"] == "t-w3")
            c1_start = sum(1 for d in partner.registry.deliveries if d["tenant_id"] == "t-w1")

        # Measure steady-state delta while both tenants have large active backlogs
        deadline = time.time() + 4.0
        while time.time() < deadline:
            with partner.registry.lock:
                dc3 = sum(1 for d in partner.registry.deliveries if d["tenant_id"] == "t-w3") - c3_start
                dc1 = sum(1 for d in partner.registry.deliveries if d["tenant_id"] == "t-w1") - c1_start
            if dc3 >= 450 or (dc3 + dc1 >= 500):
                break
            time.sleep(0.05)

        with partner.registry.lock:
            dc3 = sum(1 for d in partner.registry.deliveries if d["tenant_id"] == "t-w3") - c3_start
            dc1 = sum(1 for d in partner.registry.deliveries if d["tenant_id"] == "t-w1") - c1_start
        ratio = dc3 / max(1, dc1)
        results.append(
            CheckResult(
                name="weighted_fairness_3_to_1_live",
                passed=(2.2 <= ratio <= 3.8 and dc3 > 0 and dc1 > 0),
                details=f"t-w3_delta={dc3}, t-w1_delta={dc1}, ratio={ratio:.2f}:1 (target ~3:1)",
            )
        )

        print("\n=== HARNESS VERIFICATION SUMMARY ===")
        all_passed = True
        for res in results:
            status = "PASS" if res.passed else "FAIL"
            if not res.passed:
                all_passed = False
            print(f"[{status}] {res.name}: {res.details}")
        return 0 if all_passed else 1
    finally:
        if gen is not None:
            gen.close()
        for p in procs:
            _graceful_stop(p, timeout=5.0)
        partner.stop()
        tmpdir.cleanup()


if __name__ == "__main__":
    raise SystemExit(main())
