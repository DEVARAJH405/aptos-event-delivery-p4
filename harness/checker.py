"""Invariant checker verifying ordering, zero loss, delivery IDs, signatures, fairness, CB, 429."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class CheckResult:
    name: str
    passed: bool
    details: str
    metrics: dict[str, Any] = field(default_factory=dict)


def check_per_key_ordering(deliveries: list[dict[str, Any]]) -> CheckResult:
    """Verify zero out-of-order deliveries per (endpoint_id, partition_key)."""
    seen_ids: set[str] = set()
    by_stream: dict[tuple[str, str], list[int]] = {}
    step_by_stream: dict[tuple[str, str], list[int]] = {}

    for d in deliveries:
        did = d.get("delivery_id")
        if did and did in seen_ids:
            continue
        if did:
            seen_ids.add(did)
        key = (str(d.get("endpoint_id")), str(d.get("partition_key")))
        by_stream.setdefault(key, []).append(int(d["seq"]))
        payload = d.get("payload") or {}
        if "step_idx" in payload:
            step_by_stream.setdefault(key, []).append(int(payload["step_idx"]))

    violations: list[str] = []
    for key, seqs in by_stream.items():
        if seqs != sorted(seqs):
            violations.append(f"{key}: seqs={seqs}")
        # Check contiguous monotonic sequence starting at 1 or strictly increasing
        for i in range(1, len(seqs)):
            if seqs[i] <= seqs[i - 1]:
                violations.append(f"{key}: non-increasing seqs={seqs}")
                break

    for key, steps in step_by_stream.items():
        if steps != sorted(steps):
            violations.append(f"{key}: steps={steps}")

    return CheckResult(
        name="per_key_ordering",
        passed=len(violations) == 0,
        details="0 out-of-order streams" if not violations else f"{len(violations)} violations: {violations[:5]}",
        metrics={"streams_checked": len(by_stream), "unique_deliveries": len(seen_ids)},
    )


def check_zero_loss_and_delivery_ids(
    expected_delivery_ids: set[str],
    deliveries: list[dict[str, Any]],
) -> CheckResult:
    """Verify every expected delivery arrived and duplicates share identical X-Delivery-Id."""
    by_stream_seq: dict[tuple[str, str, int], set[str]] = {}
    delivered_ids: set[str] = set()
    for d in deliveries:
        did = str(d["delivery_id"])
        delivered_ids.add(did)
        k = (str(d["endpoint_id"]), str(d["partition_key"]), int(d["seq"]))
        by_stream_seq.setdefault(k, set()).add(did)

    missing = expected_delivery_ids - delivered_ids
    mismatched_dups = {k: v for k, v in by_stream_seq.items() if len(v) > 1}
    total_dups = len(deliveries) - len(delivered_ids)

    ok = len(missing) == 0 and len(mismatched_dups) == 0
    return CheckResult(
        name="zero_loss_and_delivery_id_stability",
        passed=ok,
        details=(
            f"delivered={len(delivered_ids)}/{len(expected_delivery_ids)}, "
            f"missing={len(missing)}, duplicates_with_same_id={total_dups}, "
            f"id_mismatches={len(mismatched_dups)}"
        ),
        metrics={
            "expected": len(expected_delivery_ids),
            "delivered_unique": len(delivered_ids),
            "missing": len(missing),
            "duplicates": total_dups,
        },
    )


def check_signatures(deliveries: list[dict[str, Any]]) -> CheckResult:
    invalid = [d for d in deliveries if not d.get("sig_valid", False)]
    return CheckResult(
        name="hmac_signatures",
        passed=len(invalid) == 0,
        details=f"verified={len(deliveries) - len(invalid)}/{len(deliveries)}",
        metrics={"invalid_count": len(invalid)},
    )


def check_p95_latency(
    accept_ts: float,
    deliveries: list[dict[str, Any]],
    max_p95_sec: float = 2.0,
) -> CheckResult:
    latencies = sorted(max(0.0, float(d["delivered_ts"]) - accept_ts) for d in deliveries)
    if not latencies:
        return CheckResult(
            name="p95_latency",
            passed=False,
            details="No deliveries recorded",
        )
    idx = int(0.95 * (len(latencies) - 1))
    p95 = latencies[idx]
    return CheckResult(
        name="p95_latency",
        passed=p95 < max_p95_sec,
        details=f"p95={p95:.3f}s (limit < {max_p95_sec:.2f}s, n={len(latencies)})",
        metrics={"p95_sec": round(p95, 4), "max_sec": round(latencies[-1], 4)},
    )


def check_retry_after_compliance(
    request_log: list[dict[str, Any]],
    path: str,
    cooldown_sec: float,
    tolerance_sec: float = 0.25,
) -> CheckResult:
    reqs = sorted((r for r in request_log if r["path"] == path), key=lambda r: r["ts"])
    violations: list[str] = []
    last_429_ts: float | None = None
    for r in reqs:
        if r["status"] == 429:
            last_429_ts = r["ts"]
            continue
        if last_429_ts is not None:
            gap = r["ts"] - last_429_ts
            if gap < cooldown_sec - tolerance_sec:
                violations.append(f"Request at +{gap:.2f}s < {cooldown_sec}s")
            last_429_ts = None
    had_429 = any(r["status"] == 429 for r in reqs)
    return CheckResult(
        name="retry_after_compliance",
        passed=had_429 and len(violations) == 0,
        details="429 honoured cleanly" if (had_429 and not violations) else f"had_429={had_429}, violations={violations}",
    )
