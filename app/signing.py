"""HMAC-SHA256 multi-key signing and verification supporting zero-downtime key rotation."""

from __future__ import annotations

import hashlib
import hmac
import time
from typing import Iterable, Mapping, Sequence


def compute_hmac_hex(secret: str, timestamp: int | str, body: bytes) -> str:
    """Compute hex HMAC-SHA256 over canonical `<timestamp>.<body>`."""
    prefix = f"{timestamp}.".encode("utf-8")
    mac = hmac.new(secret.encode("utf-8"), prefix + body, hashlib.sha256)
    return mac.hexdigest()


def build_signature_header(
    keys: Sequence[tuple[str, str]],
    body: bytes,
    timestamp: int | None = None,
) -> tuple[str, int]:
    """
    Build `X-Signature` header containing one `<version>=<hex>` entry per valid key.

    Example during rotation: `v1=3f9a..., v2=c41d...`
    """
    if not keys:
        raise ValueError("At least one active or retiring signing key is required")
    ts = int(timestamp if timestamp is not None else time.time())
    parts = [f"{version}={compute_hmac_hex(secret, ts, body)}" for version, secret in keys]
    return ", ".join(parts), ts


def parse_signature_header(header_value: str) -> dict[str, str]:
    """Parse `X-Signature: v1=..., v2=...` into `{version: hex_digest}`."""
    parsed: dict[str, str] = {}
    if not header_value:
        return parsed
    for item in header_value.split(","):
        item = item.strip()
        if "=" not in item:
            continue
        version, digest = item.split("=", 1)
        version = version.strip()
        digest = digest.strip()
        if version and digest:
            parsed[version] = digest
    return parsed


def verify_signature(
    header_value: str,
    timestamp_header: int | str,
    body: bytes,
    trusted_keys: Mapping[str, str] | Iterable[tuple[str, str]],
    max_skew_seconds: int | None = 300,
    now: float | None = None,
) -> tuple[bool, str | None]:
    """
    Verify that at least one signature in `X-Signature` matches a trusted key.

    Returns `(is_valid, matched_version)`.
    """
    try:
        ts = int(timestamp_header)
    except (TypeError, ValueError):
        return False, None

    if max_skew_seconds is not None:
        current = now if now is not None else time.time()
        if abs(current - ts) > max_skew_seconds:
            return False, None

    provided = parse_signature_header(header_value)
    if not provided:
        return False, None

    items = trusted_keys.items() if isinstance(trusted_keys, Mapping) else trusted_keys
    for version, secret in items:
        candidate = provided.get(version)
        if candidate is None:
            continue
        expected = compute_hmac_hex(secret, ts, body)
        if hmac.compare_digest(candidate, expected):
            return True, version
    return False, None
