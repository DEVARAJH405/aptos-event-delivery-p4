"""Tests for HMAC signing and zero-downtime key rotation."""

from __future__ import annotations

import os
import tempfile
import time
import unittest

from app.config import Settings
from app.signing import build_signature_header, parse_signature_header, verify_signature
from app.storage.sql_store import SQLStore


class TestSigningAndKeyRotation(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmpdir.name, "test.db")
        self.store = SQLStore(f"sqlite:///{self.db_path}", Settings())
        self.store.init_schema()

    def tearDown(self) -> None:
        self.store.close()
        self.tmpdir.cleanup()

    def test_single_key_sign_and_verify(self) -> None:
        body = b'{"order_id":"42","state":"paid"}'
        header, ts = build_signature_header([("v1", "secret-1")], body, timestamp=1700000000)
        parsed = parse_signature_header(header)
        self.assertEqual(list(parsed.keys()), ["v1"])

        ok, ver = verify_signature(
            header, ts, body, {"v1": "secret-1"}, max_skew_seconds=None
        )
        self.assertTrue(ok)
        self.assertEqual(ver, "v1")

        # Tampered body fails verification
        ok_bad, _ = verify_signature(
            header, ts, b'{"order_id":"42","state":"tampered"}', {"v1": "secret-1"}, max_skew_seconds=None
        )
        self.assertFalse(ok_bad)

    def test_zero_downtime_key_rotation_sends_both_signatures(self) -> None:
        _, k1 = self.store.register_endpoint(
            "ep-rot", "tenant-a", "http://mock/webhook", signing_secret="s1"
        )
        self.assertEqual(k1.version, "v1")

        # Rotate -> v1 becomes RETIRING, v2 becomes ACTIVE
        keys = self.store.rotate_endpoint_key("ep-rot", secret="s2")
        statuses = {k.version: k.status for k in keys}
        self.assertEqual(statuses, {"v1": "RETIRING", "v2": "ACTIVE"})

        valid_pairs = self.store.get_valid_signing_keys("ep-rot")
        self.assertEqual(valid_pairs, [("v1", "s1"), ("v2", "s2")])

        body = b'{"event":"shipped"}'
        header, ts = build_signature_header(valid_pairs, body)
        parsed = parse_signature_header(header)
        self.assertIn("v1", parsed)
        self.assertIn("v2", parsed)

        # Partner holding only v1 verifies successfully
        ok1, v1 = verify_signature(header, ts, body, {"v1": "s1"})
        self.assertTrue(ok1)
        self.assertEqual(v1, "v1")

        # Partner upgraded to v2 verifies successfully
        ok2, v2 = verify_signature(header, ts, body, {"v2": "s2"})
        self.assertTrue(ok2)
        self.assertEqual(v2, "v2")

        # Revoke v1 -> only v2 remains valid
        self.store.revoke_endpoint_key("ep-rot", "v1")
        valid_after = self.store.get_valid_signing_keys("ep-rot")
        self.assertEqual(valid_after, [("v2", "s2")])

        header_after, ts_after = build_signature_header(valid_after, body)
        ok_old, _ = verify_signature(header_after, ts_after, body, {"v1": "s1"})
        self.assertFalse(ok_old)
        ok_new, v_new = verify_signature(header_after, ts_after, body, {"v2": "s2"})
        self.assertTrue(ok_new)
        self.assertEqual(v_new, "v2")

    def test_cannot_revoke_sole_active_key(self) -> None:
        self.store.register_endpoint("ep-only", "tenant-a", "http://mock/webhook")
        with self.assertRaises(ValueError):
            self.store.revoke_endpoint_key("ep-only", "v1")

    def test_timestamp_skew_rejected(self) -> None:
        body = b'{"x":1}'
        old_ts = int(time.time()) - 1000
        header, ts = build_signature_header([("v1", "s1")], body, timestamp=old_ts)
        ok, _ = verify_signature(header, ts, body, {"v1": "s1"}, max_skew_seconds=300)
        self.assertFalse(ok)


if __name__ == "__main__":
    unittest.main()
