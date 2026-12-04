"""Dedicated unit tests for M6 stale_detector (covers TRAP-54)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from venue_slot_index.core.slot_ledger import SlotLedger, load_policy_config
from venue_slot_index.publish_fence.contracts import FenceCursorState
from venue_slot_index.stale_detector.contracts import CacheProbeStatus, VersionFingerprint
from venue_slot_index.stale_detector.service import StaleDetectorService


class TestStaleDetector(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.ledger = SlotLedger(Path(self._tmp.name) / "stale.sqlite3")
        self.policy = load_policy_config()
        self.detector = StaleDetectorService(self.ledger, self.policy)
        self.scope = "cn-stale"
        self.pdate = "2026-12-10"
        self.cursor_v1 = FenceCursorState(
            scope=self.scope,
            partition_date=self.pdate,
            active_generation_id="GEN-V1",
            revision=1,
            shard_digest="DIGEST-AAA111",
            policy_digest=self.policy.policy_digest,
            tombstone_watermark=0,
            updated_at="2026-12-10T01:00:00Z",
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_cache_miss_then_fresh_cache_hit_on_matching_fingerprint(self) -> None:
        fp = self.detector.fingerprint_query(
            self.scope, self.pdate, "4k-led-wall", 540, 630, 100, 5
        )
        miss = self.detector.probe_cache(self.cursor_v1, fp)
        self.assertEqual(miss.status, CacheProbeStatus.CACHE_MISS)

        self.detector.store_cache(self.cursor_v1, fp, {"status": "OK", "results": [{"venue_id": "VN-1"}]})
        hit = self.detector.probe_cache(self.cursor_v1, fp)
        self.assertEqual(hit.status, CacheProbeStatus.CACHE_HIT)
        assert hit.cached_payload is not None
        self.assertEqual(hit.cached_payload["results"][0]["venue_id"], "VN-1")

    def test_trap54_auto_invalidates_cache_after_retraction_watermark_and_digest_change(self) -> None:
        """TRAP-54: When shard_digest or tombstone_watermark advances, stale cache is intercepted and invalidated."""
        fp = self.detector.fingerprint_query(
            self.scope, self.pdate, "4k-led-wall", 540, 630, 100, 5
        )
        self.detector.store_cache(self.cursor_v1, fp, {"status": "OK", "results": []})

        cursor_v2 = FenceCursorState(
            scope=self.scope,
            partition_date=self.pdate,
            active_generation_id="GEN-V2",
            revision=2,
            shard_digest="DIGEST-BBB222",
            policy_digest=self.policy.policy_digest,
            tombstone_watermark=1,
            updated_at="2026-12-10T01:05:00Z",
        )
        probe = self.detector.probe_cache(cursor_v2, fp)
        self.assertEqual(probe.status, CacheProbeStatus.STALE_INVALIDATED)
        self.assertIsNone(probe.cached_payload)
        self.assertIn("shard_digest", probe.drift_fields)
        self.assertIn("tombstone_watermark", probe.drift_fields)
        self.assertIsNotNone(probe.alert_id)

        alerts = self.detector.list_alerts(self.scope, self.pdate)
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0].alert_type, "STALE_CACHE_INVALIDATED")

    def test_trap54_policy_digest_shift_invalidates_cached_ranking(self) -> None:
        """TRAP-54: Policy weight change alters policy_digest and forces stale cache invalidation."""
        fp = self.detector.fingerprint_query(self.scope, self.pdate, "keynote", 600, 720, 50, 3)
        self.detector.store_cache(self.cursor_v1, fp, {"status": "OK"})

        cursor_new_policy = FenceCursorState(
            scope=self.scope,
            partition_date=self.pdate,
            active_generation_id="GEN-V1",
            revision=1,
            shard_digest="DIGEST-AAA111",
            policy_digest="POLICY-NEW-999",
            tombstone_watermark=0,
            updated_at="2026-12-10T01:10:00Z",
        )
        probe = self.detector.probe_cache(cursor_new_policy, fp)
        self.assertEqual(probe.status, CacheProbeStatus.STALE_INVALIDATED)
        self.assertEqual(probe.drift_fields, ("policy_digest",))

    def test_sweep_stale_entries_invalidates_multiple_lagging_queries_and_checks_shard_digest(self) -> None:
        fp1 = self.detector.fingerprint_query(self.scope, self.pdate, "q1", 540, 600, 10, 5)
        fp2 = self.detector.fingerprint_query(self.scope, self.pdate, "q2", 600, 660, 10, 5)
        self.detector.store_cache(self.cursor_v1, fp1, {"q": 1})
        self.detector.store_cache(self.cursor_v1, fp2, {"q": 2})

        cursor_v2 = FenceCursorState(
            scope=self.scope,
            partition_date=self.pdate,
            active_generation_id="GEN-V2",
            revision=2,
            shard_digest="DIGEST-CCC333",
            policy_digest=self.policy.policy_digest,
            tombstone_watermark=1,
            updated_at="2026-12-10T01:20:00Z",
        )
        sweep = self.detector.sweep_stale_entries(cursor_v2, observed_shard_digest="DIGEST-TAMPERED")
        self.assertEqual(sweep.checked_entries, 2)
        self.assertEqual(sweep.invalidated_entries, 2)
        self.assertFalse(sweep.shard_digest_valid)
        self.assertEqual(len(sweep.alert_ids), 2)

    def test_version_fingerprint_diff_and_watermark_health(self) -> None:
        v1 = VersionFingerprint.from_cursor(self.cursor_v1)
        self.assertTrue(v1.matches(v1))
        health = self.detector.check_watermark_health(self.cursor_v1)
        self.assertTrue(health["aligned"])
        self.assertEqual(health["lag"], 0)

    def test_query_fingerprint_normalizes_whitespace_and_case(self) -> None:
        fp_a = self.detector.fingerprint_query(self.scope, self.pdate, "  4K-LED-WALL   Keynote ", 540, 630, 100, 5, "East")
        fp_b = self.detector.fingerprint_query(self.scope, self.pdate, "4k-led-wall keynote", 540, 630, 100, 5, "east")
        self.assertEqual(fp_a, fp_b)


if __name__ == "__main__":
    unittest.main()
