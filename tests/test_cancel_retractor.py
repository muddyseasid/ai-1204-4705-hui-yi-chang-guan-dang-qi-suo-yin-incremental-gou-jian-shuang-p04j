"""Dedicated unit tests for M4 cancel_retractor tombstones and rollback recovery."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from venue_slot_index.cancel_retractor.contracts import (
    RetractionReason,
    RetractionRequest,
    RetractionStatus,
)
from venue_slot_index.cancel_retractor.service import CancelRetractorService
from venue_slot_index.core.slot_ledger import SlotLedger, load_policy_config
from venue_slot_index.publish_fence.contracts import EffectiveWindow, PublishRequest
from venue_slot_index.publish_fence.service import PublishFenceService
from venue_slot_index.slot_changelog.service import SlotChangelogService
from venue_slot_index.timegrid_indexer.service import TimegridIndexerService


class TestCancelRetractor(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.ledger = SlotLedger(Path(self._tmp.name) / "retractor.sqlite3")
        self.policy = load_policy_config()
        self.changelog = SlotChangelogService(self.ledger, self.policy)
        self.indexer = TimegridIndexerService(self.ledger, self.policy)
        self.fence = PublishFenceService(self.ledger, self.policy)
        self.retractor = CancelRetractorService(self.ledger, self.policy, self.indexer, self.fence)
        self.scope = "cn-retract"
        self.pdate = "2026-12-10"

        self.changelog.ingest_baseline(
            {
                "scope": self.scope,
                "partition_date": self.pdate,
                "venues": [
                    {
                        "venue_id": "VN-R1",
                        "name": "主峰会厅 R1",
                        "campus": "东区",
                        "capacity": 300,
                        "hourly_rate_cny": 5000.0,
                        "open_start": "08:00",
                        "open_end": "22:00",
                        "facilities": ["4k-led-wall"],
                        "tags": ["keynote"],
                        "initial_bookings": [
                            {"booking_id": "BK-R1", "start": "09:00", "end": "10:30", "attendees": 240},
                            {"booking_id": "BK-R2", "start": "14:00", "end": "16:00", "attendees": 180},
                        ],
                    }
                ],
            }
        )
        base_shard = self.indexer.build_full_shard(self.scope, self.pdate)
        self.gen1 = self.fence.commit_shard(
            PublishRequest(
                shard=base_shard,
                expected_revision=0,
                effective_window=EffectiveWindow(480, 1320),
            )
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_noshow_retraction_releases_slot_and_advances_watermark(self) -> None:
        res = self.retractor.apply_retraction(
            RetractionRequest(
                retraction_id="RT-01",
                scope=self.scope,
                partition_date=self.pdate,
                venue_id="VN-R1",
                booking_id="BK-R1",
                reason=RetractionReason.NOSHOW_TIMEOUT,
                start_min=540,
                end_min=630,
                release_slot=True,
            )
        )
        self.assertEqual(res.status, RetractionStatus.APPLIED)
        self.assertTrue(res.slot_released)
        self.assertEqual(res.revision, 2)
        self.assertEqual(res.tombstone_watermark, 1)
        bundle = self.fence.get_active_shard(self.scope, self.pdate)
        assert bundle is not None
        self.assertTrue(self.indexer.is_venue_free_in_shard(bundle[1], "VN-R1", 540, 630))

    def test_maintenance_retraction_blocks_slot_without_releasing(self) -> None:
        res = self.retractor.apply_retraction(
            RetractionRequest(
                retraction_id="RT-MNT",
                scope=self.scope,
                partition_date=self.pdate,
                venue_id="VN-R1",
                booking_id="BK-R2",
                reason=RetractionReason.VENUE_MAINTENANCE,
                start_min=840,
                end_min=960,
                release_slot=False,
            )
        )
        self.assertEqual(res.status, RetractionStatus.APPLIED)
        self.assertFalse(res.slot_released)
        self.assertEqual(res.resulting_state, "MAINTENANCE_BLOCK")
        bundle = self.fence.get_active_shard(self.scope, self.pdate)
        assert bundle is not None
        self.assertFalse(self.indexer.is_venue_free_in_shard(bundle[1], "VN-R1", 840, 960))
        self.assertGreater(bundle[1].venues["VN-R1"].maintenance_mask, 0)

    def test_rollback_restores_booking_and_monotonically_advances_revision(self) -> None:
        applied = self.retractor.apply_retraction(
            RetractionRequest(
                retraction_id="RT-RB1",
                scope=self.scope,
                partition_date=self.pdate,
                venue_id="VN-R1",
                booking_id="BK-R1",
                reason=RetractionReason.NOSHOW_TIMEOUT,
                start_min=540,
                end_min=630,
                release_slot=True,
            )
        )
        self.assertTrue(applied.ok)

        rb = self.retractor.rollback_retraction(self.scope, self.pdate, "RT-RB1")
        self.assertEqual(rb.status, RetractionStatus.ROLLED_BACK)
        self.assertEqual(rb.restored_booking_id, "BK-R1")
        self.assertEqual(rb.revision, 3)
        self.assertEqual(rb.tombstone_watermark, 2)

        bundle = self.fence.get_active_shard(self.scope, self.pdate)
        assert bundle is not None
        self.assertFalse(self.indexer.is_venue_free_in_shard(bundle[1], "VN-R1", 540, 630))

    def test_duplicate_retraction_is_idempotent(self) -> None:
        req = RetractionRequest(
            retraction_id="RT-DUP",
            scope=self.scope,
            partition_date=self.pdate,
            venue_id="VN-R1",
            booking_id="BK-R1",
            reason=RetractionReason.NOSHOW_TIMEOUT,
            start_min=540,
            end_min=630,
            release_slot=True,
        )
        first = self.retractor.apply_retraction(req)
        second = self.retractor.apply_retraction(req)
        self.assertEqual(first.status, RetractionStatus.APPLIED)
        self.assertEqual(second.status, RetractionStatus.IDEMPOTENT_DUPLICATE)
        self.assertEqual(second.revision, first.revision)

    def test_missing_booking_or_unknown_rollback_returns_clean_error_status(self) -> None:
        miss = self.retractor.apply_retraction(
            RetractionRequest(
                retraction_id="RT-MISS",
                scope=self.scope,
                partition_date=self.pdate,
                venue_id="VN-R1",
                booking_id="BK-DOES-NOT-EXIST",
                reason=RetractionReason.NOSHOW_TIMEOUT,
                start_min=540,
                end_min=630,
            )
        )
        self.assertEqual(miss.status, RetractionStatus.BOOKING_NOT_FOUND)
        rb_miss = self.retractor.rollback_retraction(self.scope, self.pdate, "RT-UNKNOWN")
        self.assertEqual(rb_miss.status, RetractionStatus.ROLLBACK_NOT_FOUND)

    def test_tombstone_summary_tracks_release_and_maintenance_counts(self) -> None:
        self.retractor.apply_raw_batch(
            {
                "scope": self.scope,
                "partition_date": self.pdate,
                "revocations": [
                    {
                        "retraction_id": "RT-B1",
                        "venue_id": "VN-R1",
                        "booking_id": "BK-R1",
                        "reason": "NOSHOW_TIMEOUT",
                        "start": "09:00",
                        "end": "10:30",
                        "release_slot": True,
                    },
                    {
                        "retraction_id": "RT-B2",
                        "venue_id": "VN-R1",
                        "booking_id": "BK-R2",
                        "reason": "VENUE_MAINTENANCE",
                        "start": "14:00",
                        "end": "16:00",
                        "release_slot": False,
                    },
                ],
            }
        )
        summary = self.retractor.tombstone_summary(self.scope, self.pdate)
        self.assertEqual(summary["total_tombstones"], 2)
        self.assertEqual(summary["released_slots"], 1)
        self.assertEqual(summary["maintenance_blocks"], 1)


if __name__ == "__main__":
    unittest.main()
