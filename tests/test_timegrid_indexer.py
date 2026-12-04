"""Dedicated unit tests for M2 timegrid_indexer dual-path shard construction."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from venue_slot_index.core.slot_ledger import SlotLedger, load_policy_config
from venue_slot_index.slot_changelog.service import SlotChangelogService
from venue_slot_index.timegrid_indexer.contracts import IndexShardSnapshot
from venue_slot_index.timegrid_indexer.dual_shard_builder import interval_to_bitmask
from venue_slot_index.timegrid_indexer.service import TimegridIndexerService


class TestTimegridIndexer(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.ledger = SlotLedger(Path(self._tmp.name) / "indexer.sqlite3")
        self.policy = load_policy_config()
        self.changelog = SlotChangelogService(self.ledger, self.policy)
        self.indexer = TimegridIndexerService(self.ledger, self.policy)
        self.scope = "cn-west"
        self.pdate = "2026-12-10"
        self.changelog.ingest_baseline(
            {
                "scope": self.scope,
                "partition_date": self.pdate,
                "venues": [
                    {
                        "venue_id": "VN-01",
                        "name": "主会场一号厅",
                        "campus": "西区",
                        "capacity": 350,
                        "hourly_rate_cny": 5200.0,
                        "open_start": "08:00",
                        "open_end": "20:00",
                        "facilities": ["4k-led-wall", "simultaneous-interpretation"],
                        "tags": ["keynote"],
                        "initial_bookings": [
                            {"booking_id": "BK-01", "start": "09:00", "end": "10:30", "attendees": 300}
                        ],
                    },
                    {
                        "venue_id": "VN-02",
                        "name": "学术圆桌二号厅",
                        "campus": "西区",
                        "capacity": 90,
                        "hourly_rate_cny": 1900.0,
                        "open_start": "08:00",
                        "open_end": "20:00",
                        "facilities": ["interactive-whiteboard", "video-conference"],
                        "tags": ["roundtable"],
                        "initial_bookings": [],
                    },
                ],
            }
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_full_shard_builds_lexical_and_bitmask_structures(self) -> None:
        shard = self.indexer.build_full_shard(self.scope, self.pdate)
        self.assertEqual(shard.metrics.venue_count, 2)
        self.assertGreater(shard.metrics.term_count, 5)
        self.assertIn("4k-led-wall", shard.inverted_index)
        self.assertFalse(self.indexer.is_venue_free_in_shard(shard, "VN-01", 540, 630))
        self.assertTrue(self.indexer.is_venue_free_in_shard(shard, "VN-01", 630, 720))
        self.assertTrue(self.indexer.is_venue_free_in_shard(shard, "VN-02", 540, 630))

    def test_incremental_patch_matches_full_rebuild_digest_exactly(self) -> None:
        base_shard = self.indexer.build_full_shard(self.scope, self.pdate)
        self.changelog.ingest_events(
            scope=self.scope,
            partition_date=self.pdate,
            raw_events=[
                {
                    "event_id": "EV-INC",
                    "venue_id": "VN-02",
                    "booking_id": "BK-02",
                    "op": "BOOK",
                    "start": "14:00",
                    "end": "15:30",
                    "attendees": 65,
                }
            ],
        )
        inc_shard = self.indexer.build_incremental_shard(base_shard, {"VN-02"})
        full_shard = self.indexer.build_full_shard(self.scope, self.pdate)
        self.assertTrue(inc_shard.metrics.incremental)
        self.assertEqual(inc_shard.shard_digest, full_shard.shard_digest)
        self.assertNotEqual(inc_shard.shard_digest, base_shard.shard_digest)
        self.assertFalse(self.indexer.is_venue_free_in_shard(inc_shard, "VN-02", 840, 930))

    def test_maintenance_block_isolated_in_maintenance_mask(self) -> None:
        self.changelog.ingest_events(
            scope=self.scope,
            partition_date=self.pdate,
            raw_events=[
                {
                    "event_id": "EV-MNT",
                    "venue_id": "VN-01",
                    "booking_id": "MNT-01",
                    "op": "MAINTENANCE",
                    "start": "16:00",
                    "end": "18:00",
                    "attendees": 0,
                }
            ],
        )
        shard = self.indexer.build_full_shard(self.scope, self.pdate)
        entry = shard.venues["VN-01"]
        req_mask = interval_to_bitmask(960, 1080, self.policy.slot_granularity_minutes)
        self.assertEqual(entry.maintenance_mask & req_mask, req_mask)
        self.assertEqual(entry.booked_mask & req_mask, 0)
        self.assertFalse(self.indexer.is_venue_free_in_shard(shard, "VN-01", 960, 1080))

    def test_shard_snapshot_roundtrip_serialization(self) -> None:
        shard = self.indexer.build_full_shard(self.scope, self.pdate)
        restored = IndexShardSnapshot.from_dict(shard.to_dict())
        self.assertEqual(restored.shard_digest, shard.shard_digest)
        self.assertEqual(restored.venues["VN-01"].booked_mask, shard.venues["VN-01"].booked_mask)
        self.assertEqual(len(restored.inverted_index), len(shard.inverted_index))

    def test_empty_scope_produces_zero_venue_shard_cleanly(self) -> None:
        empty_shard = self.indexer.build_full_shard("empty-scope", "2026-12-11")
        self.assertEqual(empty_shard.metrics.venue_count, 0)
        self.assertEqual(empty_shard.avg_doc_length, 0.0)
        self.assertFalse(self.indexer.is_venue_free_in_shard(empty_shard, "VN-99", 540, 600))


if __name__ == "__main__":
    unittest.main()
