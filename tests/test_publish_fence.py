"""Dedicated unit tests for M3 publish_fence (covers TRAP-25 and TRAP-26)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from venue_slot_index.core.slot_ledger import SlotLedger, load_policy_config
from venue_slot_index.publish_fence.contracts import (
    EffectiveWindow,
    PublishRequest,
    PublishStatus,
)
from venue_slot_index.publish_fence.service import PublishFenceService
from venue_slot_index.slot_changelog.service import SlotChangelogService
from venue_slot_index.timegrid_indexer.service import TimegridIndexerService


class TestPublishFence(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.ledger = SlotLedger(Path(self._tmp.name) / "fence.sqlite3")
        self.policy = load_policy_config()
        self.changelog = SlotChangelogService(self.ledger, self.policy)
        self.indexer = TimegridIndexerService(self.ledger, self.policy)
        self.fence = PublishFenceService(self.ledger, self.policy)
        self.scope = "cn-fence"
        self.pdate = "2026-12-10"
        self.changelog.ingest_baseline(
            {
                "scope": self.scope,
                "partition_date": self.pdate,
                "venues": [
                    {
                        "venue_id": "VN-F1",
                        "name": "栅栏测试大厅",
                        "campus": "东区",
                        "capacity": 200,
                        "hourly_rate_cny": 3000.0,
                        "open_start": "08:00",
                        "open_end": "22:00",
                        "facilities": ["4k-led-wall"],
                        "tags": ["plenary"],
                        "initial_bookings": [],
                    }
                ],
            }
        )
        self.shard = self.indexer.build_full_shard(self.scope, self.pdate)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_trap25_effective_window_overlap_conflict_detected_when_supersede_disabled(self) -> None:
        """TRAP-25: Overlapping effective window [600, 960) against active [480, 780) is rejected with overlap span."""
        d1 = self.fence.commit_shard(
            PublishRequest(
                shard=self.shard,
                expected_revision=0,
                effective_window=EffectiveWindow(480, 780),
                allow_supersede=False,
            )
        )
        self.assertTrue(d1.ok)

        d2 = self.fence.commit_shard(
            PublishRequest(
                shard=self.shard,
                expected_revision=1,
                effective_window=EffectiveWindow(600, 960),
                allow_supersede=False,
            )
        )
        self.assertEqual(d2.status, PublishStatus.WINDOW_OVERLAP_CONFLICT)
        self.assertEqual(len(d2.conflicts), 1)
        self.assertEqual(d2.conflicts[0].existing_generation_id, d1.generation_id)
        self.assertEqual(d2.conflicts[0].overlap_start_min, 600)
        self.assertEqual(d2.conflicts[0].overlap_end_min, 780)

    def test_trap25_adjacent_effective_windows_do_not_conflict(self) -> None:
        """TRAP-25: Half-open adjacent windows [480, 780) and [780, 1200) commit without conflict."""
        d1 = self.fence.commit_shard(
            PublishRequest(
                shard=self.shard,
                expected_revision=0,
                effective_window=EffectiveWindow(480, 780),
                allow_supersede=False,
            )
        )
        self.assertTrue(d1.ok)
        d2 = self.fence.commit_shard(
            PublishRequest(
                shard=self.shard,
                expected_revision=1,
                effective_window=EffectiveWindow(780, 1200),
                allow_supersede=False,
            )
        )
        self.assertTrue(d2.ok)
        lineage = self.fence.inspect_lineage(self.scope, self.pdate)
        self.assertTrue(lineage["healthy"])
        self.assertEqual(lineage["active_generations"], 2)

    def test_trap26_optimistic_lock_rejects_stale_revision_overwrite(self) -> None:
        """TRAP-26: Stale writer submitting expected_revision=0 after revision=1 is rejected without overwriting."""
        d1 = self.fence.commit_shard(
            PublishRequest(
                shard=self.shard,
                expected_revision=0,
                effective_window=EffectiveWindow(480, 1320),
                allow_supersede=True,
            )
        )
        self.assertTrue(d1.ok)
        self.assertEqual(d1.revision, 1)

        stale = self.fence.commit_shard(
            PublishRequest(
                shard=self.shard,
                expected_revision=0,
                effective_window=EffectiveWindow(480, 1320),
                allow_supersede=True,
            )
        )
        self.assertEqual(stale.status, PublishStatus.OPTIMISTIC_LOCK_CONFLICT)
        self.assertEqual(stale.revision, 1)
        cursor = self.fence.get_cursor(self.scope, self.pdate)
        assert cursor is not None
        self.assertEqual(cursor.active_generation_id, d1.generation_id)
        self.assertEqual(cursor.revision, 1)

    def test_superseding_commit_retires_previous_generation_atomically(self) -> None:
        d1 = self.fence.commit_shard(
            PublishRequest(
                shard=self.shard,
                expected_revision=0,
                effective_window=EffectiveWindow(480, 1320),
                allow_supersede=True,
            )
        )
        d2 = self.fence.commit_shard(
            PublishRequest(
                shard=self.shard,
                expected_revision=1,
                effective_window=EffectiveWindow(480, 1320),
                allow_supersede=True,
                tombstone_watermark_increment=1,
            )
        )
        self.assertTrue(d2.ok)
        self.assertEqual(d2.revision, 2)
        self.assertEqual(d2.tombstone_watermark, 1)
        self.assertEqual(d2.superseded_generations, (d1.generation_id,))
        old_row = self.ledger.get_shard_generation(d1.generation_id or "")
        assert old_row is not None
        self.assertEqual(old_row["status"], "SUPERSEDED")
        self.assertEqual(old_row["superseded_by"], d2.generation_id)

    def test_active_shard_load_and_generation_lookup(self) -> None:
        d1 = self.fence.commit_shard(
            PublishRequest(
                shard=self.shard,
                expected_revision=0,
                effective_window=EffectiveWindow(480, 1320),
            )
        )
        bundle = self.fence.get_active_shard(self.scope, self.pdate)
        assert bundle is not None
        cursor, loaded = bundle
        self.assertEqual(cursor.active_generation_id, d1.generation_id)
        self.assertEqual(loaded.shard_digest, self.shard.shard_digest)

    def test_invalid_effective_window_raises_value_error(self) -> None:
        with self.assertRaises(ValueError):
            EffectiveWindow(900, 900)
        with self.assertRaises(ValueError):
            EffectiveWindow(1000, 600)


if __name__ == "__main__":
    unittest.main()
