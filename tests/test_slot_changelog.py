"""Dedicated unit tests for M1 slot_changelog (covers TRAP-23)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from venue_slot_index.core.slot_ledger import SlotLedger, load_policy_config
from venue_slot_index.slot_changelog.contracts import HalfOpenInterval, SlotOperation
from venue_slot_index.slot_changelog.interval_parser import (
    compute_occupied_minutes,
    find_free_half_open_gaps,
    parse_minute_value,
    slice_half_open_buckets,
)
from venue_slot_index.slot_changelog.service import SlotChangelogService


class TestSlotChangelog(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "changelog.sqlite3"
        self.ledger = SlotLedger(self.db_path)
        self.policy = load_policy_config()
        self.service = SlotChangelogService(self.ledger, self.policy)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_trap23_half_open_adjacent_intervals_no_conflict_and_no_double_count(self) -> None:
        """TRAP-23: [09:00, 10:30) and [10:30, 12:00) share boundary 630 without overlap or double-counting."""
        iv_a = HalfOpenInterval(parse_minute_value("09:00"), parse_minute_value("10:30"))
        iv_b = HalfOpenInterval(parse_minute_value("10:30"), parse_minute_value("12:00"))

        self.assertTrue(iv_a.contains_minute(540))
        self.assertFalse(iv_a.contains_minute(630))
        self.assertTrue(iv_b.contains_minute(630))
        self.assertFalse(iv_a.overlaps(iv_b))
        self.assertTrue(iv_a.is_adjacent(iv_b))

        buckets_a = slice_half_open_buckets(iv_a, granularity_minutes=30)
        buckets_b = slice_half_open_buckets(iv_b, granularity_minutes=30)
        self.assertEqual(buckets_a, (18, 19, 20))
        self.assertEqual(buckets_b, (21, 22, 23))
        self.assertTrue(set(buckets_a).isdisjoint(set(buckets_b)))
        self.assertEqual(compute_occupied_minutes([iv_a, iv_b]), 180)

    def test_trap23_adjacent_bookings_accepted_while_overlapping_rejected(self) -> None:
        """TRAP-23: Adjacent bookings ingest cleanly; overlapping booking is quarantined."""
        batch = self.service.ingest_events(
            scope="expo-north",
            partition_date="2026-12-10",
            raw_events=[
                {
                    "event_id": "EV-1",
                    "venue_id": "VN-A",
                    "booking_id": "BK-1",
                    "op": "BOOK",
                    "start": "09:00",
                    "end": "10:30",
                    "attendees": 100,
                },
                {
                    "event_id": "EV-2",
                    "venue_id": "VN-A",
                    "booking_id": "BK-2",
                    "op": "BOOK",
                    "start": "10:30",
                    "end": "12:00",
                    "attendees": 90,
                },
                {
                    "event_id": "EV-3",
                    "venue_id": "VN-A",
                    "booking_id": "BK-3",
                    "op": "BOOK",
                    "start": "10:00",
                    "end": "11:00",
                    "attendees": 80,
                },
            ],
        )
        self.assertEqual(len(batch.accepted), 2)
        self.assertEqual(len(batch.quarantined), 1)
        self.assertEqual(batch.quarantined[0].reason_code, "HALF_OPEN_OVERLAP_CONFLICT")

    def test_dirty_events_quarantined_without_blocking_valid_stream(self) -> None:
        batch = self.service.ingest_events(
            scope="expo-north",
            partition_date="2026-12-10",
            raw_events=[
                {"event_id": "D1", "venue_id": "VN-A", "booking_id": "B1", "op": "BOOK", "start": "15:00", "end": "13:00", "attendees": 10},
                {"event_id": "D2", "venue_id": "VN-A", "booking_id": "B2", "op": "BOOK", "start": "12:00", "end": "12:00", "attendees": 10},
                {"event_id": "D3", "venue_id": "VN-A", "booking_id": "B3", "op": "BOOK", "start": "25:00", "end": "26:00", "attendees": 10},
                {"event_id": "D4", "venue_id": "VN-A", "booking_id": "B4", "op": "BOOK", "start": "13:00", "end": "14:00", "attendees": -5},
                {"event_id": "D5", "venue_id": "VN-A", "booking_id": "B5", "op": "INVALID", "start": "13:00", "end": "14:00", "attendees": 20},
                {"event_id": "OK1", "venue_id": "VN-A", "booking_id": "B6", "op": "BOOK", "start": "13:00", "end": "14:30", "attendees": 45},
            ],
        )
        self.assertEqual(len(batch.accepted), 1)
        self.assertEqual(batch.accepted[0].booking_id, "B6")
        self.assertEqual(len(batch.quarantined), 5)
        reasons = {item.reason_code for item in batch.quarantined}
        self.assertEqual(
            reasons,
            {
                "REVERSED_INTERVAL",
                "ZERO_DURATION_INTERVAL",
                "INVALID_CLOCK_FORMAT",
                "NEGATIVE_ATTENDEES",
                "UNKNOWN_OPERATION",
            },
        )
        persisted_dirty = self.ledger.list_dirty_events("expo-north", "2026-12-10")
        self.assertEqual(len(persisted_dirty), 5)

    def test_release_operation_frees_slot_for_rebooking(self) -> None:
        self.service.ingest_events(
            scope="expo-north",
            partition_date="2026-12-10",
            raw_events=[
                {"event_id": "E1", "venue_id": "VN-B", "booking_id": "BK-10", "op": "BOOK", "start": "14:00", "end": "16:00", "attendees": 50},
                {"event_id": "E2", "venue_id": "VN-B", "booking_id": "BK-10", "op": "RELEASE", "start": "14:00", "end": "16:00", "attendees": 50},
                {"event_id": "E3", "venue_id": "VN-B", "booking_id": "BK-11", "op": "BOOK", "start": "14:30", "end": "15:30", "attendees": 40},
            ],
        )
        rows = self.ledger.list_slot_intervals("expo-north", "2026-12-10", venue_id="VN-B", states=("ACTIVE",))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["booking_id"], "BK-11")

    def test_free_half_open_gaps_and_schedule_summary(self) -> None:
        self.service.ingest_baseline(
            {
                "scope": "expo-north",
                "partition_date": "2026-12-10",
                "venues": [
                    {
                        "venue_id": "VN-GAP",
                        "name": "测试报告厅",
                        "campus": "北区",
                        "capacity": 200,
                        "hourly_rate_cny": 3000.0,
                        "open_start": "08:00",
                        "open_end": "18:00",
                        "facilities": ["4k-led-wall"],
                        "tags": ["keynote"],
                        "initial_bookings": [
                            {"booking_id": "BK-G1", "start": "09:00", "end": "11:00", "attendees": 120},
                            {"booking_id": "BK-G2", "start": "11:00", "end": "13:00", "attendees": 140},
                        ],
                    }
                ],
            }
        )
        summary = self.service.summarize_venue_schedule("expo-north", "2026-12-10", "VN-GAP")
        self.assertTrue(summary["found"])
        self.assertEqual(summary["occupied_minutes"], 240)
        self.assertEqual(summary["free_minutes"], 360)
        self.assertEqual(len(summary["free_gaps"]), 2)
        self.assertEqual(summary["free_gaps"][0]["start_min"], 480)
        self.assertEqual(summary["free_gaps"][0]["end_min"], 540)
        self.assertEqual(summary["free_gaps"][1]["start_min"], 780)
        self.assertEqual(summary["free_gaps"][1]["end_min"], 1080)

    def test_find_free_gaps_empty_occupancy_returns_full_window(self) -> None:
        open_win = HalfOpenInterval(480, 1080)
        gaps = find_free_half_open_gaps(open_win, [])
        self.assertEqual(gaps, [open_win])
        self.assertEqual(SlotOperation("MAINTENANCE"), SlotOperation.MAINTENANCE)


if __name__ == "__main__":
    unittest.main()
