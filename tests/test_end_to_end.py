"""End-to-end integration tests: CLI, HTTP dispatch, cross-module version propagation, and degraded mode."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from venue_slot_index.availability_scan.contracts import AvailabilityQuery
from venue_slot_index.cli import EngineRuntime, default_project_root, run_degraded_scenario, run_demo_scenario
from venue_slot_index.server import dispatch_request


class TestEndToEnd(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "e2e.sqlite3"
        self.sample_dir = default_project_root() / "sample_data"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_demo_pipeline_propagates_version_across_all_modules(self) -> None:
        """Cross-module propagation: publish_fence -> cancel_retractor -> stale_detector -> availability_scan -> booking_receipt (TRAP-54)."""
        result = run_demo_scenario(db_path=self.db_path, sample_dir=self.sample_dir)
        self.assertEqual(result["journal_mode"], "wal")
        self.assertTrue(result["publish_gen1"]["ok"])
        self.assertTrue(result["publish_gen2"]["ok"])
        self.assertEqual(result["scan_cached_hit"]["cache_status"], "CACHE_HIT")
        self.assertNotIn("VN-HALL-A1", result["scan_before_retraction"]["top_venues"])

        # After RT-3001 no-show retraction, stale cache auto-invalidates and VN-HALL-A1 appears.
        self.assertEqual(result["scan_after_retraction"]["cache_status"], "STALE_INVALIDATED")
        self.assertIn("VN-HALL-A1", result["scan_after_retraction"]["top_venues"])

        # After rolling back RT-3001, stale cache invalidates again and VN-HALL-A1 is booked again.
        self.assertTrue(result["rollback"]["ok"])
        self.assertEqual(result["scan_after_rollback"]["cache_status"], "STALE_INVALIDATED")
        self.assertNotIn("VN-HALL-A1", result["scan_after_rollback"]["top_venues"])
        self.assertGreaterEqual(len(result["drift_alerts"]), 2)
        self.assertGreaterEqual(result["reconciliation"]["total_receipts"], 8)

    def test_degraded_pipeline_isolates_dirty_data_conflicts_and_empty_state(self) -> None:
        """Degraded mode verifies TRAP-23, TRAP-25, TRAP-26, TRAP-43 end-to-end without crashes."""
        out = run_degraded_scenario(db_path=self.db_path, sample_dir=self.sample_dir)
        self.assertEqual(out["dirty_events_accepted"], 1)
        self.assertEqual(out["dirty_events_quarantined"], 5)
        self.assertEqual(out["optimistic_lock_conflict"]["status"], "OPTIMISTIC_LOCK_CONFLICT")
        self.assertEqual(out["window_overlap_conflict"]["status"], "WINDOW_OVERLAP_CONFLICT")
        self.assertEqual(out["empty_availability_scan"]["status"], "NO_AVAILABLE_VENUE")
        self.assertTrue(out["empty_state_verification"]["verified"])
        self.assertEqual(out["empty_state_verification"]["primary_cause"], "CAPACITY_EXCEEDED")
        self.assertEqual(out["zero_safe_metrics"]["precision_at_k"], 0.0)

    def test_http_dispatch_full_api_lifecycle(self) -> None:
        runtime = EngineRuntime.create(self.db_path)
        baseline = json.loads((self.sample_dir / "baseline_venues.json").read_text(encoding="utf-8"))
        delta = json.loads((self.sample_dir / "delta_slot_updates.json").read_text(encoding="utf-8"))

        code, health = dispatch_request(runtime, "GET", "/healthz")
        self.assertEqual(code, 200)
        self.assertEqual(health["journal_mode"], "wal")

        code, routes = dispatch_request(runtime, "GET", "/routes")
        self.assertEqual(code, 200)
        self.assertGreaterEqual(len(routes["routes"]), 10)

        code, base_res = dispatch_request(runtime, "POST", "/api/v1/baseline", baseline)
        self.assertEqual(code, 200)
        self.assertTrue(base_res["decision"]["ok"])

        # Stale revision publish returns 409 Conflict (TRAP-26).
        stale_delta = dict(delta)
        stale_delta["expected_revision"] = 0
        code, conflict_res = dispatch_request(runtime, "POST", "/api/v1/publish", stale_delta)
        self.assertEqual(code, 409)
        self.assertEqual(conflict_res["decision"]["status"], "OPTIMISTIC_LOCK_CONFLICT")

        # Valid revision publish returns 200.
        valid_delta = dict(delta)
        valid_delta["expected_revision"] = 1
        code, pub_res = dispatch_request(runtime, "POST", "/api/v1/publish", valid_delta)
        self.assertEqual(code, 200)
        self.assertEqual(pub_res["decision"]["revision"], 2)

        # Scan -> retract -> scan -> rollback -> receipts.
        scan_payload = {
            "scope": "cn-east-expo",
            "partition_date": "2026-12-10",
            "query_text": "4k-led-wall simultaneous-interpretation",
            "start": "09:00",
            "end": "10:30",
            "min_capacity": 200,
            "top_k": 5,
        }
        code, s1 = dispatch_request(runtime, "POST", "/api/v1/scan", scan_payload)
        self.assertEqual(code, 200)
        self.assertNotIn("VN-HALL-A1", [r["venue_id"] for r in s1["scan"]["results"]])

        code, ret = dispatch_request(
            runtime,
            "POST",
            "/api/v1/retract",
            {
                "scope": "cn-east-expo",
                "partition_date": "2026-12-10",
                "retraction_id": "RT-HTTP-1",
                "venue_id": "VN-HALL-A1",
                "booking_id": "BK-9001",
                "reason": "NOSHOW_TIMEOUT",
                "start": "09:00",
                "end": "10:30",
                "release_slot": True,
            },
        )
        self.assertEqual(code, 200)
        self.assertTrue(ret["retraction"]["slot_released"])

        code, s2 = dispatch_request(runtime, "POST", "/api/v1/scan", scan_payload)
        self.assertEqual(code, 200)
        self.assertEqual(s2["scan"]["cache_status"], "STALE_INVALIDATED")
        self.assertIn("VN-HALL-A1", [r["venue_id"] for r in s2["scan"]["results"]])

        code, rb = dispatch_request(
            runtime,
            "POST",
            "/api/v1/rollback",
            {
                "scope": "cn-east-expo",
                "partition_date": "2026-12-10",
                "retraction_id": "RT-HTTP-1",
            },
        )
        self.assertEqual(code, 200)
        self.assertTrue(rb["rollback"]["ok"])

        code, status = dispatch_request(
            runtime, "GET", "/api/v1/status?scope=cn-east-expo&date=2026-12-10"
        )
        self.assertEqual(code, 200)
        self.assertEqual(status["cursor"]["revision"], 4)

        code, receipts = dispatch_request(
            runtime, "GET", "/api/v1/receipts?scope=cn-east-expo&date=2026-12-10"
        )
        self.assertEqual(code, 200)
        self.assertGreaterEqual(receipts["reconciliation"]["total_receipts"], 6)

    def test_http_batch_scan_endpoint_preserves_batch_invariance(self) -> None:
        """End-to-end HTTP batch invariance check (TRAP-53)."""
        runtime = EngineRuntime.create(self.db_path)
        baseline = json.loads((self.sample_dir / "baseline_venues.json").read_text(encoding="utf-8"))
        dispatch_request(runtime, "POST", "/api/v1/baseline", baseline)

        q1 = {
            "scope": "cn-east-expo",
            "partition_date": "2026-12-10",
            "query_text": "4k-led-wall keynote",
            "start": "12:00",
            "end": "13:30",
            "min_capacity": 100,
            "top_k": 4,
            "use_cache": False,
        }
        q2 = {
            "scope": "cn-east-expo",
            "partition_date": "2026-12-10",
            "query_text": "video-conference roundtable",
            "start": "12:00",
            "end": "13:30",
            "min_capacity": 40,
            "top_k": 4,
            "use_cache": False,
        }
        _, single1 = dispatch_request(runtime, "POST", "/api/v1/scan", q1)
        _, single2 = dispatch_request(runtime, "POST", "/api/v1/scan", q2)
        code, batch = dispatch_request(runtime, "POST", "/api/v1/scan/batch", {"queries": [q1, q2]})
        self.assertEqual(code, 200)
        self.assertEqual(batch["responses"][0]["results"], single1["scan"]["results"])
        self.assertEqual(batch["responses"][1]["results"], single2["scan"]["results"])

    def test_sqlite_wal_persistence_survives_runtime_reopen(self) -> None:
        """Persisted active shard, tombstones, and receipts survive opening a fresh EngineRuntime."""
        rt1 = EngineRuntime.create(self.db_path)
        baseline = json.loads((self.sample_dir / "baseline_venues.json").read_text(encoding="utf-8"))
        dispatch_request(rt1, "POST", "/api/v1/baseline", baseline)
        dispatch_request(
            rt1,
            "POST",
            "/api/v1/retract",
            {
                "scope": "cn-east-expo",
                "partition_date": "2026-12-10",
                "retraction_id": "RT-PERSIST",
                "venue_id": "VN-HALL-A1",
                "booking_id": "BK-9001",
                "reason": "NOSHOW_TIMEOUT",
                "start": "09:00",
                "end": "10:30",
                "release_slot": True,
            },
        )

        # Reopen fresh EngineRuntime pointing to the same SQLite WAL file.
        rt2 = EngineRuntime.create(self.db_path)
        cursor = rt2.fence.get_cursor("cn-east-expo", "2026-12-10")
        assert cursor is not None
        self.assertEqual(cursor.revision, 2)
        self.assertEqual(cursor.tombstone_watermark, 1)
        resp = rt2.scanner.scan_single(
            AvailabilityQuery(
                scope="cn-east-expo",
                partition_date="2026-12-10",
                query_text="4k-led-wall",
                start_min=540,
                end_min=630,
                min_capacity=300,
                top_k=3,
            )
        )
        self.assertEqual([r.venue_id for r in resp.results], ["VN-HALL-A1"])


if __name__ == "__main__":
    unittest.main()
