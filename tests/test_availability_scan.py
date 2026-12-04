"""Dedicated unit tests for M5 availability_scan (covers TRAP-32, TRAP-43, TRAP-50, TRAP-53)."""

from __future__ import annotations

import math
import tempfile
import unittest
from pathlib import Path

from venue_slot_index.availability_scan.contracts import AvailabilityQuery, ScanStatus
from venue_slot_index.availability_scan.hybrid_ranker import (
    compute_retrieval_metrics,
    fuse_calibrated_channels,
    welford_mean_std,
    welford_zscore_map,
)
from venue_slot_index.availability_scan.service import AvailabilityScanService
from venue_slot_index.core.slot_ledger import SlotLedger, load_policy_config
from venue_slot_index.publish_fence.contracts import EffectiveWindow, PublishRequest
from venue_slot_index.publish_fence.service import PublishFenceService
from venue_slot_index.slot_changelog.service import SlotChangelogService
from venue_slot_index.stale_detector.service import StaleDetectorService
from venue_slot_index.timegrid_indexer.service import TimegridIndexerService


class TestAvailabilityScan(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.ledger = SlotLedger(Path(self._tmp.name) / "scan.sqlite3")
        self.policy = load_policy_config()
        self.changelog = SlotChangelogService(self.ledger, self.policy)
        self.indexer = TimegridIndexerService(self.ledger, self.policy)
        self.fence = PublishFenceService(self.ledger, self.policy)
        self.stale = StaleDetectorService(self.ledger, self.policy)
        self.scanner = AvailabilityScanService(self.ledger, self.policy, self.fence, self.stale)
        self.scope = "cn-scan"
        self.pdate = "2026-12-10"

        self.changelog.ingest_baseline(
            {
                "scope": self.scope,
                "partition_date": self.pdate,
                "venues": [
                    {
                        "venue_id": "VN-S1",
                        "name": "云端主报告厅 S1",
                        "campus": "东区会展中心",
                        "capacity": 400,
                        "hourly_rate_cny": 6000.0,
                        "open_start": "08:00",
                        "open_end": "21:00",
                        "facilities": ["4k-led-wall", "simultaneous-interpretation", "livestream-encoder"],
                        "tags": ["keynote", "plenary"],
                        "initial_bookings": [
                            {"booking_id": "BK-S1", "start": "09:00", "end": "10:30", "attendees": 350}
                        ],
                    },
                    {
                        "venue_id": "VN-S2",
                        "name": "演播发布厅 S2",
                        "campus": "东区会展中心",
                        "capacity": 240,
                        "hourly_rate_cny": 4200.0,
                        "open_start": "08:00",
                        "open_end": "21:00",
                        "facilities": ["4k-led-wall", "livestream-encoder", "stage-lighting"],
                        "tags": ["product-launch", "keynote"],
                        "initial_bookings": [],
                    },
                    {
                        "venue_id": "VN-S3",
                        "name": "静谧圆桌厅 S3",
                        "campus": "南区研发楼",
                        "capacity": 120,
                        "hourly_rate_cny": 2100.0,
                        "open_start": "08:00",
                        "open_end": "21:00",
                        "facilities": ["simultaneous-interpretation", "video-conference"],
                        "tags": ["roundtable"],
                        "initial_bookings": [
                            {"booking_id": "BK-S3", "start": "14:00", "end": "16:00", "attendees": 80}
                        ],
                    },
                ],
            }
        )
        shard = self.indexer.build_full_shard(self.scope, self.pdate)
        self.fence.commit_shard(
            PublishRequest(
                shard=shard,
                expected_revision=0,
                effective_window=EffectiveWindow(480, 1320),
            )
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_trap32_welford_large_offset_stability_and_zero_variance_guard(self) -> None:
        """TRAP-32: Welford avoids catastrophic cancellation on 1e9+delta and protects zero variance."""
        offset = 1e9
        series = [offset + 1.0, offset + 2.0, offset + 3.0, offset + 4.0]
        mean, std = welford_mean_std(series)
        expected_std = math.sqrt(1.25)
        self.assertAlmostEqual(mean, offset + 2.5, places=6)
        self.assertAlmostEqual(std, expected_std, places=9)

        # Counterexample: naive E[X^2] - E[X]^2 loses precision at 1e9 scale.
        naive_mean = sum(series) / len(series)
        naive_var = (sum(x * x for x in series) / len(series)) - (naive_mean * naive_mean)
        self.assertGreater(abs(naive_var - 1.25), abs(std * std - 1.25))

        z_offset = welford_zscore_map({"a": offset + 1.0, "b": offset + 2.0, "c": offset + 3.0})
        self.assertAlmostEqual(z_offset["b"], 0.0, places=9)
        self.assertAlmostEqual(z_offset["c"], -z_offset["a"], places=9)

        # Zero-variance guard: identical scores must yield 0.0 without ZeroDivisionError or NaN.
        z_const = welford_zscore_map({"v1": 7.5, "v2": 7.5, "v3": 7.5})
        self.assertEqual(z_const, {"v1": 0.0, "v2": 0.0, "v3": 0.0})
        z_single = welford_zscore_map({"only": 42.0})
        self.assertEqual(z_single, {"only": 0.0})

    def test_trap50_heterogeneous_fusion_scale_invariant_vs_naive_linear_sum(self) -> None:
        """TRAP-50: Calibrated RRF+Welford fusion preserves ranking under positive affine scaling."""
        lex_raw = {"VN-A": 8.5, "VN-B": 4.2, "VN-C": 2.1, "VN-D": 0.8}
        slot_raw = {"VN-A": 0.42, "VN-B": 0.91, "VN-C": 0.78, "VN-D": 0.95}

        base_fused = fuse_calibrated_channels(lex_raw, slot_raw)
        base_order = sorted(base_fused.keys(), key=lambda k: (-base_fused[k]["fused_score"], k))

        # Rescale slot_raw by 500x + 1200 (would completely drown BM25 in a naive raw linear sum).
        scaled_slot = {k: v * 500.0 + 1200.0 for k, v in slot_raw.items()}
        scaled_fused = fuse_calibrated_channels(lex_raw, scaled_slot)
        scaled_order = sorted(scaled_fused.keys(), key=lambda k: (-scaled_fused[k]["fused_score"], k))
        self.assertEqual(scaled_order, base_order)
        for vid in base_fused:
            self.assertAlmostEqual(base_fused[vid]["fused_score"], scaled_fused[vid]["fused_score"], places=9)

        # Anti-naive counterexample: naive linear sum changes ranking when one channel is scaled by 500x.
        naive_base = sorted(lex_raw.keys(), key=lambda k: -(0.55 * lex_raw[k] + 0.45 * slot_raw[k]))
        naive_scaled = sorted(lex_raw.keys(), key=lambda k: -(0.55 * lex_raw[k] + 0.45 * scaled_slot[k]))
        self.assertNotEqual(naive_base, naive_scaled)

    def test_trap43_all_booked_or_zero_available_returns_explicit_status_and_safe_metrics(self) -> None:
        """TRAP-43: Zero available venues never divide by zero and emit NO_AVAILABLE_VENUE + 0.0 metrics."""
        # Book remaining venues across 09:00-10:30 so zero venues are free.
        self.changelog.ingest_events(
            scope=self.scope,
            partition_date=self.pdate,
            raw_events=[
                {"event_id": "FB2", "venue_id": "VN-S2", "booking_id": "BK-S2-FULL", "op": "BOOK", "start": "09:00", "end": "10:30", "attendees": 100},
                {"event_id": "FB3", "venue_id": "VN-S3", "booking_id": "BK-S3-FULL", "op": "BOOK", "start": "09:00", "end": "10:30", "attendees": 80},
            ],
        )
        full_shard = self.indexer.build_full_shard(self.scope, self.pdate)
        self.fence.commit_shard(
            PublishRequest(
                shard=full_shard,
                expected_revision=1,
                effective_window=EffectiveWindow(480, 1320),
            )
        )
        resp = self.scanner.scan_single(
            AvailabilityQuery(
                scope=self.scope,
                partition_date=self.pdate,
                query_text="4k-led-wall",
                start_min=540,
                end_min=630,
                min_capacity=50,
                top_k=5,
            )
        )
        self.assertEqual(resp.status, ScanStatus.NO_AVAILABLE_VENUE)
        self.assertTrue(resp.empty_state)
        self.assertEqual(resp.results, ())
        self.assertEqual(resp.breakdown.booked_out_count, 3)

        metrics = self.scanner.evaluate_response(resp, {"VN-S1"}, k=5)
        self.assertTrue(metrics.empty_state)
        self.assertEqual(metrics.precision_at_k, 0.0)
        self.assertEqual(metrics.recall_at_k, 0.0)
        self.assertEqual(metrics.ndcg_at_k, 0.0)
        self.assertEqual(metrics.availability_ratio, 0.0)

        zero_corpus = compute_retrieval_metrics([], set(), total_venues=0, available_venues=0, k=0)
        self.assertTrue(zero_corpus.empty_state)
        self.assertEqual(zero_corpus.availability_ratio, 0.0)

    def test_trap53_batch_invariance_matches_single_scan_item_by_item(self) -> None:
        """TRAP-53: scan_batch([q1, q2, q3]) matches scan_single(q_i) identically for every query."""
        queries = [
            AvailabilityQuery(
                scope=self.scope,
                partition_date=self.pdate,
                query_text="4k-led-wall keynote",
                start_min=630,
                end_min=750,
                min_capacity=100,
                top_k=3,
                use_cache=False,
            ),
            AvailabilityQuery(
                scope=self.scope,
                partition_date=self.pdate,
                query_text="simultaneous-interpretation roundtable",
                start_min=630,
                end_min=750,
                min_capacity=80,
                top_k=3,
                use_cache=False,
            ),
            AvailabilityQuery(
                scope=self.scope,
                partition_date=self.pdate,
                query_text="livestream-encoder",
                start_min=840,
                end_min=960,
                min_capacity=200,
                top_k=3,
                use_cache=False,
            ),
        ]
        singles = [self.scanner.scan_single(q) for q in queries]
        batch = self.scanner.scan_batch(queries)
        self.assertEqual(len(batch.responses), len(singles))

        for single_resp, batch_resp in zip(singles, batch.responses):
            self.assertEqual(batch_resp.status, single_resp.status)
            self.assertEqual(batch_resp.generation_id, single_resp.generation_id)
            self.assertEqual(len(batch_resp.results), len(single_resp.results))
            for s_item, b_item in zip(single_resp.results, batch_resp.results):
                self.assertEqual(b_item.venue_id, s_item.venue_id)
                self.assertEqual(b_item.rank, s_item.rank)
                self.assertAlmostEqual(b_item.fused_score, s_item.fused_score, places=10)
                self.assertAlmostEqual(b_item.bm25_score, s_item.bm25_score, places=10)
                self.assertAlmostEqual(b_item.slot_fit_score, s_item.slot_fit_score, places=10)

    def test_scan_filters_booked_venue_and_ranks_lexical_match_first(self) -> None:
        resp = self.scanner.scan_single(
            AvailabilityQuery(
                scope=self.scope,
                partition_date=self.pdate,
                query_text="4k-led-wall livestream-encoder",
                start_min=540,
                end_min=630,
                min_capacity=100,
                top_k=5,
            )
        )
        self.assertEqual(resp.status, ScanStatus.OK)
        venue_ids = [r.venue_id for r in resp.results]
        self.assertNotIn("VN-S1", venue_ids)
        self.assertEqual(venue_ids[0], "VN-S2")

    def test_invalid_query_and_missing_shard_handled_cleanly(self) -> None:
        bad = self.scanner.scan_single(
            AvailabilityQuery(
                scope=self.scope,
                partition_date=self.pdate,
                query_text="keynote",
                start_min=700,
                end_min=600,
                min_capacity=10,
                top_k=3,
            )
        )
        self.assertEqual(bad.status, ScanStatus.INVALID_QUERY)
        self.assertTrue(bad.empty_state)

        missing = self.scanner.scan_single(
            AvailabilityQuery(
                scope="nonexistent-scope",
                partition_date="2026-12-12",
                query_text="keynote",
                start_min=540,
                end_min=600,
            )
        )
        self.assertEqual(missing.status, ScanStatus.NO_ACTIVE_SHARD)
        self.assertTrue(missing.empty_state)


if __name__ == "__main__":
    unittest.main()
