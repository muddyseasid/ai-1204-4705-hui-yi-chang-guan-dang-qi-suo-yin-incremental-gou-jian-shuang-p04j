"""Service layer for M5 availability_scan pinned-generation retrieval with Batch Invariance (TRAP-53)."""

from __future__ import annotations

from typing import Any

from venue_slot_index.availability_scan.contracts import (
    AvailabilityMetrics,
    AvailabilityQuery,
    BatchScanResponse,
    CandidateBreakdown,
    ScanResponse,
    ScanStatus,
    VenueCandidateResult,
)
from venue_slot_index.availability_scan.hybrid_ranker import (
    compute_retrieval_metrics,
    rank_venues_in_shard,
)
from venue_slot_index.core.slot_ledger import PolicyConfig, SlotLedger
from venue_slot_index.publish_fence.contracts import FenceCursorState
from venue_slot_index.publish_fence.service import PublishFenceService
from venue_slot_index.slot_changelog.contracts import HalfOpenInterval
from venue_slot_index.stale_detector.contracts import CacheProbeStatus
from venue_slot_index.stale_detector.service import StaleDetectorService
from venue_slot_index.timegrid_indexer.contracts import IndexShardSnapshot


class AvailabilityScanService:
    """Executes single and batch venue availability queries bound to the active shard generation."""

    def __init__(
        self,
        ledger: SlotLedger,
        policy: PolicyConfig,
        fence: PublishFenceService,
        stale_detector: StaleDetectorService,
    ) -> None:
        self.ledger = ledger
        self.policy = policy
        self.fence = fence
        self.stale_detector = stale_detector

    def scan_single(self, query: AvailabilityQuery) -> ScanResponse:
        validation_err = self._validate_query(query)
        if validation_err is not None:
            return ScanResponse(
                status=ScanStatus.INVALID_QUERY,
                scope=query.scope,
                partition_date=query.partition_date,
                generation_id=None,
                shard_digest="",
                tombstone_watermark=0,
                query_fingerprint="",
                cache_status="BYPASSED",
                empty_state=True,
                reason=validation_err,
            )

        active_bundle = self.fence.get_active_shard(query.scope, query.partition_date)
        if active_bundle is None:
            return ScanResponse(
                status=ScanStatus.NO_ACTIVE_SHARD,
                scope=query.scope,
                partition_date=query.partition_date,
                generation_id=None,
                shard_digest="",
                tombstone_watermark=0,
                query_fingerprint="",
                cache_status="BYPASSED",
                empty_state=True,
                reason="No active shard generation committed for requested scope/date",
            )

        cursor, shard = active_bundle
        return self._execute_against_pinned_shard(cursor, shard, query)

    def scan_batch(self, queries: list[AvailabilityQuery]) -> BatchScanResponse:
        """Execute batch queries with strict per-query isolation for Batch Invariance (TRAP-53)."""
        if not queries:
            return BatchScanResponse(
                scope="",
                partition_date="",
                generation_id=None,
                shard_digest="",
                tombstone_watermark=0,
                responses=(),
            )

        # Pin active shard per (scope, partition_date) once so batch reads a consistent snapshot.
        pinned: dict[tuple[str, str], tuple[FenceCursorState, IndexShardSnapshot] | None] = {}
        responses: list[ScanResponse] = []

        for query in queries:
            validation_err = self._validate_query(query)
            if validation_err is not None:
                responses.append(
                    ScanResponse(
                        status=ScanStatus.INVALID_QUERY,
                        scope=query.scope,
                        partition_date=query.partition_date,
                        generation_id=None,
                        shard_digest="",
                        tombstone_watermark=0,
                        query_fingerprint="",
                        cache_status="BYPASSED",
                        empty_state=True,
                        reason=validation_err,
                    )
                )
                continue

            key = (query.scope, query.partition_date)
            if key not in pinned:
                pinned[key] = self.fence.get_active_shard(query.scope, query.partition_date)
            bundle = pinned[key]
            if bundle is None:
                responses.append(
                    ScanResponse(
                        status=ScanStatus.NO_ACTIVE_SHARD,
                        scope=query.scope,
                        partition_date=query.partition_date,
                        generation_id=None,
                        shard_digest="",
                        tombstone_watermark=0,
                        query_fingerprint="",
                        cache_status="BYPASSED",
                        empty_state=True,
                        reason="No active shard generation committed for requested scope/date",
                    )
                )
                continue
            cursor, shard = bundle
            responses.append(self._execute_against_pinned_shard(cursor, shard, query))

        first_key = (queries[0].scope, queries[0].partition_date)
        first_bundle = pinned.get(first_key)
        first_cursor = first_bundle[0] if first_bundle else None
        return BatchScanResponse(
            scope=queries[0].scope,
            partition_date=queries[0].partition_date,
            generation_id=first_cursor.active_generation_id if first_cursor else None,
            shard_digest=first_cursor.shard_digest if first_cursor else "",
            tombstone_watermark=first_cursor.tombstone_watermark if first_cursor else 0,
            responses=tuple(responses),
        )

    def evaluate_response(
        self,
        response: ScanResponse,
        relevant_venue_ids: set[str],
        k: int = 5,
    ) -> AvailabilityMetrics:
        ranked_ids = [item.venue_id for item in response.results]
        return compute_retrieval_metrics(
            ranked_ids=ranked_ids,
            relevant_ids=relevant_venue_ids,
            total_venues=response.breakdown.total_venues,
            available_venues=response.breakdown.qualified_count,
            k=k,
        )

    def _execute_against_pinned_shard(
        self,
        cursor: FenceCursorState,
        shard: IndexShardSnapshot,
        query: AvailabilityQuery,
    ) -> ScanResponse:
        query_fp = self.stale_detector.fingerprint_query(
            scope=query.scope,
            partition_date=query.partition_date,
            query_text=query.query_text,
            start_min=query.start_min,
            end_min=query.end_min,
            min_capacity=query.min_capacity,
            top_k=query.top_k,
            preferred_campus=query.preferred_campus,
        )

        cache_status = "BYPASSED"
        if query.use_cache:
            probe = self.stale_detector.probe_cache(cursor, query_fp)
            cache_status = probe.status.value
            if probe.status == CacheProbeStatus.CACHE_HIT and probe.cached_payload is not None:
                return self._response_from_cached_payload(probe.cached_payload, cache_status)

        if not shard.venues:
            resp = ScanResponse(
                status=ScanStatus.EMPTY_CORPUS,
                scope=query.scope,
                partition_date=query.partition_date,
                generation_id=cursor.active_generation_id,
                shard_digest=cursor.shard_digest,
                tombstone_watermark=cursor.tombstone_watermark,
                query_fingerprint=query_fp,
                cache_status=cache_status,
                empty_state=True,
                breakdown=CandidateBreakdown(0, 0, 0, 0, 0, 0),
                reason="Active shard contains zero venues",
            )
            if query.use_cache:
                self.stale_detector.store_cache(cursor, query_fp, resp.to_dict())
            return resp

        ranked, breakdown = rank_venues_in_shard(
            shard=shard,
            query=query,
            bm25_k1=self.policy.bm25_k1,
            bm25_b=self.policy.bm25_b,
            rrf_k=self.policy.rrf_k,
            lexical_weight=self.policy.lexical_weight,
            slot_fit_weight=self.policy.slot_fit_weight,
            zscore_blend=self.policy.zscore_blend,
        )

        if not ranked:
            reason = (
                f"Zero venues available for [{query.start_min}, {query.end_min}): "
                f"booked_out={breakdown.booked_out_count}, "
                f"maintenance_blocked={breakdown.maintenance_blocked_count}, "
                f"capacity_filtered={breakdown.capacity_filtered_count}, "
                f"outside_open={breakdown.outside_open_window_count}"
            )
            resp = ScanResponse(
                status=ScanStatus.NO_AVAILABLE_VENUE,
                scope=query.scope,
                partition_date=query.partition_date,
                generation_id=cursor.active_generation_id,
                shard_digest=cursor.shard_digest,
                tombstone_watermark=cursor.tombstone_watermark,
                query_fingerprint=query_fp,
                cache_status=cache_status,
                empty_state=True,
                results=(),
                breakdown=breakdown,
                reason=reason,
            )
        else:
            resp = ScanResponse(
                status=ScanStatus.OK,
                scope=query.scope,
                partition_date=query.partition_date,
                generation_id=cursor.active_generation_id,
                shard_digest=cursor.shard_digest,
                tombstone_watermark=cursor.tombstone_watermark,
                query_fingerprint=query_fp,
                cache_status=cache_status,
                empty_state=False,
                results=tuple(ranked),
                breakdown=breakdown,
                reason=f"Matched {len(ranked)} available venue(s) in generation {cursor.active_generation_id}",
            )

        if query.use_cache:
            self.stale_detector.store_cache(cursor, query_fp, resp.to_dict())
        return resp

    @staticmethod
    def _validate_query(query: AvailabilityQuery) -> str | None:
        if query.min_capacity < 0:
            return f"min_capacity must be non-negative: {query.min_capacity}"
        if query.top_k <= 0:
            return f"top_k must be positive: {query.top_k}"
        try:
            HalfOpenInterval(query.start_min, query.end_min)
        except ValueError as exc:
            return str(exc)
        return None

    @staticmethod
    def _response_from_cached_payload(payload: dict[str, Any], cache_status: str) -> ScanResponse:
        br = payload.get("breakdown", {})
        breakdown = CandidateBreakdown(
            total_venues=int(br.get("total_venues", 0)),
            qualified_count=int(br.get("qualified_count", 0)),
            booked_out_count=int(br.get("booked_out_count", 0)),
            maintenance_blocked_count=int(br.get("maintenance_blocked_count", 0)),
            capacity_filtered_count=int(br.get("capacity_filtered_count", 0)),
            outside_open_window_count=int(br.get("outside_open_window_count", 0)),
        )
        results = tuple(
            VenueCandidateResult(
                rank=int(item["rank"]),
                venue_id=str(item["venue_id"]),
                name=str(item["name"]),
                campus=str(item["campus"]),
                capacity=int(item["capacity"]),
                hourly_rate_cny=float(item["hourly_rate_cny"]),
                bm25_score=float(item["bm25_score"]),
                slot_fit_score=float(item["slot_fit_score"]),
                lexical_zscore=float(item["lexical_zscore"]),
                slot_fit_zscore=float(item["slot_fit_zscore"]),
                rrf_score=float(item["rrf_score"]),
                fused_score=float(item["fused_score"]),
                free_slots_count=int(item["free_slots_count"]),
                matched_terms=tuple(item.get("matched_terms", [])),
            )
            for item in payload.get("results", [])
        )
        return ScanResponse(
            status=ScanStatus(str(payload["status"])),
            scope=str(payload["scope"]),
            partition_date=str(payload["partition_date"]),
            generation_id=payload.get("generation_id"),
            shard_digest=str(payload.get("shard_digest", "")),
            tombstone_watermark=int(payload.get("tombstone_watermark", 0)),
            query_fingerprint=str(payload.get("query_fingerprint", "")),
            cache_status=cache_status,
            empty_state=bool(payload.get("empty_state", False)),
            results=results,
            breakdown=breakdown,
            reason=str(payload.get("reason", "")),
        )
