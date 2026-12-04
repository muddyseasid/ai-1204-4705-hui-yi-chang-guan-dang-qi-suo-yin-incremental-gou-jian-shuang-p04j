"""Public data contracts for M5 availability_scan multi-channel retrieval."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class ScanStatus(str, Enum):
    OK = "OK"
    NO_AVAILABLE_VENUE = "NO_AVAILABLE_VENUE"
    NO_ACTIVE_SHARD = "NO_ACTIVE_SHARD"
    EMPTY_CORPUS = "EMPTY_CORPUS"
    INVALID_QUERY = "INVALID_QUERY"


@dataclass(frozen=True)
class AvailabilityQuery:
    scope: str
    partition_date: str
    query_text: str
    start_min: int
    end_min: int
    min_capacity: int = 1
    top_k: int = 5
    preferred_campus: str | None = None
    use_cache: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "scope": self.scope,
            "partition_date": self.partition_date,
            "query_text": self.query_text,
            "start_min": self.start_min,
            "end_min": self.end_min,
            "min_capacity": self.min_capacity,
            "top_k": self.top_k,
            "preferred_campus": self.preferred_campus,
            "use_cache": self.use_cache,
        }


@dataclass(frozen=True)
class VenueCandidateResult:
    rank: int
    venue_id: str
    name: str
    campus: str
    capacity: int
    hourly_rate_cny: float
    bm25_score: float
    slot_fit_score: float
    lexical_zscore: float
    slot_fit_zscore: float
    rrf_score: float
    fused_score: float
    free_slots_count: int
    matched_terms: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "rank": self.rank,
            "venue_id": self.venue_id,
            "name": self.name,
            "campus": self.campus,
            "capacity": self.capacity,
            "hourly_rate_cny": self.hourly_rate_cny,
            "bm25_score": round(self.bm25_score, 6),
            "slot_fit_score": round(self.slot_fit_score, 6),
            "lexical_zscore": round(self.lexical_zscore, 6),
            "slot_fit_zscore": round(self.slot_fit_zscore, 6),
            "rrf_score": round(self.rrf_score, 6),
            "fused_score": round(self.fused_score, 6),
            "free_slots_count": self.free_slots_count,
            "matched_terms": list(self.matched_terms),
        }


@dataclass(frozen=True)
class CandidateBreakdown:
    total_venues: int
    qualified_count: int
    booked_out_count: int
    maintenance_blocked_count: int
    capacity_filtered_count: int
    outside_open_window_count: int

    def to_dict(self) -> dict[str, int]:
        return {
            "total_venues": self.total_venues,
            "qualified_count": self.qualified_count,
            "booked_out_count": self.booked_out_count,
            "maintenance_blocked_count": self.maintenance_blocked_count,
            "capacity_filtered_count": self.capacity_filtered_count,
            "outside_open_window_count": self.outside_open_window_count,
        }


@dataclass(frozen=True)
class AvailabilityMetrics:
    precision_at_k: float
    recall_at_k: float
    ndcg_at_k: float
    availability_ratio: float
    empty_state: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "precision_at_k": round(self.precision_at_k, 6),
            "recall_at_k": round(self.recall_at_k, 6),
            "ndcg_at_k": round(self.ndcg_at_k, 6),
            "availability_ratio": round(self.availability_ratio, 6),
            "empty_state": self.empty_state,
        }


@dataclass(frozen=True)
class ScanResponse:
    status: ScanStatus
    scope: str
    partition_date: str
    generation_id: str | None
    shard_digest: str
    tombstone_watermark: int
    query_fingerprint: str
    cache_status: str
    empty_state: bool
    results: tuple[VenueCandidateResult, ...] = ()
    breakdown: CandidateBreakdown = field(
        default_factory=lambda: CandidateBreakdown(0, 0, 0, 0, 0, 0)
    )
    reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status.value,
            "scope": self.scope,
            "partition_date": self.partition_date,
            "generation_id": self.generation_id,
            "shard_digest": self.shard_digest,
            "tombstone_watermark": self.tombstone_watermark,
            "query_fingerprint": self.query_fingerprint,
            "cache_status": self.cache_status,
            "empty_state": self.empty_state,
            "results": [r.to_dict() for r in self.results],
            "breakdown": self.breakdown.to_dict(),
            "reason": self.reason,
        }


@dataclass(frozen=True)
class BatchScanResponse:
    scope: str
    partition_date: str
    generation_id: str | None
    shard_digest: str
    tombstone_watermark: int
    responses: tuple[ScanResponse, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "scope": self.scope,
            "partition_date": self.partition_date,
            "generation_id": self.generation_id,
            "shard_digest": self.shard_digest,
            "tombstone_watermark": self.tombstone_watermark,
            "count": len(self.responses),
            "responses": [r.to_dict() for r in self.responses],
        }
