"""Public data contracts for M2 timegrid_indexer dual-path shard construction."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class LexicalPosting:
    venue_id: str
    term_freq: int
    doc_length: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "venue_id": self.venue_id,
            "term_freq": self.term_freq,
            "doc_length": self.doc_length,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> LexicalPosting:
        return cls(
            venue_id=str(raw["venue_id"]),
            term_freq=int(raw["term_freq"]),
            doc_length=int(raw["doc_length"]),
        )


@dataclass(frozen=True)
class VenueTimegridEntry:
    venue_id: str
    name: str
    campus: str
    capacity: int
    hourly_rate_cny: float
    open_start_min: int
    open_end_min: int
    open_mask: int
    booked_mask: int
    maintenance_mask: int
    free_slots_count: int
    doc_length: int
    facilities: tuple[str, ...]
    tags: tuple[str, ...]
    active_bookings: tuple[dict[str, Any], ...]

    @property
    def unavailable_mask(self) -> int:
        return self.booked_mask | self.maintenance_mask

    @property
    def available_mask(self) -> int:
        return self.open_mask & (~self.unavailable_mask)

    def to_dict(self) -> dict[str, Any]:
        return {
            "venue_id": self.venue_id,
            "name": self.name,
            "campus": self.campus,
            "capacity": self.capacity,
            "hourly_rate_cny": self.hourly_rate_cny,
            "open_start_min": self.open_start_min,
            "open_end_min": self.open_end_min,
            "open_mask": self.open_mask,
            "booked_mask": self.booked_mask,
            "maintenance_mask": self.maintenance_mask,
            "free_slots_count": self.free_slots_count,
            "doc_length": self.doc_length,
            "facilities": list(self.facilities),
            "tags": list(self.tags),
            "active_bookings": list(self.active_bookings),
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> VenueTimegridEntry:
        return cls(
            venue_id=str(raw["venue_id"]),
            name=str(raw["name"]),
            campus=str(raw["campus"]),
            capacity=int(raw["capacity"]),
            hourly_rate_cny=float(raw["hourly_rate_cny"]),
            open_start_min=int(raw["open_start_min"]),
            open_end_min=int(raw["open_end_min"]),
            open_mask=int(raw["open_mask"]),
            booked_mask=int(raw["booked_mask"]),
            maintenance_mask=int(raw["maintenance_mask"]),
            free_slots_count=int(raw["free_slots_count"]),
            doc_length=int(raw["doc_length"]),
            facilities=tuple(raw.get("facilities", [])),
            tags=tuple(raw.get("tags", [])),
            active_bookings=tuple(raw.get("active_bookings", [])),
        )


@dataclass(frozen=True)
class ShardBuildMetrics:
    venue_count: int
    term_count: int
    total_active_bookings: int
    total_free_buckets: int
    avg_doc_length: float
    incremental: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "venue_count": self.venue_count,
            "term_count": self.term_count,
            "total_active_bookings": self.total_active_bookings,
            "total_free_buckets": self.total_free_buckets,
            "avg_doc_length": round(self.avg_doc_length, 4),
            "incremental": self.incremental,
        }


@dataclass(frozen=True)
class IndexShardSnapshot:
    shard_id: str
    scope: str
    partition_date: str
    granularity_minutes: int
    shard_digest: str
    policy_digest: str
    avg_doc_length: float
    venues: dict[str, VenueTimegridEntry]
    inverted_index: dict[str, tuple[LexicalPosting, ...]]
    metrics: ShardBuildMetrics

    def to_dict(self) -> dict[str, Any]:
        return {
            "shard_id": self.shard_id,
            "scope": self.scope,
            "partition_date": self.partition_date,
            "granularity_minutes": self.granularity_minutes,
            "shard_digest": self.shard_digest,
            "policy_digest": self.policy_digest,
            "avg_doc_length": self.avg_doc_length,
            "venues": {k: v.to_dict() for k, v in sorted(self.venues.items())},
            "inverted_index": {
                term: [p.to_dict() for p in postings]
                for term, postings in sorted(self.inverted_index.items())
            },
            "metrics": self.metrics.to_dict(),
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> IndexShardSnapshot:
        venues = {k: VenueTimegridEntry.from_dict(v) for k, v in raw.get("venues", {}).items()}
        inverted = {
            term: tuple(LexicalPosting.from_dict(p) for p in postings)
            for term, postings in raw.get("inverted_index", {}).items()
        }
        m = raw.get("metrics", {})
        metrics = ShardBuildMetrics(
            venue_count=int(m.get("venue_count", len(venues))),
            term_count=int(m.get("term_count", len(inverted))),
            total_active_bookings=int(m.get("total_active_bookings", 0)),
            total_free_buckets=int(m.get("total_free_buckets", 0)),
            avg_doc_length=float(m.get("avg_doc_length", raw.get("avg_doc_length", 0.0))),
            incremental=bool(m.get("incremental", False)),
        )
        return cls(
            shard_id=str(raw["shard_id"]),
            scope=str(raw["scope"]),
            partition_date=str(raw["partition_date"]),
            granularity_minutes=int(raw["granularity_minutes"]),
            shard_digest=str(raw["shard_digest"]),
            policy_digest=str(raw["policy_digest"]),
            avg_doc_length=float(raw["avg_doc_length"]),
            venues=venues,
            inverted_index=inverted,
            metrics=metrics,
        )
