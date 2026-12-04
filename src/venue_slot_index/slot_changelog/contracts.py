"""Public data contracts for M1 slot_changelog."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class SlotOperation(str, Enum):
    BOOK = "BOOK"
    RELEASE = "RELEASE"
    MAINTENANCE = "MAINTENANCE"


@dataclass(frozen=True)
class HalfOpenInterval:
    """Half-open minute interval [start_min, end_min) within a single day [0, 1440]."""

    start_min: int
    end_min: int

    def __post_init__(self) -> None:
        if self.start_min < 0 or self.end_min > 1440:
            raise ValueError(f"Interval out of day bounds: [{self.start_min}, {self.end_min})")
        if self.start_min >= self.end_min:
            raise ValueError(f"Half-open interval requires start_min < end_min: [{self.start_min}, {self.end_min})")

    @property
    def duration_minutes(self) -> int:
        return self.end_min - self.start_min

    def contains_minute(self, minute: int) -> bool:
        return self.start_min <= minute < self.end_min

    def overlaps(self, other: HalfOpenInterval) -> bool:
        return self.start_min < other.end_min and other.start_min < self.end_min

    def is_adjacent(self, other: HalfOpenInterval) -> bool:
        return self.end_min == other.start_min or other.end_min == self.start_min

    def overlap_span(self, other: HalfOpenInterval) -> tuple[int, int] | None:
        if not self.overlaps(other):
            return None
        return (max(self.start_min, other.start_min), min(self.end_min, other.end_min))

    def to_dict(self) -> dict[str, int]:
        return {
            "start_min": self.start_min,
            "end_min": self.end_min,
            "duration_minutes": self.duration_minutes,
        }


@dataclass(frozen=True)
class VenueProfile:
    scope: str
    partition_date: str
    venue_id: str
    name: str
    campus: str
    capacity: int
    hourly_rate_cny: float
    open_window: HalfOpenInterval
    facilities: tuple[str, ...] = ()
    tags: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "scope": self.scope,
            "partition_date": self.partition_date,
            "venue_id": self.venue_id,
            "name": self.name,
            "campus": self.campus,
            "capacity": self.capacity,
            "hourly_rate_cny": self.hourly_rate_cny,
            "open_window": self.open_window.to_dict(),
            "facilities": list(self.facilities),
            "tags": list(self.tags),
        }


@dataclass(frozen=True)
class SlotChangeEvent:
    event_id: str
    scope: str
    partition_date: str
    venue_id: str
    booking_id: str
    op: SlotOperation
    interval: HalfOpenInterval
    slot_buckets: tuple[int, ...]
    attendees: int
    organizer: str
    timestamp_epoch: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "scope": self.scope,
            "partition_date": self.partition_date,
            "venue_id": self.venue_id,
            "booking_id": self.booking_id,
            "op": self.op.value,
            "interval": self.interval.to_dict(),
            "slot_buckets": list(self.slot_buckets),
            "attendees": self.attendees,
            "organizer": self.organizer,
            "timestamp_epoch": self.timestamp_epoch,
        }


@dataclass(frozen=True)
class DirtyEventRecord:
    event_id: str
    reason_code: str
    detail: str
    raw_payload: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "reason_code": self.reason_code,
            "detail": self.detail,
            "raw_payload": self.raw_payload,
        }


@dataclass(frozen=True)
class ChangelogBatchResult:
    scope: str
    partition_date: str
    accepted: tuple[SlotChangeEvent, ...]
    quarantined: tuple[DirtyEventRecord, ...]
    venues_upserted: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "scope": self.scope,
            "partition_date": self.partition_date,
            "accepted_count": len(self.accepted),
            "quarantined_count": len(self.quarantined),
            "venues_upserted": self.venues_upserted,
            "accepted": [item.to_dict() for item in self.accepted],
            "quarantined": [item.to_dict() for item in self.quarantined],
        }
