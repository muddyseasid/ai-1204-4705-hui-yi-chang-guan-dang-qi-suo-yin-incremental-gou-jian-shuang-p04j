"""Public data contracts for M3 publish_fence generation commits and overlap guards."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any

from venue_slot_index.timegrid_indexer.contracts import IndexShardSnapshot


class PublishStatus(str, Enum):
    COMMITTED = "COMMITTED"
    OPTIMISTIC_LOCK_CONFLICT = "OPTIMISTIC_LOCK_CONFLICT"
    WINDOW_OVERLAP_CONFLICT = "WINDOW_OVERLAP_CONFLICT"
    INVALID_WINDOW = "INVALID_WINDOW"


@dataclass(frozen=True)
class EffectiveWindow:
    start_min: int
    end_min: int

    def __post_init__(self) -> None:
        if self.start_min < 0 or self.end_min > 1440 or self.start_min >= self.end_min:
            raise ValueError(f"Invalid effective window: [{self.start_min}, {self.end_min})")

    def overlaps(self, other: EffectiveWindow) -> bool:
        return self.start_min < other.end_min and other.start_min < self.end_min

    def overlap_span(self, other: EffectiveWindow) -> tuple[int, int] | None:
        if not self.overlaps(other):
            return None
        return (max(self.start_min, other.start_min), min(self.end_min, other.end_min))

    def to_dict(self) -> dict[str, int]:
        return {"start_min": self.start_min, "end_min": self.end_min}


@dataclass(frozen=True)
class WindowConflict:
    existing_generation_id: str
    existing_start_min: int
    existing_end_min: int
    overlap_start_min: int
    overlap_end_min: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "existing_generation_id": self.existing_generation_id,
            "existing_window": [self.existing_start_min, self.existing_end_min],
            "overlap_span": [self.overlap_start_min, self.overlap_end_min],
        }


@dataclass(frozen=True)
class PublishRequest:
    shard: IndexShardSnapshot
    expected_revision: int
    effective_window: EffectiveWindow
    allow_supersede: bool = True
    supersede_generation_id: str | None = None
    tombstone_watermark_increment: int = 0


@dataclass(frozen=True)
class FenceCursorState:
    scope: str
    partition_date: str
    active_generation_id: str
    revision: int
    shard_digest: str
    policy_digest: str
    tombstone_watermark: int
    updated_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "scope": self.scope,
            "partition_date": self.partition_date,
            "active_generation_id": self.active_generation_id,
            "revision": self.revision,
            "shard_digest": self.shard_digest,
            "policy_digest": self.policy_digest,
            "tombstone_watermark": self.tombstone_watermark,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class PublishDecision:
    status: PublishStatus
    generation_id: str | None
    revision: int
    expected_revision: int
    shard_digest: str
    policy_digest: str
    tombstone_watermark: int
    conflicts: tuple[WindowConflict, ...] = ()
    superseded_generations: tuple[str, ...] = ()
    reason: str = ""

    @property
    def ok(self) -> bool:
        return self.status == PublishStatus.COMMITTED

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status.value,
            "ok": self.ok,
            "generation_id": self.generation_id,
            "revision": self.revision,
            "expected_revision": self.expected_revision,
            "shard_digest": self.shard_digest,
            "policy_digest": self.policy_digest,
            "tombstone_watermark": self.tombstone_watermark,
            "conflicts": [c.to_dict() for c in self.conflicts],
            "superseded_generations": list(self.superseded_generations),
            "reason": self.reason,
        }
