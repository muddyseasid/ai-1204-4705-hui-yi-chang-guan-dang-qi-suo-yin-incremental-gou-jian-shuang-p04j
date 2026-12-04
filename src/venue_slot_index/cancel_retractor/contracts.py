"""Public data contracts for M4 cancel_retractor no-show tombstones and rollback snapshots."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class RetractionReason(str, Enum):
    NOSHOW_TIMEOUT = "NOSHOW_TIMEOUT"
    VENUE_MAINTENANCE = "VENUE_MAINTENANCE"
    ORGANIZER_CANCEL = "ORGANIZER_CANCEL"
    FORCE_MAJEURE = "FORCE_MAJEURE"


class RetractionStatus(str, Enum):
    APPLIED = "APPLIED"
    IDEMPOTENT_DUPLICATE = "IDEMPOTENT_DUPLICATE"
    BOOKING_NOT_FOUND = "BOOKING_NOT_FOUND"
    FENCE_CONFLICT = "FENCE_CONFLICT"
    NO_ACTIVE_GENERATION = "NO_ACTIVE_GENERATION"
    ROLLED_BACK = "ROLLED_BACK"
    ROLLBACK_NOT_FOUND = "ROLLBACK_NOT_FOUND"


@dataclass(frozen=True)
class RetractionRequest:
    retraction_id: str
    scope: str
    partition_date: str
    venue_id: str
    booking_id: str
    reason: RetractionReason
    start_min: int
    end_min: int
    release_slot: bool = True
    operator: str = "system-retractor"

    def to_dict(self) -> dict[str, Any]:
        return {
            "retraction_id": self.retraction_id,
            "scope": self.scope,
            "partition_date": self.partition_date,
            "venue_id": self.venue_id,
            "booking_id": self.booking_id,
            "reason": self.reason.value,
            "start_min": self.start_min,
            "end_min": self.end_min,
            "release_slot": self.release_slot,
            "operator": self.operator,
        }


@dataclass(frozen=True)
class TombstoneEntry:
    tombstone_seq: int
    retraction_id: str
    scope: str
    partition_date: str
    venue_id: str
    booking_id: str
    reason: str
    start_min: int
    end_min: int
    release_slot: bool
    pre_generation_id: str
    post_generation_id: str
    operator: str
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "tombstone_seq": self.tombstone_seq,
            "retraction_id": self.retraction_id,
            "scope": self.scope,
            "partition_date": self.partition_date,
            "venue_id": self.venue_id,
            "booking_id": self.booking_id,
            "reason": self.reason,
            "start_min": self.start_min,
            "end_min": self.end_min,
            "release_slot": self.release_slot,
            "pre_generation_id": self.pre_generation_id,
            "post_generation_id": self.post_generation_id,
            "operator": self.operator,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class RetractionResult:
    status: RetractionStatus
    retraction_id: str
    booking_id: str
    venue_id: str
    pre_generation_id: str | None
    post_generation_id: str | None
    revision: int
    tombstone_watermark: int
    slot_released: bool
    resulting_state: str
    reason: str = ""

    @property
    def ok(self) -> bool:
        return self.status in (RetractionStatus.APPLIED, RetractionStatus.IDEMPOTENT_DUPLICATE)

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status.value,
            "ok": self.ok,
            "retraction_id": self.retraction_id,
            "booking_id": self.booking_id,
            "venue_id": self.venue_id,
            "pre_generation_id": self.pre_generation_id,
            "post_generation_id": self.post_generation_id,
            "revision": self.revision,
            "tombstone_watermark": self.tombstone_watermark,
            "slot_released": self.slot_released,
            "resulting_state": self.resulting_state,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class RollbackResult:
    status: RetractionStatus
    target_retraction_id: str
    restored_booking_id: str | None
    restored_from_generation_id: str | None
    new_generation_id: str | None
    revision: int
    tombstone_watermark: int
    reason: str = ""

    @property
    def ok(self) -> bool:
        return self.status == RetractionStatus.ROLLED_BACK

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status.value,
            "ok": self.ok,
            "target_retraction_id": self.target_retraction_id,
            "restored_booking_id": self.restored_booking_id,
            "restored_from_generation_id": self.restored_from_generation_id,
            "new_generation_id": self.new_generation_id,
            "revision": self.revision,
            "tombstone_watermark": self.tombstone_watermark,
            "reason": self.reason,
        }
