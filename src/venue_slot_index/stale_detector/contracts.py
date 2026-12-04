"""Public data contracts for M6 stale_detector fingerprint validation and cache invalidation."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from venue_slot_index.publish_fence.contracts import FenceCursorState


class CacheProbeStatus(str, Enum):
    CACHE_HIT = "CACHE_HIT"
    CACHE_MISS = "CACHE_MISS"
    STALE_INVALIDATED = "STALE_INVALIDATED"


@dataclass(frozen=True)
class VersionFingerprint:
    generation_id: str
    shard_digest: str
    policy_digest: str
    tombstone_watermark: int

    @classmethod
    def from_cursor(cls, cursor: FenceCursorState) -> VersionFingerprint:
        return cls(
            generation_id=cursor.active_generation_id,
            shard_digest=cursor.shard_digest,
            policy_digest=cursor.policy_digest,
            tombstone_watermark=cursor.tombstone_watermark,
        )

    def matches(self, other: VersionFingerprint) -> bool:
        return (
            self.generation_id == other.generation_id
            and self.shard_digest == other.shard_digest
            and self.policy_digest == other.policy_digest
            and self.tombstone_watermark == other.tombstone_watermark
        )

    def diff_fields(self, expected: VersionFingerprint) -> list[str]:
        diffs: list[str] = []
        if self.generation_id != expected.generation_id:
            diffs.append("generation_id")
        if self.shard_digest != expected.shard_digest:
            diffs.append("shard_digest")
        if self.policy_digest != expected.policy_digest:
            diffs.append("policy_digest")
        if self.tombstone_watermark != expected.tombstone_watermark:
            diffs.append("tombstone_watermark")
        return diffs

    def to_dict(self) -> dict[str, Any]:
        return {
            "generation_id": self.generation_id,
            "shard_digest": self.shard_digest,
            "policy_digest": self.policy_digest,
            "tombstone_watermark": self.tombstone_watermark,
        }


@dataclass(frozen=True)
class CacheProbeResult:
    status: CacheProbeStatus
    query_fingerprint: str
    expected_version: VersionFingerprint
    observed_version: VersionFingerprint | None = None
    drift_fields: tuple[str, ...] = ()
    cached_payload: dict[str, Any] | None = None
    alert_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status.value,
            "query_fingerprint": self.query_fingerprint,
            "expected_version": self.expected_version.to_dict(),
            "observed_version": self.observed_version.to_dict() if self.observed_version else None,
            "drift_fields": list(self.drift_fields),
            "alert_id": self.alert_id,
        }


@dataclass(frozen=True)
class DriftAlertRecord:
    alert_id: str
    scope: str
    partition_date: str
    alert_type: str
    expected_digest: str
    observed_digest: str
    generation_id: str
    detail: dict[str, Any] = field(default_factory=dict)
    created_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "alert_id": self.alert_id,
            "scope": self.scope,
            "partition_date": self.partition_date,
            "alert_type": self.alert_type,
            "expected_digest": self.expected_digest,
            "observed_digest": self.observed_digest,
            "generation_id": self.generation_id,
            "detail": self.detail,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class DriftSweepReport:
    scope: str
    partition_date: str
    active_generation_id: str
    checked_entries: int
    invalidated_entries: int
    fresh_entries: int
    shard_digest_valid: bool
    alert_ids: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "scope": self.scope,
            "partition_date": self.partition_date,
            "active_generation_id": self.active_generation_id,
            "checked_entries": self.checked_entries,
            "invalidated_entries": self.invalidated_entries,
            "fresh_entries": self.fresh_entries,
            "shard_digest_valid": self.shard_digest_valid,
            "alert_ids": list(self.alert_ids),
        }
