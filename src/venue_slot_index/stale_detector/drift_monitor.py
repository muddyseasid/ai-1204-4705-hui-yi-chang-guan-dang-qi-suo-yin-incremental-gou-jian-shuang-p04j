"""Fingerprint comparison, stale cache detection (TRAP-54), and drift classification."""

from __future__ import annotations

from typing import Any

from venue_slot_index.core.slot_ledger import stable_digest
from venue_slot_index.stale_detector.contracts import VersionFingerprint


def compute_query_fingerprint(
    scope: str,
    partition_date: str,
    query_text: str,
    start_min: int,
    end_min: int,
    min_capacity: int,
    top_k: int,
    preferred_campus: str | None = None,
) -> str:
    canonical = {
        "scope": scope.strip(),
        "partition_date": partition_date.strip(),
        "query_text": " ".join(query_text.strip().lower().split()),
        "start_min": int(start_min),
        "end_min": int(end_min),
        "min_capacity": int(min_capacity),
        "top_k": int(top_k),
        "preferred_campus": (preferred_campus or "").strip().lower(),
    }
    return stable_digest(canonical)


def build_cache_key(
    scope: str,
    partition_date: str,
    query_fingerprint: str,
    version: VersionFingerprint,
) -> str:
    return stable_digest(
        {
            "scope": scope,
            "partition_date": partition_date,
            "query_fingerprint": query_fingerprint,
            "generation_id": version.generation_id,
            "shard_digest": version.shard_digest,
            "policy_digest": version.policy_digest,
            "tombstone_watermark": version.tombstone_watermark,
        }
    )


def evaluate_cached_version(
    cached_row: dict[str, Any],
    expected: VersionFingerprint,
) -> tuple[bool, VersionFingerprint, list[str]]:
    """Compare stored cache row version metadata against live fence cursor (TRAP-54)."""
    observed = VersionFingerprint(
        generation_id=str(cached_row["generation_id"]),
        shard_digest=str(cached_row["shard_digest"]),
        policy_digest=str(cached_row["policy_digest"]),
        tombstone_watermark=int(cached_row["tombstone_watermark"]),
    )
    diffs = observed.diff_fields(expected)
    return (len(diffs) == 0), observed, diffs


def classify_drift_severity(drift_fields: list[str], stale_count: int, threshold: int) -> str:
    if "shard_digest" in drift_fields or "tombstone_watermark" in drift_fields:
        return "HIGH"
    if "policy_digest" in drift_fields:
        return "MEDIUM"
    if stale_count >= max(1, threshold):
        return "LOW"
    return "INFO"


def verify_tombstone_watermark_alignment(
    cursor_watermark: int,
    recorded_tombstone_count: int,
) -> dict[str, Any]:
    """Check whether fence tombstone watermark is at least as advanced as persisted tombstones."""
    aligned = cursor_watermark >= recorded_tombstone_count
    lag = max(0, recorded_tombstone_count - cursor_watermark)
    return {
        "aligned": aligned,
        "cursor_watermark": cursor_watermark,
        "recorded_tombstones": recorded_tombstone_count,
        "lag": lag,
    }
