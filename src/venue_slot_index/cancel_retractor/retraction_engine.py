"""Retraction state transition planner and rollback snapshot builder."""

from __future__ import annotations

from typing import Any

from venue_slot_index.cancel_retractor.contracts import (
    RetractionReason,
    RetractionRequest,
)
from venue_slot_index.slot_changelog.contracts import HalfOpenInterval


def resolve_post_retraction_state(reason: RetractionReason, release_slot: bool) -> tuple[str, bool]:
    """Determine resulting slot state and whether the slot becomes bookable again.

    - VENUE_MAINTENANCE with release_slot=False transitions slot into MAINTENANCE_BLOCK
      so search engines never recommend a hall under equipment repair.
    - NOSHOW_TIMEOUT / ORGANIZER_CANCEL with release_slot=True transitions slot to RETRACTED,
      reclaiming the bitmask slots for fresh availability searches.
    """
    if reason == RetractionReason.VENUE_MAINTENANCE and not release_slot:
        return "MAINTENANCE_BLOCK", False
    if not release_slot:
        return "MAINTENANCE_BLOCK", False
    return "RETRACTED", True


def build_pre_retraction_snapshot(
    booking_row: dict[str, Any],
    pre_generation_id: str,
    pre_shard_digest: str,
    pre_revision: int,
) -> dict[str, Any]:
    """Capture minimal deterministic snapshot needed to revert a single retraction."""
    return {
        "booking_id": str(booking_row["booking_id"]),
        "venue_id": str(booking_row["venue_id"]),
        "start_min": int(booking_row["start_min"]),
        "end_min": int(booking_row["end_min"]),
        "attendees": int(booking_row["attendees"]),
        "organizer": str(booking_row["organizer"]),
        "previous_state": str(booking_row["state"]),
        "previous_generation_id": pre_generation_id,
        "previous_shard_digest": pre_shard_digest,
        "previous_revision": pre_revision,
    }


def validate_retraction_interval(
    request: RetractionRequest,
    booking_row: dict[str, Any],
) -> tuple[bool, str]:
    """Ensure retraction interval is well-formed half-open and overlaps or matches booking."""
    try:
        req_iv = HalfOpenInterval(request.start_min, request.end_min)
        bk_iv = HalfOpenInterval(int(booking_row["start_min"]), int(booking_row["end_min"]))
    except ValueError as exc:
        return False, str(exc)

    if str(booking_row["venue_id"]) != request.venue_id:
        return (
            False,
            f"Venue mismatch for {request.booking_id}: ledger has {booking_row['venue_id']}, got {request.venue_id}",
        )
    if not req_iv.overlaps(bk_iv):
        return (
            False,
            f"Retraction interval [{req_iv.start_min}, {req_iv.end_min}) does not overlap booking [{bk_iv.start_min}, {bk_iv.end_min})",
        )
    return True, "ok"


def parse_raw_retraction_payload(
    scope: str,
    partition_date: str,
    raw: dict[str, Any],
) -> RetractionRequest:
    """Convert JSON retraction payload (with HH:MM or int minutes) into RetractionRequest."""
    def _to_min(val: Any) -> int:
        if isinstance(val, int) and not isinstance(val, bool):
            return val
        text = str(val).strip()
        if ":" in text:
            hh, mm = text.split(":", 1)
            return int(hh) * 60 + int(mm)
        return int(text)

    reason_str = str(raw.get("reason", "NOSHOW_TIMEOUT")).strip().upper()
    try:
        reason = RetractionReason(reason_str)
    except ValueError:
        reason = RetractionReason.NOSHOW_TIMEOUT

    return RetractionRequest(
        retraction_id=str(raw["retraction_id"]).strip(),
        scope=scope,
        partition_date=partition_date,
        venue_id=str(raw["venue_id"]).strip(),
        booking_id=str(raw["booking_id"]).strip(),
        reason=reason,
        start_min=_to_min(raw["start"]),
        end_min=_to_min(raw["end"]),
        release_slot=bool(raw.get("release_slot", True)),
        operator=str(raw.get("operator", "ops-retractor")).strip(),
    )


def summarize_tombstone_history(tombstones: list[dict[str, Any]]) -> dict[str, Any]:
    released = sum(1 for item in tombstones if item.get("release_slot"))
    blocked = len(tombstones) - released
    by_reason: dict[str, int] = {}
    for item in tombstones:
        key = str(item.get("reason", "UNKNOWN"))
        by_reason[key] = by_reason.get(key, 0) + 1
    return {
        "total_tombstones": len(tombstones),
        "released_slots": released,
        "maintenance_blocks": blocked,
        "by_reason": by_reason,
    }
