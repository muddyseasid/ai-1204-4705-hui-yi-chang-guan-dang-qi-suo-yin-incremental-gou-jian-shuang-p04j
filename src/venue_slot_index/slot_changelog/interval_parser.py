"""Half-open interval parsing, bucket slicing, and dirty event quarantine (TRAP-23)."""

from __future__ import annotations

import re
from typing import Any

from venue_slot_index.slot_changelog.contracts import (
    DirtyEventRecord,
    HalfOpenInterval,
    SlotChangeEvent,
    SlotOperation,
    VenueProfile,
)

CLOCK_RE = re.compile(r"^(\d{1,2}):(\d{2})$")


def parse_minute_value(value: Any) -> int:
    """Parse HH:MM clock string or integer minute-of-day into [0, 1440]."""
    if isinstance(value, bool):
        raise ValueError("Boolean is not a valid minute timestamp")
    if isinstance(value, int):
        if 0 <= value <= 1440:
            return value
        raise ValueError(f"Minute value out of range [0, 1440]: {value}")
    if isinstance(value, str):
        stripped = value.strip()
        match = CLOCK_RE.match(stripped)
        if not match:
            raise ValueError(f"Invalid HH:MM clock string: {value!r}")
        hour = int(match.group(1))
        minute = int(match.group(2))
        if hour == 24 and minute == 0:
            return 1440
        if not (0 <= hour <= 23 and 0 <= minute <= 59):
            raise ValueError(f"Clock hour/minute out of bounds: {value!r}")
        return hour * 60 + minute
    raise ValueError(f"Unsupported timestamp type: {type(value).__name__}")


def format_minute_clock(minute: int) -> str:
    if minute < 0 or minute > 1440:
        raise ValueError(f"Minute out of day bounds: {minute}")
    hours, mins = divmod(minute, 60)
    return f"{hours:02d}:{mins:02d}"


def slice_half_open_buckets(interval: HalfOpenInterval, granularity_minutes: int = 30) -> tuple[int, ...]:
    """Map half-open [start_min, end_min) to discrete slot bucket indices without touching end boundary.

    With granularity 30:
      - [540, 630) (09:00-10:30) -> buckets (18, 19, 20)
      - [630, 720) (10:30-12:00) -> buckets (21, 22, 23)
    Adjacent half-open slots share zero bucket indices (TRAP-23).
    """
    if granularity_minutes <= 0:
        raise ValueError(f"Granularity must be positive: {granularity_minutes}")
    first_bucket = interval.start_min // granularity_minutes
    last_inclusive_bucket = (interval.end_min - 1) // granularity_minutes
    return tuple(range(first_bucket, last_inclusive_bucket + 1))


def compute_occupied_minutes(intervals: list[HalfOpenInterval]) -> int:
    """Compute exact union duration across half-open intervals without boundary double-counting."""
    if not intervals:
        return 0
    ordered = sorted(intervals, key=lambda item: (item.start_min, item.end_min))
    merged_start = ordered[0].start_min
    merged_end = ordered[0].end_min
    total = 0
    for item in ordered[1:]:
        if item.start_min < merged_end:
            if item.end_min > merged_end:
                merged_end = item.end_min
        elif item.start_min == merged_end:
            merged_end = item.end_min
        else:
            total += merged_end - merged_start
            merged_start = item.start_min
            merged_end = item.end_min
    total += merged_end - merged_start
    return total


def find_free_half_open_gaps(
    open_window: HalfOpenInterval, occupied: list[HalfOpenInterval]
) -> list[HalfOpenInterval]:
    """Subtract occupied half-open intervals from venue open_window [open, close)."""
    clipped: list[HalfOpenInterval] = []
    for item in occupied:
        lo = max(open_window.start_min, item.start_min)
        hi = min(open_window.end_min, item.end_min)
        if lo < hi:
            clipped.append(HalfOpenInterval(lo, hi))
    if not clipped:
        return [open_window]
    clipped.sort(key=lambda item: (item.start_min, item.end_min))
    gaps: list[HalfOpenInterval] = []
    cursor = open_window.start_min
    for item in clipped:
        if item.start_min > cursor:
            gaps.append(HalfOpenInterval(cursor, item.start_min))
        if item.end_min > cursor:
            cursor = item.end_min
    if cursor < open_window.end_min:
        gaps.append(HalfOpenInterval(cursor, open_window.end_min))
    return gaps


def parse_venue_profile(scope: str, partition_date: str, raw: dict[str, Any]) -> VenueProfile:
    venue_id = str(raw.get("venue_id", "")).strip()
    if not venue_id:
        raise ValueError("Missing venue_id")
    capacity = int(raw.get("capacity", 0))
    if capacity <= 0:
        raise ValueError(f"Venue {venue_id} capacity must be positive")
    open_start = parse_minute_value(raw.get("open_start", "08:00"))
    open_end = parse_minute_value(raw.get("open_end", "22:00"))
    open_window = HalfOpenInterval(open_start, open_end)
    facilities = tuple(str(x).strip().lower() for x in raw.get("facilities", []) if str(x).strip())
    tags = tuple(str(x).strip().lower() for x in raw.get("tags", []) if str(x).strip())
    return VenueProfile(
        scope=scope,
        partition_date=partition_date,
        venue_id=venue_id,
        name=str(raw.get("name", venue_id)).strip(),
        campus=str(raw.get("campus", "主园区")).strip(),
        capacity=capacity,
        hourly_rate_cny=float(raw.get("hourly_rate_cny", 0.0)),
        open_window=open_window,
        facilities=facilities,
        tags=tags,
    )


def validate_and_parse_event(
    scope: str,
    partition_date: str,
    raw: dict[str, Any],
    granularity_minutes: int = 30,
) -> tuple[SlotChangeEvent | None, DirtyEventRecord | None]:
    """Validate raw event payload and either produce a SlotChangeEvent or a DirtyEventRecord."""
    event_id = str(raw.get("event_id") or raw.get("booking_id") or "EV-UNKNOWN").strip()
    venue_id = str(raw.get("venue_id", "")).strip()
    booking_id = str(raw.get("booking_id", "")).strip()
    if not venue_id or not booking_id:
        return None, DirtyEventRecord(
            event_id=event_id,
            reason_code="MISSING_REQUIRED_FIELD",
            detail="Both venue_id and booking_id are required",
            raw_payload=dict(raw),
        )

    op_raw = str(raw.get("op", "BOOK")).strip().upper()
    try:
        op = SlotOperation(op_raw)
    except ValueError:
        return None, DirtyEventRecord(
            event_id=event_id,
            reason_code="UNKNOWN_OPERATION",
            detail=f"Unsupported slot operation: {op_raw}",
            raw_payload=dict(raw),
        )

    attendees_raw = raw.get("attendees", 0)
    try:
        attendees = int(attendees_raw)
    except (TypeError, ValueError):
        return None, DirtyEventRecord(
            event_id=event_id,
            reason_code="INVALID_ATTENDEES",
            detail=f"Non-integer attendees: {attendees_raw!r}",
            raw_payload=dict(raw),
        )
    if attendees < 0:
        return None, DirtyEventRecord(
            event_id=event_id,
            reason_code="NEGATIVE_ATTENDEES",
            detail=f"Attendees cannot be negative: {attendees}",
            raw_payload=dict(raw),
        )

    try:
        start_min = parse_minute_value(raw.get("start"))
        end_min = parse_minute_value(raw.get("end"))
    except ValueError as exc:
        return None, DirtyEventRecord(
            event_id=event_id,
            reason_code="INVALID_CLOCK_FORMAT",
            detail=str(exc),
            raw_payload=dict(raw),
        )

    if start_min == end_min:
        return None, DirtyEventRecord(
            event_id=event_id,
            reason_code="ZERO_DURATION_INTERVAL",
            detail=f"Half-open slot [{start_min}, {end_min}) has zero duration",
            raw_payload=dict(raw),
        )
    if start_min > end_min:
        return None, DirtyEventRecord(
            event_id=event_id,
            reason_code="REVERSED_INTERVAL",
            detail=f"Interval start ({start_min}) exceeds end ({end_min})",
            raw_payload=dict(raw),
        )

    interval = HalfOpenInterval(start_min, end_min)
    buckets = slice_half_open_buckets(interval, granularity_minutes=granularity_minutes)
    organizer = str(raw.get("organizer", "")).strip() or "未命名主办方"
    ts_epoch = int(raw.get("timestamp_epoch", 0) or 0)
    return (
        SlotChangeEvent(
            event_id=event_id,
            scope=scope,
            partition_date=partition_date,
            venue_id=venue_id,
            booking_id=booking_id,
            op=op,
            interval=interval,
            slot_buckets=buckets,
            attendees=attendees,
            organizer=organizer,
            timestamp_epoch=ts_epoch,
        ),
        None,
    )
