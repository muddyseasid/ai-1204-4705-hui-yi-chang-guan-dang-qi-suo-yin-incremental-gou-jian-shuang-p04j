"""Service layer for M1 slot_changelog ingestion and half-open conflict isolation."""

from __future__ import annotations

from typing import Any

from venue_slot_index.core.slot_ledger import PolicyConfig, SlotLedger
from venue_slot_index.slot_changelog.contracts import (
    ChangelogBatchResult,
    DirtyEventRecord,
    HalfOpenInterval,
    SlotChangeEvent,
    SlotOperation,
    VenueProfile,
)
from venue_slot_index.slot_changelog.interval_parser import (
    compute_occupied_minutes,
    find_free_half_open_gaps,
    parse_venue_profile,
    validate_and_parse_event,
)


class SlotChangelogService:
    """Ingests venue definitions and slot change streams while isolating dirty records."""

    def __init__(self, ledger: SlotLedger, policy: PolicyConfig) -> None:
        self.ledger = ledger
        self.policy = policy

    def ingest_baseline(self, payload: dict[str, Any], generation_id: str = "GEN-STAGED-0") -> ChangelogBatchResult:
        scope = str(payload.get("scope", "default-scope")).strip()
        partition_date = str(payload.get("partition_date", "2026-12-10")).strip()
        venues_raw = list(payload.get("venues", []))
        venues_upserted = 0
        seed_events: list[dict[str, Any]] = []

        for raw_venue in venues_raw:
            profile = parse_venue_profile(scope, partition_date, raw_venue)
            self.ledger.upsert_venue(
                scope=profile.scope,
                partition_date=profile.partition_date,
                venue_id=profile.venue_id,
                name=profile.name,
                campus=profile.campus,
                capacity=profile.capacity,
                hourly_rate_cny=profile.hourly_rate_cny,
                open_start_min=profile.open_window.start_min,
                open_end_min=profile.open_window.end_min,
                facilities=list(profile.facilities),
                tags=list(profile.tags),
            )
            venues_upserted += 1
            for booking in raw_venue.get("initial_bookings", []):
                seed_events.append(
                    {
                        "event_id": f"SEED-{booking.get('booking_id', 'UNK')}",
                        "venue_id": profile.venue_id,
                        "booking_id": booking.get("booking_id"),
                        "op": "BOOK",
                        "start": booking.get("start"),
                        "end": booking.get("end"),
                        "attendees": booking.get("attendees", 0),
                        "organizer": booking.get("organizer", ""),
                    }
                )

        batch = self.ingest_events(
            scope=scope,
            partition_date=partition_date,
            raw_events=seed_events,
            generation_id=generation_id,
        )
        return ChangelogBatchResult(
            scope=scope,
            partition_date=partition_date,
            accepted=batch.accepted,
            quarantined=batch.quarantined,
            venues_upserted=venues_upserted,
        )

    def ingest_events(
        self,
        scope: str,
        partition_date: str,
        raw_events: list[dict[str, Any]],
        generation_id: str = "GEN-STAGED",
    ) -> ChangelogBatchResult:
        existing_rows = self.ledger.list_slot_intervals(
            scope=scope,
            partition_date=partition_date,
            states=("ACTIVE", "MAINTENANCE_BLOCK"),
        )
        occupied_by_venue: dict[str, list[tuple[str, HalfOpenInterval]]] = {}
        for row in existing_rows:
            occupied_by_venue.setdefault(row["venue_id"], []).append(
                (row["booking_id"], HalfOpenInterval(int(row["start_min"]), int(row["end_min"])))
            )

        accepted: list[SlotChangeEvent] = []
        quarantined: list[DirtyEventRecord] = []

        for raw in raw_events:
            event, dirty = validate_and_parse_event(
                scope=scope,
                partition_date=partition_date,
                raw=raw,
                granularity_minutes=self.policy.slot_granularity_minutes,
            )
            if dirty is not None:
                self.ledger.record_dirty_event(
                    scope=scope,
                    partition_date=partition_date,
                    event_id=dirty.event_id,
                    reason_code=dirty.reason_code,
                    detail=dirty.detail,
                    raw_payload=dirty.raw_payload,
                )
                quarantined.append(dirty)
                continue

            assert event is not None
            if event.op in (SlotOperation.BOOK, SlotOperation.MAINTENANCE):
                conflict_id = self._find_overlap_booking(
                    occupied_by_venue.get(event.venue_id, []),
                    event.booking_id,
                    event.interval,
                )
                if conflict_id is not None:
                    dirty_conflict = DirtyEventRecord(
                        event_id=event.event_id,
                        reason_code="HALF_OPEN_OVERLAP_CONFLICT",
                        detail=f"Slot [{event.interval.start_min}, {event.interval.end_min}) overlaps booking {conflict_id}",
                        raw_payload=dict(raw),
                    )
                    self.ledger.record_dirty_event(
                        scope=scope,
                        partition_date=partition_date,
                        event_id=dirty_conflict.event_id,
                        reason_code=dirty_conflict.reason_code,
                        detail=dirty_conflict.detail,
                        raw_payload=dirty_conflict.raw_payload,
                    )
                    quarantined.append(dirty_conflict)
                    continue

                state = "MAINTENANCE_BLOCK" if event.op == SlotOperation.MAINTENANCE else "ACTIVE"
                self.ledger.upsert_slot_interval(
                    scope=scope,
                    partition_date=partition_date,
                    booking_id=event.booking_id,
                    venue_id=event.venue_id,
                    start_min=event.interval.start_min,
                    end_min=event.interval.end_min,
                    attendees=event.attendees,
                    organizer=event.organizer,
                    state=state,
                    generation_id=generation_id,
                )
                venue_slots = [
                    pair for pair in occupied_by_venue.get(event.venue_id, []) if pair[0] != event.booking_id
                ]
                venue_slots.append((event.booking_id, event.interval))
                occupied_by_venue[event.venue_id] = venue_slots
                accepted.append(event)
            else:
                self.ledger.upsert_slot_interval(
                    scope=scope,
                    partition_date=partition_date,
                    booking_id=event.booking_id,
                    venue_id=event.venue_id,
                    start_min=event.interval.start_min,
                    end_min=event.interval.end_min,
                    attendees=event.attendees,
                    organizer=event.organizer,
                    state="RETRACTED",
                    generation_id=generation_id,
                )
                occupied_by_venue[event.venue_id] = [
                    pair for pair in occupied_by_venue.get(event.venue_id, []) if pair[0] != event.booking_id
                ]
                accepted.append(event)

        return ChangelogBatchResult(
            scope=scope,
            partition_date=partition_date,
            accepted=tuple(accepted),
            quarantined=tuple(quarantined),
            venues_upserted=0,
        )

    def summarize_venue_schedule(self, scope: str, partition_date: str, venue_id: str) -> dict[str, Any]:
        venues = {v["venue_id"]: v for v in self.ledger.list_venues(scope, partition_date)}
        if venue_id not in venues:
            return {"venue_id": venue_id, "found": False, "occupied_minutes": 0, "free_gaps": []}
        venue = venues[venue_id]
        open_window = HalfOpenInterval(int(venue["open_start_min"]), int(venue["open_end_min"]))
        rows = self.ledger.list_slot_intervals(
            scope=scope,
            partition_date=partition_date,
            venue_id=venue_id,
            states=("ACTIVE", "MAINTENANCE_BLOCK"),
        )
        occupied = [HalfOpenInterval(int(r["start_min"]), int(r["end_min"])) for r in rows]
        free_gaps = find_free_half_open_gaps(open_window, occupied)
        return {
            "venue_id": venue_id,
            "found": True,
            "open_window": open_window.to_dict(),
            "occupied_minutes": compute_occupied_minutes(occupied),
            "free_minutes": sum(gap.duration_minutes for gap in free_gaps),
            "free_gaps": [gap.to_dict() for gap in free_gaps],
        }

    def list_venue_profiles(self, scope: str, partition_date: str) -> list[VenueProfile]:
        rows = self.ledger.list_venues(scope, partition_date)
        return [
            VenueProfile(
                scope=r["scope"],
                partition_date=r["partition_date"],
                venue_id=r["venue_id"],
                name=r["name"],
                campus=r["campus"],
                capacity=int(r["capacity"]),
                hourly_rate_cny=float(r["hourly_rate_cny"]),
                open_window=HalfOpenInterval(int(r["open_start_min"]), int(r["open_end_min"])),
                facilities=tuple(r["facilities"]),
                tags=tuple(r["tags"]),
            )
            for r in rows
        ]

    @staticmethod
    def _find_overlap_booking(
        existing: list[tuple[str, HalfOpenInterval]],
        booking_id: str,
        candidate: HalfOpenInterval,
    ) -> str | None:
        for existing_id, interval in existing:
            if existing_id == booking_id:
                continue
            if candidate.overlaps(interval):
                return existing_id
        return None
