"""Service layer for M4 cancel_retractor tombstones, incremental re-indexing, and rollback."""

from __future__ import annotations

import json
from typing import Any

from venue_slot_index.cancel_retractor.contracts import (
    RetractionRequest,
    RetractionResult,
    RetractionStatus,
    RollbackResult,
    TombstoneEntry,
)
from venue_slot_index.cancel_retractor.retraction_engine import (
    build_pre_retraction_snapshot,
    parse_raw_retraction_payload,
    resolve_post_retraction_state,
    summarize_tombstone_history,
    validate_retraction_interval,
)
from venue_slot_index.core.slot_ledger import PolicyConfig, SlotLedger, utc_now_iso
from venue_slot_index.publish_fence.contracts import EffectiveWindow, PublishRequest
from venue_slot_index.publish_fence.service import PublishFenceService
from venue_slot_index.timegrid_indexer.service import TimegridIndexerService


class CancelRetractorService:
    """Applies no-show/maintenance retractions with tombstone snapshots and generation rollback."""

    def __init__(
        self,
        ledger: SlotLedger,
        policy: PolicyConfig,
        indexer: TimegridIndexerService,
        fence: PublishFenceService,
    ) -> None:
        self.ledger = ledger
        self.policy = policy
        self.indexer = indexer
        self.fence = fence

    def apply_retraction(self, request: RetractionRequest) -> RetractionResult:
        existing_tombstones = self.ledger.list_retraction_tombstones(request.scope, request.partition_date)
        for existing in existing_tombstones:
            if existing["retraction_id"] == request.retraction_id:
                cursor = self.fence.get_cursor(request.scope, request.partition_date)
                return RetractionResult(
                    status=RetractionStatus.IDEMPOTENT_DUPLICATE,
                    retraction_id=request.retraction_id,
                    booking_id=request.booking_id,
                    venue_id=request.venue_id,
                    pre_generation_id=str(existing["pre_generation_id"]),
                    post_generation_id=str(existing["post_generation_id"]),
                    revision=cursor.revision if cursor else 0,
                    tombstone_watermark=cursor.tombstone_watermark if cursor else 0,
                    slot_released=bool(existing["release_slot"]),
                    resulting_state="RETRACTED" if existing["release_slot"] else "MAINTENANCE_BLOCK",
                    reason="Retraction already recorded idempotently",
                )

        active_bundle = self.fence.get_active_shard(request.scope, request.partition_date)
        if active_bundle is None:
            return RetractionResult(
                status=RetractionStatus.NO_ACTIVE_GENERATION,
                retraction_id=request.retraction_id,
                booking_id=request.booking_id,
                venue_id=request.venue_id,
                pre_generation_id=None,
                post_generation_id=None,
                revision=0,
                tombstone_watermark=0,
                slot_released=False,
                resulting_state="UNCHANGED",
                reason="No active shard generation committed for scope/date",
            )
        cursor, active_shard = active_bundle

        booking_row = self.ledger.get_slot_interval(
            request.scope, request.partition_date, request.booking_id
        )
        if booking_row is None:
            return RetractionResult(
                status=RetractionStatus.BOOKING_NOT_FOUND,
                retraction_id=request.retraction_id,
                booking_id=request.booking_id,
                venue_id=request.venue_id,
                pre_generation_id=cursor.active_generation_id,
                post_generation_id=None,
                revision=cursor.revision,
                tombstone_watermark=cursor.tombstone_watermark,
                slot_released=False,
                resulting_state="MISSING",
                reason=f"Booking {request.booking_id} not found",
            )

        valid, err_msg = validate_retraction_interval(request, booking_row)
        if not valid:
            return RetractionResult(
                status=RetractionStatus.BOOKING_NOT_FOUND,
                retraction_id=request.retraction_id,
                booking_id=request.booking_id,
                venue_id=request.venue_id,
                pre_generation_id=cursor.active_generation_id,
                post_generation_id=None,
                revision=cursor.revision,
                tombstone_watermark=cursor.tombstone_watermark,
                slot_released=False,
                resulting_state="INVALID",
                reason=err_msg,
            )

        snapshot = build_pre_retraction_snapshot(
            booking_row=booking_row,
            pre_generation_id=cursor.active_generation_id,
            pre_shard_digest=cursor.shard_digest,
            pre_revision=cursor.revision,
        )
        new_state, released = resolve_post_retraction_state(request.reason, request.release_slot)
        self.ledger.upsert_slot_interval(
            scope=request.scope,
            partition_date=request.partition_date,
            booking_id=request.booking_id,
            venue_id=request.venue_id,
            start_min=int(booking_row["start_min"]),
            end_min=int(booking_row["end_min"]),
            attendees=int(booking_row["attendees"]),
            organizer=str(booking_row["organizer"]),
            state=new_state,
            generation_id=cursor.active_generation_id,
        )

        patched_shard = self.indexer.build_incremental_shard(
            base_shard=active_shard,
            affected_venue_ids={request.venue_id},
        )
        gen_row = self.ledger.get_shard_generation(cursor.active_generation_id)
        eff_start = int(gen_row["effective_start_min"]) if gen_row else self.policy.day_open_minute
        eff_end = int(gen_row["effective_end_min"]) if gen_row else self.policy.day_close_minute

        decision = self.fence.commit_shard(
            PublishRequest(
                shard=patched_shard,
                expected_revision=cursor.revision,
                effective_window=EffectiveWindow(eff_start, eff_end),
                allow_supersede=True,
                tombstone_watermark_increment=1,
            )
        )
        if not decision.ok or decision.generation_id is None:
            self.ledger.upsert_slot_interval(
                scope=request.scope,
                partition_date=request.partition_date,
                booking_id=snapshot["booking_id"],
                venue_id=snapshot["venue_id"],
                start_min=snapshot["start_min"],
                end_min=snapshot["end_min"],
                attendees=snapshot["attendees"],
                organizer=snapshot["organizer"],
                state=snapshot["previous_state"],
                generation_id=cursor.active_generation_id,
            )
            return RetractionResult(
                status=RetractionStatus.FENCE_CONFLICT,
                retraction_id=request.retraction_id,
                booking_id=request.booking_id,
                venue_id=request.venue_id,
                pre_generation_id=cursor.active_generation_id,
                post_generation_id=None,
                revision=decision.revision,
                tombstone_watermark=decision.tombstone_watermark,
                slot_released=False,
                resulting_state=snapshot["previous_state"],
                reason=decision.reason,
            )

        with self.ledger.transaction() as conn:
            conn.execute(
                """
                INSERT INTO retraction_tombstones (
                    retraction_id, scope, partition_date, venue_id, booking_id,
                    reason, start_min, end_min, release_slot,
                    pre_generation_id, post_generation_id, snapshot_json,
                    operator, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    request.retraction_id,
                    request.scope,
                    request.partition_date,
                    request.venue_id,
                    request.booking_id,
                    request.reason.value,
                    int(booking_row["start_min"]),
                    int(booking_row["end_min"]),
                    1 if released else 0,
                    cursor.active_generation_id,
                    decision.generation_id,
                    json.dumps(snapshot, ensure_ascii=False, sort_keys=True),
                    request.operator,
                    utc_now_iso(),
                ),
            )

        return RetractionResult(
            status=RetractionStatus.APPLIED,
            retraction_id=request.retraction_id,
            booking_id=request.booking_id,
            venue_id=request.venue_id,
            pre_generation_id=cursor.active_generation_id,
            post_generation_id=decision.generation_id,
            revision=decision.revision,
            tombstone_watermark=decision.tombstone_watermark,
            slot_released=released,
            resulting_state=new_state,
            reason=f"Retraction applied ({new_state}); shard advanced to {decision.generation_id}",
        )

    def apply_raw_batch(self, payload: dict[str, Any]) -> list[RetractionResult]:
        scope = str(payload.get("scope", "default-scope")).strip()
        partition_date = str(payload.get("partition_date", "2026-12-10")).strip()
        results: list[RetractionResult] = []
        for raw in payload.get("revocations", []):
            req = parse_raw_retraction_payload(scope, partition_date, raw)
            results.append(self.apply_retraction(req))
        return results

    def rollback_retraction(
        self,
        scope: str,
        partition_date: str,
        retraction_id: str,
    ) -> RollbackResult:
        tombstones = self.ledger.list_retraction_tombstones(scope, partition_date)
        target = next((t for t in tombstones if t["retraction_id"] == retraction_id), None)
        if target is None:
            return RollbackResult(
                status=RetractionStatus.ROLLBACK_NOT_FOUND,
                target_retraction_id=retraction_id,
                restored_booking_id=None,
                restored_from_generation_id=None,
                new_generation_id=None,
                revision=0,
                tombstone_watermark=0,
                reason=f"Tombstone {retraction_id} not found",
            )

        active_bundle = self.fence.get_active_shard(scope, partition_date)
        if active_bundle is None:
            return RollbackResult(
                status=RetractionStatus.NO_ACTIVE_GENERATION,
                target_retraction_id=retraction_id,
                restored_booking_id=None,
                restored_from_generation_id=str(target["pre_generation_id"]),
                new_generation_id=None,
                revision=0,
                tombstone_watermark=0,
                reason="No active generation available for rollback",
            )
        cursor, active_shard = active_bundle
        snap = target["snapshot"]
        self.ledger.upsert_slot_interval(
            scope=scope,
            partition_date=partition_date,
            booking_id=str(snap["booking_id"]),
            venue_id=str(snap["venue_id"]),
            start_min=int(snap["start_min"]),
            end_min=int(snap["end_min"]),
            attendees=int(snap["attendees"]),
            organizer=str(snap["organizer"]),
            state=str(snap["previous_state"]),
            generation_id=str(target["pre_generation_id"]),
        )

        restored_shard = self.indexer.build_incremental_shard(
            base_shard=active_shard,
            affected_venue_ids={str(snap["venue_id"])},
        )
        gen_row = self.ledger.get_shard_generation(cursor.active_generation_id)
        eff_start = int(gen_row["effective_start_min"]) if gen_row else self.policy.day_open_minute
        eff_end = int(gen_row["effective_end_min"]) if gen_row else self.policy.day_close_minute

        decision = self.fence.commit_shard(
            PublishRequest(
                shard=restored_shard,
                expected_revision=cursor.revision,
                effective_window=EffectiveWindow(eff_start, eff_end),
                allow_supersede=True,
                tombstone_watermark_increment=1,
            )
        )
        if not decision.ok or decision.generation_id is None:
            return RollbackResult(
                status=RetractionStatus.FENCE_CONFLICT,
                target_retraction_id=retraction_id,
                restored_booking_id=str(snap["booking_id"]),
                restored_from_generation_id=str(target["pre_generation_id"]),
                new_generation_id=None,
                revision=decision.revision,
                tombstone_watermark=decision.tombstone_watermark,
                reason=decision.reason,
            )

        with self.ledger.transaction() as conn:
            conn.execute(
                """
                UPDATE shard_generations
                SET status = 'ROLLED_BACK'
                WHERE generation_id = ?
                """,
                (str(target["post_generation_id"]),),
            )

        return RollbackResult(
            status=RetractionStatus.ROLLED_BACK,
            target_retraction_id=retraction_id,
            restored_booking_id=str(snap["booking_id"]),
            restored_from_generation_id=str(target["pre_generation_id"]),
            new_generation_id=decision.generation_id,
            revision=decision.revision,
            tombstone_watermark=decision.tombstone_watermark,
            reason=f"Restored booking {snap['booking_id']} from snapshot of {target['pre_generation_id']}",
        )

    def list_tombstones(self, scope: str, partition_date: str) -> list[TombstoneEntry]:
        rows = self.ledger.list_retraction_tombstones(scope, partition_date)
        return [
            TombstoneEntry(
                tombstone_seq=int(r["tombstone_seq"]),
                retraction_id=str(r["retraction_id"]),
                scope=str(r["scope"]),
                partition_date=str(r["partition_date"]),
                venue_id=str(r["venue_id"]),
                booking_id=str(r["booking_id"]),
                reason=str(r["reason"]),
                start_min=int(r["start_min"]),
                end_min=int(r["end_min"]),
                release_slot=bool(r["release_slot"]),
                pre_generation_id=str(r["pre_generation_id"]),
                post_generation_id=str(r["post_generation_id"]),
                operator=str(r["operator"]),
                created_at=str(r["created_at"]),
            )
            for r in rows
        ]

    def tombstone_summary(self, scope: str, partition_date: str) -> dict[str, Any]:
        return summarize_tombstone_history(self.ledger.list_retraction_tombstones(scope, partition_date))
