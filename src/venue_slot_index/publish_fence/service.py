"""Service layer for M3 publish_fence atomic commits with optimistic locking."""

from __future__ import annotations

import json
from typing import Any

from venue_slot_index.core.slot_ledger import PolicyConfig, SlotLedger, utc_now_iso
from venue_slot_index.publish_fence.contracts import (
    FenceCursorState,
    PublishDecision,
    PublishRequest,
    PublishStatus,
)
from venue_slot_index.publish_fence.epoch_guard import (
    detect_effective_window_conflicts,
    format_generation_id,
    validate_optimistic_revision,
    verify_generation_lineage,
)
from venue_slot_index.timegrid_indexer.contracts import IndexShardSnapshot


class PublishFenceService:
    """Commits shard generations through an optimistic lock fence and window overlap guard."""

    def __init__(self, ledger: SlotLedger, policy: PolicyConfig) -> None:
        self.ledger = ledger
        self.policy = policy

    def get_cursor(self, scope: str, partition_date: str) -> FenceCursorState | None:
        row = self.ledger.get_fence_cursor(scope, partition_date)
        if row is None:
            return None
        return FenceCursorState(
            scope=str(row["scope"]),
            partition_date=str(row["partition_date"]),
            active_generation_id=str(row["active_generation_id"]),
            revision=int(row["revision"]),
            shard_digest=str(row["shard_digest"]),
            policy_digest=str(row["policy_digest"]),
            tombstone_watermark=int(row["tombstone_watermark"]),
            updated_at=str(row["updated_at"]),
        )

    def get_active_shard(self, scope: str, partition_date: str) -> tuple[FenceCursorState, IndexShardSnapshot] | None:
        cursor = self.get_cursor(scope, partition_date)
        if cursor is None:
            return None
        gen_row = self.ledger.get_shard_generation(cursor.active_generation_id)
        if gen_row is None:
            return None
        return cursor, IndexShardSnapshot.from_dict(gen_row["payload"])

    def load_generation_shard(self, generation_id: str) -> IndexShardSnapshot | None:
        gen_row = self.ledger.get_shard_generation(generation_id)
        if gen_row is None:
            return None
        return IndexShardSnapshot.from_dict(gen_row["payload"])

    def commit_shard(self, request: PublishRequest) -> PublishDecision:
        shard = request.shard
        scope = shard.scope
        partition_date = shard.partition_date

        with self.ledger.transaction() as conn:
            cursor_row = conn.execute(
                """
                SELECT * FROM fence_cursors
                WHERE scope = ? AND partition_date = ?
                """,
                (scope, partition_date),
            ).fetchone()
            current_revision = int(cursor_row["revision"]) if cursor_row else 0
            current_watermark = int(cursor_row["tombstone_watermark"]) if cursor_row else 0

            ok_rev, rev_msg = validate_optimistic_revision(request.expected_revision, current_revision)
            if not ok_rev:
                return PublishDecision(
                    status=PublishStatus.OPTIMISTIC_LOCK_CONFLICT,
                    generation_id=str(cursor_row["active_generation_id"]) if cursor_row else None,
                    revision=current_revision,
                    expected_revision=request.expected_revision,
                    shard_digest=str(cursor_row["shard_digest"]) if cursor_row else "",
                    policy_digest=str(cursor_row["policy_digest"]) if cursor_row else self.policy.policy_digest,
                    tombstone_watermark=current_watermark,
                    reason=rev_msg,
                )

            active_rows = conn.execute(
                """
                SELECT generation_id, effective_start_min, effective_end_min
                FROM shard_generations
                WHERE scope = ? AND partition_date = ? AND status = 'ACTIVE'
                ORDER BY revision ASC
                """,
                (scope, partition_date),
            ).fetchall()
            active_list = [dict(r) for r in active_rows]

            conflicts, to_supersede = detect_effective_window_conflicts(
                candidate_window=request.effective_window,
                active_generations=active_list,
                allow_supersede=request.allow_supersede,
                supersede_generation_id=request.supersede_generation_id,
            )
            if conflicts:
                return PublishDecision(
                    status=PublishStatus.WINDOW_OVERLAP_CONFLICT,
                    generation_id=None,
                    revision=current_revision,
                    expected_revision=request.expected_revision,
                    shard_digest=shard.shard_digest,
                    policy_digest=shard.policy_digest,
                    tombstone_watermark=current_watermark,
                    conflicts=tuple(conflicts),
                    reason=f"Effective window [{request.effective_window.start_min}, {request.effective_window.end_min}) overlaps {len(conflicts)} active generation(s)",
                )

            next_revision = current_revision + 1
            next_watermark = current_watermark + max(0, int(request.tombstone_watermark_increment))
            generation_id = format_generation_id(scope, partition_date, next_revision, shard.shard_digest)
            now = utc_now_iso()

            for old_gen_id in to_supersede:
                conn.execute(
                    """
                    UPDATE shard_generations
                    SET status = 'SUPERSEDED', superseded_by = ?
                    WHERE generation_id = ?
                    """,
                    (generation_id, old_gen_id),
                )

            conn.execute(
                """
                INSERT INTO shard_generations (
                    generation_id, scope, partition_date, revision,
                    effective_start_min, effective_end_min,
                    shard_digest, policy_digest, payload_json,
                    status, superseded_by, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'ACTIVE', NULL, ?)
                """,
                (
                    generation_id,
                    scope,
                    partition_date,
                    next_revision,
                    request.effective_window.start_min,
                    request.effective_window.end_min,
                    shard.shard_digest,
                    shard.policy_digest,
                    json.dumps(shard.to_dict(), ensure_ascii=False, sort_keys=True),
                    now,
                ),
            )

            if cursor_row is None:
                conn.execute(
                    """
                    INSERT INTO fence_cursors (
                        scope, partition_date, active_generation_id, revision,
                        shard_digest, policy_digest, tombstone_watermark, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        scope,
                        partition_date,
                        generation_id,
                        next_revision,
                        shard.shard_digest,
                        shard.policy_digest,
                        next_watermark,
                        now,
                    ),
                )
            else:
                updated = conn.execute(
                    """
                    UPDATE fence_cursors
                    SET active_generation_id = ?,
                        revision = ?,
                        shard_digest = ?,
                        policy_digest = ?,
                        tombstone_watermark = ?,
                        updated_at = ?
                    WHERE scope = ? AND partition_date = ? AND revision = ?
                    """,
                    (
                        generation_id,
                        next_revision,
                        shard.shard_digest,
                        shard.policy_digest,
                        next_watermark,
                        now,
                        scope,
                        partition_date,
                        current_revision,
                    ),
                )
                if updated.rowcount != 1:
                    raise RuntimeError("Optimistic fence cursor CAS update failed")

            return PublishDecision(
                status=PublishStatus.COMMITTED,
                generation_id=generation_id,
                revision=next_revision,
                expected_revision=request.expected_revision,
                shard_digest=shard.shard_digest,
                policy_digest=shard.policy_digest,
                tombstone_watermark=next_watermark,
                superseded_generations=tuple(to_supersede),
                reason="Shard generation committed atomically",
            )

    def inspect_lineage(self, scope: str, partition_date: str) -> dict[str, Any]:
        gens = self.ledger.list_shard_generations(scope, partition_date)
        return verify_generation_lineage(gens)
