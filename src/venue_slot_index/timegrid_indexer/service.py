"""Service layer for M2 timegrid_indexer shard construction and incremental patching."""

from __future__ import annotations

import uuid

from venue_slot_index.core.slot_ledger import PolicyConfig, SlotLedger
from venue_slot_index.timegrid_indexer.contracts import IndexShardSnapshot
from venue_slot_index.timegrid_indexer.dual_shard_builder import (
    apply_incremental_venue_patch,
    build_dual_shard,
    interval_to_bitmask,
)


class TimegridIndexerService:
    """Builds full or incremental dual-path venue shards from SQLite WAL ledger state."""

    def __init__(self, ledger: SlotLedger, policy: PolicyConfig) -> None:
        self.ledger = ledger
        self.policy = policy

    def build_full_shard(
        self,
        scope: str,
        partition_date: str,
        shard_id: str | None = None,
    ) -> IndexShardSnapshot:
        sid = shard_id or f"SHD-{uuid.uuid4().hex[:10].upper()}"
        venue_rows = self.ledger.list_venues(scope, partition_date)
        slot_rows = self.ledger.list_slot_intervals(
            scope=scope,
            partition_date=partition_date,
            states=("ACTIVE", "MAINTENANCE_BLOCK"),
        )
        return build_dual_shard(
            shard_id=sid,
            scope=scope,
            partition_date=partition_date,
            granularity_minutes=self.policy.slot_granularity_minutes,
            policy_digest=self.policy.policy_digest,
            venue_rows=venue_rows,
            slot_rows=slot_rows,
            incremental=False,
        )

    def build_incremental_shard(
        self,
        base_shard: IndexShardSnapshot,
        affected_venue_ids: set[str],
        shard_id: str | None = None,
    ) -> IndexShardSnapshot:
        sid = shard_id or f"SHD-INC-{uuid.uuid4().hex[:8].upper()}"
        all_venues = self.ledger.list_venues(base_shard.scope, base_shard.partition_date)
        known_ids = set(base_shard.venues.keys())
        current_ids = {str(v["venue_id"]) for v in all_venues}
        if current_ids != known_ids:
            return self.build_full_shard(base_shard.scope, base_shard.partition_date, shard_id=sid)

        slot_rows = self.ledger.list_slot_intervals(
            scope=base_shard.scope,
            partition_date=base_shard.partition_date,
            states=("ACTIVE", "MAINTENANCE_BLOCK"),
        )
        return apply_incremental_venue_patch(
            base_shard=base_shard,
            new_shard_id=sid,
            patched_venue_ids=set(affected_venue_ids),
            updated_slot_rows=slot_rows,
        )

    def query_interval_mask(self, start_min: int, end_min: int) -> int:
        return interval_to_bitmask(start_min, end_min, self.policy.slot_granularity_minutes)

    def is_venue_free_in_shard(
        self,
        shard: IndexShardSnapshot,
        venue_id: str,
        start_min: int,
        end_min: int,
    ) -> bool:
        entry = shard.venues.get(venue_id)
        if entry is None:
            return False
        req_mask = interval_to_bitmask(start_min, end_min, shard.granularity_minutes)
        if (entry.open_mask & req_mask) != req_mask:
            return False
        return (entry.unavailable_mask & req_mask) == 0
