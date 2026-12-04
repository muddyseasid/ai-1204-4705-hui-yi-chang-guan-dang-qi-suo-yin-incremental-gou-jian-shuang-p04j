"""Public data contracts for M7 booking_receipt audit ledger and empty-state verification."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class AuditActionType(str, Enum):
    PUBLISH = "PUBLISH"
    RETRACT = "RETRACT"
    ROLLBACK = "ROLLBACK"
    SCAN = "SCAN"
    DRIFT_SWEEP = "DRIFT_SWEEP"


@dataclass(frozen=True)
class BookingAuditReceipt:
    receipt_id: str
    scope: str
    partition_date: str
    action_type: AuditActionType
    generation_id: str
    status_code: str
    empty_state: bool
    summary: dict[str, Any] = field(default_factory=dict)
    created_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "scope": self.scope,
            "partition_date": self.partition_date,
            "action_type": self.action_type.value,
            "generation_id": self.generation_id,
            "status_code": self.status_code,
            "empty_state": self.empty_state,
            "summary": self.summary,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class EmptyStateVerification:
    verified: bool
    status_code: str
    primary_cause: str
    total_venues: int
    qualified_count: int
    booked_out_count: int
    maintenance_blocked_count: int
    capacity_filtered_count: int
    outside_open_window_count: int
    recommendation: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "verified": self.verified,
            "status_code": self.status_code,
            "primary_cause": self.primary_cause,
            "total_venues": self.total_venues,
            "qualified_count": self.qualified_count,
            "booked_out_count": self.booked_out_count,
            "maintenance_blocked_count": self.maintenance_blocked_count,
            "capacity_filtered_count": self.capacity_filtered_count,
            "outside_open_window_count": self.outside_open_window_count,
            "recommendation": self.recommendation,
        }


@dataclass(frozen=True)
class ReconciliationSummary:
    scope: str
    partition_date: str
    total_receipts: int
    counts_by_action: dict[str, int]
    empty_state_receipts: int
    conflict_receipts: int
    latest_generation_id: str
    chain_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "scope": self.scope,
            "partition_date": self.partition_date,
            "total_receipts": self.total_receipts,
            "counts_by_action": self.counts_by_action,
            "empty_state_receipts": self.empty_state_receipts,
            "conflict_receipts": self.conflict_receipts,
            "latest_generation_id": self.latest_generation_id,
            "chain_digest": self.chain_digest,
        }
