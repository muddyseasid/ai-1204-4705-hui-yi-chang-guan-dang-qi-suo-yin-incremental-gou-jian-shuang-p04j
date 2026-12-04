"""Service layer for M7 booking_receipt durable audit trail and empty-state reconciliation."""

from __future__ import annotations

import json
import uuid
from typing import Any

from venue_slot_index.availability_scan.contracts import ScanResponse
from venue_slot_index.booking_receipt.audit_ledger import (
    build_reconciliation_summary,
    verify_empty_scan_state,
)
from venue_slot_index.booking_receipt.contracts import (
    AuditActionType,
    BookingAuditReceipt,
    EmptyStateVerification,
    ReconciliationSummary,
)
from venue_slot_index.cancel_retractor.contracts import RetractionResult, RollbackResult
from venue_slot_index.core.slot_ledger import PolicyConfig, SlotLedger, utc_now_iso
from venue_slot_index.publish_fence.contracts import PublishDecision
from venue_slot_index.stale_detector.contracts import DriftSweepReport


class BookingReceiptService:
    """Persists verifiable audit receipts for publish, retract, rollback, scan, and drift events."""

    def __init__(self, ledger: SlotLedger, policy: PolicyConfig) -> None:
        self.ledger = ledger
        self.policy = policy

    def record_publish(
        self,
        scope: str,
        partition_date: str,
        decision: PublishDecision,
    ) -> BookingAuditReceipt:
        return self._persist_receipt(
            scope=scope,
            partition_date=partition_date,
            action_type=AuditActionType.PUBLISH,
            generation_id=decision.generation_id or "",
            status_code=decision.status.value,
            empty_state=False,
            summary={
                "revision": decision.revision,
                "expected_revision": decision.expected_revision,
                "shard_digest": decision.shard_digest,
                "tombstone_watermark": decision.tombstone_watermark,
                "superseded_generations": list(decision.superseded_generations),
                "conflict_count": len(decision.conflicts),
                "reason": decision.reason,
            },
        )

    def record_retraction(
        self,
        scope: str,
        partition_date: str,
        result: RetractionResult,
    ) -> BookingAuditReceipt:
        return self._persist_receipt(
            scope=scope,
            partition_date=partition_date,
            action_type=AuditActionType.RETRACT,
            generation_id=result.post_generation_id or result.pre_generation_id or "",
            status_code=result.status.value,
            empty_state=False,
            summary={
                "retraction_id": result.retraction_id,
                "booking_id": result.booking_id,
                "venue_id": result.venue_id,
                "pre_generation_id": result.pre_generation_id,
                "post_generation_id": result.post_generation_id,
                "revision": result.revision,
                "tombstone_watermark": result.tombstone_watermark,
                "slot_released": result.slot_released,
                "resulting_state": result.resulting_state,
                "reason": result.reason,
            },
        )

    def record_rollback(
        self,
        scope: str,
        partition_date: str,
        result: RollbackResult,
    ) -> BookingAuditReceipt:
        return self._persist_receipt(
            scope=scope,
            partition_date=partition_date,
            action_type=AuditActionType.ROLLBACK,
            generation_id=result.new_generation_id or "",
            status_code=result.status.value,
            empty_state=False,
            summary={
                "target_retraction_id": result.target_retraction_id,
                "restored_booking_id": result.restored_booking_id,
                "restored_from_generation_id": result.restored_from_generation_id,
                "new_generation_id": result.new_generation_id,
                "revision": result.revision,
                "tombstone_watermark": result.tombstone_watermark,
                "reason": result.reason,
            },
        )

    def record_scan(self, response: ScanResponse) -> tuple[BookingAuditReceipt, EmptyStateVerification]:
        verification = verify_empty_scan_state(response)
        receipt = self._persist_receipt(
            scope=response.scope,
            partition_date=response.partition_date,
            action_type=AuditActionType.SCAN,
            generation_id=response.generation_id or "",
            status_code=response.status.value,
            empty_state=response.empty_state,
            summary={
                "query_fingerprint": response.query_fingerprint,
                "cache_status": response.cache_status,
                "shard_digest": response.shard_digest,
                "tombstone_watermark": response.tombstone_watermark,
                "result_count": len(response.results),
                "top_venue_id": response.results[0].venue_id if response.results else None,
                "verification": verification.to_dict(),
            },
        )
        return receipt, verification

    def record_drift_sweep(self, sweep: DriftSweepReport) -> BookingAuditReceipt:
        return self._persist_receipt(
            scope=sweep.scope,
            partition_date=sweep.partition_date,
            action_type=AuditActionType.DRIFT_SWEEP,
            generation_id=sweep.active_generation_id,
            status_code="HEALTHY" if sweep.shard_digest_valid and sweep.invalidated_entries == 0 else "DRIFT_DETECTED",
            empty_state=False,
            summary=sweep.to_dict(),
        )

    def list_receipts(self, scope: str, partition_date: str) -> list[BookingAuditReceipt]:
        rows = self.ledger.list_audit_receipts(scope, partition_date)
        return [
            BookingAuditReceipt(
                receipt_id=str(r["receipt_id"]),
                scope=str(r["scope"]),
                partition_date=str(r["partition_date"]),
                action_type=AuditActionType(str(r["action_type"])),
                generation_id=str(r["generation_id"]),
                status_code=str(r["status_code"]),
                empty_state=bool(r["empty_state"]),
                summary=dict(r["summary"]),
                created_at=str(r["created_at"]),
            )
            for r in rows
        ]

    def reconcile(self, scope: str, partition_date: str) -> ReconciliationSummary:
        receipts = self.list_receipts(scope, partition_date)
        return build_reconciliation_summary(scope, partition_date, receipts)

    def _persist_receipt(
        self,
        scope: str,
        partition_date: str,
        action_type: AuditActionType,
        generation_id: str,
        status_code: str,
        empty_state: bool,
        summary: dict[str, Any],
    ) -> BookingAuditReceipt:
        receipt_id = f"RCP-{uuid.uuid4().hex[:10].upper()}"
        created_at = utc_now_iso()
        with self.ledger.transaction() as conn:
            conn.execute(
                """
                INSERT INTO audit_receipts (
                    receipt_id, scope, partition_date, action_type,
                    generation_id, status_code, empty_state, summary_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    receipt_id,
                    scope,
                    partition_date,
                    action_type.value,
                    generation_id,
                    status_code,
                    1 if empty_state else 0,
                    json.dumps(summary, ensure_ascii=False, sort_keys=True),
                    created_at,
                ),
            )
        return BookingAuditReceipt(
            receipt_id=receipt_id,
            scope=scope,
            partition_date=partition_date,
            action_type=action_type,
            generation_id=generation_id,
            status_code=status_code,
            empty_state=empty_state,
            summary=summary,
            created_at=created_at,
        )
