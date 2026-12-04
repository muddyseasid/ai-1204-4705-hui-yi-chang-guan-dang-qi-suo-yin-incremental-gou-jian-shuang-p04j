"""Dedicated unit tests for M7 booking_receipt audit ledger and empty-state verification."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from venue_slot_index.availability_scan.contracts import (
    CandidateBreakdown,
    ScanResponse,
    ScanStatus,
)
from venue_slot_index.booking_receipt.contracts import AuditActionType
from venue_slot_index.booking_receipt.service import BookingReceiptService
from venue_slot_index.cancel_retractor.contracts import (
    RetractionResult,
    RetractionStatus,
    RollbackResult,
)
from venue_slot_index.core.slot_ledger import SlotLedger, load_policy_config
from venue_slot_index.publish_fence.contracts import PublishDecision, PublishStatus
from venue_slot_index.stale_detector.contracts import DriftSweepReport


class TestBookingReceipt(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.ledger = SlotLedger(Path(self._tmp.name) / "receipt.sqlite3")
        self.policy = load_policy_config()
        self.service = BookingReceiptService(self.ledger, self.policy)
        self.scope = "cn-audit"
        self.pdate = "2026-12-10"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_record_publish_retract_rollback_and_reconcile_chain_digest(self) -> None:
        pub = PublishDecision(
            status=PublishStatus.COMMITTED,
            generation_id="GEN-001",
            revision=1,
            expected_revision=0,
            shard_digest="DIG-001",
            policy_digest=self.policy.policy_digest,
            tombstone_watermark=0,
            reason="committed",
        )
        ret = RetractionResult(
            status=RetractionStatus.APPLIED,
            retraction_id="RT-1",
            booking_id="BK-1",
            venue_id="VN-1",
            pre_generation_id="GEN-001",
            post_generation_id="GEN-002",
            revision=2,
            tombstone_watermark=1,
            slot_released=True,
            resulting_state="RETRACTED",
        )
        rb = RollbackResult(
            status=RetractionStatus.ROLLED_BACK,
            target_retraction_id="RT-1",
            restored_booking_id="BK-1",
            restored_from_generation_id="GEN-001",
            new_generation_id="GEN-003",
            revision=3,
            tombstone_watermark=2,
        )

        r1 = self.service.record_publish(self.scope, self.pdate, pub)
        r2 = self.service.record_retraction(self.scope, self.pdate, ret)
        r3 = self.service.record_rollback(self.scope, self.pdate, rb)
        self.assertEqual(r1.action_type, AuditActionType.PUBLISH)
        self.assertEqual(r2.action_type, AuditActionType.RETRACT)
        self.assertEqual(r3.action_type, AuditActionType.ROLLBACK)

        recon1 = self.service.reconcile(self.scope, self.pdate)
        recon2 = self.service.reconcile(self.scope, self.pdate)
        self.assertEqual(recon1.total_receipts, 3)
        self.assertEqual(recon1.latest_generation_id, "GEN-003")
        self.assertEqual(recon1.chain_digest, recon2.chain_digest)

    def test_trap43_empty_state_verification_classifies_booked_out_cause(self) -> None:
        """TRAP-43: Full-booked empty scan produces verified receipt with primary_cause=BOOKED_OUT."""
        scan_resp = ScanResponse(
            status=ScanStatus.NO_AVAILABLE_VENUE,
            scope=self.scope,
            partition_date=self.pdate,
            generation_id="GEN-010",
            shard_digest="DIG-010",
            tombstone_watermark=0,
            query_fingerprint="FP-010",
            cache_status="CACHE_MISS",
            empty_state=True,
            results=(),
            breakdown=CandidateBreakdown(
                total_venues=4,
                qualified_count=0,
                booked_out_count=3,
                maintenance_blocked_count=1,
                capacity_filtered_count=0,
                outside_open_window_count=0,
            ),
            reason="All venues occupied",
        )
        receipt, verification = self.service.record_scan(scan_resp)
        self.assertTrue(receipt.empty_state)
        self.assertTrue(verification.verified)
        self.assertEqual(verification.primary_cause, "BOOKED_OUT")
        self.assertEqual(receipt.status_code, "NO_AVAILABLE_VENUE")

    def test_empty_state_verification_classifies_capacity_and_maintenance_causes(self) -> None:
        cap_scan = ScanResponse(
            status=ScanStatus.NO_AVAILABLE_VENUE,
            scope=self.scope,
            partition_date=self.pdate,
            generation_id="GEN-011",
            shard_digest="DIG-011",
            tombstone_watermark=0,
            query_fingerprint="FP-011",
            cache_status="CACHE_MISS",
            empty_state=True,
            breakdown=CandidateBreakdown(3, 0, 0, 0, 3, 0),
        )
        _, ver_cap = self.service.record_scan(cap_scan)
        self.assertEqual(ver_cap.primary_cause, "CAPACITY_EXCEEDED")

        mnt_scan = ScanResponse(
            status=ScanStatus.NO_AVAILABLE_VENUE,
            scope=self.scope,
            partition_date=self.pdate,
            generation_id="GEN-012",
            shard_digest="DIG-012",
            tombstone_watermark=1,
            query_fingerprint="FP-012",
            cache_status="CACHE_MISS",
            empty_state=True,
            breakdown=CandidateBreakdown(2, 0, 0, 2, 0, 0),
        )
        _, ver_mnt = self.service.record_scan(mnt_scan)
        self.assertEqual(ver_mnt.primary_cause, "MAINTENANCE_BLOCKED")

    def test_drift_sweep_receipt_records_drift_detected_status(self) -> None:
        sweep = DriftSweepReport(
            scope=self.scope,
            partition_date=self.pdate,
            active_generation_id="GEN-020",
            checked_entries=5,
            invalidated_entries=2,
            fresh_entries=3,
            shard_digest_valid=True,
            alert_ids=("ALT-1",),
        )
        rec = self.service.record_drift_sweep(sweep)
        self.assertEqual(rec.action_type, AuditActionType.DRIFT_SWEEP)
        self.assertEqual(rec.status_code, "DRIFT_DETECTED")

    def test_conflict_receipts_counted_in_reconciliation(self) -> None:
        conflict = PublishDecision(
            status=PublishStatus.OPTIMISTIC_LOCK_CONFLICT,
            generation_id="GEN-001",
            revision=2,
            expected_revision=1,
            shard_digest="DIG-001",
            policy_digest=self.policy.policy_digest,
            tombstone_watermark=0,
            reason="stale expected_revision",
        )
        self.service.record_publish(self.scope, self.pdate, conflict)
        recon = self.service.reconcile(self.scope, self.pdate)
        self.assertEqual(recon.conflict_receipts, 1)
        self.assertEqual(recon.counts_by_action["PUBLISH"], 1)


if __name__ == "__main__":
    unittest.main()
