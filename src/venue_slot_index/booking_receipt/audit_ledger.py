"""Audit receipt formatter, empty-state verifier (TRAP-43), and reconciliation digest engine."""

from __future__ import annotations

from typing import Any

from venue_slot_index.availability_scan.contracts import ScanResponse, ScanStatus
from venue_slot_index.booking_receipt.contracts import (
    AuditActionType,
    BookingAuditReceipt,
    EmptyStateVerification,
    ReconciliationSummary,
)
from venue_slot_index.core.slot_ledger import stable_digest


def verify_empty_scan_state(response: ScanResponse) -> EmptyStateVerification:
    """Inspect a zero-result availability scan and classify its deterministic cause (TRAP-43)."""
    br = response.breakdown
    if not response.empty_state:
        return EmptyStateVerification(
            verified=True,
            status_code=response.status.value,
            primary_cause="NON_EMPTY",
            total_venues=br.total_venues,
            qualified_count=br.qualified_count,
            booked_out_count=br.booked_out_count,
            maintenance_blocked_count=br.maintenance_blocked_count,
            capacity_filtered_count=br.capacity_filtered_count,
            outside_open_window_count=br.outside_open_window_count,
            recommendation="Venues available; proceed with booking reservation",
        )

    if response.status == ScanStatus.NO_ACTIVE_SHARD:
        cause = "NO_ACTIVE_SHARD"
        rec = "Publish baseline venue shard before issuing availability scans"
    elif response.status == ScanStatus.EMPTY_CORPUS or br.total_venues == 0:
        cause = "EMPTY_CORPUS"
        rec = "Ingest venue catalog for this scope and partition_date"
    elif response.status == ScanStatus.INVALID_QUERY:
        cause = "INVALID_QUERY"
        rec = "Correct query time interval [start, end) or capacity parameters"
    else:
        ranked_causes = [
            ("BOOKED_OUT", br.booked_out_count),
            ("MAINTENANCE_BLOCKED", br.maintenance_blocked_count),
            ("CAPACITY_EXCEEDED", br.capacity_filtered_count),
            ("OUTSIDE_OPEN_WINDOW", br.outside_open_window_count),
        ]
        ranked_causes.sort(key=lambda pair: (-pair[1], pair[0]))
        cause = ranked_causes[0][0] if ranked_causes[0][1] > 0 else "NO_MATCHING_VENUE"
        if cause == "BOOKED_OUT":
            rec = "Shift requested slot or monitor no-show retractions for freed capacity"
        elif cause == "MAINTENANCE_BLOCKED":
            rec = "Re-route event to alternate campus while maintenance holds remain active"
        elif cause == "CAPACITY_EXCEEDED":
            rec = "Split session across two breakout halls or lower min_capacity"
        else:
            rec = "Adjust requested window to fit venue open hours"

    accounted = (
        br.qualified_count
        + br.booked_out_count
        + br.maintenance_blocked_count
        + br.capacity_filtered_count
        + br.outside_open_window_count
    )
    verified = (
        response.status in (ScanStatus.NO_ACTIVE_SHARD, ScanStatus.INVALID_QUERY, ScanStatus.EMPTY_CORPUS)
        or (br.qualified_count == 0 and accounted == br.total_venues)
    )
    return EmptyStateVerification(
        verified=verified,
        status_code=response.status.value,
        primary_cause=cause,
        total_venues=br.total_venues,
        qualified_count=br.qualified_count,
        booked_out_count=br.booked_out_count,
        maintenance_blocked_count=br.maintenance_blocked_count,
        capacity_filtered_count=br.capacity_filtered_count,
        outside_open_window_count=br.outside_open_window_count,
        recommendation=rec,
    )


def build_reconciliation_summary(
    scope: str,
    partition_date: str,
    receipts: list[BookingAuditReceipt],
) -> ReconciliationSummary:
    counts: dict[str, int] = {action.value: 0 for action in AuditActionType}
    empty_count = 0
    conflict_count = 0
    latest_gen = ""
    chain_items: list[dict[str, Any]] = []

    for rec in receipts:
        counts[rec.action_type.value] = counts.get(rec.action_type.value, 0) + 1
        if rec.empty_state:
            empty_count += 1
        if "CONFLICT" in rec.status_code or "NOT_FOUND" in rec.status_code:
            conflict_count += 1
        if rec.generation_id:
            latest_gen = rec.generation_id
        chain_items.append(
            {
                "receipt_id": rec.receipt_id,
                "action_type": rec.action_type.value,
                "generation_id": rec.generation_id,
                "status_code": rec.status_code,
                "empty_state": rec.empty_state,
            }
        )

    chain_digest = stable_digest(
        {
            "scope": scope,
            "partition_date": partition_date,
            "receipts": chain_items,
        }
    )
    return ReconciliationSummary(
        scope=scope,
        partition_date=partition_date,
        total_receipts=len(receipts),
        counts_by_action=counts,
        empty_state_receipts=empty_count,
        conflict_receipts=conflict_count,
        latest_generation_id=latest_gen,
        chain_digest=chain_digest,
    )
