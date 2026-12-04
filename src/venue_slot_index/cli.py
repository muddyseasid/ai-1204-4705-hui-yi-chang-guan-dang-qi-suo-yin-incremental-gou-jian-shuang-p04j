"""Command-line interface for the conference venue schedule index and retraction engine."""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from venue_slot_index.availability_scan.contracts import AvailabilityQuery
from venue_slot_index.availability_scan.service import AvailabilityScanService
from venue_slot_index.booking_receipt.service import BookingReceiptService
from venue_slot_index.cancel_retractor.contracts import RetractionReason, RetractionRequest
from venue_slot_index.cancel_retractor.service import CancelRetractorService
from venue_slot_index.core.slot_ledger import PolicyConfig, SlotLedger, load_policy_config
from venue_slot_index.publish_fence.contracts import EffectiveWindow, PublishRequest
from venue_slot_index.publish_fence.service import PublishFenceService
from venue_slot_index.slot_changelog.service import SlotChangelogService
from venue_slot_index.stale_detector.service import StaleDetectorService
from venue_slot_index.timegrid_indexer.service import TimegridIndexerService


def _clock_to_min(text: str | int) -> int:
    if isinstance(text, int) and not isinstance(text, bool):
        return text
    raw = str(text).strip()
    if ":" in raw:
        hh, mm = raw.split(":", 1)
        return int(hh) * 60 + int(mm)
    return int(raw)


def default_project_root() -> Path:
    return Path(__file__).resolve().parents[2]


@dataclass
class EngineRuntime:
    ledger: SlotLedger
    policy: PolicyConfig
    changelog: SlotChangelogService
    indexer: TimegridIndexerService
    fence: PublishFenceService
    retractor: CancelRetractorService
    stale_detector: StaleDetectorService
    scanner: AvailabilityScanService
    receipts: BookingReceiptService

    @classmethod
    def create(
        cls,
        db_path: str | Path,
        policy_path: str | Path | None = None,
    ) -> EngineRuntime:
        policy = load_policy_config(policy_path)
        ledger = SlotLedger(db_path)
        changelog = SlotChangelogService(ledger, policy)
        indexer = TimegridIndexerService(ledger, policy)
        fence = PublishFenceService(ledger, policy)
        retractor = CancelRetractorService(ledger, policy, indexer, fence)
        stale_detector = StaleDetectorService(ledger, policy)
        scanner = AvailabilityScanService(ledger, policy, fence, stale_detector)
        receipts = BookingReceiptService(ledger, policy)
        return cls(
            ledger=ledger,
            policy=policy,
            changelog=changelog,
            indexer=indexer,
            fence=fence,
            retractor=retractor,
            stale_detector=stale_detector,
            scanner=scanner,
            receipts=receipts,
        )


def run_demo_scenario(
    db_path: str | Path | None = None,
    policy_path: str | Path | None = None,
    sample_dir: str | Path | None = None,
) -> dict[str, Any]:
    root = default_project_root()
    samples = Path(sample_dir) if sample_dir else root / "sample_data"
    if db_path is None:
        tmp = tempfile.NamedTemporaryFile(prefix="venue_demo_", suffix=".sqlite3", delete=False)
        tmp.close()
        target_db = Path(tmp.name)
    else:
        target_db = Path(db_path)

    rt = EngineRuntime.create(target_db, policy_path)
    baseline_raw = json.loads((samples / "baseline_venues.json").read_text(encoding="utf-8"))
    delta_raw = json.loads((samples / "delta_slot_updates.json").read_text(encoding="utf-8"))
    revoke_raw = json.loads((samples / "noshow_revocations.json").read_text(encoding="utf-8"))

    scope = baseline_raw["scope"]
    pdate = baseline_raw["partition_date"]
    eff_win = EffectiveWindow(
        int(baseline_raw["effective_window"]["start_minute"]),
        int(baseline_raw["effective_window"]["end_minute"]),
    )

    base_batch = rt.changelog.ingest_baseline(baseline_raw)
    base_shard = rt.indexer.build_full_shard(scope, pdate)
    pub1 = rt.fence.commit_shard(
        PublishRequest(shard=base_shard, expected_revision=0, effective_window=eff_win)
    )
    rt.receipts.record_publish(scope, pdate, pub1)

    query_morning = AvailabilityQuery(
        scope=scope,
        partition_date=pdate,
        query_text="4k-led-wall simultaneous-interpretation keynote",
        start_min=540,
        end_min=630,
        min_capacity=150,
        top_k=5,
    )
    scan_before = rt.scanner.scan_single(query_morning)
    rt.receipts.record_scan(scan_before)
    scan_cached = rt.scanner.scan_single(query_morning)

    delta_batch = rt.changelog.ingest_events(scope, pdate, delta_raw["events"])
    affected = {ev.venue_id for ev in delta_batch.accepted}
    cur_bundle = rt.fence.get_active_shard(scope, pdate)
    assert cur_bundle is not None
    inc_shard = rt.indexer.build_incremental_shard(cur_bundle[1], affected)
    pub2 = rt.fence.commit_shard(
        PublishRequest(shard=inc_shard, expected_revision=pub1.revision, effective_window=eff_win)
    )
    rt.receipts.record_publish(scope, pdate, pub2)

    retractions = rt.retractor.apply_raw_batch(revoke_raw)
    for res in retractions:
        rt.receipts.record_retraction(scope, pdate, res)

    scan_after_retract = rt.scanner.scan_single(query_morning)
    rt.receipts.record_scan(scan_after_retract)

    rb = rt.retractor.rollback_retraction(scope, pdate, "RT-3001")
    rt.receipts.record_rollback(scope, pdate, rb)

    scan_after_rollback = rt.scanner.scan_single(query_morning)
    rt.receipts.record_scan(scan_after_rollback)

    cursor = rt.fence.get_cursor(scope, pdate)
    assert cursor is not None
    sweep = rt.stale_detector.sweep_stale_entries(cursor)
    rt.receipts.record_drift_sweep(sweep)
    recon = rt.receipts.reconcile(scope, pdate)

    return {
        "mode": "demo",
        "journal_mode": rt.ledger.journal_mode(),
        "baseline_ingested": base_batch.to_dict(),
        "publish_gen1": pub1.to_dict(),
        "publish_gen2": pub2.to_dict(),
        "scan_before_retraction": {
            "status": scan_before.status.value,
            "cache_status": scan_before.cache_status,
            "top_venues": [r.venue_id for r in scan_before.results],
        },
        "scan_cached_hit": {
            "cache_status": scan_cached.cache_status,
            "top_venues": [r.venue_id for r in scan_cached.results],
        },
        "retractions": [r.to_dict() for r in retractions],
        "scan_after_retraction": {
            "status": scan_after_retract.status.value,
            "cache_status": scan_after_retract.cache_status,
            "top_venues": [r.venue_id for r in scan_after_retract.results],
        },
        "rollback": rb.to_dict(),
        "scan_after_rollback": {
            "status": scan_after_rollback.status.value,
            "cache_status": scan_after_rollback.cache_status,
            "top_venues": [r.venue_id for r in scan_after_rollback.results],
        },
        "drift_alerts": [a.to_dict() for a in rt.stale_detector.list_alerts(scope, pdate)],
        "reconciliation": recon.to_dict(),
    }


def run_degraded_scenario(
    db_path: str | Path | None = None,
    policy_path: str | Path | None = None,
    sample_dir: str | Path | None = None,
) -> dict[str, Any]:
    root = default_project_root()
    samples = Path(sample_dir) if sample_dir else root / "sample_data"
    if db_path is None:
        tmp = tempfile.NamedTemporaryFile(prefix="venue_degraded_", suffix=".sqlite3", delete=False)
        tmp.close()
        target_db = Path(tmp.name)
    else:
        target_db = Path(db_path)

    rt = EngineRuntime.create(target_db, policy_path)
    baseline_raw = json.loads((samples / "baseline_venues.json").read_text(encoding="utf-8"))
    dirty_raw = json.loads((samples / "dirty_slot_events.json").read_text(encoding="utf-8"))
    scope = baseline_raw["scope"]
    pdate = baseline_raw["partition_date"]

    rt.changelog.ingest_baseline(baseline_raw)
    dirty_batch = rt.changelog.ingest_events(scope, pdate, dirty_raw["events"])

    shard = rt.indexer.build_full_shard(scope, pdate)
    pub_ok = rt.fence.commit_shard(
        PublishRequest(
            shard=shard,
            expected_revision=0,
            effective_window=EffectiveWindow(480, 1080),
            allow_supersede=False,
        )
    )
    rt.receipts.record_publish(scope, pdate, pub_ok)

    stale_lock_conflict = rt.fence.commit_shard(
        PublishRequest(
            shard=shard,
            expected_revision=0,
            effective_window=EffectiveWindow(1080, 1320),
            allow_supersede=False,
        )
    )
    rt.receipts.record_publish(scope, pdate, stale_lock_conflict)

    overlap_conflict = rt.fence.commit_shard(
        PublishRequest(
            shard=shard,
            expected_revision=pub_ok.revision,
            effective_window=EffectiveWindow(900, 1200),
            allow_supersede=False,
        )
    )
    rt.receipts.record_publish(scope, pdate, overlap_conflict)

    zero_avail_scan = rt.scanner.scan_single(
        AvailabilityQuery(
            scope=scope,
            partition_date=pdate,
            query_text="4k-led-wall",
            start_min=540,
            end_min=630,
            min_capacity=900,
            top_k=5,
        )
    )
    receipt, verification = rt.receipts.record_scan(zero_avail_scan)
    metrics = rt.scanner.evaluate_response(zero_avail_scan, {"VN-HALL-A1"}, k=5)

    return {
        "mode": "degraded",
        "dirty_events_accepted": len(dirty_batch.accepted),
        "dirty_events_quarantined": len(dirty_batch.quarantined),
        "quarantine_reasons": [d.reason_code for d in dirty_batch.quarantined],
        "optimistic_lock_conflict": stale_lock_conflict.to_dict(),
        "window_overlap_conflict": overlap_conflict.to_dict(),
        "empty_availability_scan": zero_avail_scan.to_dict(),
        "empty_state_verification": verification.to_dict(),
        "zero_safe_metrics": metrics.to_dict(),
        "empty_receipt_id": receipt.receipt_id,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="venue-slot-index",
        description="Conference venue schedule incremental index builder & no-show retraction engine",
    )
    parser.add_argument("--db", default=os.environ.get("VENUE_INDEX_DB"), help="SQLite WAL path")
    parser.add_argument("--policy", default=os.environ.get("VENUE_INDEX_POLICY"), help="Policy JSON path")

    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="Run full end-to-end indexing, retraction, rollback, and scan demo")
    p_demo.add_argument("--sample-dir", default=None)

    p_deg = sub.add_parser("degraded", help="Run dirty-event isolation, conflict guard, and empty-state check")
    p_deg.add_argument("--sample-dir", default=None)

    p_pub = sub.add_parser("publish", help="Ingest baseline/delta JSON and commit a shard generation")
    p_pub.add_argument("--input", required=True, help="Path to baseline or delta JSON file")
    p_pub.add_argument("--mode", choices=["baseline", "delta"], default="baseline")
    p_pub.add_argument("--expected-revision", type=int, default=0)
    p_pub.add_argument("--eff-start", default="08:00")
    p_pub.add_argument("--eff-end", default="22:00")
    p_pub.add_argument("--no-supersede", action="store_true")

    p_ret = sub.add_parser("retract", help="Apply a no-show or maintenance booking retraction")
    p_ret.add_argument("--scope", default="cn-east-expo")
    p_ret.add_argument("--date", default="2026-12-10")
    p_ret.add_argument("--retraction-id", required=True)
    p_ret.add_argument("--venue-id", required=True)
    p_ret.add_argument("--booking-id", required=True)
    p_ret.add_argument("--start", required=True)
    p_ret.add_argument("--end", required=True)
    p_ret.add_argument("--reason", default="NOSHOW_TIMEOUT")
    p_ret.add_argument("--no-release", action="store_true")

    p_rb = sub.add_parser("rollback", help="Roll back a recorded retraction tombstone")
    p_rb.add_argument("--scope", default="cn-east-expo")
    p_rb.add_argument("--date", default="2026-12-10")
    p_rb.add_argument("--retraction-id", required=True)

    p_scan = sub.add_parser("scan", help="Search available conference venues in active shard generation")
    p_scan.add_argument("--scope", default="cn-east-expo")
    p_scan.add_argument("--date", default="2026-12-10")
    p_scan.add_argument("--query", default="4k-led-wall")
    p_scan.add_argument("--start", default="09:00")
    p_scan.add_argument("--end", default="10:30")
    p_scan.add_argument("--min-capacity", type=int, default=50)
    p_scan.add_argument("--top-k", type=int, default=5)
    p_scan.add_argument("--campus", default=None)
    p_scan.add_argument("--no-cache", action="store_true")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "demo":
        out = run_demo_scenario(db_path=args.db, policy_path=args.policy, sample_dir=args.sample_dir)
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 0

    if args.command == "degraded":
        out = run_degraded_scenario(db_path=args.db, policy_path=args.policy, sample_dir=args.sample_dir)
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 0

    db_target = args.db or str(default_project_root() / "data" / "venue_slots.sqlite3")
    rt = EngineRuntime.create(db_target, args.policy)

    if args.command == "publish":
        payload = json.loads(Path(args.input).read_text(encoding="utf-8"))
        scope = str(payload.get("scope", "cn-east-expo"))
        pdate = str(payload.get("partition_date", "2026-12-10"))
        if args.mode == "baseline":
            batch = rt.changelog.ingest_baseline(payload)
            shard = rt.indexer.build_full_shard(scope, pdate)
        else:
            batch = rt.changelog.ingest_events(scope, pdate, payload.get("events", []))
            active = rt.fence.get_active_shard(scope, pdate)
            if active is not None:
                shard = rt.indexer.build_incremental_shard(active[1], {e.venue_id for e in batch.accepted})
            else:
                shard = rt.indexer.build_full_shard(scope, pdate)
        decision = rt.fence.commit_shard(
            PublishRequest(
                shard=shard,
                expected_revision=args.expected_revision,
                effective_window=EffectiveWindow(_clock_to_min(args.eff_start), _clock_to_min(args.eff_end)),
                allow_supersede=not args.no_supersede,
            )
        )
        receipt = rt.receipts.record_publish(scope, pdate, decision)
        print(
            json.dumps(
                {"batch": batch.to_dict(), "decision": decision.to_dict(), "receipt": receipt.to_dict()},
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0 if decision.ok else 2

    if args.command == "retract":
        req = RetractionRequest(
            retraction_id=args.retraction_id,
            scope=args.scope,
            partition_date=args.date,
            venue_id=args.venue_id,
            booking_id=args.booking_id,
            reason=RetractionReason(args.reason.upper()),
            start_min=_clock_to_min(args.start),
            end_min=_clock_to_min(args.end),
            release_slot=not args.no_release,
        )
        res = rt.retractor.apply_retraction(req)
        receipt = rt.receipts.record_retraction(args.scope, args.date, res)
        print(json.dumps({"retraction": res.to_dict(), "receipt": receipt.to_dict()}, ensure_ascii=False, indent=2))
        return 0 if res.ok else 2

    if args.command == "rollback":
        res = rt.retractor.rollback_retraction(args.scope, args.date, args.retraction_id)
        receipt = rt.receipts.record_rollback(args.scope, args.date, res)
        print(json.dumps({"rollback": res.to_dict(), "receipt": receipt.to_dict()}, ensure_ascii=False, indent=2))
        return 0 if res.ok else 2

    if args.command == "scan":
        q = AvailabilityQuery(
            scope=args.scope,
            partition_date=args.date,
            query_text=args.query,
            start_min=_clock_to_min(args.start),
            end_min=_clock_to_min(args.end),
            min_capacity=args.min_capacity,
            top_k=args.top_k,
            preferred_campus=args.campus,
            use_cache=not args.no_cache,
        )
        resp = rt.scanner.scan_single(q)
        receipt, verification = rt.receipts.record_scan(resp)
        print(
            json.dumps(
                {
                    "scan": resp.to_dict(),
                    "verification": verification.to_dict(),
                    "receipt": receipt.to_dict(),
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
