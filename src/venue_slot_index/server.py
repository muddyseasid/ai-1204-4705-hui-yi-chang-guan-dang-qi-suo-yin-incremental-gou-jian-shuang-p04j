"""Pure-stdlib ThreadingHTTPServer API for venue schedule indexing, retractions, and scans."""

from __future__ import annotations

import json
import os
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from venue_slot_index.availability_scan.contracts import AvailabilityQuery
from venue_slot_index.cancel_retractor.contracts import RetractionReason, RetractionRequest
from venue_slot_index.cli import EngineRuntime, default_project_root
from venue_slot_index.publish_fence.contracts import EffectiveWindow, PublishRequest

ROUTE_CATALOG: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Liveness and SQLite WAL journal status"},
    {"method": "GET", "path": "/routes", "summary": "Machine-readable API route catalog"},
    {"method": "POST", "path": "/api/v1/baseline", "summary": "Ingest baseline venues and publish initial shard"},
    {"method": "POST", "path": "/api/v1/publish", "summary": "Ingest delta slot updates and commit shard generation"},
    {"method": "POST", "path": "/api/v1/retract", "summary": "Apply no-show or maintenance booking retraction"},
    {"method": "POST", "path": "/api/v1/rollback", "summary": "Roll back a recorded retraction tombstone"},
    {"method": "POST", "path": "/api/v1/scan", "summary": "Query available venues pinned to active shard generation"},
    {"method": "POST", "path": "/api/v1/scan/batch", "summary": "Batch availability scan with Batch Invariance"},
    {"method": "GET", "path": "/api/v1/status", "summary": "Inspect active fence cursor, tombstones, and alerts"},
    {"method": "GET", "path": "/api/v1/receipts", "summary": "List audit receipts and reconciliation digest"},
    {"method": "POST", "path": "/api/v1/drift/sweep", "summary": "Sweep stale query cache and verify shard digest"},
)


def _parse_minute(val: Any, default_val: int) -> int:
    if val is None:
        return default_val
    if isinstance(val, int) and not isinstance(val, bool):
        return val
    text = str(val).strip()
    if ":" in text:
        hh, mm = text.split(":", 1)
        return int(hh) * 60 + int(mm)
    return int(text)


def dispatch_request(
    runtime: EngineRuntime,
    method: str,
    raw_path: str,
    body: dict[str, Any] | None = None,
) -> tuple[int, dict[str, Any]]:
    """Pure in-process HTTP router for both live server and unittest verification."""
    parsed = urlparse(raw_path)
    path = parsed.path.rstrip("/") or "/"
    query_params = {k: v[0] for k, v in parse_qs(parsed.query).items() if v}
    payload = body if isinstance(body, dict) else {}
    verb = method.upper()

    if verb == "GET" and path == "/healthz":
        return HTTPStatus.OK, {
            "status": "ok",
            "service": "venue-slot-index",
            "journal_mode": runtime.ledger.journal_mode(),
            "policy_version": runtime.policy.policy_version,
            "policy_digest": runtime.policy.policy_digest,
        }

    if verb == "GET" and path == "/routes":
        return HTTPStatus.OK, {"service": "venue-slot-index", "routes": list(ROUTE_CATALOG)}

    if verb == "POST" and path == "/api/v1/baseline":
        scope = str(payload.get("scope", "cn-east-expo")).strip()
        pdate = str(payload.get("partition_date", "2026-12-10")).strip()
        batch = runtime.changelog.ingest_baseline(payload)
        shard = runtime.indexer.build_full_shard(scope, pdate)
        eff = payload.get("effective_window", {})
        eff_start = _parse_minute(eff.get("start_minute"), runtime.policy.day_open_minute)
        eff_end = _parse_minute(eff.get("end_minute"), runtime.policy.day_close_minute)
        expected_rev = int(payload.get("expected_revision", 0))
        allow_sup = bool(payload.get("allow_supersede", True))
        decision = runtime.fence.commit_shard(
            PublishRequest(
                shard=shard,
                expected_revision=expected_rev,
                effective_window=EffectiveWindow(eff_start, eff_end),
                allow_supersede=allow_sup,
            )
        )
        receipt = runtime.receipts.record_publish(scope, pdate, decision)
        code = HTTPStatus.OK if decision.ok else HTTPStatus.CONFLICT
        return code, {
            "batch": batch.to_dict(),
            "decision": decision.to_dict(),
            "receipt": receipt.to_dict(),
        }

    if verb == "POST" and path == "/api/v1/publish":
        scope = str(payload.get("scope", "cn-east-expo")).strip()
        pdate = str(payload.get("partition_date", "2026-12-10")).strip()
        events = list(payload.get("events", []))
        batch = runtime.changelog.ingest_events(scope, pdate, events)
        active = runtime.fence.get_active_shard(scope, pdate)
        if active is not None and batch.accepted:
            shard = runtime.indexer.build_incremental_shard(active[1], {e.venue_id for e in batch.accepted})
        else:
            shard = runtime.indexer.build_full_shard(scope, pdate)
        eff = payload.get("effective_window", {})
        eff_start = _parse_minute(eff.get("start_minute"), runtime.policy.day_open_minute)
        eff_end = _parse_minute(eff.get("end_minute"), runtime.policy.day_close_minute)
        cursor = runtime.fence.get_cursor(scope, pdate)
        expected_rev = int(payload.get("expected_revision", cursor.revision if cursor else 0))
        allow_sup = bool(payload.get("allow_supersede", True))
        decision = runtime.fence.commit_shard(
            PublishRequest(
                shard=shard,
                expected_revision=expected_rev,
                effective_window=EffectiveWindow(eff_start, eff_end),
                allow_supersede=allow_sup,
                supersede_generation_id=payload.get("supersede_generation_id"),
            )
        )
        receipt = runtime.receipts.record_publish(scope, pdate, decision)
        code = HTTPStatus.OK if decision.ok else HTTPStatus.CONFLICT
        return code, {
            "batch": batch.to_dict(),
            "decision": decision.to_dict(),
            "receipt": receipt.to_dict(),
        }

    if verb == "POST" and path == "/api/v1/retract":
        scope = str(payload.get("scope", "cn-east-expo")).strip()
        pdate = str(payload.get("partition_date", "2026-12-10")).strip()
        if "revocations" in payload:
            results = runtime.retractor.apply_raw_batch(payload)
            receipts = [runtime.receipts.record_retraction(scope, pdate, r).to_dict() for r in results]
            return HTTPStatus.OK, {
                "retractions": [r.to_dict() for r in results],
                "receipts": receipts,
            }
        try:
            req = RetractionRequest(
                retraction_id=str(payload["retraction_id"]).strip(),
                scope=scope,
                partition_date=pdate,
                venue_id=str(payload["venue_id"]).strip(),
                booking_id=str(payload["booking_id"]).strip(),
                reason=RetractionReason(str(payload.get("reason", "NOSHOW_TIMEOUT")).upper()),
                start_min=_parse_minute(payload.get("start"), 540),
                end_min=_parse_minute(payload.get("end"), 600),
                release_slot=bool(payload.get("release_slot", True)),
                operator=str(payload.get("operator", "api-operator")),
            )
        except (KeyError, ValueError) as exc:
            return HTTPStatus.BAD_REQUEST, {"error": f"Invalid retraction payload: {exc}"}
        res = runtime.retractor.apply_retraction(req)
        receipt = runtime.receipts.record_retraction(scope, pdate, res)
        code = HTTPStatus.OK if res.ok else HTTPStatus.CONFLICT
        return code, {"retraction": res.to_dict(), "receipt": receipt.to_dict()}

    if verb == "POST" and path == "/api/v1/rollback":
        scope = str(payload.get("scope", "cn-east-expo")).strip()
        pdate = str(payload.get("partition_date", "2026-12-10")).strip()
        retraction_id = str(payload.get("retraction_id", "")).strip()
        if not retraction_id:
            return HTTPStatus.BAD_REQUEST, {"error": "retraction_id is required"}
        res = runtime.retractor.rollback_retraction(scope, pdate, retraction_id)
        receipt = runtime.receipts.record_rollback(scope, pdate, res)
        code = HTTPStatus.OK if res.ok else HTTPStatus.NOT_FOUND
        return code, {"rollback": res.to_dict(), "receipt": receipt.to_dict()}

    if verb == "POST" and path == "/api/v1/scan":
        q = _query_from_payload(payload)
        resp = runtime.scanner.scan_single(q)
        receipt, verification = runtime.receipts.record_scan(resp)
        return HTTPStatus.OK, {
            "scan": resp.to_dict(),
            "verification": verification.to_dict(),
            "receipt": receipt.to_dict(),
        }

    if verb == "POST" and path == "/api/v1/scan/batch":
        raw_queries = list(payload.get("queries", []))
        queries = [_query_from_payload(item) for item in raw_queries]
        batch_resp = runtime.scanner.scan_batch(queries)
        return HTTPStatus.OK, batch_resp.to_dict()

    if verb == "GET" and path == "/api/v1/status":
        scope = query_params.get("scope", "cn-east-expo")
        pdate = query_params.get("date", "2026-12-10")
        cursor = runtime.fence.get_cursor(scope, pdate)
        return HTTPStatus.OK, {
            "scope": scope,
            "partition_date": pdate,
            "cursor": cursor.to_dict() if cursor else None,
            "lineage": runtime.fence.inspect_lineage(scope, pdate),
            "tombstones": runtime.retractor.tombstone_summary(scope, pdate),
            "dirty_event_count": len(runtime.ledger.list_dirty_events(scope, pdate)),
            "drift_alert_count": len(runtime.stale_detector.list_alerts(scope, pdate)),
        }

    if verb == "GET" and path == "/api/v1/receipts":
        scope = query_params.get("scope", "cn-east-expo")
        pdate = query_params.get("date", "2026-12-10")
        receipts = runtime.receipts.list_receipts(scope, pdate)
        recon = runtime.receipts.reconcile(scope, pdate)
        return HTTPStatus.OK, {
            "reconciliation": recon.to_dict(),
            "receipts": [r.to_dict() for r in receipts],
        }

    if verb == "POST" and path == "/api/v1/drift/sweep":
        scope = str(payload.get("scope", "cn-east-expo")).strip()
        pdate = str(payload.get("partition_date", "2026-12-10")).strip()
        cursor = runtime.fence.get_cursor(scope, pdate)
        if cursor is None:
            return HTTPStatus.NOT_FOUND, {"error": "No active fence cursor for scope/date"}
        sweep = runtime.stale_detector.sweep_stale_entries(
            cursor, observed_shard_digest=payload.get("observed_shard_digest")
        )
        receipt = runtime.receipts.record_drift_sweep(sweep)
        return HTTPStatus.OK, {"sweep": sweep.to_dict(), "receipt": receipt.to_dict()}

    return HTTPStatus.NOT_FOUND, {"error": f"Route not found: {verb} {path}"}


def _query_from_payload(payload: dict[str, Any]) -> AvailabilityQuery:
    return AvailabilityQuery(
        scope=str(payload.get("scope", "cn-east-expo")).strip(),
        partition_date=str(payload.get("partition_date", "2026-12-10")).strip(),
        query_text=str(payload.get("query_text", "")).strip(),
        start_min=_parse_minute(payload.get("start"), 540),
        end_min=_parse_minute(payload.get("end"), 630),
        min_capacity=int(payload.get("min_capacity", 1)),
        top_k=int(payload.get("top_k", 5)),
        preferred_campus=payload.get("preferred_campus"),
        use_cache=bool(payload.get("use_cache", True)),
    )


def make_handler(runtime: EngineRuntime) -> type[BaseHTTPRequestHandler]:
    class VenueSlotHandler(BaseHTTPRequestHandler):
        def _send_json(self, status_code: int, data: dict[str, Any]) -> None:
            raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
            self.send_response(int(status_code))
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            status_code, data = dispatch_request(runtime, "GET", self.path)
            self._send_json(status_code, data)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0") or "0")
            raw_body = self.rfile.read(length) if length > 0 else b"{}"
            try:
                parsed_body = json.loads(raw_body.decode("utf-8"))
            except json.JSONDecodeError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Invalid JSON body: {exc}"})
                return
            status_code, data = dispatch_request(runtime, "POST", self.path, parsed_body)
            self._send_json(status_code, data)

        def log_message(self, fmt: str, *args: Any) -> None:
            return

    return VenueSlotHandler


def run_server(
    host: str | None = None,
    port: int | None = None,
    db_path: str | Path | None = None,
    policy_path: str | Path | None = None,
) -> None:
    bind_host = host or os.environ.get("VENUE_INDEX_HOST", "0.0.0.0")
    bind_port = int(port if port is not None else os.environ.get("VENUE_INDEX_PORT", "8000"))
    target_db = db_path or os.environ.get(
        "VENUE_INDEX_DB", str(default_project_root() / "data" / "venue_slots.sqlite3")
    )
    target_policy = policy_path or os.environ.get("VENUE_INDEX_POLICY")
    runtime = EngineRuntime.create(target_db, target_policy)
    httpd = ThreadingHTTPServer((bind_host, bind_port), make_handler(runtime))
    try:
        httpd.serve_forever()
    finally:
        httpd.server_close()


if __name__ == "__main__":
    run_server()
