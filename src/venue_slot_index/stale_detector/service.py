"""Service layer for M6 stale_detector cache interception and shard drift alerts (TRAP-54)."""

from __future__ import annotations

import json
import uuid
from typing import Any

from venue_slot_index.core.slot_ledger import PolicyConfig, SlotLedger, utc_now_iso
from venue_slot_index.publish_fence.contracts import FenceCursorState
from venue_slot_index.stale_detector.contracts import (
    CacheProbeResult,
    CacheProbeStatus,
    DriftAlertRecord,
    DriftSweepReport,
    VersionFingerprint,
)
from venue_slot_index.stale_detector.drift_monitor import (
    build_cache_key,
    classify_drift_severity,
    compute_query_fingerprint,
    evaluate_cached_version,
    verify_tombstone_watermark_alignment,
)


class StaleDetectorService:
    """Intercepts stale availability caches and emits drift alerts on version/tombstone shifts."""

    def __init__(self, ledger: SlotLedger, policy: PolicyConfig) -> None:
        self.ledger = ledger
        self.policy = policy

    def fingerprint_query(
        self,
        scope: str,
        partition_date: str,
        query_text: str,
        start_min: int,
        end_min: int,
        min_capacity: int,
        top_k: int,
        preferred_campus: str | None = None,
    ) -> str:
        return compute_query_fingerprint(
            scope=scope,
            partition_date=partition_date,
            query_text=query_text,
            start_min=start_min,
            end_min=end_min,
            min_capacity=min_capacity,
            top_k=top_k,
            preferred_campus=preferred_campus,
        )

    def probe_cache(self, cursor: FenceCursorState, query_fingerprint: str) -> CacheProbeResult:
        """Check active cache for query_fingerprint; auto-invalidate any stale generation/digest (TRAP-54)."""
        expected = VersionFingerprint.from_cursor(cursor)
        with self.ledger.read_conn() as conn:
            rows = conn.execute(
                """
                SELECT * FROM query_cache
                WHERE scope = ? AND partition_date = ? AND query_fingerprint = ?
                  AND invalidated_at IS NULL
                ORDER BY created_at DESC
                """,
                (cursor.scope, cursor.partition_date, query_fingerprint),
            ).fetchall()

        if not rows:
            return CacheProbeResult(
                status=CacheProbeStatus.CACHE_MISS,
                query_fingerprint=query_fingerprint,
                expected_version=expected,
            )

        stale_keys: list[str] = []
        last_observed: VersionFingerprint | None = None
        last_diffs: list[str] = []
        matched_row: dict[str, Any] | None = None

        for row in rows:
            row_dict = dict(row)
            is_fresh, observed, diffs = evaluate_cached_version(row_dict, expected)
            if is_fresh and matched_row is None:
                matched_row = row_dict
            elif not is_fresh:
                stale_keys.append(str(row_dict["cache_key"]))
                last_observed = observed
                last_diffs = diffs

        alert_id: str | None = None
        if stale_keys:
            now = utc_now_iso()
            with self.ledger.transaction() as conn:
                for key in stale_keys:
                    conn.execute(
                        "UPDATE query_cache SET invalidated_at = ? WHERE cache_key = ?",
                        (now, key),
                    )
            severity = classify_drift_severity(
                last_diffs, len(stale_keys), self.policy.stale_drift_alert_threshold
            )
            alert_id = self._record_drift_alert(
                scope=cursor.scope,
                partition_date=cursor.partition_date,
                alert_type="STALE_CACHE_INVALIDATED",
                expected_digest=expected.shard_digest,
                observed_digest=last_observed.shard_digest if last_observed else "",
                generation_id=expected.generation_id,
                detail={
                    "query_fingerprint": query_fingerprint,
                    "invalidated_keys": len(stale_keys),
                    "drift_fields": last_diffs,
                    "severity": severity,
                    "expected_watermark": expected.tombstone_watermark,
                    "observed_watermark": last_observed.tombstone_watermark if last_observed else -1,
                },
            )

        if matched_row is not None:
            return CacheProbeResult(
                status=CacheProbeStatus.CACHE_HIT,
                query_fingerprint=query_fingerprint,
                expected_version=expected,
                observed_version=expected,
                cached_payload=json.loads(matched_row["response_json"]),
                alert_id=alert_id,
            )

        return CacheProbeResult(
            status=CacheProbeStatus.STALE_INVALIDATED,
            query_fingerprint=query_fingerprint,
            expected_version=expected,
            observed_version=last_observed,
            drift_fields=tuple(last_diffs),
            cached_payload=None,
            alert_id=alert_id,
        )

    def store_cache(
        self,
        cursor: FenceCursorState,
        query_fingerprint: str,
        response_payload: dict[str, Any],
    ) -> str:
        version = VersionFingerprint.from_cursor(cursor)
        cache_key = build_cache_key(cursor.scope, cursor.partition_date, query_fingerprint, version)
        now = utc_now_iso()
        with self.ledger.transaction() as conn:
            conn.execute(
                """
                INSERT INTO query_cache (
                    cache_key, scope, partition_date, query_fingerprint,
                    generation_id, shard_digest, policy_digest, tombstone_watermark,
                    response_json, created_at, invalidated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
                ON CONFLICT(cache_key) DO UPDATE SET
                    response_json = excluded.response_json,
                    created_at = excluded.created_at,
                    invalidated_at = NULL
                """,
                (
                    cache_key,
                    cursor.scope,
                    cursor.partition_date,
                    query_fingerprint,
                    version.generation_id,
                    version.shard_digest,
                    version.policy_digest,
                    version.tombstone_watermark,
                    json.dumps(response_payload, ensure_ascii=False, sort_keys=True),
                    now,
                ),
            )
            self._trim_cache(conn, cursor.scope, cursor.partition_date)
        return cache_key

    def sweep_stale_entries(
        self,
        cursor: FenceCursorState,
        observed_shard_digest: str | None = None,
    ) -> DriftSweepReport:
        expected = VersionFingerprint.from_cursor(cursor)
        alert_ids: list[str] = []
        shard_valid = True

        if observed_shard_digest is not None and observed_shard_digest != expected.shard_digest:
            shard_valid = False
            alert_ids.append(
                self._record_drift_alert(
                    scope=cursor.scope,
                    partition_date=cursor.partition_date,
                    alert_type="SHARD_DIGEST_DRIFT",
                    expected_digest=expected.shard_digest,
                    observed_digest=observed_shard_digest,
                    generation_id=expected.generation_id,
                    detail={"severity": "HIGH", "reason": "Loaded shard digest differs from fence cursor"},
                )
            )

        with self.ledger.read_conn() as conn:
            rows = conn.execute(
                """
                SELECT * FROM query_cache
                WHERE scope = ? AND partition_date = ? AND invalidated_at IS NULL
                """,
                (cursor.scope, cursor.partition_date),
            ).fetchall()

        stale_keys: list[str] = []
        fresh_count = 0
        for row in rows:
            is_fresh, _, _ = evaluate_cached_version(dict(row), expected)
            if is_fresh:
                fresh_count += 1
            else:
                stale_keys.append(str(row["cache_key"]))

        if stale_keys:
            now = utc_now_iso()
            with self.ledger.transaction() as conn:
                for key in stale_keys:
                    conn.execute(
                        "UPDATE query_cache SET invalidated_at = ? WHERE cache_key = ?",
                        (now, key),
                    )
            alert_ids.append(
                self._record_drift_alert(
                    scope=cursor.scope,
                    partition_date=cursor.partition_date,
                    alert_type="SWEEP_INVALIDATED_STALE_CACHE",
                    expected_digest=expected.shard_digest,
                    observed_digest="MULTI_STALE",
                    generation_id=expected.generation_id,
                    detail={"invalidated_entries": len(stale_keys), "severity": "MEDIUM"},
                )
            )

        return DriftSweepReport(
            scope=cursor.scope,
            partition_date=cursor.partition_date,
            active_generation_id=expected.generation_id,
            checked_entries=len(rows),
            invalidated_entries=len(stale_keys),
            fresh_entries=fresh_count,
            shard_digest_valid=shard_valid,
            alert_ids=tuple(alert_ids),
        )

    def check_watermark_health(self, cursor: FenceCursorState) -> dict[str, Any]:
        tombstones = self.ledger.list_retraction_tombstones(cursor.scope, cursor.partition_date)
        return verify_tombstone_watermark_alignment(cursor.tombstone_watermark, len(tombstones))

    def list_alerts(self, scope: str, partition_date: str) -> list[DriftAlertRecord]:
        rows = self.ledger.list_drift_alerts(scope, partition_date)
        return [
            DriftAlertRecord(
                alert_id=str(r["alert_id"]),
                scope=str(r["scope"]),
                partition_date=str(r["partition_date"]),
                alert_type=str(r["alert_type"]),
                expected_digest=str(r["expected_digest"]),
                observed_digest=str(r["observed_digest"]),
                generation_id=str(r["generation_id"]),
                detail=dict(r["detail"]),
                created_at=str(r["created_at"]),
            )
            for r in rows
        ]

    def _record_drift_alert(
        self,
        scope: str,
        partition_date: str,
        alert_type: str,
        expected_digest: str,
        observed_digest: str,
        generation_id: str,
        detail: dict[str, Any],
    ) -> str:
        alert_id = f"ALT-{uuid.uuid4().hex[:10].upper()}"
        with self.ledger.transaction() as conn:
            conn.execute(
                """
                INSERT INTO drift_alerts (
                    alert_id, scope, partition_date, alert_type,
                    expected_digest, observed_digest, generation_id,
                    detail_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    alert_id,
                    scope,
                    partition_date,
                    alert_type,
                    expected_digest,
                    observed_digest,
                    generation_id,
                    json.dumps(detail, ensure_ascii=False, sort_keys=True),
                    utc_now_iso(),
                ),
            )
        return alert_id

    def _trim_cache(self, conn: Any, scope: str, partition_date: str) -> None:
        max_entries = max(8, self.policy.cache_max_entries)
        rows = conn.execute(
            """
            SELECT cache_key FROM query_cache
            WHERE scope = ? AND partition_date = ?
            ORDER BY created_at DESC
            """,
            (scope, partition_date),
        ).fetchall()
        if len(rows) > max_entries:
            excess = [str(r["cache_key"]) for r in rows[max_entries:]]
            for key in excess:
                conn.execute("DELETE FROM query_cache WHERE cache_key = ?", (key,))
