"""SQLite WAL durable ledger for venue schedules, shard generations, tombstones, cache, and receipts."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def stable_digest(payload: Any) -> str:
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()[:20]


@dataclass(frozen=True)
class PolicyConfig:
    policy_version: str
    slot_granularity_minutes: int
    day_open_minute: int
    day_close_minute: int
    bm25_k1: float
    bm25_b: float
    rrf_k: int
    lexical_weight: float
    slot_fit_weight: float
    zscore_blend: float
    noshow_grace_minutes: int
    max_rollback_depth: int
    tombstone_retention_generations: int
    cache_max_entries: int
    stale_drift_alert_threshold: int
    policy_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "policy_version": self.policy_version,
            "slot_granularity_minutes": self.slot_granularity_minutes,
            "day_open_minute": self.day_open_minute,
            "day_close_minute": self.day_close_minute,
            "bm25": {"k1": self.bm25_k1, "b": self.bm25_b},
            "fusion": {
                "rrf_k": self.rrf_k,
                "lexical_weight": self.lexical_weight,
                "slot_fit_weight": self.slot_fit_weight,
                "zscore_blend": self.zscore_blend,
            },
            "retraction": {
                "noshow_grace_minutes": self.noshow_grace_minutes,
                "max_rollback_depth": self.max_rollback_depth,
                "tombstone_retention_generations": self.tombstone_retention_generations,
            },
            "cache": {
                "max_entries": self.cache_max_entries,
                "stale_drift_alert_threshold": self.stale_drift_alert_threshold,
            },
            "policy_digest": self.policy_digest,
        }


def load_policy_config(path: str | Path | None = None) -> PolicyConfig:
    if path is None:
        default_path = Path(__file__).resolve().parents[3] / "configs" / "venue_policy.json"
        target = default_path
    else:
        target = Path(path)
    raw = json.loads(target.read_text(encoding="utf-8"))
    bm25 = raw.get("bm25", {})
    fusion = raw.get("fusion", {})
    retraction = raw.get("retraction", {})
    cache = raw.get("cache", {})
    digest = stable_digest(raw)
    return PolicyConfig(
        policy_version=str(raw.get("policy_version", "2026.12.01")),
        slot_granularity_minutes=int(raw.get("slot_granularity_minutes", 30)),
        day_open_minute=int(raw.get("day_open_minute", 480)),
        day_close_minute=int(raw.get("day_close_minute", 1320)),
        bm25_k1=float(bm25.get("k1", 1.25)),
        bm25_b=float(bm25.get("b", 0.72)),
        rrf_k=int(fusion.get("rrf_k", 30)),
        lexical_weight=float(fusion.get("lexical_weight", 0.55)),
        slot_fit_weight=float(fusion.get("slot_fit_weight", 0.45)),
        zscore_blend=float(fusion.get("zscore_blend", 0.35)),
        noshow_grace_minutes=int(retraction.get("noshow_grace_minutes", 15)),
        max_rollback_depth=int(retraction.get("max_rollback_depth", 12)),
        tombstone_retention_generations=int(retraction.get("tombstone_retention_generations", 24)),
        cache_max_entries=int(cache.get("max_entries", 256)),
        stale_drift_alert_threshold=int(cache.get("stale_drift_alert_threshold", 1)),
        policy_digest=digest,
    )


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS venues (
    scope TEXT NOT NULL,
    partition_date TEXT NOT NULL,
    venue_id TEXT NOT NULL,
    name TEXT NOT NULL,
    campus TEXT NOT NULL,
    capacity INTEGER NOT NULL,
    hourly_rate_cny REAL NOT NULL,
    open_start_min INTEGER NOT NULL,
    open_end_min INTEGER NOT NULL,
    facilities_json TEXT NOT NULL,
    tags_json TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (scope, partition_date, venue_id)
);

CREATE TABLE IF NOT EXISTS slot_intervals (
    scope TEXT NOT NULL,
    partition_date TEXT NOT NULL,
    booking_id TEXT NOT NULL,
    venue_id TEXT NOT NULL,
    start_min INTEGER NOT NULL,
    end_min INTEGER NOT NULL,
    attendees INTEGER NOT NULL,
    organizer TEXT NOT NULL,
    state TEXT NOT NULL,
    generation_id TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (scope, partition_date, booking_id)
);

CREATE INDEX IF NOT EXISTS idx_slot_intervals_venue
ON slot_intervals (scope, partition_date, venue_id, state);

CREATE TABLE IF NOT EXISTS dirty_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    scope TEXT NOT NULL,
    partition_date TEXT NOT NULL,
    event_id TEXT NOT NULL,
    reason_code TEXT NOT NULL,
    detail TEXT NOT NULL,
    raw_json TEXT NOT NULL,
    recorded_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS shard_generations (
    generation_id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    partition_date TEXT NOT NULL,
    revision INTEGER NOT NULL,
    effective_start_min INTEGER NOT NULL,
    effective_end_min INTEGER NOT NULL,
    shard_digest TEXT NOT NULL,
    policy_digest TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    status TEXT NOT NULL,
    superseded_by TEXT,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_shard_generations_scope
ON shard_generations (scope, partition_date, status, revision);

CREATE TABLE IF NOT EXISTS fence_cursors (
    scope TEXT NOT NULL,
    partition_date TEXT NOT NULL,
    active_generation_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    shard_digest TEXT NOT NULL,
    policy_digest TEXT NOT NULL,
    tombstone_watermark INTEGER NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (scope, partition_date)
);

CREATE TABLE IF NOT EXISTS retraction_tombstones (
    tombstone_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    retraction_id TEXT NOT NULL UNIQUE,
    scope TEXT NOT NULL,
    partition_date TEXT NOT NULL,
    venue_id TEXT NOT NULL,
    booking_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    start_min INTEGER NOT NULL,
    end_min INTEGER NOT NULL,
    release_slot INTEGER NOT NULL,
    pre_generation_id TEXT NOT NULL,
    post_generation_id TEXT NOT NULL,
    snapshot_json TEXT NOT NULL,
    operator TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS query_cache (
    cache_key TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    partition_date TEXT NOT NULL,
    query_fingerprint TEXT NOT NULL,
    generation_id TEXT NOT NULL,
    shard_digest TEXT NOT NULL,
    policy_digest TEXT NOT NULL,
    tombstone_watermark INTEGER NOT NULL,
    response_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    invalidated_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_query_cache_scope
ON query_cache (scope, partition_date, query_fingerprint);

CREATE TABLE IF NOT EXISTS drift_alerts (
    alert_id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    partition_date TEXT NOT NULL,
    alert_type TEXT NOT NULL,
    expected_digest TEXT NOT NULL,
    observed_digest TEXT NOT NULL,
    generation_id TEXT NOT NULL,
    detail_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS audit_receipts (
    receipt_id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    partition_date TEXT NOT NULL,
    action_type TEXT NOT NULL,
    generation_id TEXT NOT NULL,
    status_code TEXT NOT NULL,
    empty_state INTEGER NOT NULL,
    summary_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);
"""


class SlotLedger:
    """SQLite WAL state store shared across venue slot indexing services."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=15.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        return conn

    def _init_schema(self) -> None:
        with self.transaction() as conn:
            conn.executescript(SCHEMA_SQL)

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    @contextmanager
    def read_conn(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            yield conn
        finally:
            conn.close()

    def journal_mode(self) -> str:
        with self.read_conn() as conn:
            row = conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else "unknown"

    def upsert_venue(
        self,
        scope: str,
        partition_date: str,
        venue_id: str,
        name: str,
        campus: str,
        capacity: int,
        hourly_rate_cny: float,
        open_start_min: int,
        open_end_min: int,
        facilities: list[str],
        tags: list[str],
    ) -> None:
        with self.transaction() as conn:
            conn.execute(
                """
                INSERT INTO venues (
                    scope, partition_date, venue_id, name, campus, capacity,
                    hourly_rate_cny, open_start_min, open_end_min,
                    facilities_json, tags_json, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(scope, partition_date, venue_id) DO UPDATE SET
                    name=excluded.name,
                    campus=excluded.campus,
                    capacity=excluded.capacity,
                    hourly_rate_cny=excluded.hourly_rate_cny,
                    open_start_min=excluded.open_start_min,
                    open_end_min=excluded.open_end_min,
                    facilities_json=excluded.facilities_json,
                    tags_json=excluded.tags_json,
                    updated_at=excluded.updated_at
                """,
                (
                    scope,
                    partition_date,
                    venue_id,
                    name,
                    campus,
                    int(capacity),
                    float(hourly_rate_cny),
                    int(open_start_min),
                    int(open_end_min),
                    json.dumps(list(facilities), ensure_ascii=False),
                    json.dumps(list(tags), ensure_ascii=False),
                    utc_now_iso(),
                ),
            )

    def list_venues(self, scope: str, partition_date: str) -> list[dict[str, Any]]:
        with self.read_conn() as conn:
            rows = conn.execute(
                """
                SELECT * FROM venues
                WHERE scope = ? AND partition_date = ?
                ORDER BY venue_id ASC
                """,
                (scope, partition_date),
            ).fetchall()
        result: list[dict[str, Any]] = []
        for row in rows:
            result.append(
                {
                    "scope": row["scope"],
                    "partition_date": row["partition_date"],
                    "venue_id": row["venue_id"],
                    "name": row["name"],
                    "campus": row["campus"],
                    "capacity": int(row["capacity"]),
                    "hourly_rate_cny": float(row["hourly_rate_cny"]),
                    "open_start_min": int(row["open_start_min"]),
                    "open_end_min": int(row["open_end_min"]),
                    "facilities": json.loads(row["facilities_json"]),
                    "tags": json.loads(row["tags_json"]),
                }
            )
        return result

    def upsert_slot_interval(
        self,
        scope: str,
        partition_date: str,
        booking_id: str,
        venue_id: str,
        start_min: int,
        end_min: int,
        attendees: int,
        organizer: str,
        state: str,
        generation_id: str,
    ) -> None:
        with self.transaction() as conn:
            conn.execute(
                """
                INSERT INTO slot_intervals (
                    scope, partition_date, booking_id, venue_id,
                    start_min, end_min, attendees, organizer, state,
                    generation_id, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(scope, partition_date, booking_id) DO UPDATE SET
                    venue_id=excluded.venue_id,
                    start_min=excluded.start_min,
                    end_min=excluded.end_min,
                    attendees=excluded.attendees,
                    organizer=excluded.organizer,
                    state=excluded.state,
                    generation_id=excluded.generation_id,
                    updated_at=excluded.updated_at
                """,
                (
                    scope,
                    partition_date,
                    booking_id,
                    venue_id,
                    int(start_min),
                    int(end_min),
                    int(attendees),
                    organizer,
                    state,
                    generation_id,
                    utc_now_iso(),
                ),
            )

    def list_slot_intervals(
        self,
        scope: str,
        partition_date: str,
        venue_id: str | None = None,
        states: tuple[str, ...] | None = None,
    ) -> list[dict[str, Any]]:
        query = "SELECT * FROM slot_intervals WHERE scope = ? AND partition_date = ?"
        params: list[Any] = [scope, partition_date]
        if venue_id is not None:
            query += " AND venue_id = ?"
            params.append(venue_id)
        if states:
            placeholders = ",".join("?" for _ in states)
            query += f" AND state IN ({placeholders})"
            params.extend(states)
        query += " ORDER BY venue_id ASC, start_min ASC, booking_id ASC"
        with self.read_conn() as conn:
            rows = conn.execute(query, params).fetchall()
        return [dict(row) for row in rows]

    def get_slot_interval(self, scope: str, partition_date: str, booking_id: str) -> dict[str, Any] | None:
        with self.read_conn() as conn:
            row = conn.execute(
                """
                SELECT * FROM slot_intervals
                WHERE scope = ? AND partition_date = ? AND booking_id = ?
                """,
                (scope, partition_date, booking_id),
            ).fetchone()
        return dict(row) if row else None

    def record_dirty_event(
        self,
        scope: str,
        partition_date: str,
        event_id: str,
        reason_code: str,
        detail: str,
        raw_payload: dict[str, Any],
    ) -> None:
        with self.transaction() as conn:
            conn.execute(
                """
                INSERT INTO dirty_events (
                    scope, partition_date, event_id, reason_code, detail, raw_json, recorded_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    scope,
                    partition_date,
                    event_id,
                    reason_code,
                    detail,
                    json.dumps(raw_payload, ensure_ascii=False, sort_keys=True),
                    utc_now_iso(),
                ),
            )

    def list_dirty_events(self, scope: str, partition_date: str) -> list[dict[str, Any]]:
        with self.read_conn() as conn:
            rows = conn.execute(
                """
                SELECT * FROM dirty_events
                WHERE scope = ? AND partition_date = ?
                ORDER BY id ASC
                """,
                (scope, partition_date),
            ).fetchall()
        out = []
        for row in rows:
            item = dict(row)
            item["raw"] = json.loads(item.pop("raw_json"))
            out.append(item)
        return out

    def get_fence_cursor(self, scope: str, partition_date: str) -> dict[str, Any] | None:
        with self.read_conn() as conn:
            row = conn.execute(
                """
                SELECT * FROM fence_cursors
                WHERE scope = ? AND partition_date = ?
                """,
                (scope, partition_date),
            ).fetchone()
        return dict(row) if row else None

    def get_shard_generation(self, generation_id: str) -> dict[str, Any] | None:
        with self.read_conn() as conn:
            row = conn.execute(
                "SELECT * FROM shard_generations WHERE generation_id = ?",
                (generation_id,),
            ).fetchone()
        if not row:
            return None
        item = dict(row)
        item["payload"] = json.loads(item.pop("payload_json"))
        return item

    def list_shard_generations(
        self, scope: str, partition_date: str, status: str | None = None
    ) -> list[dict[str, Any]]:
        query = "SELECT * FROM shard_generations WHERE scope = ? AND partition_date = ?"
        params: list[Any] = [scope, partition_date]
        if status is not None:
            query += " AND status = ?"
            params.append(status)
        query += " ORDER BY revision ASC, created_at ASC"
        with self.read_conn() as conn:
            rows = conn.execute(query, params).fetchall()
        items = []
        for row in rows:
            entry = dict(row)
            entry["payload"] = json.loads(entry.pop("payload_json"))
            items.append(entry)
        return items

    def list_retraction_tombstones(self, scope: str, partition_date: str) -> list[dict[str, Any]]:
        with self.read_conn() as conn:
            rows = conn.execute(
                """
                SELECT * FROM retraction_tombstones
                WHERE scope = ? AND partition_date = ?
                ORDER BY tombstone_seq ASC
                """,
                (scope, partition_date),
            ).fetchall()
        out = []
        for row in rows:
            entry = dict(row)
            entry["snapshot"] = json.loads(entry.pop("snapshot_json"))
            entry["release_slot"] = bool(entry["release_slot"])
            out.append(entry)
        return out

    def list_drift_alerts(self, scope: str, partition_date: str) -> list[dict[str, Any]]:
        with self.read_conn() as conn:
            rows = conn.execute(
                """
                SELECT * FROM drift_alerts
                WHERE scope = ? AND partition_date = ?
                ORDER BY created_at ASC
                """,
                (scope, partition_date),
            ).fetchall()
        out = []
        for row in rows:
            entry = dict(row)
            entry["detail"] = json.loads(entry.pop("detail_json"))
            out.append(entry)
        return out

    def list_audit_receipts(self, scope: str, partition_date: str) -> list[dict[str, Any]]:
        with self.read_conn() as conn:
            rows = conn.execute(
                """
                SELECT * FROM audit_receipts
                WHERE scope = ? AND partition_date = ?
                ORDER BY created_at ASC
                """,
                (scope, partition_date),
            ).fetchall()
        out = []
        for row in rows:
            entry = dict(row)
            entry["empty_state"] = bool(entry["empty_state"])
            entry["summary"] = json.loads(entry.pop("summary_json"))
            out.append(entry)
        return out
