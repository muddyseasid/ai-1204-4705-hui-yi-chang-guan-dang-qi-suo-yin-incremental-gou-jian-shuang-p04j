"""Dual-path lexical inverted index and time-grid bitmask shard builder."""

from __future__ import annotations

import re
from collections import Counter
from typing import Any

from venue_slot_index.core.slot_ledger import stable_digest
from venue_slot_index.slot_changelog.contracts import HalfOpenInterval
from venue_slot_index.timegrid_indexer.contracts import (
    IndexShardSnapshot,
    LexicalPosting,
    ShardBuildMetrics,
    VenueTimegridEntry,
)

TOKEN_RE = re.compile(r"[a-z0-9]+|[\u4e00-\u9fff]+", re.IGNORECASE)


def tokenize_venue_text(text: str) -> list[str]:
    """Tokenize English/alphanumeric tokens and Chinese n-grams for facility search."""
    tokens: list[str] = []
    for raw in TOKEN_RE.findall(text.lower()):
        if raw.isascii():
            tokens.append(raw)
        else:
            tokens.append(raw)
            if len(raw) >= 2:
                for idx in range(len(raw) - 1):
                    tokens.append(raw[idx : idx + 2])
    return tokens


def interval_to_bitmask(start_min: int, end_min: int, granularity_minutes: int) -> int:
    """Convert half-open interval [start_min, end_min) into a slot occupancy bitmask."""
    interval = HalfOpenInterval(start_min, end_min)
    first_bucket = interval.start_min // granularity_minutes
    last_bucket = (interval.end_min - 1) // granularity_minutes
    mask = 0
    for bucket in range(first_bucket, last_bucket + 1):
        mask |= 1 << bucket
    return mask


def count_set_bits(mask: int) -> int:
    return mask.bit_count() if mask >= 0 else 0


def build_venue_document_tokens(venue_row: dict[str, Any]) -> list[str]:
    tokens: list[str] = []
    tokens.extend(tokenize_venue_text(str(venue_row.get("name", ""))))
    tokens.extend(tokenize_venue_text(str(venue_row.get("campus", ""))))
    for facility in venue_row.get("facilities", []):
        fac_str = str(facility).strip().lower()
        if fac_str:
            tokens.append(fac_str)
            tokens.extend(tokenize_venue_text(fac_str.replace("-", " ")))
    for tag in venue_row.get("tags", []):
        tag_str = str(tag).strip().lower()
        if tag_str:
            tokens.append(tag_str)
            tokens.extend(tokenize_venue_text(tag_str.replace("-", " ")))
    return tokens


def compute_shard_digest(
    scope: str,
    partition_date: str,
    granularity_minutes: int,
    policy_digest: str,
    venues: dict[str, VenueTimegridEntry],
) -> str:
    canonical = {
        "scope": scope,
        "partition_date": partition_date,
        "granularity_minutes": granularity_minutes,
        "policy_digest": policy_digest,
        "venues": [
            {
                "venue_id": vid,
                "capacity": entry.capacity,
                "open_mask": entry.open_mask,
                "booked_mask": entry.booked_mask,
                "maintenance_mask": entry.maintenance_mask,
                "facilities": list(entry.facilities),
                "tags": list(entry.tags),
            }
            for vid, entry in sorted(venues.items())
        ],
    }
    return stable_digest(canonical)


def build_dual_shard(
    shard_id: str,
    scope: str,
    partition_date: str,
    granularity_minutes: int,
    policy_digest: str,
    venue_rows: list[dict[str, Any]],
    slot_rows: list[dict[str, Any]],
    incremental: bool = False,
) -> IndexShardSnapshot:
    """Build lexical inverted index and time-grid bitmasks from venue and slot rows."""
    slots_by_venue: dict[str, list[dict[str, Any]]] = {}
    for slot in slot_rows:
        if slot.get("state") in ("ACTIVE", "MAINTENANCE_BLOCK"):
            slots_by_venue.setdefault(str(slot["venue_id"]), []).append(slot)

    venues_map: dict[str, VenueTimegridEntry] = {}
    term_postings: dict[str, list[LexicalPosting]] = {}
    total_doc_len = 0
    total_active_bookings = 0
    total_free_buckets = 0

    for row in sorted(venue_rows, key=lambda item: str(item["venue_id"])):
        vid = str(row["venue_id"])
        open_start = int(row["open_start_min"])
        open_end = int(row["open_end_min"])
        open_mask = interval_to_bitmask(open_start, open_end, granularity_minutes)

        booked_mask = 0
        maintenance_mask = 0
        active_list: list[dict[str, Any]] = []
        for slot in slots_by_venue.get(vid, []):
            mask = interval_to_bitmask(int(slot["start_min"]), int(slot["end_min"]), granularity_minutes)
            if slot["state"] == "MAINTENANCE_BLOCK":
                maintenance_mask |= mask
            else:
                booked_mask |= mask
                total_active_bookings += 1
            active_list.append(
                {
                    "booking_id": slot["booking_id"],
                    "start_min": int(slot["start_min"]),
                    "end_min": int(slot["end_min"]),
                    "state": slot["state"],
                    "attendees": int(slot["attendees"]),
                }
            )

        tokens = build_venue_document_tokens(row)
        doc_len = len(tokens)
        total_doc_len += doc_len
        counts = Counter(tokens)
        for term, tf in counts.items():
            term_postings.setdefault(term, []).append(
                LexicalPosting(venue_id=vid, term_freq=tf, doc_length=doc_len)
            )

        free_mask = open_mask & (~(booked_mask | maintenance_mask))
        free_slots = count_set_bits(free_mask)
        total_free_buckets += free_slots

        venues_map[vid] = VenueTimegridEntry(
            venue_id=vid,
            name=str(row["name"]),
            campus=str(row["campus"]),
            capacity=int(row["capacity"]),
            hourly_rate_cny=float(row["hourly_rate_cny"]),
            open_start_min=open_start,
            open_end_min=open_end,
            open_mask=open_mask,
            booked_mask=booked_mask,
            maintenance_mask=maintenance_mask,
            free_slots_count=free_slots,
            doc_length=doc_len,
            facilities=tuple(row.get("facilities", [])),
            tags=tuple(row.get("tags", [])),
            active_bookings=tuple(active_list),
        )

    avg_dl = (total_doc_len / len(venues_map)) if venues_map else 0.0
    frozen_inverted = {
        term: tuple(sorted(postings, key=lambda p: p.venue_id))
        for term, postings in sorted(term_postings.items())
    }
    shard_digest = compute_shard_digest(
        scope=scope,
        partition_date=partition_date,
        granularity_minutes=granularity_minutes,
        policy_digest=policy_digest,
        venues=venues_map,
    )
    metrics = ShardBuildMetrics(
        venue_count=len(venues_map),
        term_count=len(frozen_inverted),
        total_active_bookings=total_active_bookings,
        total_free_buckets=total_free_buckets,
        avg_doc_length=avg_dl,
        incremental=incremental,
    )
    return IndexShardSnapshot(
        shard_id=shard_id,
        scope=scope,
        partition_date=partition_date,
        granularity_minutes=granularity_minutes,
        shard_digest=shard_digest,
        policy_digest=policy_digest,
        avg_doc_length=avg_dl,
        venues=venues_map,
        inverted_index=frozen_inverted,
        metrics=metrics,
    )


def apply_incremental_venue_patch(
    base_shard: IndexShardSnapshot,
    new_shard_id: str,
    patched_venue_ids: set[str],
    updated_slot_rows: list[dict[str, Any]],
) -> IndexShardSnapshot:
    """Incrementally recompute bitmasks only for modified venues while preserving lexical index."""
    slots_by_venue: dict[str, list[dict[str, Any]]] = {}
    for slot in updated_slot_rows:
        vid = str(slot["venue_id"])
        if vid in patched_venue_ids and slot.get("state") in ("ACTIVE", "MAINTENANCE_BLOCK"):
            slots_by_venue.setdefault(vid, []).append(slot)

    new_venues = dict(base_shard.venues)
    for vid in sorted(patched_venue_ids):
        old_entry = new_venues.get(vid)
        if old_entry is None:
            continue
        booked_mask = 0
        maintenance_mask = 0
        active_list: list[dict[str, Any]] = []
        for slot in slots_by_venue.get(vid, []):
            mask = interval_to_bitmask(
                int(slot["start_min"]), int(slot["end_min"]), base_shard.granularity_minutes
            )
            if slot["state"] == "MAINTENANCE_BLOCK":
                maintenance_mask |= mask
            else:
                booked_mask |= mask
            active_list.append(
                {
                    "booking_id": slot["booking_id"],
                    "start_min": int(slot["start_min"]),
                    "end_min": int(slot["end_min"]),
                    "state": slot["state"],
                    "attendees": int(slot["attendees"]),
                }
            )
        free_slots = count_set_bits(old_entry.open_mask & (~(booked_mask | maintenance_mask)))
        new_venues[vid] = VenueTimegridEntry(
            venue_id=old_entry.venue_id,
            name=old_entry.name,
            campus=old_entry.campus,
            capacity=old_entry.capacity,
            hourly_rate_cny=old_entry.hourly_rate_cny,
            open_start_min=old_entry.open_start_min,
            open_end_min=old_entry.open_end_min,
            open_mask=old_entry.open_mask,
            booked_mask=booked_mask,
            maintenance_mask=maintenance_mask,
            free_slots_count=free_slots,
            doc_length=old_entry.doc_length,
            facilities=old_entry.facilities,
            tags=old_entry.tags,
            active_bookings=tuple(active_list),
        )

    total_active = sum(
        sum(1 for b in v.active_bookings if b["state"] == "ACTIVE") for v in new_venues.values()
    )
    total_free = sum(v.free_slots_count for v in new_venues.values())
    shard_digest = compute_shard_digest(
        scope=base_shard.scope,
        partition_date=base_shard.partition_date,
        granularity_minutes=base_shard.granularity_minutes,
        policy_digest=base_shard.policy_digest,
        venues=new_venues,
    )
    metrics = ShardBuildMetrics(
        venue_count=len(new_venues),
        term_count=len(base_shard.inverted_index),
        total_active_bookings=total_active,
        total_free_buckets=total_free,
        avg_doc_length=base_shard.avg_doc_length,
        incremental=True,
    )
    return IndexShardSnapshot(
        shard_id=new_shard_id,
        scope=base_shard.scope,
        partition_date=base_shard.partition_date,
        granularity_minutes=base_shard.granularity_minutes,
        shard_digest=shard_digest,
        policy_digest=base_shard.policy_digest,
        avg_doc_length=base_shard.avg_doc_length,
        venues=new_venues,
        inverted_index=base_shard.inverted_index,
        metrics=metrics,
    )
