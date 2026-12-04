"""Hybrid BM25 + time-slot ranker with Welford z-score (TRAP-32), RRF calibration (TRAP-50), and zero-guard metrics (TRAP-43)."""

from __future__ import annotations

import math
import re
from typing import Iterable

from venue_slot_index.availability_scan.contracts import (
    AvailabilityMetrics,
    AvailabilityQuery,
    CandidateBreakdown,
    VenueCandidateResult,
)
from venue_slot_index.slot_changelog.contracts import HalfOpenInterval
from venue_slot_index.timegrid_indexer.contracts import IndexShardSnapshot, VenueTimegridEntry

QUERY_TOKEN_RE = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*|[\u4e00-\u9fff]+", re.IGNORECASE)


def tokenize_query(query_text: str) -> list[str]:
    tokens: list[str] = []
    for raw in QUERY_TOKEN_RE.findall(query_text.lower()):
        if raw.isascii():
            tokens.append(raw)
            if "-" in raw:
                tokens.extend(part for part in raw.split("-") if part)
        else:
            tokens.append(raw)
            if len(raw) >= 2:
                for idx in range(len(raw) - 1):
                    tokens.append(raw[idx : idx + 2])
    return list(dict.fromkeys(tokens))


def welford_mean_std(values: Iterable[float]) -> tuple[float, float]:
    """Single-pass Welford online mean and population standard deviation (TRAP-32).

    Numerically stable on large-offset series (e.g., 1e9 + delta) where naive E[X^2]-E[X]^2
    suffers catastrophic cancellation and produces negative variance or zero precision.
    """
    n = 0
    mean = 0.0
    m2 = 0.0
    for val in values:
        x = float(val)
        n += 1
        delta = x - mean
        mean += delta / n
        delta2 = x - mean
        m2 += delta * delta2
    if n < 2:
        return mean, 0.0
    variance = max(0.0, m2 / n)
    return mean, math.sqrt(variance)


def welford_zscore_map(raw_scores: dict[str, float], eps: float = 1e-12) -> dict[str, float]:
    """Standardize a score dictionary with Welford variance and zero-variance protection (TRAP-32)."""
    if not raw_scores:
        return {}
    ordered_keys = sorted(raw_scores.keys())
    mean, std = welford_mean_std(raw_scores[k] for k in ordered_keys)
    if std <= eps or not math.isfinite(std):
        return {k: 0.0 for k in ordered_keys}
    return {k: (float(raw_scores[k]) - mean) / std for k in ordered_keys}


def compute_bm25_scores(
    shard: IndexShardSnapshot,
    candidate_ids: list[str],
    query_tokens: list[str],
    k1: float = 1.25,
    b: float = 0.72,
) -> tuple[dict[str, float], dict[str, tuple[str, ...]]]:
    """Compute Okapi BM25 lexical relevance for qualified venue candidates."""
    num_docs = len(shard.venues)
    if num_docs == 0 or not candidate_ids:
        return {}, {}

    avgdl = shard.avg_doc_length if shard.avg_doc_length > 0.0 else 1.0
    candidate_set = set(candidate_ids)
    scores = {vid: 0.0 for vid in candidate_ids}
    matched: dict[str, list[str]] = {vid: [] for vid in candidate_ids}

    for token in query_tokens:
        postings = shard.inverted_index.get(token)
        if not postings:
            continue
        df = len(postings)
        idf = math.log(1.0 + (num_docs - df + 0.5) / (df + 0.5))
        for post in postings:
            if post.venue_id not in candidate_set:
                continue
            tf = float(post.term_freq)
            dl = float(post.doc_length)
            denom = tf + k1 * (1.0 - b + b * (dl / avgdl))
            if denom > 0.0:
                scores[post.venue_id] += idf * (tf * (k1 + 1.0)) / denom
                matched[post.venue_id].append(token)

    return scores, {vid: tuple(sorted(set(terms))) for vid, terms in matched.items()}


def _request_bitmask(start_min: int, end_min: int, granularity_minutes: int) -> int:
    iv = HalfOpenInterval(start_min, end_min)
    first_bucket = iv.start_min // granularity_minutes
    last_bucket = (iv.end_min - 1) // granularity_minutes
    mask = 0
    for bucket in range(first_bucket, last_bucket + 1):
        mask |= 1 << bucket
    return mask


def compute_slot_fit_score(
    entry: VenueTimegridEntry,
    query: AvailabilityQuery,
    req_mask: int,
    granularity_minutes: int,
) -> float:
    """Score time-slot fit: buffer slack around requested slot + capacity tightness + campus match."""
    first_bucket = query.start_min // granularity_minutes
    last_bucket = (query.end_min - 1) // granularity_minutes
    available = entry.available_mask

    prev_free = 1.0 if (first_bucket > 0 and ((available >> (first_bucket - 1)) & 1)) else 0.0
    next_free = 1.0 if ((available >> (last_bucket + 1)) & 1) else 0.0
    buffer_score = 0.5 * (prev_free + next_free)

    # Tighter capacity fit avoids wasting a 420-seat auditorium on a 30-person roundtable.
    cap_ratio = min(1.0, max(0.05, float(query.min_capacity) / float(max(1, entry.capacity))))
    capacity_fit = 0.35 + 0.65 * cap_ratio

    req_bits = req_mask.bit_count()
    open_bits = max(1, entry.open_mask.bit_count())
    free_ratio = min(1.0, float(entry.free_slots_count) / float(open_bits))
    fragmentation_bonus = 1.0 if req_bits > 0 else 0.0

    campus_bonus = 0.0
    if query.preferred_campus and query.preferred_campus.strip().lower() in entry.campus.lower():
        campus_bonus = 0.25

    return 0.40 * capacity_fit + 0.30 * buffer_score + 0.20 * free_ratio * fragmentation_bonus + campus_bonus


def fuse_calibrated_channels(
    lexical_scores: dict[str, float],
    slot_scores: dict[str, float],
    rrf_k: int = 30,
    lexical_weight: float = 0.55,
    slot_fit_weight: float = 0.45,
    zscore_blend: float = 0.35,
) -> dict[str, dict[str, float]]:
    """Fuse heterogeneous lexical and slot-fit channels via RRF + Welford Z-score (TRAP-50 & TRAP-32).

    Invariant under positive linear rescaling s' = alpha * s + beta (alpha > 0) of either channel.
    """
    venue_ids = sorted(set(lexical_scores.keys()) & set(slot_scores.keys()))
    if not venue_ids:
        return {}

    lex_ordered = sorted(venue_ids, key=lambda vid: (-lexical_scores[vid], vid))
    slot_ordered = sorted(venue_ids, key=lambda vid: (-slot_scores[vid], vid))
    lex_ranks = {vid: idx + 1 for idx, vid in enumerate(lex_ordered)}
    slot_ranks = {vid: idx + 1 for idx, vid in enumerate(slot_ordered)}

    lex_z = welford_zscore_map({vid: lexical_scores[vid] for vid in venue_ids})
    slot_z = welford_zscore_map({vid: slot_scores[vid] for vid in venue_ids})

    w_sum = max(1e-9, lexical_weight + slot_fit_weight)
    w_lex = lexical_weight / w_sum
    w_slot = slot_fit_weight / w_sum
    blend = min(1.0, max(0.0, zscore_blend))

    fused_map: dict[str, dict[str, float]] = {}
    for vid in venue_ids:
        rrf_val = w_lex / (rrf_k + lex_ranks[vid]) + w_slot / (rrf_k + slot_ranks[vid])
        z_combo = w_lex * lex_z[vid] + w_slot * slot_z[vid]
        # Scale z_combo gently by 1/(rrf_k + 1) so RRF rank calibration remains well-conditioned.
        fused_val = (1.0 - blend) * rrf_val + blend * (z_combo / float(rrf_k + 1))
        fused_map[vid] = {
            "rrf_score": rrf_val,
            "lexical_zscore": lex_z[vid],
            "slot_fit_zscore": slot_z[vid],
            "fused_score": fused_val,
        }
    return fused_map


def rank_venues_in_shard(
    shard: IndexShardSnapshot,
    query: AvailabilityQuery,
    bm25_k1: float = 1.25,
    bm25_b: float = 0.72,
    rrf_k: int = 30,
    lexical_weight: float = 0.55,
    slot_fit_weight: float = 0.45,
    zscore_blend: float = 0.35,
) -> tuple[list[VenueCandidateResult], CandidateBreakdown]:
    """Filter available venues by bitmask & capacity, then rank with calibrated hybrid fusion."""
    req_mask = _request_bitmask(query.start_min, query.end_min, shard.granularity_minutes)
    qualified: list[VenueTimegridEntry] = []
    booked_out = 0
    maintenance_blocked = 0
    capacity_filtered = 0
    outside_open = 0

    for vid in sorted(shard.venues.keys()):
        entry = shard.venues[vid]
        if entry.capacity < query.min_capacity:
            capacity_filtered += 1
            continue
        if (entry.open_mask & req_mask) != req_mask:
            outside_open += 1
            continue
        if (entry.maintenance_mask & req_mask) != 0:
            maintenance_blocked += 1
            continue
        if (entry.booked_mask & req_mask) != 0:
            booked_out += 1
            continue
        qualified.append(entry)

    breakdown = CandidateBreakdown(
        total_venues=len(shard.venues),
        qualified_count=len(qualified),
        booked_out_count=booked_out,
        maintenance_blocked_count=maintenance_blocked,
        capacity_filtered_count=capacity_filtered,
        outside_open_window_count=outside_open,
    )
    if not qualified:
        return [], breakdown

    candidate_ids = [entry.venue_id for entry in qualified]
    query_tokens = tokenize_query(query.query_text)
    bm25_scores, matched_terms = compute_bm25_scores(
        shard=shard,
        candidate_ids=candidate_ids,
        query_tokens=query_tokens,
        k1=bm25_k1,
        b=bm25_b,
    )
    slot_scores = {
        entry.venue_id: compute_slot_fit_score(entry, query, req_mask, shard.granularity_minutes)
        for entry in qualified
    }
    fused = fuse_calibrated_channels(
        lexical_scores=bm25_scores,
        slot_scores=slot_scores,
        rrf_k=rrf_k,
        lexical_weight=lexical_weight,
        slot_fit_weight=slot_fit_weight,
        zscore_blend=zscore_blend,
    )

    ordered = sorted(
        qualified,
        key=lambda e: (-fused[e.venue_id]["fused_score"], -bm25_scores[e.venue_id], e.venue_id),
    )
    limit = max(1, query.top_k)
    results: list[VenueCandidateResult] = []
    for idx, entry in enumerate(ordered[:limit], start=1):
        stats = fused[entry.venue_id]
        results.append(
            VenueCandidateResult(
                rank=idx,
                venue_id=entry.venue_id,
                name=entry.name,
                campus=entry.campus,
                capacity=entry.capacity,
                hourly_rate_cny=entry.hourly_rate_cny,
                bm25_score=bm25_scores[entry.venue_id],
                slot_fit_score=slot_scores[entry.venue_id],
                lexical_zscore=stats["lexical_zscore"],
                slot_fit_zscore=stats["slot_fit_zscore"],
                rrf_score=stats["rrf_score"],
                fused_score=stats["fused_score"],
                free_slots_count=entry.free_slots_count,
                matched_terms=matched_terms.get(entry.venue_id, ()),
            )
        )
    return results, breakdown


def compute_retrieval_metrics(
    ranked_ids: list[str],
    relevant_ids: set[str],
    total_venues: int,
    available_venues: int,
    k: int = 5,
) -> AvailabilityMetrics:
    """Zero-safe retrieval and availability evaluation metrics (TRAP-43)."""
    avail_ratio = (float(available_venues) / float(total_venues)) if total_venues > 0 else 0.0
    if k <= 0 or not ranked_ids or not relevant_ids:
        return AvailabilityMetrics(
            precision_at_k=0.0,
            recall_at_k=0.0,
            ndcg_at_k=0.0,
            availability_ratio=avail_ratio,
            empty_state=(len(ranked_ids) == 0 or available_venues == 0),
        )

    top_slice = ranked_ids[:k]
    hits = sum(1 for vid in top_slice if vid in relevant_ids)
    precision = float(hits) / float(len(top_slice))
    recall = float(hits) / float(len(relevant_ids))

    dcg = 0.0
    for idx, vid in enumerate(top_slice, start=1):
        if vid in relevant_ids:
            dcg += 1.0 / math.log2(idx + 1.0)
    ideal_hits = min(len(relevant_ids), k)
    idcg = sum(1.0 / math.log2(idx + 1.0) for idx in range(1, ideal_hits + 1))
    ndcg = (dcg / idcg) if idcg > 0.0 else 0.0

    return AvailabilityMetrics(
        precision_at_k=precision,
        recall_at_k=recall,
        ndcg_at_k=ndcg,
        availability_ratio=avail_ratio,
        empty_state=False,
    )
