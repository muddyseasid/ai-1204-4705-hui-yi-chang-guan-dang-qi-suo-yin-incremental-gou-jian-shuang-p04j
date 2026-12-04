"""Effective window overlap guard (TRAP-25) and optimistic lock validator (TRAP-26)."""

from __future__ import annotations

from typing import Any

from venue_slot_index.publish_fence.contracts import (
    EffectiveWindow,
    WindowConflict,
)


def detect_effective_window_conflicts(
    candidate_window: EffectiveWindow,
    active_generations: list[dict[str, Any]],
    allow_supersede: bool,
    supersede_generation_id: str | None = None,
) -> tuple[list[WindowConflict], list[str]]:
    """Evaluate overlap against currently ACTIVE shard generations (TRAP-25).

    Half-open semantics apply: [480, 720) and [720, 1080) are adjacent and never conflict.
    When an overlap exists:
      - If allow_supersede is False, every overlapping active generation is returned as a conflict.
      - If supersede_generation_id is given, only that exact generation may be superseded;
        any other overlapping generation is returned as a conflict.
      - If allow_supersede is True and supersede_generation_id is None, overlapping generations
        are collected into the supersede list so the commit atomically retires them.
    """
    conflicts: list[WindowConflict] = []
    to_supersede: list[str] = []

    for row in active_generations:
        existing_id = str(row["generation_id"])
        existing_win = EffectiveWindow(int(row["effective_start_min"]), int(row["effective_end_min"]))
        span = candidate_window.overlap_span(existing_win)
        if span is None:
            continue

        can_supersede = allow_supersede and (
            supersede_generation_id is None or supersede_generation_id == existing_id
        )
        if can_supersede:
            to_supersede.append(existing_id)
        else:
            conflicts.append(
                WindowConflict(
                    existing_generation_id=existing_id,
                    existing_start_min=existing_win.start_min,
                    existing_end_min=existing_win.end_min,
                    overlap_start_min=span[0],
                    overlap_end_min=span[1],
                )
            )
    return conflicts, to_supersede


def validate_optimistic_revision(
    expected_revision: int,
    current_revision: int,
) -> tuple[bool, str]:
    """Validate expected_revision == current_revision before advancing the publish fence (TRAP-26)."""
    if expected_revision < 0:
        return False, f"expected_revision must be non-negative, got {expected_revision}"
    if expected_revision != current_revision:
        return (
            False,
            f"Stale optimistic revision: expected {expected_revision}, current fence revision is {current_revision}",
        )
    return True, "ok"


def format_generation_id(scope: str, partition_date: str, revision: int, shard_digest: str) -> str:
    clean_scope = "".join(ch for ch in scope.upper() if ch.isalnum())[:8] or "SCOPE"
    clean_date = partition_date.replace("-", "")
    return f"GEN-{clean_scope}-{clean_date}-R{revision:04d}-{shard_digest[:6].upper()}"


def verify_generation_lineage(generations: list[dict[str, Any]]) -> dict[str, Any]:
    """Audit active generations for unintended pairwise effective-window overlaps."""
    active = [g for g in generations if g.get("status") == "ACTIVE"]
    overlaps: list[dict[str, Any]] = []
    for idx in range(len(active)):
        win_a = EffectiveWindow(int(active[idx]["effective_start_min"]), int(active[idx]["effective_end_min"]))
        for jdx in range(idx + 1, len(active)):
            win_b = EffectiveWindow(
                int(active[jdx]["effective_start_min"]), int(active[jdx]["effective_end_min"])
            )
            span = win_a.overlap_span(win_b)
            if span is not None:
                overlaps.append(
                    {
                        "generation_a": active[idx]["generation_id"],
                        "generation_b": active[jdx]["generation_id"],
                        "overlap_span": list(span),
                    }
                )
    return {
        "total_generations": len(generations),
        "active_generations": len(active),
        "overlapping_pairs": overlaps,
        "healthy": len(overlaps) == 0,
    }
