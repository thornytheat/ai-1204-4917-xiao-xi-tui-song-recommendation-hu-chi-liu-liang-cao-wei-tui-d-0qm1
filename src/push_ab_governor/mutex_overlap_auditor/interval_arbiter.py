"""Half-open interval overlap detector and order-invariant priority arbiter."""

from __future__ import annotations

from typing import Sequence

from push_ab_governor.core.mutex_wal_db import InvalidSlotRangeError
from push_ab_governor.mutex_overlap_auditor.contracts import (
    AuditSummary,
    ConflictRecord,
    SlotClaim,
)


def half_open_intersection(
    low_a: int,
    high_a: int,
    low_b: int,
    high_b: int,
) -> tuple[int, int] | None:
    """Return overlapping half-open range [lo, hi) or None for disjoint/adjacent intervals.

    Handles  (interval endpoint ownership): [a, b) and [b, c) are strictly
    adjacent and share zero slots because max(a, b) == b is not less than min(b, c) == b.
    """
    overlap_low = max(low_a, low_b)
    overlap_high = min(high_a, high_b)
    if overlap_low < overlap_high:
        return (overlap_low, overlap_high)
    return None


def detect_pairwise_overlaps(
    claims: Sequence[SlotClaim],
    total_slots: int,
    holdout_low: int = 0,
    holdout_high: int = 0,
) -> list[ConflictRecord]:
    """Inspect all claims for holdout intrusion or pairwise half-open interval collisions."""
    for claim in claims:
        claim.validate(total_slots)

    conflicts: list[ConflictRecord] = []
    ordered = sorted(claims, key=lambda c: (c.precedence_key(), c.low, c.high))

    if holdout_high > holdout_low:
        for claim in ordered:
            hit = half_open_intersection(claim.low, claim.high, holdout_low, holdout_high)
            if hit is not None:
                conflicts.append(
                    ConflictRecord(
                        winner_id="__HOLDOUT_VAULT__",
                        loser_id=claim.experiment_id,
                        overlap_low=hit[0],
                        overlap_high=hit[1],
                        reason_code="HOLDOUT_INTRUSION",
                        winner_priority=-1,
                        loser_priority=claim.priority_rank,
                    )
                )

    for idx in range(len(ordered)):
        left = ordered[idx]
        for jdx in range(idx + 1, len(ordered)):
            right = ordered[jdx]
            hit = half_open_intersection(left.low, left.high, right.low, right.high)
            if hit is not None:
                conflicts.append(
                    ConflictRecord(
                        winner_id=left.experiment_id,
                        loser_id=right.experiment_id,
                        overlap_low=hit[0],
                        overlap_high=hit[1],
                        reason_code="MUTEX_INTERVAL_COLLISION",
                        winner_priority=left.priority_rank,
                        loser_priority=right.priority_rank,
                    )
                )

    return conflicts


def arbitrate_claims(
    domain_id: str,
    claims: Sequence[SlotClaim],
    total_slots: int,
    holdout_low: int,
    holdout_high: int,
) -> AuditSummary:
    """Resolve multi-rule slot conflicts deterministically by explicit precedence.

    Handles  (multi-rule priority conflict): sorting all claims by
    (priority_rank, created_seq, experiment_id) guarantees that shuffling or
    reversing rule input order yields identical accepted/rejected outcomes.
    """
    if total_slots <= 0:
        raise InvalidSlotRangeError(f"total_slots must be positive, got {total_slots}")
    if holdout_low < 0 or holdout_high < holdout_low or holdout_high > total_slots:
        raise InvalidSlotRangeError(f"invalid holdout range [{holdout_low}, {holdout_high})")

    for claim in claims:
        claim.validate(total_slots)

    # Sort strictly by explicit precedence tuple so rule declaration order cannot skew winners.
    ranked = sorted(claims, key=lambda c: (c.precedence_key(), c.low, c.high))
    accepted: list[SlotClaim] = []
    rejected: list[SlotClaim] = []
    conflicts: list[ConflictRecord] = []

    for candidate in ranked:
        if holdout_high > holdout_low:
            holdout_hit = half_open_intersection(candidate.low, candidate.high, holdout_low, holdout_high)
            if holdout_hit is not None:
                rejected.append(candidate)
                conflicts.append(
                    ConflictRecord(
                        winner_id="__HOLDOUT_VAULT__",
                        loser_id=candidate.experiment_id,
                        overlap_low=holdout_hit[0],
                        overlap_high=holdout_hit[1],
                        reason_code="HOLDOUT_INTRUSION",
                        winner_priority=-1,
                        loser_priority=candidate.priority_rank,
                    )
                )
                continue

        blocking_winner: SlotClaim | None = None
        blocking_hit: tuple[int, int] | None = None
        for existing in accepted:
            hit = half_open_intersection(candidate.low, candidate.high, existing.low, existing.high)
            if hit is not None:
                blocking_winner = existing
                blocking_hit = hit
                break

        if blocking_winner is not None and blocking_hit is not None:
            rejected.append(candidate)
            conflicts.append(
                ConflictRecord(
                    winner_id=blocking_winner.experiment_id,
                    loser_id=candidate.experiment_id,
                    overlap_low=blocking_hit[0],
                    overlap_high=blocking_hit[1],
                    reason_code="HIGHER_PRIORITY_PREEMPTION",
                    winner_priority=blocking_winner.priority_rank,
                    loser_priority=candidate.priority_rank,
                )
            )
        else:
            accepted.append(candidate)

    accepted_sorted = tuple(sorted(accepted, key=lambda c: (c.low, c.experiment_id)))
    rejected_sorted = tuple(sorted(rejected, key=lambda c: (c.precedence_key(), c.low)))
    free_gaps = compute_free_gaps(
        accepted=accepted_sorted,
        total_slots=total_slots,
        holdout_low=holdout_low,
        holdout_high=holdout_high,
    )
    covered_slots = sum(c.slot_count for c in accepted_sorted)
    return AuditSummary(
        domain_id=domain_id,
        total_slots=total_slots,
        holdout_low=holdout_low,
        holdout_high=holdout_high,
        overlap_free=(len(conflicts) == 0),
        accepted_claims=accepted_sorted,
        rejected_claims=rejected_sorted,
        conflicts=tuple(conflicts),
        covered_slots=covered_slots,
        free_gaps=free_gaps,
    )


def compute_free_gaps(
    accepted: Sequence[SlotClaim],
    total_slots: int,
    holdout_low: int,
    holdout_high: int,
) -> tuple[tuple[int, int], ...]:
    """Compute exact uncovered half-open free slot gaps across [0, total_slots)."""
    occupied: list[tuple[int, int]] = []
    if holdout_high > holdout_low:
        occupied.append((holdout_low, holdout_high))
    for claim in accepted:
        occupied.append((claim.low, claim.high))
    occupied.sort(key=lambda pair: (pair[0], pair[1]))

    gaps: list[tuple[int, int]] = []
    cursor = 0
    for low, high in occupied:
        if low > cursor:
            gaps.append((cursor, low))
        if high > cursor:
            cursor = high
    if cursor < total_slots:
        gaps.append((cursor, total_slots))
    return tuple(gaps)
