"""Largest-Remainder (Hamilton) exact slot conservation engine for push A/B domains."""

from __future__ import annotations

from decimal import Decimal, ROUND_FLOOR
from typing import Sequence

from push_ab_governor.core.mutex_wal_db import (
    HoldoutViolationError,
    InvalidSlotRangeError,
    canonical_digest,
)
from push_ab_governor.slot_budget_allocator.contracts import SlotBand, SlotDemand


def _decimal_weight(value: float) -> Decimal:
    return Decimal(str(value))


def compute_hamilton_quotas(
    demands: Sequence[SlotDemand],
    budget_slots: int,
) -> tuple[dict[str, int], dict[str, int]]:
    """Allocate integer slot counts summing strictly to budget_slots via Hamilton method.

    Handles  (rounding tail residual): avoids naive round() drift by taking
    exact Decimal floors and distributing the residual seats to the largest fractional
    remainders with deterministic tie-breaking on (priority_rank, experiment_id).
    """
    if budget_slots < 0:
        raise InvalidSlotRangeError(f"budget_slots must be non-negative, got {budget_slots}")
    if not demands:
        return {}, {}

    seen_ids: set[str] = set()
    for item in demands:
        item.validate()
        if item.experiment_id in seen_ids:
            raise InvalidSlotRangeError(f"duplicate experiment_id in demand list: {item.experiment_id}")
        seen_ids.add(item.experiment_id)

    total_min = sum(d.min_slots for d in demands)
    if total_min > budget_slots:
        raise InvalidSlotRangeError(
            f"sum of min_slots ({total_min}) exceeds available budget_slots ({budget_slots})"
        )

    total_cap = sum(d.max_slots for d in demands if d.max_slots is not None)
    all_capped = all(d.max_slots is not None for d in demands)
    effective_budget = min(budget_slots, total_cap) if all_capped else budget_slots

    quotas: dict[str, int] = {d.experiment_id: d.min_slots for d in demands}
    adjustments: dict[str, int] = {d.experiment_id: 0 for d in demands}
    remaining_to_distribute = effective_budget - total_min
    if remaining_to_distribute == 0:
        return quotas, adjustments

    active = [
        d for d in demands
        if d.weight > 0 and (d.max_slots is None or quotas[d.experiment_id] < d.max_slots)
    ]
    if not active:
        return quotas, adjustments

    # Iterative water-filling with exact Decimal Hamilton allocation when upper caps bind.
    while remaining_to_distribute > 0 and active:
        weight_sum = sum((_decimal_weight(d.weight) for d in active), Decimal("0"))
        if weight_sum <= 0:
            break

        exact_shares: dict[str, Decimal] = {}
        floors: dict[str, int] = {}
        remainders: dict[str, Decimal] = {}

        for d in active:
            exact = (_decimal_weight(d.weight) * Decimal(remaining_to_distribute)) / weight_sum
            floor_val = int(exact.to_integral_value(rounding=ROUND_FLOOR))
            headroom = None if d.max_slots is None else (d.max_slots - quotas[d.experiment_id])
            if headroom is not None and floor_val >= headroom:
                floor_val = headroom
                rem = Decimal("0")
            else:
                rem = exact - Decimal(floor_val)
            exact_shares[d.experiment_id] = exact
            floors[d.experiment_id] = floor_val
            remainders[d.experiment_id] = rem

        floor_sum = sum(floors.values())
        for d in active:
            quotas[d.experiment_id] += floors[d.experiment_id]
        remaining_to_distribute -= floor_sum

        capped_hit = any(
            d.max_slots is not None and quotas[d.experiment_id] >= d.max_slots
            for d in active
        )
        if capped_hit and remaining_to_distribute > 0:
            active = [
                d for d in active
                if d.max_slots is None or quotas[d.experiment_id] < d.max_slots
            ]
            if not active:
                break
            if floor_sum > 0:
                continue

        if remaining_to_distribute <= 0:
            break

        eligible = [
            d for d in active
            if d.max_slots is None or quotas[d.experiment_id] < d.max_slots
        ]
        if not eligible:
            break

        # Deterministic tie-breaking: largest remainder, then lower priority_rank, then experiment_id.
        ordered = sorted(
            eligible,
            key=lambda d: (-remainders[d.experiment_id], d.priority_rank, d.experiment_id),
        )
        seats_given = 0
        for d in ordered:
            if remaining_to_distribute <= 0:
                break
            if d.max_slots is not None and quotas[d.experiment_id] >= d.max_slots:
                continue
            quotas[d.experiment_id] += 1
            adjustments[d.experiment_id] += 1
            remaining_to_distribute -= 1
            seats_given += 1
        if seats_given == 0:
            break
        active = [
            d for d in active
            if d.max_slots is None or quotas[d.experiment_id] < d.max_slots
        ]

    return quotas, adjustments


def pack_non_overlapping_bands(
    demands: Sequence[SlotDemand],
    quotas: dict[str, int],
    total_slots: int,
    holdout_low: int,
    holdout_high: int,
) -> tuple[SlotBand, ...]:
    """Pack experiment quotas into contiguous half-open intervals [low, high) outside holdout."""
    if total_slots <= 0:
        raise InvalidSlotRangeError(f"total_slots must be positive, got {total_slots}")
    if holdout_low < 0 or holdout_high < holdout_low or holdout_high > total_slots:
        raise HoldoutViolationError(
            f"invalid holdout band [{holdout_low}, {holdout_high}) for total_slots={total_slots}"
        )

    assignable = total_slots - (holdout_high - holdout_low)
    requested_total = sum(quotas.values())
    if requested_total > assignable:
        raise HoldoutViolationError(
            f"allocated slots ({requested_total}) exceed assignable capacity ({assignable}) outside holdout"
        )

    # Order deterministically by priority_rank then experiment_id for stable band placement.
    sorted_demands = sorted(demands, key=lambda d: (d.priority_rank, d.experiment_id))

    # Available contiguous segments outside [holdout_low, holdout_high).
    free_segments: list[list[int]] = []
    if holdout_low > 0:
        free_segments.append([0, holdout_low])
    if holdout_high < total_slots:
        free_segments.append([holdout_high, total_slots])

    bands: list[SlotBand] = []
    seg_idx = 0
    for demand in sorted_demands:
        need = quotas.get(demand.experiment_id, 0)
        if need <= 0:
            bands.append(
                SlotBand(
                    experiment_id=demand.experiment_id,
                    channel=demand.channel,
                    priority_rank=demand.priority_rank,
                    low=holdout_high,
                    high=holdout_high,
                    requested_weight=demand.weight,
                    status="ZERO_ALLOCATED",
                )
            )
            continue

        placed = False
        while seg_idx < len(free_segments):
            seg_low, seg_high = free_segments[seg_idx]
            seg_avail = seg_high - seg_low
            if seg_avail >= need:
                band = SlotBand(
                    experiment_id=demand.experiment_id,
                    channel=demand.channel,
                    priority_rank=demand.priority_rank,
                    low=seg_low,
                    high=seg_low + need,
                    requested_weight=demand.weight,
                    status="ACTIVE",
                )
                band.validate(total_slots)
                bands.append(band)
                free_segments[seg_idx][0] = seg_low + need
                placed = True
                break
            seg_idx += 1

        if not placed:
            raise InvalidSlotRangeError(
                f"unable to place contiguous band of {need} slots for {demand.experiment_id} without splitting across holdout"
            )

    return tuple(bands)


def compute_plan_digest(
    domain_id: str,
    plan_version: int,
    total_slots: int,
    holdout_low: int,
    holdout_high: int,
    bands: Sequence[SlotBand],
) -> str:
    """Compute canonical SHA-256 digest of a slot allocation plan."""
    body = {
        "domain_id": domain_id,
        "plan_version": plan_version,
        "total_slots": total_slots,
        "holdout": [holdout_low, holdout_high],
        "bands": [
            {
                "experiment_id": b.experiment_id,
                "low": b.low,
                "high": b.high,
                "status": b.status,
                "priority_rank": b.priority_rank,
            }
            for b in sorted(bands, key=lambda item: (item.low, item.experiment_id))
        ],
    }
    return canonical_digest(body)
