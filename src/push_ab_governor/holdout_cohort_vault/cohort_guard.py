"""Deterministic holdout bucket hashing, band isolation, and cache-digest computation."""

from __future__ import annotations

import hashlib
from typing import Iterable

from push_ab_governor.core.mutex_wal_db import HoldoutViolationError, canonical_digest
from push_ab_governor.holdout_cohort_vault.contracts import HoldoutPolicy
from push_ab_governor.slot_budget_allocator.contracts import AllocationSnapshot, SlotBand


def hash_user_to_bucket(user_id: str, salt: str, total_slots: int) -> int:
    """Map a user_id deterministically into [0, total_slots) via SHA-256."""
    if not user_id or not user_id.strip():
        raise HoldoutViolationError("user_id must be non-empty for bucket routing")
    if total_slots <= 0:
        raise HoldoutViolationError(f"total_slots must be positive, got {total_slots}")
    digest = hashlib.sha256(f"{salt}:{user_id}".encode("utf-8")).digest()
    raw_int = int.from_bytes(digest[:8], byteorder="big", signed=False)
    return raw_int % total_slots


def compute_routing_cache_digest(
    policy: HoldoutPolicy,
    snapshot: AllocationSnapshot,
    freeze_digest: str,
) -> str:
    """Compute composite cache invalidation key combining policy, slot plan, and freeze state.

    Handles  (stale cache reuse after upstream config/state change): any modification
    to holdout policy_version, salt, holdout boundaries, baseline strategy, slot plan_digest,
    or freeze_digest produces a distinct cache key and forces stale entry invalidation.
    """
    payload = {
        "domain_id": policy.domain_id,
        "policy_version": policy.policy_version,
        "holdout_band": [policy.holdout_low, policy.holdout_high],
        "salt": policy.salt,
        "baseline_strategy": policy.baseline_strategy,
        "plan_version": snapshot.plan_version,
        "plan_digest": snapshot.plan_digest,
        "freeze_digest": freeze_digest,
    }
    return canonical_digest(payload)


def assert_holdout_band_unbreached(
    policy: HoldoutPolicy,
    bands: Iterable[SlotBand],
) -> None:
    """Raise HoldoutViolationError if any ACTIVE experiment band overlaps the holdout vault."""
    for band in bands:
        if band.status != "ACTIVE" or band.slot_count <= 0:
            continue
        overlap_low = max(band.low, policy.holdout_low)
        overlap_high = min(band.high, policy.holdout_high)
        if overlap_low < overlap_high:
            raise HoldoutViolationError(
                f"active experiment '{band.experiment_id}' band [{band.low}, {band.high}) "
                f"intrudes into holdout band [{policy.holdout_low}, {policy.holdout_high})",
                details={
                    "experiment_id": band.experiment_id,
                    "overlap": [overlap_low, overlap_high],
                },
            )


def resolve_user_assignment(
    *,
    user_id: str,
    policy: HoldoutPolicy,
    snapshot: AllocationSnapshot,
    frozen_experiments: set[str] | None = None,
) -> tuple[int, str, bool]:
    """Compute exact (bucket_id, assigned_target, is_holdout) without cache lookup."""
    policy.validate(snapshot.total_slots)
    assert_holdout_band_unbreached(policy, snapshot.bands)

    frozen_set = frozen_experiments or set()
    bucket_id = hash_user_to_bucket(user_id, policy.salt, snapshot.total_slots)

    # Holdout vault has absolute precedence over every experimental band.
    if policy.holdout_low <= bucket_id < policy.holdout_high:
        return bucket_id, policy.baseline_strategy, True

    for band in snapshot.bands:
        if band.status != "ACTIVE":
            continue
        if band.experiment_id in frozen_set:
            continue
        if band.contains(bucket_id):
            return bucket_id, band.experiment_id, False

    return bucket_id, policy.baseline_strategy, False


def find_users_in_range(
    *,
    prefix: str,
    salt: str,
    total_slots: int,
    target_low: int,
    target_high: int,
    limit: int = 5,
    max_probe: int = 50000,
) -> list[tuple[str, int]]:
    """Deterministically discover synthetic user IDs hashing into [target_low, target_high)."""
    found: list[tuple[str, int]] = []
    for idx in range(max_probe):
        uid = f"{prefix}_{idx:06d}"
        bucket = hash_user_to_bucket(uid, salt, total_slots)
        if target_low <= bucket < target_high:
            found.append((uid, bucket))
            if len(found) >= limit:
                break
    return found


def project_batch_routing_counts(
    *,
    user_ids: Iterable[str],
    policy: HoldoutPolicy,
    snapshot: AllocationSnapshot,
    frozen_experiments: set[str] | None = None,
) -> dict[str, int]:
    """Project deterministic assignment counts across a user batch for dry-run holdout checks."""
    policy.validate(snapshot.total_slots)
    assert_holdout_band_unbreached(policy, snapshot.bands)
    counts: dict[str, int] = {"__HOLDOUT__": 0}
    for uid in user_ids:
        _, target, is_holdout = resolve_user_assignment(
            user_id=uid,
            policy=policy,
            snapshot=snapshot,
            frozen_experiments=frozen_experiments,
        )
        key = "__HOLDOUT__" if is_holdout else target
        counts[key] = counts.get(key, 0) + 1
    return counts


def evaluate_holdout_share_deviation(
    *,
    user_ids: Iterable[str],
    policy: HoldoutPolicy,
    total_slots: int,
) -> dict[str, float | int]:
    """Measure observed vs expected holdout bucket share across a sample of user IDs."""
    policy.validate(total_slots)
    total_users = 0
    holdout_hits = 0
    for uid in user_ids:
        total_users += 1
        bucket = hash_user_to_bucket(uid, policy.salt, total_slots)
        if policy.holdout_low <= bucket < policy.holdout_high:
            holdout_hits += 1
    expected_ratio = policy.holdout_slots / total_slots
    observed_ratio = (holdout_hits / total_users) if total_users > 0 else 0.0
    return {
        "total_users": total_users,
        "holdout_hits": holdout_hits,
        "expected_ratio": expected_ratio,
        "observed_ratio": observed_ratio,
        "abs_deviation": abs(observed_ratio - expected_ratio),
    }
