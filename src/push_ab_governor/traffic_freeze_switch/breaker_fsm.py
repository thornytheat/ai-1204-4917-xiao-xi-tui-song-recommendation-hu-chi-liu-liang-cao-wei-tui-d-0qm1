"""Finite state machine transition rules and digest calculation for traffic freeze switches."""

from __future__ import annotations

from typing import Sequence

from push_ab_governor.core.mutex_wal_db import FreezeStateError, canonical_digest
from push_ab_governor.traffic_freeze_switch.contracts import (
    VALID_BREAKER_STATES,
    FreezeSwitchRecord,
)

ALLOWED_TRANSITIONS: dict[str, frozenset[str]] = {
    "ACTIVE": frozenset({"FROZEN", "ROLLED_BACK"}),
    "FROZEN": frozenset({"COOLDOWN", "ROLLED_BACK"}),
    "COOLDOWN": frozenset({"RELEASED", "FROZEN"}),
    "RELEASED": frozenset({"ACTIVE", "ROLLED_BACK"}),
    "ROLLED_BACK": frozenset({"ACTIVE"}),
}


def validate_transition(current_state: str, target_state: str) -> None:
    """Assert that transitioning from current_state to target_state is allowed."""
    if current_state not in VALID_BREAKER_STATES:
        raise FreezeStateError(f"unknown current breaker state '{current_state}'")
    if target_state not in VALID_BREAKER_STATES:
        raise FreezeStateError(f"unknown target breaker state '{target_state}'")
    if current_state == target_state:
        return
    allowed = ALLOWED_TRANSITIONS.get(current_state, frozenset())
    if target_state not in allowed:
        raise FreezeStateError(
            f"illegal freeze switch transition: {current_state} -> {target_state}",
            details={
                "from_state": current_state,
                "to_state": target_state,
                "allowed_targets": sorted(allowed),
            },
        )


def compute_domain_freeze_digest(
    domain_id: str,
    records: Sequence[FreezeSwitchRecord],
) -> str:
    """Compute canonical SHA-256 digest representing all freeze switch states in a domain."""
    if not records:
        return canonical_digest({"domain_id": domain_id, "switches": []})
    summary = [
        {
            "experiment_id": r.experiment_id,
            "state": r.state,
            "freeze_version": r.freeze_version,
            "reclaimed_slots": r.reclaimed_slots,
            "fallback_strategy": r.fallback_strategy,
        }
        for r in sorted(records, key=lambda rec: rec.experiment_id)
    ]
    return canonical_digest({"domain_id": domain_id, "switches": summary})


def make_stop_loss_ticket_id(
    domain_id: str,
    experiment_id: str,
    freeze_version: int,
    reason_code: str,
) -> str:
    """Generate deterministic stop-loss ticket identifier for traceability."""
    short_hash = canonical_digest(
        {
            "domain_id": domain_id,
            "experiment_id": experiment_id,
            "freeze_version": freeze_version,
            "reason_code": reason_code,
        }
    )[:12]
    return f"SLT-{experiment_id}-{freeze_version:03d}-{short_hash}"


def is_experiment_blocked(state: str) -> bool:
    """Return True if traffic must be diverted away from the experiment to baseline."""
    return state in {"FROZEN", "COOLDOWN", "ROLLED_BACK"}


def cooldown_remaining_seconds(
    record: FreezeSwitchRecord,
    *,
    now_epoch: float,
    cooldown_seconds: float,
) -> float:
    """Compute remaining seconds before a COOLDOWN switch is eligible for RELEASED transition."""
    if record.state != "COOLDOWN":
        return 0.0
    elapsed = max(0.0, now_epoch - record.updated_at)
    return max(0.0, cooldown_seconds - elapsed)


def can_release_from_cooldown(
    record: FreezeSwitchRecord,
    *,
    now_epoch: float,
    cooldown_seconds: float,
) -> bool:
    """Return True only when record is in COOLDOWN and its mandatory wait window has elapsed."""
    if record.state != "COOLDOWN":
        return False
    return cooldown_remaining_seconds(
        record,
        now_epoch=now_epoch,
        cooldown_seconds=cooldown_seconds,
    ) == 0.0


def summarize_domain_freeze_state(records: Sequence[FreezeSwitchRecord]) -> dict[str, object]:
    """Summarize switch state counts and total reclaimed slots across a mutex domain."""
    state_counts: dict[str, int] = {}
    blocked_ids: list[str] = []
    total_reclaimed = 0
    for rec in records:
        state_counts[rec.state] = state_counts.get(rec.state, 0) + 1
        if is_experiment_blocked(rec.state):
            blocked_ids.append(rec.experiment_id)
            total_reclaimed += rec.reclaimed_slots
    return {
        "total_switches": len(records),
        "state_counts": state_counts,
        "blocked_experiments": sorted(blocked_ids),
        "total_reclaimed_slots": total_reclaimed,
    }
