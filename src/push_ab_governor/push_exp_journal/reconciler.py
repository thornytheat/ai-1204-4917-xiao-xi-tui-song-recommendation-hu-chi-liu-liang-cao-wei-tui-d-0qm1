"""Cross-module reconciliation engine verifying slot conservation, mutex isolation, and freeze sync."""

from __future__ import annotations

from typing import Sequence

from push_ab_governor.core.mutex_wal_db import canonical_digest, utc_now_epoch
from push_ab_governor.holdout_cohort_vault.contracts import CacheAuditReport
from push_ab_governor.mutex_overlap_auditor.contracts import AuditSummary
from push_ab_governor.push_exp_journal.contracts import (
    ConservationBreakdown,
    GovernanceJournalEntry,
    InvariantCheckItem,
)
from push_ab_governor.slot_budget_allocator.contracts import AllocationSnapshot
from push_ab_governor.traffic_freeze_switch.contracts import (
    FreezeSwitchRecord,
    StopLossOrder,
)
from push_ab_governor.tripwire_evaluator.contracts import TripwireDecision


def compute_conservation_breakdown(
    snapshot: AllocationSnapshot,
    audit_summary: AuditSummary,
) -> ConservationBreakdown:
    """Reconcile active, holdout, reclaimed, and unallocated slots against total_slots."""
    holdout_slots = snapshot.holdout_high - snapshot.holdout_low
    active_allocated = sum(b.slot_count for b in snapshot.bands if b.status == "ACTIVE")
    reclaimed_frozen = sum(b.slot_count for b in snapshot.bands if b.status == "FROZEN_RECLAIMED")
    free_gap_total = sum(hi - lo for lo, hi in audit_summary.free_gaps)
    unallocated_free = max(0, free_gap_total - reclaimed_frozen)
    reconstructed = holdout_slots + active_allocated + free_gap_total

    exact_match = (
        reconstructed == snapshot.total_slots
        and (active_allocated + holdout_slots + snapshot.free_slots) == snapshot.total_slots
        and free_gap_total == snapshot.free_slots
    )
    return ConservationBreakdown(
        total_slots=snapshot.total_slots,
        holdout_slots=holdout_slots,
        active_allocated_slots=active_allocated,
        reclaimed_frozen_slots=reclaimed_frozen,
        unallocated_free_slots=unallocated_free,
        reconstructed_total=reconstructed,
        exact_match=exact_match,
    )


def build_governance_journal(
    *,
    snapshot: AllocationSnapshot,
    audit_summary: AuditSummary,
    cache_audit: CacheAuditReport,
    freeze_switches: Sequence[FreezeSwitchRecord],
    freeze_digest: str,
    stop_loss_orders: Sequence[StopLossOrder] = (),
    tripwire_decisions: dict[str, TripwireDecision] | None = None,
) -> GovernanceJournalEntry:
    """Assemble and cross-verify a complete governance reconciliation journal entry."""
    conservation = compute_conservation_breakdown(snapshot, audit_summary)
    active_exps = tuple(
        sorted(b.experiment_id for b in snapshot.bands if b.status == "ACTIVE" and b.slot_count > 0)
    )
    frozen_exps = tuple(
        sorted(r.experiment_id for r in freeze_switches if r.state in {"FROZEN", "COOLDOWN", "ROLLED_BACK"})
    )
    active_set = set(active_exps)
    frozen_set = set(frozen_exps)
    leak_overlap = sorted(active_set & frozen_set)

    checks: list[InvariantCheckItem] = [
        InvariantCheckItem(
            check_name="slot_conservation",
            passed=conservation.exact_match,
            detail=(
                f"holdout({conservation.holdout_slots}) + active({conservation.active_allocated_slots}) "
                f"+ free({snapshot.free_slots}) == total({conservation.total_slots})"
            ),
        ),
        InvariantCheckItem(
            check_name="mutex_zero_overlap",
            passed=audit_summary.overlap_free,
            detail=(
                "zero interval collisions across active bands and holdout"
                if audit_summary.overlap_free
                else f"detected {len(audit_summary.conflicts)} interval conflict(s)"
            ),
        ),
        InvariantCheckItem(
            check_name="holdout_cache_alignment",
            passed=cache_audit.cache_aligned,
            detail=(
                f"all {cache_audit.fresh_entries} cached routing entries aligned with digest"
                if cache_audit.cache_aligned
                else f"{cache_audit.stale_entries} stale cache entry(ies) require purge"
            ),
        ),
        InvariantCheckItem(
            check_name="frozen_slot_reclamation_sync",
            passed=(len(leak_overlap) == 0),
            detail=(
                "no frozen experiment retains ACTIVE traffic slots"
                if not leak_overlap
                else f"frozen experiment(s) still marked ACTIVE: {', '.join(leak_overlap)}"
            ),
        ),
        InvariantCheckItem(
            check_name="holdout_boundary_parity",
            passed=(
                snapshot.holdout_low == audit_summary.holdout_low
                and snapshot.holdout_high == audit_summary.holdout_high
            ),
            detail=(
                f"holdout band [{snapshot.holdout_low}, {snapshot.holdout_high}) consistent across allocator and auditor"
            ),
        ),
    ]

    all_passed = all(item.passed for item in checks)
    created_at = utc_now_epoch()
    verdict_map = {
        exp_id: dec.to_dict()
        for exp_id, dec in sorted((tripwire_decisions or {}).items())
    }
    ticket_list = tuple(order.to_dict() for order in stop_loss_orders)

    journal_id_hash = canonical_digest(
        {
            "domain_id": snapshot.domain_id,
            "plan_version": snapshot.plan_version,
            "plan_digest": snapshot.plan_digest,
            "freeze_digest": freeze_digest,
            "cache_digest": cache_audit.expected_digest,
            "ticket_ids": [o.ticket_id for o in stop_loss_orders],
        }
    )[:16]
    journal_id = f"JRN-{snapshot.domain_id}-v{snapshot.plan_version}-{journal_id_hash}"

    return GovernanceJournalEntry(
        journal_id=journal_id,
        domain_id=snapshot.domain_id,
        plan_version=snapshot.plan_version,
        plan_digest=snapshot.plan_digest,
        freeze_digest=freeze_digest,
        conservation=conservation,
        overlap_free=audit_summary.overlap_free,
        cache_aligned=cache_audit.cache_aligned,
        all_invariants_passed=all_passed,
        checks=tuple(checks),
        active_experiments=active_exps,
        frozen_experiments=frozen_exps,
        stop_loss_tickets=ticket_list,
        guardrail_verdicts=verdict_map,
        created_at=created_at,
    )
