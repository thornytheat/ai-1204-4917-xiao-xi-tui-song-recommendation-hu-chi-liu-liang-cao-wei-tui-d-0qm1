"""Service facade for mutex overlap auditing and strict conflict enforcement."""

from __future__ import annotations

from typing import Sequence

from push_ab_governor.core.mutex_wal_db import SlotOverlapError
from push_ab_governor.mutex_overlap_auditor.contracts import AuditSummary, SlotClaim
from push_ab_governor.mutex_overlap_auditor.interval_arbiter import (
    arbitrate_claims,
    detect_pairwise_overlaps,
)
from push_ab_governor.slot_budget_allocator.contracts import AllocationSnapshot


class MutexOverlapAuditorService:
    """Audits candidate slot claims or persisted allocation snapshots for zero overlap."""

    def audit_claims(
        self,
        *,
        domain_id: str,
        claims: Sequence[SlotClaim],
        total_slots: int = 10000,
        holdout_low: int = 0,
        holdout_high: int = 500,
        strict_reject: bool = False,
    ) -> AuditSummary:
        """Audit candidate claims and optionally raise SlotOverlapError on any collision."""
        summary = arbitrate_claims(
            domain_id=domain_id,
            claims=claims,
            total_slots=total_slots,
            holdout_low=holdout_low,
            holdout_high=holdout_high,
        )
        if strict_reject and not summary.overlap_free:
            first = summary.conflicts[0]
            raise SlotOverlapError(
                f"detected {len(summary.conflicts)} slot overlap(s) in domain '{domain_id}': "
                f"{first.loser_id} collides with {first.winner_id} on [{first.overlap_low}, {first.overlap_high})",
                details={"conflicts": [c.to_dict() for c in summary.conflicts]},
            )
        return summary

    def audit_snapshot(
        self,
        snapshot: AllocationSnapshot,
        *,
        strict_reject: bool = False,
    ) -> AuditSummary:
        """Audit all ACTIVE bands of an AllocationSnapshot for mutual exclusion compliance."""
        active_claims = [
            SlotClaim(
                experiment_id=band.experiment_id,
                channel=band.channel,
                low=band.low,
                high=band.high,
                priority_rank=band.priority_rank,
                created_seq=idx,
            )
            for idx, band in enumerate(snapshot.bands)
            if band.status == "ACTIVE" and band.slot_count > 0
        ]
        return self.audit_claims(
            domain_id=snapshot.domain_id,
            claims=active_claims,
            total_slots=snapshot.total_slots,
            holdout_low=snapshot.holdout_low,
            holdout_high=snapshot.holdout_high,
            strict_reject=strict_reject,
        )

    def inspect_raw_conflicts(
        self,
        *,
        claims: Sequence[SlotClaim],
        total_slots: int = 10000,
        holdout_low: int = 0,
        holdout_high: int = 500,
    ) -> list[dict[str, object]]:
        """Return raw pairwise overlap diagnostics without mutating or pruning claims."""
        records = detect_pairwise_overlaps(
            claims=claims,
            total_slots=total_slots,
            holdout_low=holdout_low,
            holdout_high=holdout_high,
        )
        return [record.to_dict() for record in records]

    def verify_exact_partition(
        self,
        snapshot: AllocationSnapshot,
    ) -> dict[str, object]:
        """Verify half-open bands plus holdout plus free gaps sum exactly to total_slots."""
        summary = self.audit_snapshot(snapshot, strict_reject=False)
        gap_slots = sum(hi - lo for lo, hi in summary.free_gaps)
        holdout_slots = snapshot.holdout_high - snapshot.holdout_low
        reconstructed = summary.covered_slots + holdout_slots + gap_slots
        return {
            "domain_id": snapshot.domain_id,
            "overlap_free": summary.overlap_free,
            "covered_slots": summary.covered_slots,
            "holdout_slots": holdout_slots,
            "free_gap_slots": gap_slots,
            "reconstructed_total": reconstructed,
            "exact_partition": summary.overlap_free and reconstructed == snapshot.total_slots,
        }
