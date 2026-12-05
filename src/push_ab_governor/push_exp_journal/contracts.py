"""Public contracts for cross-module push governance reconciliation ledgers."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class ConservationBreakdown:
    """Exact integer accounting of all traffic slots in a mutually exclusive domain."""

    total_slots: int
    holdout_slots: int
    active_allocated_slots: int
    reclaimed_frozen_slots: int
    unallocated_free_slots: int
    reconstructed_total: int
    exact_match: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_slots": self.total_slots,
            "holdout_slots": self.holdout_slots,
            "active_allocated_slots": self.active_allocated_slots,
            "reclaimed_frozen_slots": self.reclaimed_frozen_slots,
            "unallocated_free_slots": self.unallocated_free_slots,
            "reconstructed_total": self.reconstructed_total,
            "exact_match": self.exact_match,
        }


@dataclass(frozen=True)
class InvariantCheckItem:
    """Single cross-module invariant verification item."""

    check_name: str
    passed: bool
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "check_name": self.check_name,
            "passed": self.passed,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class GovernanceJournalEntry:
    """Persisted and exportable reconciliation snapshot spanning M1..M6."""

    journal_id: str
    domain_id: str
    plan_version: int
    plan_digest: str
    freeze_digest: str
    conservation: ConservationBreakdown
    overlap_free: bool
    cache_aligned: bool
    all_invariants_passed: bool
    checks: tuple[InvariantCheckItem, ...]
    active_experiments: tuple[str, ...]
    frozen_experiments: tuple[str, ...]
    stop_loss_tickets: tuple[dict[str, Any], ...]
    guardrail_verdicts: dict[str, dict[str, Any]]
    created_at: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "journal_id": self.journal_id,
            "domain_id": self.domain_id,
            "plan_version": self.plan_version,
            "plan_digest": self.plan_digest,
            "freeze_digest": self.freeze_digest,
            "conservation": self.conservation.to_dict(),
            "overlap_free": self.overlap_free,
            "cache_aligned": self.cache_aligned,
            "all_invariants_passed": self.all_invariants_passed,
            "checks": [c.to_dict() for c in self.checks],
            "active_experiments": list(self.active_experiments),
            "frozen_experiments": list(self.frozen_experiments),
            "stop_loss_tickets": list(self.stop_loss_tickets),
            "guardrail_verdicts": self.guardrail_verdicts,
            "created_at": self.created_at,
        }
