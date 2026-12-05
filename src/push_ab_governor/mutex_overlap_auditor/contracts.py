"""Public contracts for mutual-exclusion slot interval auditing and arbitration."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from push_ab_governor.core.mutex_wal_db import InvalidSlotRangeError


@dataclass(frozen=True)
class SlotClaim:
    """Candidate half-open traffic slot claim [low, high) with explicit priority."""

    experiment_id: str
    channel: str
    low: int
    high: int
    priority_rank: int
    created_seq: int = 0

    @property
    def slot_count(self) -> int:
        return self.high - self.low

    def precedence_key(self) -> tuple[int, int, str]:
        """Explicit deterministic precedence key (lower value wins)."""
        return (self.priority_rank, self.created_seq, self.experiment_id)

    def validate(self, total_slots: int) -> None:
        if not self.experiment_id or not self.experiment_id.strip():
            raise InvalidSlotRangeError("SlotClaim.experiment_id must be non-empty")
        if self.low < 0 or self.high <= self.low or self.high > total_slots:
            raise InvalidSlotRangeError(
                f"SlotClaim '{self.experiment_id}' has invalid half-open interval [{self.low}, {self.high}) "
                f"for total_slots={total_slots}",
                details={"experiment_id": self.experiment_id, "low": self.low, "high": self.high},
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "channel": self.channel,
            "low": self.low,
            "high": self.high,
            "slot_count": self.slot_count,
            "priority_rank": self.priority_rank,
            "created_seq": self.created_seq,
        }


@dataclass(frozen=True)
class ConflictRecord:
    """Structured conflict emitted when a claim overlaps a higher-priority band or holdout."""

    winner_id: str
    loser_id: str
    overlap_low: int
    overlap_high: int
    reason_code: str
    winner_priority: int
    loser_priority: int

    @property
    def overlap_slots(self) -> int:
        return self.overlap_high - self.overlap_low

    def to_dict(self) -> dict[str, Any]:
        return {
            "winner_id": self.winner_id,
            "loser_id": self.loser_id,
            "overlap_low": self.overlap_low,
            "overlap_high": self.overlap_high,
            "overlap_slots": self.overlap_slots,
            "reason_code": self.reason_code,
            "winner_priority": self.winner_priority,
            "loser_priority": self.loser_priority,
        }


@dataclass(frozen=True)
class AuditSummary:
    """Result of auditing and arbitrating a set of slot claims in a mutex domain."""

    domain_id: str
    total_slots: int
    holdout_low: int
    holdout_high: int
    overlap_free: bool
    accepted_claims: tuple[SlotClaim, ...]
    rejected_claims: tuple[SlotClaim, ...]
    conflicts: tuple[ConflictRecord, ...]
    covered_slots: int
    free_gaps: tuple[tuple[int, int], ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "total_slots": self.total_slots,
            "holdout_low": self.holdout_low,
            "holdout_high": self.holdout_high,
            "overlap_free": self.overlap_free,
            "accepted_claims": [c.to_dict() for c in self.accepted_claims],
            "rejected_claims": [c.to_dict() for c in self.rejected_claims],
            "conflicts": [r.to_dict() for r in self.conflicts],
            "covered_slots": self.covered_slots,
            "free_gaps": [[lo, hi] for lo, hi in self.free_gaps],
        }
