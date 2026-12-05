"""Public data contracts for mutual-exclusion traffic slot allocation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from push_ab_governor.core.mutex_wal_db import InvalidSlotRangeError


@dataclass(frozen=True)
class SlotDemand:
    """Requested traffic budget weight for a single push recommendation experiment."""

    experiment_id: str
    channel: str
    weight: float
    priority_rank: int = 100
    min_slots: int = 0
    max_slots: int | None = None

    def validate(self) -> None:
        if not self.experiment_id or not self.experiment_id.strip():
            raise InvalidSlotRangeError("experiment_id must be non-empty")
        if not self.channel or not self.channel.strip():
            raise InvalidSlotRangeError(f"channel must be non-empty for {self.experiment_id}")
        if self.weight < 0:
            raise InvalidSlotRangeError(f"negative weight {self.weight} for {self.experiment_id}")
        if self.min_slots < 0:
            raise InvalidSlotRangeError(f"negative min_slots {self.min_slots} for {self.experiment_id}")
        if self.max_slots is not None and self.max_slots < self.min_slots:
            raise InvalidSlotRangeError(
                f"max_slots ({self.max_slots}) < min_slots ({self.min_slots}) for {self.experiment_id}"
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "channel": self.channel,
            "weight": self.weight,
            "priority_rank": self.priority_rank,
            "min_slots": self.min_slots,
            "max_slots": self.max_slots,
        }


@dataclass(frozen=True)
class SlotBand:
    """Assigned half-open slot range [low, high) owned by one experiment."""

    experiment_id: str
    channel: str
    priority_rank: int
    low: int
    high: int
    requested_weight: float
    status: str = "ACTIVE"

    @property
    def slot_count(self) -> int:
        return self.high - self.low

    def contains(self, bucket_id: int) -> bool:
        return self.low <= bucket_id < self.high

    def validate(self, total_slots: int) -> None:
        if self.low < 0 or self.high < self.low or self.high > total_slots:
            raise InvalidSlotRangeError(
                f"invalid half-open band [{self.low}, {self.high}) for total_slots={total_slots}",
                details={"experiment_id": self.experiment_id, "low": self.low, "high": self.high},
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "channel": self.channel,
            "priority_rank": self.priority_rank,
            "low": self.low,
            "high": self.high,
            "slot_count": self.slot_count,
            "requested_weight": self.requested_weight,
            "status": self.status,
        }


@dataclass(frozen=True)
class AllocationSnapshot:
    """Versioned immutable snapshot of all traffic slots in a mutually exclusive domain."""

    domain_id: str
    plan_version: int
    total_slots: int
    holdout_low: int
    holdout_high: int
    bands: tuple[SlotBand, ...]
    plan_digest: str
    updated_at: float
    remainder_adjustments: dict[str, int] = field(default_factory=dict)

    @property
    def holdout_slots(self) -> int:
        return self.holdout_high - self.holdout_low

    @property
    def allocated_slots(self) -> int:
        return sum(b.slot_count for b in self.bands if b.status == "ACTIVE")

    @property
    def free_slots(self) -> int:
        return self.total_slots - self.holdout_slots - self.allocated_slots

    @property
    def is_conserved(self) -> bool:
        return (self.allocated_slots + self.holdout_slots + self.free_slots) == self.total_slots and self.free_slots >= 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "plan_version": self.plan_version,
            "total_slots": self.total_slots,
            "holdout_low": self.holdout_low,
            "holdout_high": self.holdout_high,
            "holdout_slots": self.holdout_slots,
            "allocated_slots": self.allocated_slots,
            "free_slots": self.free_slots,
            "is_conserved": self.is_conserved,
            "plan_digest": self.plan_digest,
            "updated_at": self.updated_at,
            "bands": [b.to_dict() for b in self.bands],
            "remainder_adjustments": dict(self.remainder_adjustments),
        }


@dataclass(frozen=True)
class ReclamationReceipt:
    """Receipt returned when an experiment's slots are reclaimed upon circuit-breaker freeze."""

    domain_id: str
    experiment_id: str
    reclaimed_slots: int
    previous_version: int
    new_version: int
    new_plan_digest: str
    remaining_free_slots: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "experiment_id": self.experiment_id,
            "reclaimed_slots": self.reclaimed_slots,
            "previous_version": self.previous_version,
            "new_version": self.new_version,
            "new_plan_digest": self.new_plan_digest,
            "remaining_free_slots": self.remaining_free_slots,
        }
