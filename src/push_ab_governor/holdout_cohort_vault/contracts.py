"""Public contracts for protected long-term holdout cohort routing and cache validation."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from push_ab_governor.core.mutex_wal_db import HoldoutViolationError


@dataclass(frozen=True)
class HoldoutPolicy:
    """Configuration governing the protected long-term holdout slot band."""

    domain_id: str
    policy_version: int
    holdout_low: int
    holdout_high: int
    salt: str
    baseline_strategy: str = "baseline_digest_push"

    @property
    def holdout_slots(self) -> int:
        return self.holdout_high - self.holdout_low

    def validate(self, total_slots: int) -> None:
        if not self.domain_id or not self.domain_id.strip():
            raise HoldoutViolationError("HoldoutPolicy.domain_id must be non-empty")
        if self.policy_version < 1:
            raise HoldoutViolationError(f"policy_version must be >= 1, got {self.policy_version}")
        if not self.salt or not self.salt.strip():
            raise HoldoutViolationError("HoldoutPolicy.salt must be non-empty")
        if self.holdout_low < 0 or self.holdout_high <= self.holdout_low or self.holdout_high > total_slots:
            raise HoldoutViolationError(
                f"invalid holdout band [{self.holdout_low}, {self.holdout_high}) for total_slots={total_slots}"
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "policy_version": self.policy_version,
            "holdout_low": self.holdout_low,
            "holdout_high": self.holdout_high,
            "holdout_slots": self.holdout_slots,
            "salt": self.salt,
            "baseline_strategy": self.baseline_strategy,
        }


@dataclass(frozen=True)
class UserRoutingDecision:
    """Deterministic user push routing result with cache validity metadata."""

    domain_id: str
    user_id: str
    bucket_id: int
    assigned_target: str
    is_holdout: bool
    cache_digest: str
    cache_hit: bool
    invalidated_stale_entry: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "user_id": self.user_id,
            "bucket_id": self.bucket_id,
            "assigned_target": self.assigned_target,
            "is_holdout": self.is_holdout,
            "cache_digest": self.cache_digest,
            "cache_hit": self.cache_hit,
            "invalidated_stale_entry": self.invalidated_stale_entry,
        }


@dataclass(frozen=True)
class CacheAuditReport:
    """Audit status of cached user routing entries against current upstream digest."""

    domain_id: str
    expected_digest: str
    total_cached_entries: int
    fresh_entries: int
    stale_entries: int
    cache_aligned: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "expected_digest": self.expected_digest,
            "total_cached_entries": self.total_cached_entries,
            "fresh_entries": self.fresh_entries,
            "stale_entries": self.stale_entries,
            "cache_aligned": self.cache_aligned,
        }
