"""Public contracts for experiment circuit-breaker states and stop-loss orders."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

VALID_BREAKER_STATES = frozenset({"ACTIVE", "FROZEN", "COOLDOWN", "RELEASED", "ROLLED_BACK"})


@dataclass(frozen=True)
class FreezeSwitchRecord:
    """Persisted circuit-breaker state for one experiment in a domain."""

    domain_id: str
    experiment_id: str
    state: str
    freeze_version: int
    reclaimed_slots: int
    fallback_strategy: str
    reason_code: str
    trigger_metric: str
    p_value: float
    updated_at: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "experiment_id": self.experiment_id,
            "state": self.state,
            "freeze_version": self.freeze_version,
            "reclaimed_slots": self.reclaimed_slots,
            "fallback_strategy": self.fallback_strategy,
            "reason_code": self.reason_code,
            "trigger_metric": self.trigger_metric,
            "p_value": self.p_value,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class StopLossOrder:
    """Structured stop-loss ticket produced when an experiment is frozen."""

    ticket_id: str
    domain_id: str
    experiment_id: str
    previous_state: str
    new_state: str
    reclaimed_slots: int
    fallback_strategy: str
    reason_code: str
    trigger_metric: str
    p_value: float
    new_plan_version: int
    new_plan_digest: str
    freeze_digest: str
    idempotent_replay: bool
    issued_at: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "ticket_id": self.ticket_id,
            "domain_id": self.domain_id,
            "experiment_id": self.experiment_id,
            "previous_state": self.previous_state,
            "new_state": self.new_state,
            "reclaimed_slots": self.reclaimed_slots,
            "fallback_strategy": self.fallback_strategy,
            "reason_code": self.reason_code,
            "trigger_metric": self.trigger_metric,
            "p_value": self.p_value,
            "new_plan_version": self.new_plan_version,
            "new_plan_digest": self.new_plan_digest,
            "freeze_digest": self.freeze_digest,
            "idempotent_replay": self.idempotent_replay,
            "issued_at": self.issued_at,
        }


@dataclass(frozen=True)
class FreezeAuditEvent:
    """Immutable audit log entry capturing a circuit-breaker state transition."""

    event_id: int
    domain_id: str
    experiment_id: str
    from_state: str
    to_state: str
    reclaimed_slots: int
    reason_code: str
    ticket_id: str
    recorded_at: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "domain_id": self.domain_id,
            "experiment_id": self.experiment_id,
            "from_state": self.from_state,
            "to_state": self.to_state,
            "reclaimed_slots": self.reclaimed_slots,
            "reason_code": self.reason_code,
            "ticket_id": self.ticket_id,
            "recorded_at": self.recorded_at,
        }
