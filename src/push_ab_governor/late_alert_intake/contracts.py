"""Public contracts for late circuit-breaker alert backfill intake and dispositions.

A *late alert* is a circuit-breaker signal (produced by the M4/M5 guardrail
pipeline) that reaches the governance service after the slot schedule it was
evaluated against has already advanced.  The intake adjudicates the relationship
between ``alert_plan_version`` and the current committed ``plan_version``:

* equal  -> the alerted slots are the currently effective generation -> immediate
           stop-loss (M6 freeze + M1 reclamation + routing fallback);
* older -> the schedule has been version-replaced -> the alert is recorded into
           the review queue and current (new-generation) slots are left untouched;
* newer -> structurally impossible for a backfill of historical evidence -> rejected.

Every inbound alert is deduplicated by ``(domain_id, alert_id)`` so retries replay
the original disposition without reclamation or extra disposition records.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field, replace
from typing import Any

from push_ab_governor.core.mutex_wal_db import LateAlertValidationError
from push_ab_governor.tripwire_evaluator.contracts import TripwireDecision

# ---------------------------------------------------------------------------
# Disposition codes (persisted as stable strings; part of the reviewable ledger)
# ---------------------------------------------------------------------------

DISPOSITION_STOP_LOSS_EXECUTED = "STOP_LOSS_EXECUTED"
DISPOSITION_PENDING_REVIEW_SUPERSEDED = "PENDING_REVIEW_VERSION_SUPERSEDED"
DISPOSITION_REVIEW_CONFIRMED_STOP_LOSS = "REVIEW_CONFIRMED_STOP_LOSS"
DISPOSITION_REVIEW_DISMISSED = "REVIEW_DISMISSED"

TERMINAL_DISPOSITIONS = frozenset(
    {
        DISPOSITION_STOP_LOSS_EXECUTED,
        DISPOSITION_REVIEW_CONFIRMED_STOP_LOSS,
        DISPOSITION_REVIEW_DISMISSED,
    }
)

# Version-relationship verdicts.
RELATION_MATCH_CURRENT = "ALERT_VERSION_MATCHES_CURRENT_SCHEDULE"
RELATION_BEHIND_CURRENT = "ALERT_VERSION_BEHIND_CURRENT_SCHEDULE"
RELATION_BEHIND_SAME_LIVE_SLOTS = "ALERT_VERSION_BEHIND_CURRENT_SAME_LIVE_SLOTS"
RELATION_AHEAD_OF_CURRENT = "ALERT_VERSION_AHEAD_OF_CURRENT_SCHEDULE"

# Relations under which immediate stop-loss is safe because the exact alerted
# slot segment is still the currently ACTIVE generation.
STOP_LOSS_RELATIONS = frozenset({RELATION_MATCH_CURRENT, RELATION_BEHIND_SAME_LIVE_SLOTS})

# Review lifecycle statuses.
REVIEW_STATUS_OPEN = "OPEN"
REVIEW_STATUS_CONFIRMED = "CONFIRMED_STOP_LOSS"
REVIEW_STATUS_DISMISSED = "DISMISSED"

REVIEW_ACTION_CREATED = "CREATED"
REVIEW_ACTION_CONFIRM = "CONFIRM_STOP_LOSS"
REVIEW_ACTION_DISMISS = "DISMISS"

# Human/API-facing action labels keyed by disposition code.
DISPOSITION_ACTIONS: dict[str, str] = {
    DISPOSITION_STOP_LOSS_EXECUTED: "FREEZE_EXPERIMENT_AND_RECLAIM_CURRENT_SLOTS",
    DISPOSITION_PENDING_REVIEW_SUPERSEDED: "RETAIN_CURRENT_TRAFFIC_PENDING_REVIEW",
    DISPOSITION_REVIEW_CONFIRMED_STOP_LOSS: "FREEZE_CURRENT_GENERATION_AFTER_REVIEW",
    DISPOSITION_REVIEW_DISMISSED: "DISMISS_ALERT_KEEP_TRAFFIC",
}

STOP_LOSS_DISPOSITIONS = frozenset(
    {DISPOSITION_STOP_LOSS_EXECUTED, DISPOSITION_REVIEW_CONFIRMED_STOP_LOSS}
)

# Accepted field aliases so the intake entry tolerates upstream alert envelopes
# (tripwire output, alerting webhooks, manual backfill JSON) without a hard schema.
_ALERT_ID_KEYS = ("alert_id", "alert_uid", "alertId", "alert_key", "dedup_key", "id", "event_id")
_DOMAIN_KEYS = ("domain_id", "domain", "domainId")
_EXPERIMENT_KEYS = ("experiment_id", "experiment", "exp_id", "experimentId")
_PLAN_VERSION_KEYS = (
    "alert_plan_version",
    "alert_slot_plan_version",
    "slot_plan_version",
    "schedule_version",
    "plan_version",
    "slot_version",
    "alert_version",
    "planVersion",
)
_ALERT_TS_KEYS = ("alert_ts", "alert_time", "occurred_at", "triggered_at", "event_ts", "timestamp")
_REASON_KEYS = ("reason_code", "reason", "code")
_METRIC_KEYS = ("trigger_metric", "metric", "triggerMetric")
_SEVERITY_KEYS = ("severity", "severity_level")
_Z_KEYS = ("z_score", "z", "zScore")
_P_KEYS = ("p_value", "p", "pValue")
_SOURCE_KEYS = ("source", "alert_source", "channel_source", "origin")
_FALLBACK_KEYS = ("fallback_strategy", "fallback", "fallbackStrategy")


def _first_present(payload: dict[str, Any], keys: tuple[str, ...]) -> Any:
    for key in keys:
        if key in payload and payload[key] is not None:
            return payload[key]
    return None


def _coerce_version(value: Any, *, field_name: str) -> int:
    if isinstance(value, bool):
        raise LateAlertValidationError(f"{field_name} must be an integer version, got boolean")
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not value.is_integer():
            raise LateAlertValidationError(f"{field_name} must be an integer version, got {value}")
        return int(value)
    if isinstance(value, str):
        text = value.strip()
        try:
            return int(text)
        except ValueError as exc:
            raise LateAlertValidationError(f"{field_name} must be an integer version, got {value!r}") from exc
    raise LateAlertValidationError(f"{field_name} must be an integer version, got {type(value).__name__}")


@dataclass(frozen=True)
class LateAlert:
    """One late circuit-breaker alert referencing a specific slot schedule version."""

    alert_id: str
    domain_id: str
    experiment_id: str
    alert_plan_version: int
    alert_ts: float | None = None
    severity: str = "HIGH"
    reason_code: str = "LATE_ALERT_BREACH_BACKFILL"
    trigger_metric: str = "unsub_rate"
    z_score: float = 0.0
    p_value: float = 0.0
    source: str = "late_alert_backfill"
    fallback_strategy: str | None = None
    force_override: bool = False
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_payload(
        cls,
        payload: dict[str, Any] | "LateAlert",
        *,
        default_domain: str | None = None,
    ) -> "LateAlert":
        """Parse a raw alert envelope (possibly nested under ``decision``) into a LateAlert."""
        if isinstance(payload, LateAlert):
            return payload
        if not isinstance(payload, dict):
            raise LateAlertValidationError(
                f"late alert payload must be a JSON object, got {type(payload).__name__}"
            )

        # Tolerate gateway envelopes that wrap the alert one level deep.
        if _first_present(payload, _ALERT_ID_KEYS) is None:
            for wrap_key in ("alert", "late_alert", "payload", "data"):
                wrapped = payload.get(wrap_key)
                if isinstance(wrapped, dict) and _first_present(wrapped, _ALERT_ID_KEYS) is not None:
                    payload = wrapped
                    break

        # Alert envelopes may embed the tripwire decision that produced the signal.
        nested = payload.get("decision")
        merged: dict[str, Any] = dict(nested) if isinstance(nested, dict) else {}
        merged.update(payload)

        alert_id = _first_present(merged, _ALERT_ID_KEYS)
        if alert_id is None or not str(alert_id).strip():
            raise LateAlertValidationError(
                "late alert is missing a stable alert_id (accepted keys: "
                + ", ".join(_ALERT_ID_KEYS)
                + ")"
            )
        alert_id = str(alert_id).strip()

        domain_id = _first_present(merged, _DOMAIN_KEYS) or default_domain
        if domain_id is None or not str(domain_id).strip():
            raise LateAlertValidationError("late alert is missing domain_id and no default domain is configured")
        domain_id = str(domain_id).strip()

        experiment_id = _first_present(merged, _EXPERIMENT_KEYS)
        if experiment_id is None or not str(experiment_id).strip():
            raise LateAlertValidationError(
                f"late alert '{alert_id}' is missing experiment_id "
                f"(accepted keys: {', '.join(_EXPERIMENT_KEYS)})"
            )
        experiment_id = str(experiment_id).strip()

        version_raw = _first_present(merged, _PLAN_VERSION_KEYS)
        if version_raw is None:
            raise LateAlertValidationError(
                f"late alert '{alert_id}' is missing the referenced schedule version "
                f"(accepted keys: {', '.join(_PLAN_VERSION_KEYS)})"
            )
        alert_plan_version = _coerce_version(version_raw, field_name="alert_plan_version")
        if alert_plan_version < 0:
            raise LateAlertValidationError(
                f"alert_plan_version must be >= 0, got {alert_plan_version} for alert '{alert_id}'"
            )

        alert_ts_raw = _first_present(merged, _ALERT_TS_KEYS)
        alert_ts: float | None
        if alert_ts_raw is None:
            alert_ts = None
        else:
            try:
                alert_ts = float(alert_ts_raw)
            except (TypeError, ValueError) as exc:
                raise LateAlertValidationError(
                    f"alert timestamp must be numeric epoch seconds, got {alert_ts_raw!r}"
                ) from exc

        z_raw = _first_present(merged, _Z_KEYS)
        p_raw = _first_present(merged, _P_KEYS)
        try:
            z_score = float(z_raw) if z_raw is not None else 0.0
            p_value = float(p_raw) if p_raw is not None else 0.0
        except (TypeError, ValueError) as exc:
            raise LateAlertValidationError("alert z_score/p_value must be numeric") from exc

        force_raw = merged.get("force_override", merged.get("force", False))
        force_override = bool(force_raw)

        return cls(
            alert_id=alert_id,
            domain_id=domain_id,
            experiment_id=experiment_id,
            alert_plan_version=alert_plan_version,
            alert_ts=alert_ts,
            severity=str(_first_present(merged, _SEVERITY_KEYS) or "HIGH"),
            reason_code=str(_first_present(merged, _REASON_KEYS) or "LATE_ALERT_BREACH_BACKFILL"),
            trigger_metric=str(_first_present(merged, _METRIC_KEYS) or "unsub_rate"),
            z_score=z_score,
            p_value=p_value,
            source=str(_first_present(merged, _SOURCE_KEYS) or "late_alert_backfill"),
            fallback_strategy=(
                str(_first_present(merged, _FALLBACK_KEYS))
                if _first_present(merged, _FALLBACK_KEYS) is not None
                else None
            ),
            force_override=force_override,
            raw=dict(payload),
        )

    def to_tripwire_decision(self) -> TripwireDecision:
        """Project the alert onto the M5 decision contract consumed by M6 freeze."""
        return TripwireDecision(
            experiment_id=self.experiment_id,
            baseline_id=str(self.raw.get("baseline_id", "holdout_baseline")),
            verdict=str(self.raw.get("verdict", "BREACH_FREEZE")),
            should_freeze=bool(self.raw.get("should_freeze", True)),
            severity=self.severity,
            reason_code=self.reason_code,
            trigger_metric=self.trigger_metric,
            z_score=self.z_score,
            p_value=self.p_value,
            treatment_deliveries=int(self.raw.get("treatment_deliveries", 0) or 0),
            baseline_deliveries=int(self.raw.get("baseline_deliveries", 0) or 0),
            unsub_test=None,
            complaint_test=None,
            recommended_action=str(self.raw.get("recommended_action", "FREEZE_AND_RECLAIM_SLOTS")),
        )

    def canonical_payload(self) -> str:
        """Stable JSON serialization of the original envelope for WAL storage."""
        return json.dumps(self.raw, ensure_ascii=False, sort_keys=True, default=str)

    def to_dict(self) -> dict[str, Any]:
        return {
            "alert_id": self.alert_id,
            "domain_id": self.domain_id,
            "experiment_id": self.experiment_id,
            "alert_plan_version": self.alert_plan_version,
            "alert_ts": self.alert_ts,
            "severity": self.severity,
            "reason_code": self.reason_code,
            "trigger_metric": self.trigger_metric,
            "z_score": self.z_score,
            "p_value": self.p_value,
            "source": self.source,
            "fallback_strategy": self.fallback_strategy,
            "force_override": self.force_override,
        }


@dataclass(frozen=True)
class AlertDisposition:
    """Reviewable result of adjudicating one late alert."""

    alert_id: str
    domain_id: str
    experiment_id: str
    disposition: str
    version_relation: str
    alert_plan_version: int
    current_plan_version: int | None
    recorded_at: float
    received_at: float = 0.0
    duplicate: bool = False
    idempotent_replay: bool = False
    ticket_id: str | None = None
    reclaimed_slots: int = 0
    new_plan_version: int | None = None
    freeze_version: int | None = None
    freeze_digest: str | None = None
    review_id: str | None = None
    review_status: str | None = None
    rationale: str = ""
    fallback_strategy: str | None = None
    routing_check: dict[str, Any] | None = None
    alert: dict[str, Any] | None = None

    @property
    def action(self) -> str:
        return DISPOSITION_ACTIONS.get(self.disposition, self.disposition)

    @property
    def stop_loss_executed(self) -> bool:
        return self.disposition in STOP_LOSS_DISPOSITIONS

    @property
    def needs_manual_review(self) -> bool:
        return self.disposition == DISPOSITION_PENDING_REVIEW_SUPERSEDED

    def with_replay_flags(self) -> "AlertDisposition":
        """Return a copy marked as an idempotent retry replay (persisted row untouched)."""
        return replace(self, duplicate=True, idempotent_replay=True)

    def to_dict(self) -> dict[str, Any]:
        return {
            "alert_id": self.alert_id,
            "domain_id": self.domain_id,
            "experiment_id": self.experiment_id,
            # Canonical disposition code; ``status``/``outcome`` are stable aliases
            # for callers that key on a generic status field.
            "disposition": self.disposition,
            "status": self.disposition,
            "outcome": self.disposition,
            "action": self.action,
            "version_relation": self.version_relation,
            "alert_plan_version": self.alert_plan_version,
            "current_plan_version": self.current_plan_version,
            "duplicate": self.duplicate,
            "idempotent_replay": self.idempotent_replay,
            "ticket_id": self.ticket_id,
            "reclaimed_slots": self.reclaimed_slots,
            "new_plan_version": self.new_plan_version,
            "freeze_version": self.freeze_version,
            "freeze_digest": self.freeze_digest,
            "review_id": self.review_id,
            "review_status": self.review_status,
            "needs_manual_review": self.needs_manual_review,
            "stop_loss_executed": self.stop_loss_executed,
            "rationale": self.rationale,
            "fallback_strategy": self.fallback_strategy,
            "routing_check": self.routing_check,
            "alert": self.alert,
            "recorded_at": self.recorded_at,
            "received_at": self.received_at,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "AlertDisposition":
        known = {f.name for f in cls.__dataclass_fields__.values()}  # type: ignore[attr-defined]
        return cls(**{key: value for key, value in data.items() if key in known})


def classify_version_relation(alert_plan_version: int, current_plan_version: int) -> str:
    """Pure adjudication of the relationship between an alert and the current schedule."""
    if alert_plan_version == current_plan_version:
        return RELATION_MATCH_CURRENT
    if alert_plan_version < current_plan_version:
        return RELATION_BEHIND_CURRENT
    return RELATION_AHEAD_OF_CURRENT


def adjudicate_slot_relation(
    *,
    alert_plan_version: int,
    current_plan_version: int,
    alert_band: tuple[int, int, str] | None,
    current_band: tuple[int, int, str] | None,
) -> str:
    """Version-plus-slot-identity adjudication.

    A version gap alone is not proof that the alerted slots were replaced: the
    plan counter also advances on slot reclamation of *other* experiments, and a
    re-committed plan may repack identical coordinates.  When the alert-era band
    and the current ACTIVE band for the same experiment share the exact half-open
    segment, the harmed slots are still live and stop-loss remains safe.  When the
    segment moved, disappeared, or cannot be verified, the alert is held for review
    so the new generation's observing traffic is never reclaimed by mistake.
    """
    if alert_plan_version == current_plan_version:
        return RELATION_MATCH_CURRENT
    if alert_plan_version > current_plan_version:
        return RELATION_AHEAD_OF_CURRENT
    if alert_band is not None and current_band is not None:
        alert_low, alert_high, _ = alert_band
        current_low, current_high, current_status = current_band
        if (
            alert_low == current_low
            and alert_high == current_high
            and current_status == "ACTIVE"
        ):
            return RELATION_BEHIND_SAME_LIVE_SLOTS
    return RELATION_BEHIND_CURRENT


def make_review_id(domain_id: str, alert_id: str) -> str:
    """Deterministic human-readable review queue identifier."""
    from push_ab_governor.core.mutex_wal_db import canonical_digest

    short = canonical_digest({"domain_id": domain_id, "alert_id": alert_id})[:10]
    return f"REV-{domain_id}-{alert_id}-{short}"
