"""Public contracts for point-in-time push unsubscribe and complaint guardrail metrics."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

from push_ab_governor.core.mutex_wal_db import GuardrailValidationError

VALID_EVENT_TYPES = frozenset({"delivery", "click", "unsubscribe", "complaint"})


@dataclass(frozen=True)
class PushEvent:
    """Single push notification delivery or user feedback event."""

    event_id: str
    experiment_id: str
    user_id: str
    event_type: str
    delivery_ts: float
    event_ts: float
    fatigue_score: float | None = None

    def validate(self) -> None:
        if not self.event_id or not self.event_id.strip():
            raise GuardrailValidationError("PushEvent.event_id must be non-empty")
        if not self.experiment_id or not self.experiment_id.strip():
            raise GuardrailValidationError(f"PushEvent '{self.event_id}' missing experiment_id")
        if not self.user_id or not self.user_id.strip():
            raise GuardrailValidationError(f"PushEvent '{self.event_id}' missing user_id")
        if self.event_type not in VALID_EVENT_TYPES:
            raise GuardrailValidationError(
                f"unsupported PushEvent.event_type '{self.event_type}', expected one of {sorted(VALID_EVENT_TYPES)}"
            )
        if not math.isfinite(self.delivery_ts) or not math.isfinite(self.event_ts):
            raise GuardrailValidationError(f"PushEvent '{self.event_id}' has non-finite timestamp")
        if self.fatigue_score is not None and not math.isfinite(self.fatigue_score):
            raise GuardrailValidationError(f"PushEvent '{self.event_id}' has non-finite fatigue_score")

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "experiment_id": self.experiment_id,
            "user_id": self.user_id,
            "event_type": self.event_type,
            "delivery_ts": self.delivery_ts,
            "event_ts": self.event_ts,
            "fatigue_score": self.fatigue_score,
        }


@dataclass(frozen=True)
class WelfordStats:
    """Numerically stable single-pass summary of push fatigue/latency scores."""

    count: int
    mean: float
    population_variance: float
    sample_variance: float
    stable_std: float
    is_constant_series: bool
    eps: float = 1e-12

    def normalize(self, value: float) -> float:
        """Standardize a score with eps inside sqrt(variance + eps) to prevent div-by-zero."""
        if self.count == 0:
            return 0.0
        denom = math.sqrt(self.population_variance + self.eps)
        return (value - self.mean) / denom

    def to_dict(self) -> dict[str, Any]:
        return {
            "count": self.count,
            "mean": self.mean,
            "population_variance": self.population_variance,
            "sample_variance": self.sample_variance,
            "stable_std": self.stable_std,
            "is_constant_series": self.is_constant_series,
            "eps": self.eps,
        }


@dataclass(frozen=True)
class CohortGuardrailMetrics:
    """Aggregated point-in-time push guardrail indicators for one experiment cohort."""

    experiment_id: str
    cutoff_ts: float
    deliveries: int
    clicks: int
    unsubscribes: int
    complaints: int
    unsub_rate: float | None
    complaint_rate: float | None
    ctr: float | None
    unsub_per_click: float | None
    unsub_wilson_lower: float | None
    unsub_wilson_upper: float | None
    complaint_wilson_upper: float | None
    fatigue_stats: WelfordStats
    status_code: str
    future_leaked_events: int
    causal_order_anomalies: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "cutoff_ts": self.cutoff_ts,
            "deliveries": self.deliveries,
            "clicks": self.clicks,
            "unsubscribes": self.unsubscribes,
            "complaints": self.complaints,
            "unsub_rate": self.unsub_rate,
            "complaint_rate": self.complaint_rate,
            "ctr": self.ctr,
            "unsub_per_click": self.unsub_per_click,
            "unsub_wilson_lower": self.unsub_wilson_lower,
            "unsub_wilson_upper": self.unsub_wilson_upper,
            "complaint_wilson_upper": self.complaint_wilson_upper,
            "fatigue_stats": self.fatigue_stats.to_dict(),
            "status_code": self.status_code,
            "future_leaked_events": self.future_leaked_events,
            "causal_order_anomalies": self.causal_order_anomalies,
        }


@dataclass(frozen=True)
class StreamAggregationResult:
    """Batch aggregation summary across all cohorts present in a push event stream."""

    cutoff_ts: float
    total_events_seen: int
    total_valid_events: int
    total_future_leaked: int
    total_causal_anomalies: int
    cohorts: dict[str, CohortGuardrailMetrics]

    def to_dict(self) -> dict[str, Any]:
        return {
            "cutoff_ts": self.cutoff_ts,
            "total_events_seen": self.total_events_seen,
            "total_valid_events": self.total_valid_events,
            "total_future_leaked": self.total_future_leaked,
            "total_causal_anomalies": self.total_causal_anomalies,
            "cohorts": {exp_id: m.to_dict() for exp_id, m in sorted(self.cohorts.items())},
        }
