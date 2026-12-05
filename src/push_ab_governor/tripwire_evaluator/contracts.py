"""Public contracts for guardrail tripwire thresholds and statistical breach decisions."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class GuardrailThresholds:
    """Policy limits for push unsubscribe and complaint circuit-breaker evaluation."""

    max_unsub_rate: float = 0.015
    max_complaint_rate: float = 0.004
    max_unsub_abs_lift: float = 0.006
    max_complaint_abs_lift: float = 0.002
    alpha: float = 0.05
    min_deliveries: int = 200
    watch_ratio: float = 0.8

    def to_dict(self) -> dict[str, Any]:
        return {
            "max_unsub_rate": self.max_unsub_rate,
            "max_complaint_rate": self.max_complaint_rate,
            "max_unsub_abs_lift": self.max_unsub_abs_lift,
            "max_complaint_abs_lift": self.max_complaint_abs_lift,
            "alpha": self.alpha,
            "min_deliveries": self.min_deliveries,
            "watch_ratio": self.watch_ratio,
        }


@dataclass(frozen=True)
class MetricTestDetail:
    """Two-proportion upper-tail hypothesis test result for one negative guardrail metric."""

    metric_name: str
    treatment_rate: float
    baseline_rate: float
    abs_lift: float
    rel_lift: float | None
    z_score: float
    p_value: float
    hard_cap: float
    lift_cap: float
    breached_hard_cap: bool
    breached_stat_lift: bool
    triggered: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "metric_name": self.metric_name,
            "treatment_rate": self.treatment_rate,
            "baseline_rate": self.baseline_rate,
            "abs_lift": self.abs_lift,
            "rel_lift": self.rel_lift,
            "z_score": self.z_score,
            "p_value": self.p_value,
            "hard_cap": self.hard_cap,
            "lift_cap": self.lift_cap,
            "breached_hard_cap": self.breached_hard_cap,
            "breached_stat_lift": self.breached_stat_lift,
            "triggered": self.triggered,
        }


@dataclass(frozen=True)
class TripwireDecision:
    """Final circuit-breaker verdict for one treatment experiment against baseline."""

    experiment_id: str
    baseline_id: str
    verdict: str
    should_freeze: bool
    severity: str
    reason_code: str
    trigger_metric: str
    z_score: float
    p_value: float
    treatment_deliveries: int
    baseline_deliveries: int
    unsub_test: MetricTestDetail | None
    complaint_test: MetricTestDetail | None
    recommended_action: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "baseline_id": self.baseline_id,
            "verdict": self.verdict,
            "should_freeze": self.should_freeze,
            "severity": self.severity,
            "reason_code": self.reason_code,
            "trigger_metric": self.trigger_metric,
            "z_score": self.z_score,
            "p_value": self.p_value,
            "treatment_deliveries": self.treatment_deliveries,
            "baseline_deliveries": self.baseline_deliveries,
            "unsub_test": self.unsub_test.to_dict() if self.unsub_test else None,
            "complaint_test": self.complaint_test.to_dict() if self.complaint_test else None,
            "recommended_action": self.recommended_action,
        }
