"""Service facade for batch and single-experiment guardrail tripwire evaluation."""

from __future__ import annotations

from typing import Any

from push_ab_governor.tripwire_evaluator.contracts import (
    GuardrailThresholds,
    TripwireDecision,
)
from push_ab_governor.tripwire_evaluator.guardrail_test import evaluate_cohort_tripwire
from push_ab_governor.unsub_guardrail_agg.contracts import (
    CohortGuardrailMetrics,
    StreamAggregationResult,
)


class TripwireEvaluatorService:
    """Evaluates aggregated push guardrail streams against baseline holdout cohorts."""

    def __init__(self, thresholds: GuardrailThresholds | None = None) -> None:
        self._thresholds = thresholds or GuardrailThresholds()

    @property
    def thresholds(self) -> GuardrailThresholds:
        return self._thresholds

    @classmethod
    def from_policy_dict(cls, policy: dict[str, Any]) -> "TripwireEvaluatorService":
        cfg = policy.get("guardrail_thresholds", policy)
        thresholds = GuardrailThresholds(
            max_unsub_rate=float(cfg.get("max_unsub_rate", 0.015)),
            max_complaint_rate=float(cfg.get("max_complaint_rate", 0.004)),
            max_unsub_abs_lift=float(cfg.get("max_unsub_abs_lift", 0.006)),
            max_complaint_abs_lift=float(cfg.get("max_complaint_abs_lift", 0.002)),
            alpha=float(cfg.get("alpha", 0.05)),
            min_deliveries=int(cfg.get("min_deliveries", 200)),
            watch_ratio=float(cfg.get("watch_ratio", 0.8)),
        )
        return cls(thresholds=thresholds)

    def evaluate_pair(
        self,
        *,
        treatment: CohortGuardrailMetrics,
        baseline: CohortGuardrailMetrics,
        thresholds: GuardrailThresholds | None = None,
    ) -> TripwireDecision:
        """Evaluate one treatment cohort against one baseline cohort."""
        active_thresholds = thresholds or self._thresholds
        return evaluate_cohort_tripwire(treatment, baseline, active_thresholds)

    def evaluate_stream(
        self,
        stream_result: StreamAggregationResult,
        *,
        baseline_id: str = "holdout_baseline",
        thresholds: GuardrailThresholds | None = None,
    ) -> dict[str, TripwireDecision]:
        """Evaluate all non-baseline cohorts present in an aggregated guardrail stream."""
        active_thresholds = thresholds or self._thresholds
        baseline = stream_result.cohorts.get(baseline_id)
        if baseline is None:
            raise ValueError(f"baseline cohort '{baseline_id}' not found in stream result")

        decisions: dict[str, TripwireDecision] = {}
        for exp_id, metrics in sorted(stream_result.cohorts.items()):
            if exp_id == baseline_id:
                continue
            decisions[exp_id] = evaluate_cohort_tripwire(metrics, baseline, active_thresholds)
        return decisions

    def breached_experiments(self, decisions: dict[str, TripwireDecision]) -> list[TripwireDecision]:
        """Return all TripwireDecision records that require immediate circuit-breaker freeze."""
        return [dec for dec in decisions.values() if dec.should_freeze]
