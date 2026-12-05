"""Statistical hypothesis testing engine for push unsubscribe and complaint tripwires."""

from __future__ import annotations

import math

from push_ab_governor.tripwire_evaluator.contracts import (
    GuardrailThresholds,
    MetricTestDetail,
    TripwireDecision,
)
from push_ab_governor.unsub_guardrail_agg.contracts import CohortGuardrailMetrics


def upper_tail_normal_p_value(z_score: float) -> float:
    """Compute one-sided upper-tail p-value P(Z >= z_score) via stdlib erfc."""
    if not math.isfinite(z_score):
        return 0.0 if z_score > 0 else 1.0
    p_val = 0.5 * math.erfc(z_score / math.sqrt(2.0))
    return max(0.0, min(1.0, p_val))


def two_proportion_upper_z_test(
    *,
    metric_name: str,
    treat_events: int,
    treat_n: int,
    base_events: int,
    base_n: int,
    hard_cap: float,
    lift_cap: float,
    alpha: float,
) -> MetricTestDetail:
    """Run pooled two-proportion one-sided Z-test for negative guardrail harm."""
    treat_rate = treat_events / treat_n
    base_rate = base_events / base_n
    abs_lift = treat_rate - base_rate
    rel_lift = (abs_lift / base_rate) if base_rate > 0.0 else None

    pooled_p = (treat_events + base_events) / (treat_n + base_n)
    variance_term = pooled_p * (1.0 - pooled_p) * ((1.0 / treat_n) + (1.0 / base_n))
    if variance_term <= 0.0:
        z_score = 0.0
        p_value = 1.0
    else:
        z_score = abs_lift / math.sqrt(variance_term)
        p_value = upper_tail_normal_p_value(z_score)

    breached_hard_cap = treat_rate >= hard_cap and (treat_rate > base_rate)
    breached_stat_lift = (abs_lift >= lift_cap) and (p_value < alpha)
    triggered = breached_hard_cap or breached_stat_lift

    return MetricTestDetail(
        metric_name=metric_name,
        treatment_rate=treat_rate,
        baseline_rate=base_rate,
        abs_lift=abs_lift,
        rel_lift=rel_lift,
        z_score=z_score,
        p_value=p_value,
        hard_cap=hard_cap,
        lift_cap=lift_cap,
        breached_hard_cap=breached_hard_cap,
        breached_stat_lift=breached_stat_lift,
        triggered=triggered,
    )


def evaluate_cohort_tripwire(
    treatment: CohortGuardrailMetrics,
    baseline: CohortGuardrailMetrics,
    thresholds: GuardrailThresholds,
) -> TripwireDecision:
    """Evaluate a treatment cohort against baseline holdout metrics and guardrail caps."""
    if treatment.deliveries < thresholds.min_deliveries or baseline.deliveries < thresholds.min_deliveries:
        return TripwireDecision(
            experiment_id=treatment.experiment_id,
            baseline_id=baseline.experiment_id,
            verdict="INSUFFICIENT_SAMPLE",
            should_freeze=False,
            severity="INFO",
            reason_code="BELOW_MIN_DELIVERY_GATE",
            trigger_metric="none",
            z_score=0.0,
            p_value=1.0,
            treatment_deliveries=treatment.deliveries,
            baseline_deliveries=baseline.deliveries,
            unsub_test=None,
            complaint_test=None,
            recommended_action="CONTINUE_OBSERVING",
        )

    unsub_detail = two_proportion_upper_z_test(
        metric_name="unsub_rate",
        treat_events=treatment.unsubscribes,
        treat_n=treatment.deliveries,
        base_events=baseline.unsubscribes,
        base_n=baseline.deliveries,
        hard_cap=thresholds.max_unsub_rate,
        lift_cap=thresholds.max_unsub_abs_lift,
        alpha=thresholds.alpha,
    )
    complaint_detail = two_proportion_upper_z_test(
        metric_name="complaint_rate",
        treat_events=treatment.complaints,
        treat_n=treatment.deliveries,
        base_events=baseline.complaints,
        base_n=baseline.deliveries,
        hard_cap=thresholds.max_complaint_rate,
        lift_cap=thresholds.max_complaint_abs_lift,
        alpha=thresholds.alpha,
    )

    if unsub_detail.triggered or complaint_detail.triggered:
        if complaint_detail.triggered and unsub_detail.triggered:
            primary = complaint_detail if complaint_detail.z_score >= unsub_detail.z_score else unsub_detail
            reason_code = "DUAL_UNSUB_AND_COMPLAINT_BREACH"
            severity = "CRITICAL"
        elif complaint_detail.triggered:
            primary = complaint_detail
            reason_code = (
                "COMPLAINT_HARD_CAP_BREACH"
                if complaint_detail.breached_hard_cap
                else "COMPLAINT_STATISTICAL_LIFT_BREACH"
            )
            severity = "CRITICAL"
        else:
            primary = unsub_detail
            reason_code = (
                "UNSUB_HARD_CAP_BREACH"
                if unsub_detail.breached_hard_cap
                else "UNSUB_STATISTICAL_LIFT_BREACH"
            )
            severity = "HIGH"

        return TripwireDecision(
            experiment_id=treatment.experiment_id,
            baseline_id=baseline.experiment_id,
            verdict="BREACH_FREEZE",
            should_freeze=True,
            severity=severity,
            reason_code=reason_code,
            trigger_metric=primary.metric_name,
            z_score=primary.z_score,
            p_value=primary.p_value,
            treatment_deliveries=treatment.deliveries,
            baseline_deliveries=baseline.deliveries,
            unsub_test=unsub_detail,
            complaint_test=complaint_detail,
            recommended_action="FREEZE_AND_RECLAIM_SLOTS",
        )

    watch_unsub = unsub_detail.treatment_rate >= thresholds.max_unsub_rate * thresholds.watch_ratio
    watch_complaint = complaint_detail.treatment_rate >= thresholds.max_complaint_rate * thresholds.watch_ratio
    if watch_unsub or watch_complaint:
        dominant = complaint_detail if watch_complaint else unsub_detail
        return TripwireDecision(
            experiment_id=treatment.experiment_id,
            baseline_id=baseline.experiment_id,
            verdict="WATCH",
            should_freeze=False,
            severity="WARN",
            reason_code="APPROACHING_GUARDRAIL_CEILING",
            trigger_metric=dominant.metric_name,
            z_score=dominant.z_score,
            p_value=dominant.p_value,
            treatment_deliveries=treatment.deliveries,
            baseline_deliveries=baseline.deliveries,
            unsub_test=unsub_detail,
            complaint_test=complaint_detail,
            recommended_action="MONITOR_NEXT_WINDOW",
        )

    stronger = unsub_detail if unsub_detail.z_score >= complaint_detail.z_score else complaint_detail
    return TripwireDecision(
        experiment_id=treatment.experiment_id,
        baseline_id=baseline.experiment_id,
        verdict="PASS",
        should_freeze=False,
        severity="OK",
        reason_code="WITHIN_GUARDRAIL_BOUNDS",
        trigger_metric="none",
        z_score=stronger.z_score,
        p_value=stronger.p_value,
        treatment_deliveries=treatment.deliveries,
        baseline_deliveries=baseline.deliveries,
        unsub_test=unsub_detail,
        complaint_test=complaint_detail,
        recommended_action="KEEP_ACTIVE",
    )
