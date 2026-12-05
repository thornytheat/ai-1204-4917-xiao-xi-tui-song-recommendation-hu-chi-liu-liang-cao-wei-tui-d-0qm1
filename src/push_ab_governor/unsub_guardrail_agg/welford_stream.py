"""Point-in-time event aggregator with Welford variance and empty-positive safety."""

from __future__ import annotations

import math
from typing import Iterable

from push_ab_governor.core.mutex_wal_db import GuardrailValidationError
from push_ab_governor.unsub_guardrail_agg.contracts import (
    CohortGuardrailMetrics,
    PushEvent,
    StreamAggregationResult,
    WelfordStats,
)


class OnlineWelfordAccumulator:
    """Single-pass centered Welford variance reducer immune to catastrophic cancellation.

    Handles  (variance cancellation and zero-variance division-by-zero):
    instead of E[x^2] - E[x]^2 which loses precision or goes negative on 1e5 + eps,
    accumulates centered M2 online and places eps inside sqrt(variance + eps).
    """

    def __init__(self, eps: float = 1e-12) -> None:
        if eps <= 0 or not math.isfinite(eps):
            raise GuardrailValidationError(f"welford eps must be positive finite, got {eps}")
        self._eps = eps
        self._count = 0
        self._mean = 0.0
        self._m2 = 0.0
        self._min_val: float | None = None
        self._max_val: float | None = None

    def update(self, value: float) -> None:
        if not math.isfinite(value):
            raise GuardrailValidationError(f"cannot accumulate non-finite score {value}")
        self._count += 1
        delta = value - self._mean
        self._mean += delta / self._count
        delta2 = value - self._mean
        self._m2 += delta * delta2
        if self._min_val is None or value < self._min_val:
            self._min_val = value
        if self._max_val is None or value > self._max_val:
            self._max_val = value

    def finalize(self) -> WelfordStats:
        if self._count == 0:
            return WelfordStats(
                count=0,
                mean=0.0,
                population_variance=0.0,
                sample_variance=0.0,
                stable_std=math.sqrt(self._eps),
                is_constant_series=True,
                eps=self._eps,
            )
        pop_var = max(0.0, self._m2 / self._count)
        sample_var = max(0.0, self._m2 / (self._count - 1)) if self._count > 1 else 0.0
        stable_std = math.sqrt(pop_var + self._eps)
        is_const = (
            self._min_val is not None
            and self._max_val is not None
            and (self._max_val - self._min_val) == 0.0
        )
        return WelfordStats(
            count=self._count,
            mean=self._mean,
            population_variance=pop_var,
            sample_variance=sample_var,
            stable_std=stable_std,
            is_constant_series=is_const,
            eps=self._eps,
        )


def wilson_interval(successes: int, trials: int, z: float = 1.959963984540054) -> tuple[float, float] | None:
    """Compute Wilson score confidence interval safely for any trials >= 0."""
    if trials <= 0:
        return None
    p = max(0.0, min(1.0, successes / trials))
    z2 = z * z
    denom = 1.0 + z2 / trials
    center = (p + z2 / (2.0 * trials)) / denom
    half_width = (z * math.sqrt((p * (1.0 - p) + z2 / (4.0 * trials)) / trials)) / denom
    lower = max(0.0, center - half_width)
    upper = min(1.0, center + half_width)
    return lower, upper


class _CohortAccumulator:
    """Mutable per-experiment counters during a single streaming aggregation pass."""

    def __init__(self, experiment_id: str, welford_eps: float) -> None:
        self.experiment_id = experiment_id
        self.deliveries = 0
        self.clicks = 0
        self.unsubscribes = 0
        self.complaints = 0
        self.future_leaked = 0
        self.causal_anomalies = 0
        self.fatigue = OnlineWelfordAccumulator(eps=welford_eps)


def aggregate_point_in_time_stream(
    events: Iterable[PushEvent],
    *,
    evaluation_cutoff_ts: float,
    welford_eps: float = 1e-12,
    known_experiments: Iterable[str] = (),
) -> StreamAggregationResult:
    """Aggregate push guardrail events strictly up to evaluation_cutoff_ts.

    Handles:
    -  (future time leakage): rejects events with event_ts > evaluation_cutoff_ts
      or delivery_ts > evaluation_cutoff_ts, and flags feedback events preceding delivery_ts.
    -  (Welford variance): computes numerically stable variance of fatigue_score.
    -  (empty positive / zero denominator): explicitly classifies EMPTY_DELIVERY,
      ZERO_POSITIVE_EVENTS, and ZERO_ENGAGEMENT without 0/0 division errors.
    """
    if not math.isfinite(evaluation_cutoff_ts):
        raise GuardrailValidationError(f"evaluation_cutoff_ts must be finite, got {evaluation_cutoff_ts}")

    buckets: dict[str, _CohortAccumulator] = {}
    for exp_id in known_experiments:
        if exp_id not in buckets:
            buckets[exp_id] = _CohortAccumulator(exp_id, welford_eps)

    seen_ids: set[str] = set()
    total_seen = 0
    total_valid = 0
    total_leaked = 0
    total_causal = 0

    for event in events:
        event.validate()
        if event.event_id in seen_ids:
            continue
        seen_ids.add(event.event_id)
        total_seen += 1

        acc = buckets.get(event.experiment_id)
        if acc is None:
            acc = _CohortAccumulator(event.experiment_id, welford_eps)
            buckets[event.experiment_id] = acc

        # Point-in-time boundary guard: block post-cutoff future events.
        if event.event_ts > evaluation_cutoff_ts or event.delivery_ts > evaluation_cutoff_ts:
            acc.future_leaked += 1
            total_leaked += 1
            continue

        # Causal boundary guard: user reaction cannot precede push delivery.
        if event.event_ts < event.delivery_ts:
            acc.causal_anomalies += 1
            total_causal += 1
            continue

        total_valid += 1
        if event.event_type == "delivery":
            acc.deliveries += 1
        elif event.event_type == "click":
            acc.clicks += 1
        elif event.event_type == "unsubscribe":
            acc.unsubscribes += 1
        elif event.event_type == "complaint":
            acc.complaints += 1

        if event.fatigue_score is not None:
            acc.fatigue.update(event.fatigue_score)

    cohorts: dict[str, CohortGuardrailMetrics] = {}
    for exp_id, acc in sorted(buckets.items()):
        cohorts[exp_id] = _build_cohort_metrics(acc, evaluation_cutoff_ts)

    return StreamAggregationResult(
        cutoff_ts=evaluation_cutoff_ts,
        total_events_seen=total_seen,
        total_valid_events=total_valid,
        total_future_leaked=total_leaked,
        total_causal_anomalies=total_causal,
        cohorts=cohorts,
    )


def _build_cohort_metrics(
    acc: _CohortAccumulator,
    cutoff_ts: float,
) -> CohortGuardrailMetrics:
    """Safely convert cohort counts into rates, Wilson intervals, and status codes."""
    fatigue_stats = acc.fatigue.finalize()

    if acc.deliveries <= 0:
        return CohortGuardrailMetrics(
            experiment_id=acc.experiment_id,
            cutoff_ts=cutoff_ts,
            deliveries=0,
            clicks=acc.clicks,
            unsubscribes=acc.unsubscribes,
            complaints=acc.complaints,
            unsub_rate=None,
            complaint_rate=None,
            ctr=None,
            unsub_per_click=None,
            unsub_wilson_lower=None,
            unsub_wilson_upper=None,
            complaint_wilson_upper=None,
            fatigue_stats=fatigue_stats,
            status_code="EMPTY_DELIVERY",
            future_leaked_events=acc.future_leaked,
            causal_order_anomalies=acc.causal_anomalies,
        )

    unsub_rate = acc.unsubscribes / acc.deliveries
    complaint_rate = acc.complaints / acc.deliveries
    ctr = acc.clicks / acc.deliveries
    unsub_per_click = (acc.unsubscribes / acc.clicks) if acc.clicks > 0 else None

    unsub_ci = wilson_interval(acc.unsubscribes, acc.deliveries)
    complaint_ci = wilson_interval(acc.complaints, acc.deliveries)

    if acc.unsubscribes == 0 and acc.complaints == 0 and acc.clicks == 0:
        status_code = "ZERO_ENGAGEMENT_AND_ZERO_POSITIVE"
    elif acc.unsubscribes == 0 and acc.complaints == 0:
        status_code = "ZERO_POSITIVE_EVENTS"
    elif acc.clicks == 0:
        status_code = "ZERO_ENGAGEMENT"
    else:
        status_code = "OK"

    return CohortGuardrailMetrics(
        experiment_id=acc.experiment_id,
        cutoff_ts=cutoff_ts,
        deliveries=acc.deliveries,
        clicks=acc.clicks,
        unsubscribes=acc.unsubscribes,
        complaints=acc.complaints,
        unsub_rate=unsub_rate,
        complaint_rate=complaint_rate,
        ctr=ctr,
        unsub_per_click=unsub_per_click,
        unsub_wilson_lower=unsub_ci[0] if unsub_ci else None,
        unsub_wilson_upper=unsub_ci[1] if unsub_ci else None,
        complaint_wilson_upper=complaint_ci[1] if complaint_ci else None,
        fatigue_stats=fatigue_stats,
        status_code=status_code,
        future_leaked_events=acc.future_leaked,
        causal_order_anomalies=acc.causal_anomalies,
    )
