"""Service facade for push guardrail streaming aggregation and normalization."""

from __future__ import annotations

from typing import Any, Iterable, Sequence

from push_ab_governor.unsub_guardrail_agg.contracts import (
    CohortGuardrailMetrics,
    PushEvent,
    StreamAggregationResult,
    WelfordStats,
)
from push_ab_governor.unsub_guardrail_agg.welford_stream import (
    OnlineWelfordAccumulator,
    aggregate_point_in_time_stream,
)


class UnsubGuardrailAggService:
    """Aggregates raw or structured push events into point-in-time cohort guardrail metrics."""

    def __init__(self, default_welford_eps: float = 1e-12) -> None:
        self._default_eps = default_welford_eps

    def parse_events(self, raw_records: Sequence[dict[str, Any]]) -> list[PushEvent]:
        """Convert JSON-deserialized dictionaries into validated PushEvent instances."""
        events: list[PushEvent] = []
        for idx, rec in enumerate(raw_records):
            fatigue_raw = rec.get("fatigue_score")
            event = PushEvent(
                event_id=str(rec.get("event_id") or f"evt_{idx:06d}"),
                experiment_id=str(rec["experiment_id"]),
                user_id=str(rec["user_id"]),
                event_type=str(rec["event_type"]),
                delivery_ts=float(rec["delivery_ts"]),
                event_ts=float(rec["event_ts"]),
                fatigue_score=float(fatigue_raw) if fatigue_raw is not None else None,
            )
            event.validate()
            events.append(event)
        return events

    def aggregate_events(
        self,
        events: Iterable[PushEvent],
        *,
        evaluation_cutoff_ts: float,
        welford_eps: float | None = None,
        known_experiments: Iterable[str] = (),
    ) -> StreamAggregationResult:
        """Run single-pass point-in-time aggregation over PushEvent objects."""
        eps = self._default_eps if welford_eps is None else welford_eps
        return aggregate_point_in_time_stream(
            events=events,
            evaluation_cutoff_ts=evaluation_cutoff_ts,
            welford_eps=eps,
            known_experiments=known_experiments,
        )

    def aggregate_raw_stream(
        self,
        raw_records: Sequence[dict[str, Any]],
        *,
        evaluation_cutoff_ts: float,
        welford_eps: float | None = None,
        known_experiments: Iterable[str] = (),
    ) -> StreamAggregationResult:
        """Parse and aggregate raw event dictionaries in one step."""
        parsed = self.parse_events(raw_records)
        return self.aggregate_events(
            parsed,
            evaluation_cutoff_ts=evaluation_cutoff_ts,
            welford_eps=welford_eps,
            known_experiments=known_experiments,
        )

    def summarize_fatigue_series(
        self,
        values: Sequence[float],
        *,
        welford_eps: float | None = None,
    ) -> tuple[WelfordStats, list[float]]:
        """Compute Welford stats and eps-stabilized z-scores for a numeric fatigue sequence."""
        eps = self._default_eps if welford_eps is None else welford_eps
        acc = OnlineWelfordAccumulator(eps=eps)
        for val in values:
            acc.update(float(val))
        stats = acc.finalize()
        normalized = [stats.normalize(float(val)) for val in values]
        return stats, normalized

    def extract_cohort(
        self,
        result: StreamAggregationResult,
        experiment_id: str,
    ) -> CohortGuardrailMetrics | None:
        """Retrieve one experiment's guardrail metrics from an aggregation result."""
        return result.cohorts.get(experiment_id)
