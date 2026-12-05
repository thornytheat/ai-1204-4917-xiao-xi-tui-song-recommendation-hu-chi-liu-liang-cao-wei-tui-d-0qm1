"""Unit tests for M5 tripwire_evaluator (statistical Z-test & guardrail circuit-breaker verdicts)."""

from __future__ import annotations

import unittest

from push_ab_governor.tripwire_evaluator.contracts import GuardrailThresholds
from push_ab_governor.tripwire_evaluator.service import TripwireEvaluatorService
from push_ab_governor.unsub_guardrail_agg.contracts import (
    CohortGuardrailMetrics,
    StreamAggregationResult,
    WelfordStats,
)


def _cohort(
    exp_id: str,
    deliveries: int,
    unsubscribes: int,
    complaints: int,
    clicks: int = 20,
) -> CohortGuardrailMetrics:
    unsub_rate = (unsubscribes / deliveries) if deliveries > 0 else None
    comp_rate = (complaints / deliveries) if deliveries > 0 else None
    ctr = (clicks / deliveries) if deliveries > 0 else None
    return CohortGuardrailMetrics(
        experiment_id=exp_id,
        cutoff_ts=1733300000.0,
        deliveries=deliveries,
        clicks=clicks,
        unsubscribes=unsubscribes,
        complaints=complaints,
        unsub_rate=unsub_rate,
        complaint_rate=comp_rate,
        ctr=ctr,
        unsub_per_click=(unsubscribes / clicks) if clicks > 0 else None,
        unsub_wilson_lower=0.0,
        unsub_wilson_upper=0.05,
        complaint_wilson_upper=0.02,
        fatigue_stats=WelfordStats(deliveries, 2.0, 0.1, 0.1, 0.316, False),
        status_code="OK" if deliveries > 0 else "EMPTY_DELIVERY",
        future_leaked_events=0,
        causal_order_anomalies=0,
    )


class TestTripwireEvaluator(unittest.TestCase):
    def setUp(self) -> None:
        self.thresholds = GuardrailThresholds(
            max_unsub_rate=0.015,
            max_complaint_rate=0.004,
            max_unsub_abs_lift=0.006,
            max_complaint_abs_lift=0.002,
            alpha=0.05,
            min_deliveries=200,
            watch_ratio=0.8,
        )
        self.service = TripwireEvaluatorService(self.thresholds)

    def test_unsub_rate_breach_triggers_freeze(self) -> None:
        """Significant unsubscribe surge exceeding cap produces BREACH_FREEZE verdict."""
        base = _cohort("holdout_baseline", 500, 2, 0)
        treat = _cohort("exp_aggressive", 500, 18, 0)
        dec = self.service.evaluate_pair(treatment=treat, baseline=base)
        self.assertEqual(dec.verdict, "BREACH_FREEZE")
        self.assertTrue(dec.should_freeze)
        self.assertEqual(dec.trigger_metric, "unsub_rate")
        self.assertLess(dec.p_value, 0.01)
        self.assertGreater(dec.z_score, 3.0)

    def test_complaint_rate_breach_triggers_critical_freeze(self) -> None:
        """Complaint spike beyond cap triggers CRITICAL freeze even when unsub_rate is healthy."""
        base = _cohort("holdout_baseline", 500, 2, 0)
        treat = _cohort("exp_noisy", 500, 3, 5)
        dec = self.service.evaluate_pair(treatment=treat, baseline=base)
        self.assertEqual(dec.verdict, "BREACH_FREEZE")
        self.assertTrue(dec.should_freeze)
        self.assertEqual(dec.severity, "CRITICAL")
        self.assertEqual(dec.trigger_metric, "complaint_rate")

    def test_dual_breach_reports_combined_reason_code(self) -> None:
        """Simultaneous unsubscribe and complaint breaches report DUAL_UNSUB_AND_COMPLAINT_BREACH."""
        base = _cohort("holdout_baseline", 400, 1, 0)
        treat = _cohort("exp_toxic", 400, 16, 4)
        dec = self.service.evaluate_pair(treatment=treat, baseline=base)
        self.assertEqual(dec.verdict, "BREACH_FREEZE")
        self.assertEqual(dec.reason_code, "DUAL_UNSUB_AND_COMPLAINT_BREACH")
        self.assertEqual(dec.severity, "CRITICAL")

    def test_insufficient_sample_prevents_false_positive_freeze(self) -> None:
        """Cohorts below min_deliveries return INSUFFICIENT_SAMPLE without freezing."""
        base = _cohort("holdout_baseline", 300, 1, 0)
        tiny = _cohort("exp_coldstart", 50, 5, 2)
        dec = self.service.evaluate_pair(treatment=tiny, baseline=base)
        self.assertEqual(dec.verdict, "INSUFFICIENT_SAMPLE")
        self.assertFalse(dec.should_freeze)
        self.assertEqual(dec.reason_code, "BELOW_MIN_DELIVERY_GATE")

    def test_watch_band_near_ceiling_warns_without_freeze(self) -> None:
        """Unsubscribe rate in [80%, 100%) of ceiling without lift breach emits WATCH verdict."""
        base = _cohort("holdout_baseline", 500, 5, 0)
        watch = _cohort("exp_borderline", 500, 6, 0)  # 0.012 == 0.8 * 0.015, abs_lift=0.002 < 0.006
        dec = self.service.evaluate_pair(treatment=watch, baseline=base)
        self.assertEqual(dec.verdict, "WATCH")
        self.assertFalse(dec.should_freeze)
        self.assertEqual(dec.severity, "WARN")

    def test_zero_event_pooled_variance_and_stream_batch_eval(self) -> None:
        """Zero unsubscribes/complaints in both cohorts yield PASS with p_value=1.0 cleanly."""
        stream = StreamAggregationResult(
            cutoff_ts=1733300000.0,
            total_events_seen=1200,
            total_valid_events=1200,
            total_future_leaked=0,
            total_causal_anomalies=0,
            cohorts={
                "holdout_baseline": _cohort("holdout_baseline", 400, 0, 0),
                "exp_clean": _cohort("exp_clean", 400, 0, 0),
                "exp_bad": _cohort("exp_bad", 400, 14, 0),
            },
        )
        decisions = self.service.evaluate_stream(stream, baseline_id="holdout_baseline")
        self.assertEqual(decisions["exp_clean"].verdict, "PASS")
        self.assertEqual(decisions["exp_clean"].p_value, 1.0)
        breached = self.service.breached_experiments(decisions)
        self.assertEqual([d.experiment_id for d in breached], ["exp_bad"])


if __name__ == "__main__":
    unittest.main()
