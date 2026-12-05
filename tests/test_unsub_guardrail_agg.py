"""Unit tests for M4 unsub_guardrail_agg ( Welford,  PIT anti-leak,  zero-positive)."""

from __future__ import annotations

import math
import unittest

from push_ab_governor.core.mutex_wal_db import GuardrailValidationError
from push_ab_governor.unsub_guardrail_agg.contracts import PushEvent
from push_ab_governor.unsub_guardrail_agg.service import UnsubGuardrailAggService


class TestUnsubGuardrailAgg(unittest.TestCase):
    def setUp(self) -> None:
        self.service = UnsubGuardrailAggService(default_welford_eps=1e-12)

    def test_future_unsubscribe_leakage_excluded(self) -> None:
        """Mutating or adding events after evaluation_cutoff_ts never alters historical metrics."""
        cutoff = 1733300000.0
        historical = [
            PushEvent("e1", "exp_a", "u1", "delivery", cutoff - 500, cutoff - 500, 2.0),
            PushEvent("e2", "exp_a", "u2", "delivery", cutoff - 400, cutoff - 400, 3.0),
            PushEvent("e3", "exp_a", "u1", "unsubscribe", cutoff - 500, cutoff - 100, None),
        ]
        future_contaminated = historical + [
            PushEvent("e4_fut", "exp_a", "u2", "unsubscribe", cutoff - 400, cutoff + 1.0, None),
            PushEvent("e5_fut", "exp_a", "u2", "complaint", cutoff - 400, cutoff + 120.0, None),
            PushEvent("e6_fut_del", "exp_a", "u3", "delivery", cutoff + 10.0, cutoff + 10.0, 99.0),
        ]
        res_clean = self.service.aggregate_events(historical, evaluation_cutoff_ts=cutoff)
        res_with_future = self.service.aggregate_events(future_contaminated, evaluation_cutoff_ts=cutoff)

        c_clean = res_clean.cohorts["exp_a"]
        c_future = res_with_future.cohorts["exp_a"]
        self.assertEqual(c_clean.deliveries, c_future.deliveries)
        self.assertEqual(c_clean.unsubscribes, c_future.unsubscribes)
        self.assertEqual(c_clean.complaints, c_future.complaints)
        self.assertEqual(c_clean.unsub_rate, c_future.unsub_rate)
        self.assertAlmostEqual(c_clean.fatigue_stats.mean, c_future.fatigue_stats.mean, places=12)
        self.assertEqual(c_future.future_leaked_events, 3)

    def test_welford_large_offset_and_constant_series(self) -> None:
        """Welford single-pass reducer avoids cancellation on 1e5+eps and div-by-zero on constants."""
        large_offset = [100000.0 + i * 1e-4 for i in range(1, 6)]
        stats_large, norm_large = self.service.summarize_fatigue_series(large_offset)
        # Exact population variance of [1e-4, 2e-4, 3e-4, 4e-4, 5e-4] is 2e-8.
        self.assertGreaterEqual(stats_large.population_variance, 0.0)
        self.assertAlmostEqual(stats_large.population_variance, 2e-8, places=14)
        self.assertFalse(stats_large.is_constant_series)
        self.assertTrue(all(math.isfinite(z) for z in norm_large))

        const_series = [100000.0] * 8
        stats_const, norm_const = self.service.summarize_fatigue_series(const_series)
        self.assertEqual(stats_const.population_variance, 0.0)
        self.assertTrue(stats_const.is_constant_series)
        self.assertGreater(stats_const.stable_std, 0.0)
        self.assertEqual(norm_const, [0.0] * 8)

    def test_empty_delivery_and_zero_positive_cohorts_safe(self) -> None:
        """Zero deliveries, zero clicks, and zero unsubscribes never raise 0/0 ZeroDivisionError."""
        cutoff = 1733300000.0
        events = [
            PushEvent("z1", "exp_zero_pos", "u1", "delivery", cutoff - 100, cutoff - 100, 1.0),
            PushEvent("z2", "exp_zero_pos", "u2", "delivery", cutoff - 90, cutoff - 90, 1.0),
            PushEvent("z3", "exp_zero_click", "u3", "delivery", cutoff - 80, cutoff - 80, 2.0),
            PushEvent("z4", "exp_zero_click", "u3", "unsubscribe", cutoff - 80, cutoff - 50, None),
        ]
        result = self.service.aggregate_events(
            events,
            evaluation_cutoff_ts=cutoff,
            known_experiments=["exp_empty", "exp_zero_pos", "exp_zero_click"],
        )
        empty = result.cohorts["exp_empty"]
        self.assertEqual(empty.status_code, "EMPTY_DELIVERY")
        self.assertIsNone(empty.unsub_rate)
        self.assertIsNone(empty.ctr)
        self.assertIsNone(empty.unsub_per_click)

        zero_pos = result.cohorts["exp_zero_pos"]
        self.assertEqual(zero_pos.status_code, "ZERO_ENGAGEMENT_AND_ZERO_POSITIVE")
        self.assertEqual(zero_pos.unsub_rate, 0.0)
        self.assertIsNone(zero_pos.unsub_per_click)
        assert zero_pos.unsub_wilson_upper is not None
        self.assertGreater(zero_pos.unsub_wilson_upper, 0.0)

        zero_click = result.cohorts["exp_zero_click"]
        self.assertEqual(zero_click.status_code, "ZERO_ENGAGEMENT")
        self.assertEqual(zero_click.unsub_rate, 1.0)
        self.assertIsNone(zero_click.unsub_per_click)

    def test_causal_order_anomaly_filtered(self) -> None:
        """Feedback events with event_ts < delivery_ts are excluded as causal anomalies."""
        cutoff = 1733300000.0
        events = [
            PushEvent("c1", "exp_c", "u1", "delivery", cutoff - 100, cutoff - 100, 1.0),
            PushEvent("c2", "exp_c", "u1", "unsubscribe", cutoff - 100, cutoff - 150, None),
        ]
        res = self.service.aggregate_events(events, evaluation_cutoff_ts=cutoff)
        cohort = res.cohorts["exp_c"]
        self.assertEqual(cohort.unsubscribes, 0)
        self.assertEqual(cohort.causal_order_anomalies, 1)

    def test_duplicate_event_ids_are_idempotently_deduplicated(self) -> None:
        """Duplicate event_id deliveries in a replayed stream are counted exactly once."""
        cutoff = 1733300000.0
        raw = [
            {"event_id": "dup_1", "experiment_id": "exp_d", "user_id": "u1", "event_type": "delivery", "delivery_ts": cutoff - 10, "event_ts": cutoff - 10, "fatigue_score": 2.0},
            {"event_id": "dup_1", "experiment_id": "exp_d", "user_id": "u1", "event_type": "delivery", "delivery_ts": cutoff - 10, "event_ts": cutoff - 10, "fatigue_score": 2.0},
        ]
        res = self.service.aggregate_raw_stream(raw, evaluation_cutoff_ts=cutoff)
        self.assertEqual(res.total_events_seen, 1)
        self.assertEqual(res.cohorts["exp_d"].deliveries, 1)

    def test_invalid_event_type_or_nan_score_rejected(self) -> None:
        """Unsupported event types or non-finite fatigue scores raise GuardrailValidationError."""
        with self.assertRaises(GuardrailValidationError):
            self.service.aggregate_events(
                [PushEvent("bad1", "exp_x", "u1", "impression", 100.0, 100.0, 1.0)],
                evaluation_cutoff_ts=200.0,
            )
        with self.assertRaises(GuardrailValidationError):
            self.service.aggregate_events(
                [PushEvent("bad2", "exp_x", "u1", "delivery", 100.0, 100.0, float("nan"))],
                evaluation_cutoff_ts=200.0,
            )


if __name__ == "__main__":
    unittest.main()
