"""Unit tests for M6 traffic_freeze_switch (circuit-breaker FSM, slot reclamation & WAL audit)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from push_ab_governor.core.mutex_wal_db import FreezeStateError, MutexWalStore
from push_ab_governor.slot_budget_allocator.contracts import SlotDemand
from push_ab_governor.slot_budget_allocator.service import SlotBudgetAllocatorService
from push_ab_governor.traffic_freeze_switch.service import TrafficFreezeSwitchService
from push_ab_governor.tripwire_evaluator.contracts import TripwireDecision


def _make_decision(
    experiment_id: str,
    *,
    should_freeze: bool = True,
    verdict: str = "BREACH_FREEZE",
    reason_code: str = "UNSUB_HARD_CAP_BREACH",
) -> TripwireDecision:
    return TripwireDecision(
        experiment_id=experiment_id,
        baseline_id="holdout_baseline",
        verdict=verdict,
        should_freeze=should_freeze,
        severity="HIGH" if should_freeze else "OK",
        reason_code=reason_code,
        trigger_metric="unsub_rate" if should_freeze else "none",
        z_score=4.2 if should_freeze else 0.1,
        p_value=0.0001 if should_freeze else 0.45,
        treatment_deliveries=400,
        baseline_deliveries=400,
        unsub_test=None,
        complaint_test=None,
        recommended_action="FREEZE_AND_RECLAIM_SLOTS" if should_freeze else "KEEP_ACTIVE",
    )


class TestTrafficFreezeSwitch(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.store = MutexWalStore(Path(self._tmpdir.name) / "freeze.sqlite3")
        self.allocator = SlotBudgetAllocatorService(self.store)
        self.freezer = TrafficFreezeSwitchService(
            self.store,
            self.allocator,
            fallback_strategy="baseline_digest_push",
        )
        self.domain_id = "push_freeze_dom"
        self.allocator.commit_plan(
            domain_id=self.domain_id,
            demands=[
                SlotDemand("exp_safe", "app_push", weight=3.0, priority_rank=10),
                SlotDemand("exp_offender", "app_push", weight=2.0, priority_rank=20),
            ],
            expected_version=0,
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
        )

    def tearDown(self) -> None:
        self.store.close()
        self._tmpdir.cleanup()

    def test_execute_freeze_reclaims_slots_and_changes_digests(self) -> None:
        """Freezing a breaching experiment reclaims exact slots and updates plan & freeze digests."""
        before_digest = self.freezer.current_freeze_digest(self.domain_id)
        order = self.freezer.execute_freeze(
            domain_id=self.domain_id,
            decision=_make_decision("exp_offender"),
        )
        self.assertEqual(order.new_state, "FROZEN")
        self.assertEqual(order.reclaimed_slots, 3800)
        self.assertFalse(order.idempotent_replay)
        self.assertEqual(order.new_plan_version, 2)
        self.assertNotEqual(order.freeze_digest, before_digest)
        self.assertIn("exp_offender", self.freezer.blocked_experiments(self.domain_id))

        snap = self.allocator.load_snapshot(self.domain_id)
        assert snap is not None
        self.assertEqual(snap.free_slots, 3800)
        self.assertTrue(snap.is_conserved)

    def test_idempotent_duplicate_freeze_returns_replay_receipt(self) -> None:
        """Re-freezing an already FROZEN experiment succeeds idempotently with zero extra reclamation."""
        first = self.freezer.execute_freeze(domain_id=self.domain_id, decision=_make_decision("exp_offender"))
        second = self.freezer.execute_freeze(domain_id=self.domain_id, decision=_make_decision("exp_offender"))
        self.assertTrue(second.idempotent_replay)
        self.assertEqual(second.reclaimed_slots, 0)
        self.assertEqual(second.ticket_id, first.ticket_id)

    def test_refuses_freeze_on_pass_verdict_without_override(self) -> None:
        """Non-breaching PASS decision is rejected unless force_override=True."""
        pass_dec = _make_decision("exp_safe", should_freeze=False, verdict="PASS", reason_code="WITHIN_GUARDRAIL_BOUNDS")
        with self.assertRaises(FreezeStateError):
            self.freezer.execute_freeze(domain_id=self.domain_id, decision=pass_dec)

    def test_legal_fsm_lifecycle_frozen_to_cooldown_to_released_to_active(self) -> None:
        """Circuit breaker allows FROZEN -> COOLDOWN -> RELEASED -> ACTIVE lifecycle with audit trail."""
        self.freezer.execute_freeze(domain_id=self.domain_id, decision=_make_decision("exp_offender"))
        c = self.freezer.transition_state(
            domain_id=self.domain_id,
            experiment_id="exp_offender",
            target_state="COOLDOWN",
            reason_code="ENTER_COOLDOWN_WINDOW",
        )
        self.assertEqual(c.state, "COOLDOWN")
        r = self.freezer.transition_state(
            domain_id=self.domain_id,
            experiment_id="exp_offender",
            target_state="RELEASED",
            reason_code="COOLDOWN_EXPIRED",
        )
        self.assertEqual(r.state, "RELEASED")
        self.assertNotIn("exp_offender", self.freezer.blocked_experiments(self.domain_id))
        a = self.freezer.transition_state(
            domain_id=self.domain_id,
            experiment_id="exp_offender",
            target_state="ACTIVE",
            reason_code="REENABLED_AFTER_FIX",
        )
        self.assertEqual(a.state, "ACTIVE")
        history = self.freezer.audit_history(self.domain_id)
        self.assertEqual([ev.to_state for ev in history], ["FROZEN", "COOLDOWN", "RELEASED", "ACTIVE"])

    def test_illegal_fsm_jump_rejected(self) -> None:
        """Jumping directly from FROZEN to ACTIVE or ACTIVE to RELEASED raises FreezeStateError."""
        self.freezer.execute_freeze(domain_id=self.domain_id, decision=_make_decision("exp_offender"))
        with self.assertRaises(FreezeStateError):
            self.freezer.transition_state(
                domain_id=self.domain_id,
                experiment_id="exp_offender",
                target_state="ACTIVE",
            )
        with self.assertRaises(FreezeStateError):
            self.freezer.transition_state(
                domain_id=self.domain_id,
                experiment_id="exp_safe",
                target_state="RELEASED",
            )

    def test_audit_history_persists_ticket_ids_and_reclaimed_counts(self) -> None:
        """Freeze audit log stores immutable ticket IDs and reclaimed slot counts in SQLite WAL."""
        order = self.freezer.execute_freeze(domain_id=self.domain_id, decision=_make_decision("exp_offender"))
        events = self.freezer.audit_history(self.domain_id)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].ticket_id, order.ticket_id)
        self.assertEqual(events[0].reclaimed_slots, 3800)
        self.assertEqual(events[0].from_state, "ACTIVE")
        self.assertEqual(events[0].to_state, "FROZEN")


if __name__ == "__main__":
    unittest.main()
