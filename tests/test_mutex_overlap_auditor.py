"""Unit tests for M2 mutex_overlap_auditor ( priority conflict &  half-open ranges)."""

from __future__ import annotations

import unittest

from push_ab_governor.core.mutex_wal_db import InvalidSlotRangeError, SlotOverlapError
from push_ab_governor.mutex_overlap_auditor.contracts import SlotClaim
from push_ab_governor.mutex_overlap_auditor.service import MutexOverlapAuditorService
from push_ab_governor.slot_budget_allocator.contracts import AllocationSnapshot, SlotBand


class TestMutexOverlapAuditor(unittest.TestCase):
    def setUp(self) -> None:
        self.auditor = MutexOverlapAuditorService()

    def test_adjacent_half_open_intervals_have_zero_overlap(self) -> None:
        """Adjacent half-open bands [500, 3500), [3500, 6500), [6500, 10000) share zero slots."""
        claims = [
            SlotClaim(experiment_id="exp_a", channel="app_push", low=500, high=3500, priority_rank=10, created_seq=1),
            SlotClaim(experiment_id="exp_b", channel="app_push", low=3500, high=6500, priority_rank=20, created_seq=2),
            SlotClaim(experiment_id="exp_c", channel="app_push", low=6500, high=10000, priority_rank=30, created_seq=3),
        ]
        summary = self.auditor.audit_claims(
            domain_id="mutex_adj",
            claims=claims,
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
            strict_reject=True,
        )
        self.assertTrue(summary.overlap_free)
        self.assertEqual(summary.covered_slots, 9500)
        self.assertEqual(summary.free_gaps, ())
        self.assertEqual(len(summary.conflicts), 0)

    def test_priority_arbitration_is_order_invariant(self) -> None:
        """Shuffling/reversing overlapping rule order yields identical winners and conflicts."""
        claims = [
            SlotClaim(experiment_id="exp_core", channel="app_push", low=1000, high=4000, priority_rank=10, created_seq=1),
            SlotClaim(experiment_id="exp_challenger", channel="app_push", low=3000, high=6000, priority_rank=25, created_seq=2),
            SlotClaim(experiment_id="exp_tail", channel="app_push", low=4000, high=7000, priority_rank=30, created_seq=3),
        ]
        fwd = self.auditor.audit_claims(
            domain_id="mutex_prio",
            claims=claims,
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
        )
        rev = self.auditor.audit_claims(
            domain_id="mutex_prio",
            claims=list(reversed(claims)),
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
        )
        rotated = self.auditor.audit_claims(
            domain_id="mutex_prio",
            claims=[claims[1], claims[2], claims[0]],
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
        )
        expected_accepted = ["exp_core", "exp_tail"]
        expected_rejected = ["exp_challenger"]
        for res in (fwd, rev, rotated):
            self.assertEqual([c.experiment_id for c in res.accepted_claims], expected_accepted)
            self.assertEqual([c.experiment_id for c in res.rejected_claims], expected_rejected)
            self.assertEqual(len(res.conflicts), 1)
            self.assertEqual(res.conflicts[0].winner_id, "exp_core")
            self.assertEqual(res.conflicts[0].overlap_slots, 1000)

    def test_holdout_intrusion_is_rejected_even_with_top_priority(self) -> None:
        """Claims overlapping the holdout band [0, 500) are rejected with HOLDOUT_INTRUSION."""
        claims = [
            SlotClaim(experiment_id="exp_intruder", channel="app_push", low=400, high=1200, priority_rank=1, created_seq=1),
            SlotClaim(experiment_id="exp_valid", channel="app_push", low=500, high=2500, priority_rank=50, created_seq=2),
        ]
        summary = self.auditor.audit_claims(
            domain_id="mutex_holdout",
            claims=claims,
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
        )
        self.assertFalse(summary.overlap_free)
        self.assertEqual([c.experiment_id for c in summary.accepted_claims], ["exp_valid"])
        self.assertEqual(summary.conflicts[0].reason_code, "HOLDOUT_INTRUSION")
        self.assertEqual(summary.conflicts[0].overlap_low, 400)
        self.assertEqual(summary.conflicts[0].overlap_high, 500)

    def test_strict_reject_raises_slot_overlap_error(self) -> None:
        """strict_reject=True raises SlotOverlapError when any collision exists."""
        claims = [
            SlotClaim(experiment_id="exp_1", channel="app_push", low=500, high=2000, priority_rank=10),
            SlotClaim(experiment_id="exp_2", channel="app_push", low=1999, high=3000, priority_rank=20),
        ]
        with self.assertRaises(SlotOverlapError) as ctx:
            self.auditor.audit_claims(
                domain_id="mutex_strict",
                claims=claims,
                total_slots=10000,
                holdout_low=0,
                holdout_high=500,
                strict_reject=True,
            )
        self.assertEqual(ctx.exception.error_code, "MUTEX_SLOT_OVERLAP")

    def test_snapshot_exact_partition_accounts_for_reclaimed_gaps(self) -> None:
        """Frozen reclaimed bands appear in free_gaps and reconstruct exact total_slots."""
        snapshot = AllocationSnapshot(
            domain_id="mutex_snap",
            plan_version=2,
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
            bands=(
                SlotBand("exp_a", "app_push", 10, 500, 3500, 3.0, status="ACTIVE"),
                SlotBand("exp_frozen", "app_push", 20, 3500, 6500, 3.0, status="FROZEN_RECLAIMED"),
                SlotBand("exp_c", "app_push", 30, 6500, 10000, 3.5, status="ACTIVE"),
            ),
            plan_digest="digest_v2",
            updated_at=1733300000.0,
        )
        partition = self.auditor.verify_exact_partition(snapshot)
        self.assertTrue(partition["exact_partition"])
        self.assertEqual(partition["covered_slots"], 6500)
        self.assertEqual(partition["free_gap_slots"], 3000)
        self.assertEqual(partition["reconstructed_total"], 10000)

    def test_malformed_interval_and_raw_conflict_diagnostics(self) -> None:
        """Inverted or out-of-bounds intervals fail validation; raw diagnostics list all collisions."""
        with self.assertRaises(InvalidSlotRangeError):
            self.auditor.audit_claims(
                domain_id="mutex_bad",
                claims=[SlotClaim("bad", "app_push", low=2000, high=2000, priority_rank=10)],
                total_slots=10000,
                holdout_low=0,
                holdout_high=500,
            )
        raw = self.auditor.inspect_raw_conflicts(
            claims=[
                SlotClaim("a", "app_push", low=500, high=2500, priority_rank=10),
                SlotClaim("b", "app_push", low=2000, high=4000, priority_rank=20),
                SlotClaim("c", "app_push", low=2200, high=2400, priority_rank=30),
            ],
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
        )
        self.assertEqual(len(raw), 3)


if __name__ == "__main__":
    unittest.main()
