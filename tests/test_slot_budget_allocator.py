"""Unit tests for M1 slot_budget_allocator ( conservation &  optimistic locking)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from push_ab_governor.core.mutex_wal_db import (
    InvalidSlotRangeError,
    MutexWalStore,
    OptimisticLockError,
)
from push_ab_governor.slot_budget_allocator.contracts import SlotDemand
from push_ab_governor.slot_budget_allocator.service import SlotBudgetAllocatorService


class TestSlotBudgetAllocator(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "allocator.sqlite3"
        self.store = MutexWalStore(self.db_path)
        self.service = SlotBudgetAllocatorService(self.store)

    def tearDown(self) -> None:
        self.store.close()
        self._tmpdir.cleanup()

    def test_hamilton_largest_remainder_exact_conservation(self) -> None:
        """Fractional weights over 9,500 assignable slots conserve exact sum."""
        demands = [
            SlotDemand(experiment_id=f"exp_prime_{i}", channel="app_push", weight=1.0, priority_rank=10 + i)
            for i in range(7)
        ]
        snap = self.service.commit_plan(
            domain_id="push_mutex_main",
            demands=demands,
            expected_version=0,
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
        )
        # 9500 / 7 = 1357 remainder 1 -> one experiment gets 1358, six get 1357
        counts = [b.slot_count for b in snap.bands]
        self.assertEqual(sum(counts), 9500)
        self.assertEqual(sorted(counts), [1357, 1357, 1357, 1357, 1357, 1357, 1358])
        self.assertEqual(snap.allocated_slots + snap.holdout_slots + snap.free_slots, 10000)
        self.assertTrue(snap.is_conserved)
        self.assertEqual(snap.remainder_adjustments["exp_prime_0"], 1)

    def test_optimistic_lock_rejects_stale_version(self) -> None:
        """Stale expected_version fails with OptimisticLockError and leaves WAL untouched."""
        demands_v1 = [
            SlotDemand(experiment_id="exp_a", channel="app_push", weight=3.0, priority_rank=10),
            SlotDemand(experiment_id="exp_b", channel="app_push", weight=2.0, priority_rank=20),
        ]
        snap_v1 = self.service.commit_plan(
            domain_id="push_mutex_lock",
            demands=demands_v1,
            expected_version=0,
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
        )
        self.assertEqual(snap_v1.plan_version, 1)

        stale_demands = [
            SlotDemand(experiment_id="exp_stale", channel="app_push", weight=1.0, priority_rank=5),
        ]
        with self.assertRaises(OptimisticLockError) as ctx:
            self.service.commit_plan(
                domain_id="push_mutex_lock",
                demands=stale_demands,
                expected_version=0,
                total_slots=10000,
                holdout_low=0,
                holdout_high=500,
            )
        self.assertEqual(ctx.exception.error_code, "OPTIMISTIC_LOCK_CONFLICT")
        persisted = self.service.load_snapshot("push_mutex_lock")
        assert persisted is not None
        self.assertEqual(persisted.plan_version, 1)
        self.assertEqual({b.experiment_id for b in persisted.bands}, {"exp_a", "exp_b"})

    def test_wal_persistence_and_version_upgrade(self) -> None:
        """Verify WAL journal mode and monotonic plan_version upgrade with digest change."""
        self.assertEqual(self.store.journal_mode(), "wal")
        v1 = self.service.commit_plan(
            domain_id="push_wal_domain",
            demands=[
                SlotDemand(experiment_id="exp_x", channel="app_push", weight=1.0, priority_rank=10),
                SlotDemand(experiment_id="exp_y", channel="app_push", weight=1.0, priority_rank=20),
            ],
            expected_version=0,
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
        )
        v2 = self.service.commit_plan(
            domain_id="push_wal_domain",
            demands=[
                SlotDemand(experiment_id="exp_x", channel="app_push", weight=2.0, priority_rank=10),
                SlotDemand(experiment_id="exp_y", channel="app_push", weight=1.0, priority_rank=20),
            ],
            expected_version=v1.plan_version,
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
        )
        self.assertEqual(v2.plan_version, 2)
        self.assertNotEqual(v1.plan_digest, v2.plan_digest)
        reloaded = self.service.load_snapshot("push_wal_domain")
        assert reloaded is not None
        self.assertEqual(reloaded.plan_digest, v2.plan_digest)

    def test_min_and_max_slot_bounds_waterfilling(self) -> None:
        """Ensure upper max_slots caps redistribute remaining budget cleanly without drift."""
        demands = [
            SlotDemand(experiment_id="exp_capped", channel="app_push", weight=9.0, priority_rank=10, min_slots=100, max_slots=1500),
            SlotDemand(experiment_id="exp_flex_1", channel="app_push", weight=1.0, priority_rank=20, min_slots=200),
            SlotDemand(experiment_id="exp_flex_2", channel="app_push", weight=2.0, priority_rank=30, min_slots=200),
        ]
        snap = self.service.commit_plan(
            domain_id="push_caps",
            demands=demands,
            expected_version=0,
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
        )
        by_id = {b.experiment_id: b.slot_count for b in snap.bands}
        self.assertEqual(by_id["exp_capped"], 1500)
        self.assertEqual(sum(by_id.values()), 9500)
        self.assertGreaterEqual(by_id["exp_flex_2"], by_id["exp_flex_1"])

    def test_reclaim_experiment_slots_updates_free_pool_and_version(self) -> None:
        """Reclaiming a frozen experiment returns exact slots to free pool and bumps version."""
        snap = self.service.commit_plan(
            domain_id="push_reclaim",
            demands=[
                SlotDemand(experiment_id="exp_keep", channel="app_push", weight=3.0, priority_rank=10),
                SlotDemand(experiment_id="exp_drop", channel="app_push", weight=1.0, priority_rank=20),
            ],
            expected_version=0,
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
        )
        drop_slots = next(b.slot_count for b in snap.bands if b.experiment_id == "exp_drop")
        receipt = self.service.reclaim_experiment_slots(
            domain_id="push_reclaim",
            experiment_id="exp_drop",
            expected_version=snap.plan_version,
        )
        self.assertEqual(receipt.reclaimed_slots, drop_slots)
        self.assertEqual(receipt.new_version, 2)
        self.assertEqual(receipt.remaining_free_slots, drop_slots)
        after = self.service.load_snapshot("push_reclaim")
        assert after is not None
        self.assertTrue(after.is_conserved)
        self.assertEqual(after.free_slots, drop_slots)

    def test_invalid_demands_and_min_overflow_rejected(self) -> None:
        """Duplicate IDs or min_slots sum exceeding assignable budget raise InvalidSlotRangeError."""
        with self.assertRaises(InvalidSlotRangeError):
            self.service.commit_plan(
                domain_id="push_bad",
                demands=[
                    SlotDemand(experiment_id="dup", channel="app_push", weight=1.0),
                    SlotDemand(experiment_id="dup", channel="app_push", weight=1.0),
                ],
                expected_version=0,
            )
        with self.assertRaises(InvalidSlotRangeError):
            self.service.commit_plan(
                domain_id="push_bad_min",
                demands=[
                    SlotDemand(experiment_id="a", channel="app_push", weight=1.0, min_slots=6000),
                    SlotDemand(experiment_id="b", channel="app_push", weight=1.0, min_slots=4000),
                ],
                expected_version=0,
                total_slots=10000,
                holdout_low=0,
                holdout_high=500,
            )


if __name__ == "__main__":
    unittest.main()
