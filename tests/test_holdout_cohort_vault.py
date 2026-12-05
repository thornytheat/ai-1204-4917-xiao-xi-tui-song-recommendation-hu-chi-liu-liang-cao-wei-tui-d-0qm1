"""Unit tests for M3 holdout_cohort_vault ( stale cache invalidation & holdout isolation)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from push_ab_governor.core.mutex_wal_db import HoldoutViolationError, MutexWalStore
from push_ab_governor.holdout_cohort_vault.contracts import HoldoutPolicy
from push_ab_governor.holdout_cohort_vault.service import HoldoutCohortVaultService
from push_ab_governor.slot_budget_allocator.contracts import AllocationSnapshot, SlotBand


def _sample_snapshot(
    *,
    domain_id: str = "push_vault_dom",
    plan_version: int = 1,
    plan_digest: str = "digest_v1",
    exp_b_status: str = "ACTIVE",
) -> AllocationSnapshot:
    return AllocationSnapshot(
        domain_id=domain_id,
        plan_version=plan_version,
        total_slots=10000,
        holdout_low=0,
        holdout_high=500,
        bands=(
            SlotBand("exp_alpha", "app_push", 10, 500, 5000, 4.5, status="ACTIVE"),
            SlotBand("exp_beta", "app_push", 20, 5000, 10000, 5.0, status=exp_b_status),
        ),
        plan_digest=plan_digest,
        updated_at=1733300000.0,
    )


class TestHoldoutCohortVault(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.store = MutexWalStore(Path(self._tmpdir.name) / "vault.sqlite3")
        self.vault = HoldoutCohortVaultService(self.store)
        self.policy = HoldoutPolicy(
            domain_id="push_vault_dom",
            policy_version=1,
            holdout_low=0,
            holdout_high=500,
            salt="salt_vault_2026",
            baseline_strategy="baseline_digest_push",
        )
        self.vault.upsert_policy(self.policy, total_slots=10000)

    def tearDown(self) -> None:
        self.store.close()
        self._tmpdir.cleanup()

    def _find_user_for_target(
        self,
        snapshot: AllocationSnapshot,
        target: str,
        *,
        expect_holdout: bool = False,
    ) -> str:
        for idx in range(5000):
            uid = f"user_probe_{idx:05d}"
            res = self.vault.route_user(user_id=uid, snapshot=snapshot, freeze_digest="freeze_v0")
            if res.assigned_target == target and res.is_holdout == expect_holdout:
                return uid
        self.fail(f"failed to locate probe user for target={target}, holdout={expect_holdout}")

    def test_stale_cache_invalidated_on_policy_or_freeze_change(self) -> None:
        """Changing holdout salt, policy_version, or freeze_digest invalidates stale cache."""
        snap_v1 = _sample_snapshot(plan_version=1, plan_digest="plan_dig_1")
        beta_user = self._find_user_for_target(snap_v1, "exp_beta", expect_holdout=False)

        # Second call under unchanged digests hits WAL cache.
        cached_hit = self.vault.route_user(user_id=beta_user, snapshot=snap_v1, freeze_digest="freeze_v0")
        self.assertTrue(cached_hit.cache_hit)
        self.assertFalse(cached_hit.invalidated_stale_entry)
        self.assertEqual(cached_hit.assigned_target, "exp_beta")

        # Freeze exp_beta and bump slot snapshot digest -> cache MUST invalidate and reroute to baseline.
        snap_v2 = _sample_snapshot(plan_version=2, plan_digest="plan_dig_2", exp_b_status="FROZEN_RECLAIMED")
        after_freeze = self.vault.route_user(
            user_id=beta_user,
            snapshot=snap_v2,
            freeze_digest="freeze_v1_beta_frozen",
            frozen_experiments={"exp_beta"},
        )
        self.assertFalse(after_freeze.cache_hit)
        self.assertTrue(after_freeze.invalidated_stale_entry)
        self.assertEqual(after_freeze.assigned_target, "baseline_digest_push")
        self.assertNotEqual(after_freeze.cache_digest, cached_hit.cache_digest)

        # Updating holdout policy salt also forces invalidation even on same snapshot.
        self.vault.upsert_policy(
            HoldoutPolicy(
                domain_id="push_vault_dom",
                policy_version=2,
                holdout_low=0,
                holdout_high=500,
                salt="salt_vault_2027_rotated",
                baseline_strategy="baseline_digest_push",
            ),
            total_slots=10000,
        )
        after_salt = self.vault.route_user(
            user_id=beta_user,
            snapshot=snap_v2,
            freeze_digest="freeze_v1_beta_frozen",
            frozen_experiments={"exp_beta"},
        )
        self.assertFalse(after_salt.cache_hit)
        self.assertTrue(after_salt.invalidated_stale_entry)
        self.assertNotEqual(after_salt.cache_digest, after_freeze.cache_digest)

    def test_holdout_users_always_routed_to_baseline(self) -> None:
        """Users hashing into [0, 500) are strictly protected in the holdout cohort."""
        snap = _sample_snapshot()
        holdout_user = self._find_user_for_target(snap, "baseline_digest_push", expect_holdout=True)
        decision = self.vault.route_user(user_id=holdout_user, snapshot=snap, freeze_digest="freeze_v0")
        self.assertTrue(decision.is_holdout)
        self.assertGreaterEqual(decision.bucket_id, 0)
        self.assertLess(decision.bucket_id, 500)
        self.assertEqual(decision.assigned_target, "baseline_digest_push")

    def test_rejects_snapshot_intruding_into_holdout_band(self) -> None:
        """Active experiment band overlapping holdout raises HoldoutViolationError."""
        bad_snap = AllocationSnapshot(
            domain_id="push_vault_dom",
            plan_version=1,
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
            bands=(SlotBand("exp_bad", "app_push", 1, 250, 2000, 1.0, status="ACTIVE"),),
            plan_digest="bad_dig",
            updated_at=1733300000.0,
        )
        with self.assertRaises(HoldoutViolationError):
            self.vault.route_user(user_id="user_001", snapshot=bad_snap, freeze_digest="freeze_v0")

    def test_purge_stale_cache_restores_alignment(self) -> None:
        """Audit flags stale entries after upstream change; purge restores cache_aligned=True."""
        snap_v1 = _sample_snapshot(plan_version=1, plan_digest="dig_1")
        for idx in range(5):
            self.vault.route_user(user_id=f"u_batch_{idx}", snapshot=snap_v1, freeze_digest="f0")

        snap_v2 = _sample_snapshot(plan_version=2, plan_digest="dig_2")
        before_purge = self.vault.audit_cache_alignment(snapshot=snap_v2, freeze_digest="f1")
        self.assertFalse(before_purge.cache_aligned)
        self.assertEqual(before_purge.stale_entries, 5)

        deleted = self.vault.purge_stale_cache(snapshot=snap_v2, freeze_digest="f1")
        self.assertEqual(deleted, 5)
        after_purge = self.vault.audit_cache_alignment(snapshot=snap_v2, freeze_digest="f1")
        self.assertTrue(after_purge.cache_aligned)
        self.assertEqual(after_purge.stale_entries, 0)

    def test_policy_roundtrip_and_validation(self) -> None:
        """Holdout policy persists cleanly in WAL and rejects malformed bounds."""
        loaded = self.vault.load_policy("push_vault_dom")
        assert loaded is not None
        self.assertEqual(loaded.salt, "salt_vault_2026")
        self.assertEqual(loaded.holdout_slots, 500)
        with self.assertRaises(HoldoutViolationError):
            self.vault.upsert_policy(
                HoldoutPolicy("bad_dom", 1, 500, 500, "salt"),
                total_slots=10000,
            )

    def test_unallocated_gap_falls_back_to_baseline_not_holdout(self) -> None:
        """Users landing in free non-holdout slots receive baseline strategy with is_holdout=False."""
        partial_snap = AllocationSnapshot(
            domain_id="push_vault_dom",
            plan_version=1,
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
            bands=(SlotBand("exp_small", "app_push", 10, 500, 1000, 1.0, status="ACTIVE"),),
            plan_digest="partial_dig",
            updated_at=1733300000.0,
        )
        free_user = self._find_user_for_target(partial_snap, "baseline_digest_push", expect_holdout=False)
        decision = self.vault.route_user(user_id=free_user, snapshot=partial_snap, freeze_digest="f0")
        self.assertFalse(decision.is_holdout)
        self.assertGreaterEqual(decision.bucket_id, 1000)
        self.assertEqual(decision.assigned_target, "baseline_digest_push")


if __name__ == "__main__":
    unittest.main()
