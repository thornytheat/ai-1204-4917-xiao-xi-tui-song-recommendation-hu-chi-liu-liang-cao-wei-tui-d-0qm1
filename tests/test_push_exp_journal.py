"""Unit tests for M7 push_exp_journal (slot conservation ledger, invariant checks & atomic JSON)."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from push_ab_governor.core.mutex_wal_db import MutexWalStore
from push_ab_governor.holdout_cohort_vault.contracts import CacheAuditReport
from push_ab_governor.mutex_overlap_auditor.contracts import AuditSummary, ConflictRecord, SlotClaim
from push_ab_governor.push_exp_journal.service import PushExpJournalService
from push_ab_governor.slot_budget_allocator.contracts import AllocationSnapshot, SlotBand
from push_ab_governor.traffic_freeze_switch.contracts import FreezeSwitchRecord, StopLossOrder


def _build_consistent_inputs():
    snapshot = AllocationSnapshot(
        domain_id="push_jrn_dom",
        plan_version=2,
        total_slots=10000,
        holdout_low=0,
        holdout_high=500,
        bands=(
            SlotBand("exp_a", "app_push", 10, 500, 6000, 5.5, status="ACTIVE"),
            SlotBand("exp_b", "app_push", 20, 6000, 10000, 4.0, status="FROZEN_RECLAIMED"),
        ),
        plan_digest="plan_dig_v2",
        updated_at=1733300000.0,
    )
    audit = AuditSummary(
        domain_id="push_jrn_dom",
        total_slots=10000,
        holdout_low=0,
        holdout_high=500,
        overlap_free=True,
        accepted_claims=(SlotClaim("exp_a", "app_push", 500, 6000, 10, 0),),
        rejected_claims=(),
        conflicts=(),
        covered_slots=5500,
        free_gaps=((6000, 10000),),
    )
    cache = CacheAuditReport(
        domain_id="push_jrn_dom",
        expected_digest="cache_dig_v2",
        total_cached_entries=4,
        fresh_entries=4,
        stale_entries=0,
        cache_aligned=True,
    )
    switches = [
        FreezeSwitchRecord(
            domain_id="push_jrn_dom",
            experiment_id="exp_b",
            state="FROZEN",
            freeze_version=1,
            reclaimed_slots=4000,
            fallback_strategy="baseline_digest_push",
            reason_code="UNSUB_HARD_CAP_BREACH",
            trigger_metric="unsub_rate",
            p_value=0.0002,
            updated_at=1733300000.0,
        )
    ]
    orders = [
        StopLossOrder(
            ticket_id="SLT-exp_b-001-abc123def456",
            domain_id="push_jrn_dom",
            experiment_id="exp_b",
            previous_state="ACTIVE",
            new_state="FROZEN",
            reclaimed_slots=4000,
            fallback_strategy="baseline_digest_push",
            reason_code="UNSUB_HARD_CAP_BREACH",
            trigger_metric="unsub_rate",
            p_value=0.0002,
            new_plan_version=2,
            new_plan_digest="plan_dig_v2",
            freeze_digest="freeze_dig_v1",
            idempotent_replay=False,
            issued_at=1733300000.0,
        )
    ]
    return snapshot, audit, cache, switches, orders


class TestPushExpJournal(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.store = MutexWalStore(Path(self._tmpdir.name) / "journal.sqlite3")
        self.journal = PushExpJournalService(self.store)

    def tearDown(self) -> None:
        self.store.close()
        self._tmpdir.cleanup()

    def test_record_reconciliation_passes_all_invariants_and_conserves_10000_slots(self) -> None:
        """Consistent M1..M6 state passes all 5 invariants with exact 10,000-slot conservation."""
        snapshot, audit, cache, switches, orders = _build_consistent_inputs()
        entry = self.journal.record_reconciliation(
            snapshot=snapshot,
            audit_summary=audit,
            cache_audit=cache,
            freeze_switches=switches,
            freeze_digest="freeze_dig_v1",
            stop_loss_orders=orders,
        )
        self.assertTrue(entry.all_invariants_passed)
        self.assertTrue(entry.conservation.exact_match)
        self.assertEqual(entry.conservation.holdout_slots, 500)
        self.assertEqual(entry.conservation.active_allocated_slots, 5500)
        self.assertEqual(entry.conservation.reclaimed_frozen_slots, 4000)
        self.assertEqual(entry.conservation.reconstructed_total, 10000)

    def test_atomic_json_export_roundtrip(self) -> None:
        """Atomic JSON export writes valid UTF-8 JSON with zero leftover temp files."""
        snapshot, audit, cache, switches, orders = _build_consistent_inputs()
        entry = self.journal.record_reconciliation(
            snapshot=snapshot,
            audit_summary=audit,
            cache_audit=cache,
            freeze_switches=switches,
            freeze_digest="freeze_dig_v1",
            stop_loss_orders=orders,
        )
        out_path = Path(self._tmpdir.name) / "exports" / "governance_journal.json"
        written = self.journal.export_journal_atomic(entry, out_path)
        self.assertTrue(written.is_file())
        parsed = json.loads(written.read_text(encoding="utf-8"))
        self.assertEqual(parsed["journal_id"], entry.journal_id)
        self.assertEqual(parsed["conservation"]["reconstructed_total"], 10000)
        leftover_tmps = list(written.parent.glob(".tmp_journal_*"))
        self.assertEqual(leftover_tmps, [])

    def test_detects_stale_cache_alignment_failure(self) -> None:
        """Unpurged stale cache entries mark holdout_cache_alignment check as failed."""
        snapshot, audit, _, switches, orders = _build_consistent_inputs()
        stale_cache = CacheAuditReport("push_jrn_dom", "dig", 5, 2, 3, False)
        entry = self.journal.record_reconciliation(
            snapshot=snapshot,
            audit_summary=audit,
            cache_audit=stale_cache,
            freeze_switches=switches,
            freeze_digest="freeze_dig_v1",
            stop_loss_orders=orders,
        )
        self.assertFalse(entry.all_invariants_passed)
        self.assertFalse(entry.cache_aligned)
        check_map = {c.check_name: c.passed for c in entry.checks}
        self.assertFalse(check_map["holdout_cache_alignment"])

    def test_detects_frozen_experiment_still_active_desync(self) -> None:
        """Experiment marked FROZEN in M6 while still ACTIVE in M1 fails frozen_slot_reclamation_sync."""
        snapshot, audit, cache, switches, _ = _build_consistent_inputs()
        desync_snap = AllocationSnapshot(
            domain_id=snapshot.domain_id,
            plan_version=2,
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
            bands=(
                SlotBand("exp_a", "app_push", 10, 500, 6000, 5.5, status="ACTIVE"),
                SlotBand("exp_b", "app_push", 20, 6000, 10000, 4.0, status="ACTIVE"),
            ),
            plan_digest="plan_desync",
            updated_at=1733300000.0,
        )
        entry = self.journal.record_reconciliation(
            snapshot=desync_snap,
            audit_summary=audit,
            cache_audit=cache,
            freeze_switches=switches,
            freeze_digest="freeze_dig_v1",
        )
        check_map = {c.check_name: c.passed for c in entry.checks}
        self.assertFalse(check_map["frozen_slot_reclamation_sync"])
        self.assertFalse(entry.all_invariants_passed)

    def test_detects_overlap_conflict_in_audit_summary(self) -> None:
        """AuditSummary with conflicts flips overlap_free and mutex_zero_overlap to False."""
        snapshot, _, cache, switches, _ = _build_consistent_inputs()
        bad_audit = AuditSummary(
            domain_id="push_jrn_dom",
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
            overlap_free=False,
            accepted_claims=(),
            rejected_claims=(),
            conflicts=(ConflictRecord("exp_a", "exp_b", 5500, 6000, "MUTEX_INTERVAL_COLLISION", 10, 20),),
            covered_slots=5500,
            free_gaps=((6000, 10000),),
        )
        entry = self.journal.record_reconciliation(
            snapshot=snapshot,
            audit_summary=bad_audit,
            cache_audit=cache,
            freeze_switches=switches,
            freeze_digest="freeze_dig_v1",
        )
        self.assertFalse(entry.overlap_free)
        self.assertFalse(entry.all_invariants_passed)

    def test_wal_journal_persistence_load_and_list(self) -> None:
        """Persisted journals can be reloaded and listed from SQLite WAL."""
        snapshot, audit, cache, switches, orders = _build_consistent_inputs()
        entry = self.journal.record_reconciliation(
            snapshot=snapshot,
            audit_summary=audit,
            cache_audit=cache,
            freeze_switches=switches,
            freeze_digest="freeze_dig_v1",
            stop_loss_orders=orders,
        )
        latest = self.journal.load_latest_journal("push_jrn_dom")
        assert latest is not None
        self.assertEqual(latest["journal_id"], entry.journal_id)
        rows = self.journal.list_journals("push_jrn_dom")
        self.assertEqual(len(rows), 1)
        self.assertTrue(rows[0]["conserved"])
        self.assertTrue(rows[0]["overlap_free"])


if __name__ == "__main__":
    unittest.main()
