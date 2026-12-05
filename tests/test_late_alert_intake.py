"""Tests for M8 late_alert_intake: version-relation adjudication, idempotent retries,
version-scoped slot protection, review closure, routing fallback, and HTTP/CLI entry."""

from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from push_ab_governor.api import GovernorApplication
from push_ab_governor.cli import main as cli_main
from push_ab_governor.core.mutex_wal_db import (
    LateAlertValidationError,
    LateAlertVersionConflict,
    MutexWalStore,
)
from push_ab_governor.holdout_cohort_vault.contracts import HoldoutPolicy
from push_ab_governor.holdout_cohort_vault.cohort_guard import find_users_in_range
from push_ab_governor.holdout_cohort_vault.service import HoldoutCohortVaultService
from push_ab_governor.late_alert_intake.contracts import (
    DISPOSITION_PENDING_REVIEW_SUPERSEDED,
    DISPOSITION_REVIEW_CONFIRMED_STOP_LOSS,
    DISPOSITION_REVIEW_DISMISSED,
    DISPOSITION_STOP_LOSS_EXECUTED,
    RELATION_BEHIND_CURRENT,
    RELATION_BEHIND_SAME_LIVE_SLOTS,
    RELATION_MATCH_CURRENT,
)
from push_ab_governor.late_alert_intake.service import LateAlertIntakeService
from push_ab_governor.late_alert_backfill import LateAlertBackfillService
from push_ab_governor.slot_budget_allocator.contracts import SlotDemand
from push_ab_governor.slot_budget_allocator.service import SlotBudgetAllocatorService
from push_ab_governor.traffic_freeze_switch.service import TrafficFreezeSwitchService

SAMPLE_DIR = Path(__file__).resolve().parents[1] / "sample_data"
DOMAIN = "late_alert_test_dom"
SALT = "late_alert_salt_2026q4"
BASELINE = "baseline_digest_push"


def two_experiment_demands(*, offender_weight: float = 2.0) -> list[SlotDemand]:
    """v1 layout: exp_safe [500,6200) (5700), exp_offender [6200,10000) (3800)."""
    return [
        SlotDemand("exp_safe", "app_push", weight=3.0, priority_rank=10),
        SlotDemand("exp_offender", "app_push", weight=offender_weight, priority_rank=20),
    ]


def current_alert(alert_id: str = "ALT-CUR-1", **overrides: object) -> dict:
    payload: dict[str, object] = {
        "alert_id": alert_id,
        "domain_id": DOMAIN,
        "experiment_id": "exp_offender",
        "plan_version": 1,
        "alert_ts": 1733300000.0,
        "severity": "HIGH",
        "reason_code": "UNSUB_HARD_CAP_BREACH",
        "trigger_metric": "unsub_rate",
        "z_score": 4.2,
        "p_value": 0.00001,
        "source": "tripwire_late_backfill",
    }
    payload.update(overrides)
    return payload


class LateAlertServiceHarness:
    """Wired store + services for service-level tests."""

    def __init__(self, tmp_dir: Path) -> None:
        self.db_path = tmp_dir / "late_alert.sqlite3"
        self.store = MutexWalStore(self.db_path)
        self.allocator = SlotBudgetAllocatorService(self.store)
        self.vault = HoldoutCohortVaultService(self.store)
        self.freezer = TrafficFreezeSwitchService(self.store, self.allocator, fallback_strategy=BASELINE)
        self.intake = LateAlertIntakeService(
            self.store, self.allocator, self.freezer, vault=self.vault, default_domain=DOMAIN
        )
        self.vault.upsert_policy(
            HoldoutPolicy(
                domain_id=DOMAIN,
                policy_version=1,
                holdout_low=0,
                holdout_high=500,
                salt=SALT,
                baseline_strategy=BASELINE,
            ),
            total_slots=10000,
        )

    def commit(self, demands: list[SlotDemand], *, expected_version: int = 0) -> object:
        return self.allocator.commit_plan(
            domain_id=DOMAIN,
            demands=demands,
            expected_version=expected_version,
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
        )

    def close(self) -> None:
        self.store.close()

    def scalar(self, sql: str, params: tuple[object, ...] = ()) -> int:
        with self.store.transaction() as conn:
            return int(conn.execute(sql, params).fetchone()[0])


class TestLateAlertIntakeService(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.h = LateAlertServiceHarness(Path(self._tmp.name))
        self.h.commit(two_experiment_demands())

    def tearDown(self) -> None:
        self.h.close()
        self._tmp.cleanup()

    def test_current_version_alert_executes_stop_loss_and_reroutes_old_destination(self) -> None:
        """Alert on the current schedule version freezes, reclaims, and reroutes band users."""
        # Prime a routing cache entry for a user whose bucket lies in exp_offender's band.
        uid, bucket = find_users_in_range(
            prefix="prime_user_",
            salt=SALT,
            total_slots=10000,
            target_low=6200,
            target_high=10000,
            limit=1,
        )[0]
        snap_v1 = self.h.allocator.load_snapshot(DOMAIN)
        assert snap_v1 is not None
        before = self.h.vault.route_user(user_id=uid, snapshot=snap_v1, freeze_digest="fd_empty")
        self.assertEqual(before.assigned_target, "exp_offender")

        disposition = self.h.intake.intake_alert(current_alert())

        self.assertEqual(disposition.disposition, DISPOSITION_STOP_LOSS_EXECUTED)
        self.assertEqual(disposition.version_relation, RELATION_MATCH_CURRENT)
        self.assertFalse(disposition.duplicate)
        self.assertTrue(disposition.stop_loss_executed)
        self.assertEqual(disposition.ticket_id, self.h.freezer.audit_history(DOMAIN)[0].ticket_id)
        self.assertEqual(disposition.reclaimed_slots, 3800)
        self.assertEqual(disposition.new_plan_version, 2)

        switch = self.h.freezer.get_switch(DOMAIN, "exp_offender")
        self.assertIsNotNone(switch)
        assert switch is not None
        self.assertEqual(switch.state, "FROZEN")
        self.assertEqual(switch.freeze_version, 1)
        self.assertEqual(switch.reclaimed_slots, 3800)

        events = self.h.freezer.audit_history(DOMAIN)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].to_state, "FROZEN")
        self.assertEqual(events[0].reclaimed_slots, 3800)

        snap = self.h.allocator.load_snapshot(DOMAIN)
        assert snap is not None
        self.assertEqual(snap.plan_version, 2)
        offender_band = next(b for b in snap.bands if b.experiment_id == "exp_offender")
        self.assertEqual(offender_band.status, "FROZEN_RECLAIMED")
        self.assertEqual(offender_band.slot_count, 3800)
        self.assertTrue(snap.is_conserved)
        self.assertEqual(snap.free_slots, 3800)

        # Built-in routing proof: probed band users all land on the baseline destination.
        check = disposition.routing_check or {}
        self.assertTrue(check.get("checked"))
        self.assertTrue(check.get("all_routed_to_baseline"))
        self.assertEqual(check.get("distinct_targets"), [BASELINE])
        self.assertGreaterEqual(check.get("probed_users", 0), 1)

        # The previously cached user no longer hits the old experiment destination.
        after = self.h.vault.route_user(
            user_id=uid,
            snapshot=snap,
            freeze_digest=disposition.freeze_digest or "",
            frozen_experiments=self.h.freezer.blocked_experiments(DOMAIN),
        )
        self.assertEqual(after.assigned_target, BASELINE)
        self.assertNotEqual(after.assigned_target, "exp_offender")
        self.assertEqual(bucket, after.bucket_id)

    def test_retry_same_alert_replays_without_reclaim_or_new_records(self) -> None:
        """Retrying one alert_id returns the original disposition and mutates nothing twice."""
        first = self.h.intake.intake_alert(current_alert())
        plan_version_after_first = self.h.allocator.load_snapshot(DOMAIN).plan_version

        second = self.h.intake.receive(current_alert())
        third = self.h.intake.backfill_alert(current_alert(source="retry_gateway"))

        for replay in (second, third):
            self.assertTrue(replay.duplicate)
            self.assertTrue(replay.idempotent_replay)
            self.assertEqual(replay.disposition, first.disposition)
            self.assertEqual(replay.ticket_id, first.ticket_id)
            self.assertEqual(replay.reclaimed_slots, first.reclaimed_slots)

        self.assertEqual(self.h.allocator.load_snapshot(DOMAIN).plan_version, plan_version_after_first)
        self.assertEqual(len(self.h.freezer.audit_history(DOMAIN)), 1)
        self.assertEqual(self.h.scalar("SELECT COUNT(*) FROM alert_dispositions"), 1)
        self.assertEqual(self.h.scalar("SELECT COUNT(*) FROM late_alerts"), 1)
        self.assertEqual(self.h.scalar("SELECT COUNT(*) FROM alert_review_actions"), 0)

        stored = self.h.intake.get_disposition("ALT-CUR-1", DOMAIN)
        self.assertIsNotNone(stored)
        self.assertEqual(stored.ticket_id, first.ticket_id)
        self.assertFalse(stored.duplicate)  # persisted record is the original, not a replay

    def test_stale_alert_after_full_replan_is_held_and_new_slots_untouched(self) -> None:
        """Old-version alert against a replaced schedule is queued; v2 slots stay ACTIVE."""
        # v2 replaces exp_legacy with a brand-new generation experiment exp_legacy_v2.
        self.h.commit(
            [
                SlotDemand("exp_safe", "app_push", weight=3.0, priority_rank=10),
                SlotDemand("exp_legacy_v2", "app_push", weight=2.0, priority_rank=20),
            ],
            expected_version=1,
        )
        snap_v2 = self.h.allocator.load_snapshot(DOMAIN)
        assert snap_v2 is not None
        self.assertEqual(snap_v2.plan_version, 2)
        new_band = next(b for b in snap_v2.bands if b.experiment_id == "exp_legacy_v2")
        self.assertEqual((new_band.low, new_band.high), (6200, 10000))
        self.assertEqual(new_band.status, "ACTIVE")

        disposition = self.h.intake.intake_alert(
            current_alert(
                alert_id="ALT-STALE-1",
                experiment_id="exp_legacy",
                plan_version=1,
                reason_code="UNSUB_HARD_CAP_BREACH",
            )
        )

        self.assertEqual(disposition.disposition, DISPOSITION_PENDING_REVIEW_SUPERSEDED)
        self.assertEqual(disposition.version_relation, RELATION_BEHIND_CURRENT)
        self.assertTrue(disposition.needs_manual_review)
        self.assertFalse(disposition.stop_loss_executed)
        self.assertIsNotNone(disposition.review_id)
        self.assertEqual(disposition.review_status, "OPEN")
        self.assertIsNone(disposition.ticket_id)
        self.assertEqual(disposition.reclaimed_slots, 0)

        # New-version slots and switches are completely untouched.
        snap = self.h.allocator.load_snapshot(DOMAIN)
        assert snap is not None
        band_v2 = next(b for b in snap.bands if b.experiment_id == "exp_legacy_v2")
        self.assertEqual(band_v2.status, "ACTIVE")
        self.assertEqual((band_v2.low, band_v2.high), (6200, 10000))
        self.assertIsNone(next((b for b in snap.bands if b.experiment_id == "exp_legacy"), None))
        self.assertEqual(self.h.freezer.list_switches(DOMAIN), [])
        self.assertEqual(self.h.freezer.audit_history(DOMAIN), [])

        queue = self.h.intake.list_review_queue(DOMAIN)
        self.assertEqual([item["alert_id"] for item in queue], ["ALT-STALE-1"])
        actions = self.h.intake.review_actions(DOMAIN, "ALT-STALE-1")
        self.assertEqual([a["action"] for a in actions], ["CREATED"])

        # Retrying the stale alert is also a no-op replay (no second review record/action).
        replay = self.h.intake.intake_alert(current_alert(alert_id="ALT-STALE-1", experiment_id="exp_legacy", plan_version=1))
        self.assertTrue(replay.duplicate)
        self.assertEqual(len(self.h.intake.list_review_queue(DOMAIN)), 1)
        self.assertEqual(len(self.h.intake.review_actions(DOMAIN, "ALT-STALE-1")), 1)
        self.assertEqual(self.h.scalar("SELECT COUNT(*) FROM alert_dispositions"), 1)
        self.assertEqual(self.h.scalar("SELECT COUNT(*) FROM late_alerts"), 1)

    def test_stale_alert_same_experiment_new_segment_is_held(self) -> None:
        """Same experiment id re-packed into a different segment in v2 -> old alert held."""
        self.h.commit(
            [
                SlotDemand("exp_safe", "app_push", weight=3.0, priority_rank=10),
                SlotDemand("exp_evolving", "app_push", weight=1.0, priority_rank=20),
                SlotDemand("exp_extra", "app_push", weight=2.0, priority_rank=30),
            ],
            expected_version=1,
        )
        disposition = self.h.intake.intake_alert(
            current_alert(alert_id="ALT-EVOLVE", experiment_id="exp_evolving", plan_version=1)
        )
        self.assertEqual(disposition.disposition, DISPOSITION_PENDING_REVIEW_SUPERSEDED)
        self.assertEqual(disposition.version_relation, RELATION_BEHIND_CURRENT)

        snap = self.h.allocator.load_snapshot(DOMAIN)
        assert snap is not None
        band = next(b for b in snap.bands if b.experiment_id == "exp_evolving")
        # v2 Hamilton packing places exp_evolving at [5250, 6833) with 1583 ACTIVE slots.
        self.assertEqual((band.low, band.high), (5250, 6833))
        self.assertEqual(band.slot_count, 1583)
        self.assertEqual(band.status, "ACTIVE")
        self.assertEqual(self.h.freezer.list_switches(DOMAIN), [])

    def test_older_alert_over_unchanged_live_segment_still_stops(self) -> None:
        """A reclaim bumps plan_version, but an alert for another unchanged live segment still stops."""
        results = self.h.intake.intake_batch(
            [
                current_alert(alert_id="ALT-SAFE", experiment_id="exp_safe", plan_version=1),
                current_alert(alert_id="ALT-OFFENDER", experiment_id="exp_offender", plan_version=1),
            ]
        )
        by_id = {d.alert_id: d for d in results}
        self.assertEqual(by_id["ALT-SAFE"].disposition, DISPOSITION_STOP_LOSS_EXECUTED)
        self.assertEqual(by_id["ALT-SAFE"].version_relation, RELATION_MATCH_CURRENT)
        self.assertEqual(by_id["ALT-SAFE"].reclaimed_slots, 5700)
        self.assertEqual(by_id["ALT-OFFENDER"].disposition, DISPOSITION_STOP_LOSS_EXECUTED)
        self.assertEqual(by_id["ALT-OFFENDER"].version_relation, RELATION_BEHIND_SAME_LIVE_SLOTS)
        self.assertEqual(by_id["ALT-OFFENDER"].reclaimed_slots, 3800)

        events = self.h.freezer.audit_history(DOMAIN)
        self.assertEqual({e.experiment_id for e in events}, {"exp_safe", "exp_offender"})
        snap = self.h.allocator.load_snapshot(DOMAIN)
        assert snap is not None
        self.assertTrue(snap.is_conserved)
        self.assertEqual(snap.free_slots, 9500)  # both experimental bands reclaimed

    def test_future_version_alert_rejected_without_records(self) -> None:
        with self.assertRaises(LateAlertVersionConflict):
            self.h.intake.intake_alert(current_alert(alert_id="ALT-FUTURE", plan_version=99))
        self.assertEqual(self.h.scalar("SELECT COUNT(*) FROM alert_dispositions"), 0)
        self.assertEqual(self.h.scalar("SELECT COUNT(*) FROM late_alerts"), 0)

    def test_invalid_alert_payloads_raise_validation_error(self) -> None:
        with self.assertRaises(LateAlertValidationError):
            self.h.intake.intake_alert({"domain_id": DOMAIN, "experiment_id": "exp_offender", "plan_version": 1})
        with self.assertRaises(LateAlertValidationError):
            self.h.intake.intake_alert({"alert_id": "X1", "domain_id": DOMAIN, "plan_version": 1})
        with self.assertRaises(LateAlertValidationError):
            self.h.intake.intake_alert({"alert_id": "X2", "domain_id": DOMAIN, "experiment_id": "e"})
        with self.assertRaises(LateAlertValidationError):
            self.h.intake.intake_alert(
                {"alert_id": "X3", "domain_id": DOMAIN, "experiment_id": "e", "plan_version": "not-a-version"}
            )
        with self.assertRaises(LateAlertValidationError):
            self.h.intake.intake_alert(
                {"alert_id": "X4", "domain_id": DOMAIN, "experiment_id": "e", "plan_version": -1}
            )

    def test_review_confirm_freezes_the_current_generation(self) -> None:
        self.h.commit(
            [
                SlotDemand("exp_safe", "app_push", weight=3.0, priority_rank=10),
                SlotDemand("exp_evolving", "app_push", weight=1.0, priority_rank=20),
                SlotDemand("exp_extra", "app_push", weight=2.0, priority_rank=30),
            ],
            expected_version=1,
        )
        held = self.h.intake.intake_alert(
            current_alert(alert_id="ALT-REVIEW-CONFIRM", experiment_id="exp_evolving", plan_version=1)
        )
        self.assertEqual(held.disposition, DISPOSITION_PENDING_REVIEW_SUPERSEDED)

        resolved = self.h.intake.resolve_review(
            alert_id="ALT-REVIEW-CONFIRM",
            decision="CONFIRM_STOP_LOSS",
            reviewer="oncall_7",
            note="new generation shows same harm",
        )
        self.assertEqual(resolved.disposition, DISPOSITION_REVIEW_CONFIRMED_STOP_LOSS)
        self.assertEqual(resolved.review_status, "CONFIRMED_STOP_LOSS")
        self.assertIsNotNone(resolved.ticket_id)
        self.assertEqual(resolved.reclaimed_slots, 1583)
        self.assertEqual(resolved.new_plan_version, 3)
        self.assertTrue((resolved.routing_check or {}).get("all_routed_to_baseline"))

        switch = self.h.freezer.get_switch(DOMAIN, "exp_evolving")
        self.assertIsNotNone(switch)
        self.assertEqual(switch.state, "FROZEN")
        self.assertEqual(self.h.intake.list_review_queue(DOMAIN), [])
        actions = self.h.intake.review_actions(DOMAIN, "ALT-REVIEW-CONFIRM")
        self.assertEqual([a["action"] for a in actions], ["CREATED", "CONFIRM_STOP_LOSS"])
        self.assertEqual(actions[1]["reviewer"], "oncall_7")
        self.assertEqual(actions[1]["ticket_id"], resolved.ticket_id)

        stored = self.h.intake.get_disposition("ALT-REVIEW-CONFIRM", DOMAIN)
        self.assertEqual(stored.disposition, DISPOSITION_REVIEW_CONFIRMED_STOP_LOSS)

    def test_review_dismiss_keeps_current_traffic_and_closes_queue(self) -> None:
        self.h.commit(
            [
                SlotDemand("exp_safe", "app_push", weight=3.0, priority_rank=10),
                SlotDemand("exp_legacy_v2", "app_push", weight=2.0, priority_rank=20),
            ],
            expected_version=1,
        )
        self.h.intake.intake_alert(
            current_alert(alert_id="ALT-REVIEW-DISMISS", experiment_id="exp_legacy", plan_version=1)
        )
        resolved = self.h.intake.resolve_review(
            alert_id="ALT-REVIEW-DISMISS", decision="DISMISS", reviewer="oncall_2", note="duplicate noise"
        )
        self.assertEqual(resolved.disposition, DISPOSITION_REVIEW_DISMISSED)
        self.assertEqual(resolved.review_status, "DISMISSED")
        self.assertIsNone(resolved.ticket_id)
        self.assertEqual(self.h.freezer.list_switches(DOMAIN), [])
        band = next(
            b for b in self.h.allocator.load_snapshot(DOMAIN).bands if b.experiment_id == "exp_legacy_v2"
        )
        self.assertEqual(band.status, "ACTIVE")
        self.assertEqual(self.h.intake.list_review_queue(DOMAIN), [])
        actions = self.h.intake.review_actions(DOMAIN, "ALT-REVIEW-DISMISS")
        self.assertEqual([a["action"] for a in actions], ["CREATED", "DISMISS"])

        # Resolving an already-closed review is rejected.
        with self.assertRaises(LateAlertValidationError):
            self.h.intake.resolve_review(alert_id="ALT-REVIEW-DISMISS", decision="CONFIRM_STOP_LOSS")

    def test_dispositions_survive_a_new_service_instance_over_same_db(self) -> None:
        first = self.h.intake.intake_alert(current_alert(alert_id="ALT-PERSIST"))
        # Build a second wiring over the same WAL file.
        store2 = MutexWalStore(self.h.db_path)
        try:
            alloc2 = SlotBudgetAllocatorService(store2)
            vault2 = HoldoutCohortVaultService(store2)
            freezer2 = TrafficFreezeSwitchService(store2, alloc2)
            intake2 = LateAlertIntakeService(store2, alloc2, freezer2, vault=vault2, default_domain=DOMAIN)
            loaded = intake2.get_disposition("ALT-PERSIST", DOMAIN)
            self.assertIsNotNone(loaded)
            self.assertEqual(loaded.ticket_id, first.ticket_id)
            self.assertEqual(loaded.disposition, DISPOSITION_STOP_LOSS_EXECUTED)
            # Retry through the new instance still replays without side effects.
            replay = intake2.intake_alert(current_alert(alert_id="ALT-PERSIST"))
            self.assertTrue(replay.duplicate)
        finally:
            store2.close()

    def test_backfill_alias_service_is_the_canonical_service(self) -> None:
        self.assertIs(LateAlertBackfillService, LateAlertIntakeService)
        from push_ab_governor.late_alert_backfill.service import LateAlertBackfillService as AliasSvc
        from push_ab_governor.late_alert_backfill.contracts import LateAlert as AliasAlert

        self.assertIs(AliasSvc, LateAlertIntakeService)
        alert = AliasAlert.from_payload({"alert_id": "A", "domain_id": "d", "experiment_id": "e", "plan_version": 0})
        self.assertEqual(alert.alert_id, "A")


class TestLateAlertHttpEntry(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.app = GovernorApplication(db_path=str(Path(self._tmp.name) / "http_late.sqlite3"))
        self.domain = "http_late_dom"
        self.salt = "http_late_salt_2026"
        plan = {
            "domain_id": self.domain,
            "expected_version": 0,
            "total_slots": 10000,
            "holdout_low": 0,
            "holdout_high": 500,
            "holdout_salt": self.salt,
            "policy_version": 1,
            "baseline_strategy": BASELINE,
            "demands": [
                {"experiment_id": "exp_http_ok", "channel": "app_push", "weight": 3.0, "priority_rank": 10},
                {"experiment_id": "exp_http_bad", "channel": "app_push", "weight": 2.0, "priority_rank": 20},
            ],
        }
        status, body = self.app.dispatch("POST", "/api/v1/slots/allocate", plan)
        self.assertEqual(status, 200, body)
        self.assertEqual(body["plan_version"], 1)

    def tearDown(self) -> None:
        self.app.close()
        self._tmp.cleanup()

    def _alert(self, alert_id: str, experiment: str = "exp_http_bad", version: int = 1) -> dict:
        return {
            "alert_id": alert_id,
            "domain_id": self.domain,
            "experiment_id": experiment,
            "plan_version": version,
            "reason_code": "UNSUB_HARD_CAP_BREACH",
            "p_value": 1e-9,
        }

    def test_http_alias_route_stop_loss_and_routing_fallback(self) -> None:
        uid = find_users_in_range(
            prefix="http_prime_", salt=self.salt, total_slots=10000,
            target_low=6200, target_high=10000, limit=1,
        )[0][0]
        st, route_before = self.app.dispatch(
            "POST", "/api/v1/holdout/route", {"domain_id": self.domain, "user_id": uid}
        )
        self.assertEqual(st, 200)
        self.assertEqual(route_before["assigned_target"], "exp_http_bad")

        st, resp = self.app.dispatch("POST", "/api/v1/freeze/alert-backfill", self._alert("HTTP-CUR-1"))
        self.assertEqual(st, 200, resp)
        self.assertEqual(resp["disposition"], DISPOSITION_STOP_LOSS_EXECUTED)
        self.assertEqual(resp["status"], DISPOSITION_STOP_LOSS_EXECUTED)
        self.assertEqual(resp["outcome"], DISPOSITION_STOP_LOSS_EXECUTED)
        self.assertEqual(resp["reclaimed_slots"], 3800)
        self.assertTrue(resp["routing_check"]["all_routed_to_baseline"])
        self.assertIn("ticket_id", resp)

        st, route_after = self.app.dispatch(
            "POST", "/api/v1/holdout/route", {"domain_id": self.domain, "user_id": uid}
        )
        self.assertEqual(st, 200)
        self.assertEqual(route_after["assigned_target"], BASELINE)

        st, listed = self.app.dispatch(
            "GET", f"/api/v1/alerts/dispositions?domain_id={self.domain}", None
        )
        self.assertEqual(st, 200)
        self.assertEqual(listed["total"], 1)
        self.assertEqual(listed["dispositions"][0]["alert_id"], "HTTP-CUR-1")

    def test_http_retry_across_alias_paths_is_idempotent(self) -> None:
        st, first = self.app.dispatch(
            "POST", "/api/v1/alerts/late-backfill", self._alert("HTTP-DUP-1")
        )
        self.assertEqual(st, 200, first)
        st, retry1 = self.app.dispatch(
            "POST", "/api/v1/alerts/backfill", self._alert("HTTP-DUP-1")
        )
        self.assertEqual(st, 200, retry1)
        self.assertTrue(retry1["duplicate"])
        self.assertEqual(retry1["ticket_id"], first["ticket_id"])
        st, retry2 = self.app.dispatch("POST", "/api/v1/late-alerts", self._alert("HTTP-DUP-1"))
        self.assertEqual(st, 200, retry2)
        self.assertTrue(retry2["idempotent_replay"])

        self.assertEqual(self.app.alert_intake.list_dispositions(self.domain).__len__(), 1)
        self.assertEqual(len(self.app.freezer.audit_history(self.domain)), 1)
        st, queue = self.app.dispatch("GET", f"/api/v1/alerts/review-queue?domain_id={self.domain}", None)
        self.assertEqual(st, 200)
        self.assertEqual(queue["total"], 0)

    def test_http_stale_hold_then_review_confirm_and_dismiss(self) -> None:
        # Re-plan v2 with the same experiment id moved to a different segment.
        plan_v2 = {
            "domain_id": self.domain,
            "expected_version": 1,
            "total_slots": 10000,
            "holdout_low": 0,
            "holdout_high": 500,
            "holdout_salt": self.salt,
            "demands": [
                {"experiment_id": "exp_http_ok", "weight": 3.0, "priority_rank": 10},
                {"experiment_id": "exp_http_evolving", "weight": 1.0, "priority_rank": 20},
                {"experiment_id": "exp_http_extra", "weight": 2.0, "priority_rank": 30},
            ],
        }
        st, replan = self.app.dispatch("POST", "/api/v1/slots/allocate", plan_v2)
        self.assertEqual(st, 200, replan)
        self.assertEqual(replan["plan_version"], 2)

        st, held = self.app.dispatch(
            "POST", "/api/v1/freeze/late-alert",
            self._alert("HTTP-STALE-EVOLVE", experiment="exp_http_evolving", version=1),
        )
        self.assertEqual(st, 200, held)
        self.assertEqual(held["disposition"], DISPOSITION_PENDING_REVIEW_SUPERSEDED)
        self.assertEqual(held["version_relation"], RELATION_BEHIND_CURRENT)
        self.assertIsNotNone(held["review_id"])

        # New-generation segment remains active.
        snap = self.app.allocator.load_snapshot(self.domain)
        band = next(b for b in snap.bands if b.experiment_id == "exp_http_evolving")
        self.assertEqual((band.low, band.high), (5250, 6833))
        self.assertEqual(band.status, "ACTIVE")
        self.assertEqual(self.app.freezer.list_switches(self.domain), [])

        st, queue = self.app.dispatch("GET", f"/api/v1/alerts/review-queue?domain_id={self.domain}", None)
        self.assertEqual([q["alert_id"] for q in queue["review_queue"]], ["HTTP-STALE-EVOLVE"])

        st, confirmed = self.app.dispatch(
            "POST", "/api/v1/alerts/review/resolve",
            {"alert_id": "HTTP-STALE-EVOLVE", "domain_id": self.domain,
             "decision": "confirm", "reviewer": "http_oncall", "note": "go"},
        )
        self.assertEqual(st, 200, confirmed)
        self.assertEqual(confirmed["disposition"], DISPOSITION_REVIEW_CONFIRMED_STOP_LOSS)
        self.assertEqual(confirmed["reclaimed_slots"], 1583)
        self.assertTrue(confirmed["routing_check"]["all_routed_to_baseline"])

        # A second held alert for the newly added experiment is dismissed over HTTP.
        st, held2 = self.app.dispatch(
            "POST", "/api/v1/alerts/late-backfill",
            self._alert("HTTP-STALE-EXTRA", experiment="exp_http_extra", version=1),
        )
        self.assertEqual(st, 200, held2)
        self.assertEqual(held2["disposition"], DISPOSITION_PENDING_REVIEW_SUPERSEDED)
        st, dismissed = self.app.dispatch(
            "POST", "/api/v1/alerts/review/resolve",
            {"alert_id": "HTTP-STALE-EXTRA", "domain_id": self.domain, "decision": "DISMISS"},
        )
        self.assertEqual(st, 200, dismissed)
        self.assertEqual(dismissed["disposition"], DISPOSITION_REVIEW_DISMISSED)

        st, queue_after = self.app.dispatch("GET", f"/api/v1/alerts/review-queue?domain_id={self.domain}", None)
        self.assertEqual(queue_after["total"], 0)

    def test_http_batch_dedup_and_error_mapping(self) -> None:
        batch = {
            "domain_id": self.domain,
            "alerts": [
                self._alert("HTTP-BATCH-1"),
                self._alert("HTTP-BATCH-1"),
            ],
        }
        st, body = self.app.dispatch("POST", "/api/v1/alerts/backfill", batch)
        self.assertEqual(st, 200, body)
        self.assertEqual(body["mode"], "batch_backfill")
        self.assertEqual(body["total"], 2)
        self.assertEqual(body["duplicate_replays"], 1)
        self.assertEqual(body["disposition_counts"], {DISPOSITION_STOP_LOSS_EXECUTED: 2})

        st, invalid = self.app.dispatch(
            "POST", "/api/v1/alerts/late-backfill",
            {"alert_id": "HTTP-BAD", "domain_id": self.domain},
        )
        self.assertEqual(st, 400)
        self.assertEqual(invalid["error"], "LATE_ALERT_INVALID")

        st, future = self.app.dispatch(
            "POST", "/api/v1/alerts/late-backfill",
            self._alert("HTTP-FUTURE", version=42),
        )
        self.assertEqual(st, 409)
        self.assertEqual(future["error"], "ALERT_VERSION_CONFLICT")

        st, not_found = self.app.dispatch("POST", "/api/v1/does-not-exist", {})
        self.assertEqual(st, 404)

        st, routes = self.app.dispatch("GET", "/routes", None)
        paths = {r["path"] for r in routes["routes"]}
        self.assertIn("/api/v1/alerts/late-backfill", paths)
        self.assertIn("/api/v1/alerts/review/resolve", paths)

    def test_http_accepts_wrapped_envelopes(self) -> None:
        """Gateway envelopes wrapping one alert or a batch under alert/data are unwrapped."""
        st, wrapped_one = self.app.dispatch(
            "POST", "/api/v1/alerts/late-backfill", {"alert": self._alert("HTTP-WRAP-1")}
        )
        self.assertEqual(st, 200, wrapped_one)
        self.assertEqual(wrapped_one["disposition"], DISPOSITION_STOP_LOSS_EXECUTED)

        st, wrapped_batch = self.app.dispatch(
            "POST", "/api/v1/alerts/backfill",
            {"data": {"domain_id": self.domain, "alerts": [
                self._alert("HTTP-WRAP-2", experiment="exp_http_ok"),
                self._alert("HTTP-WRAP-1"),
            ]}},
        )
        self.assertEqual(st, 200, wrapped_batch)
        self.assertEqual(wrapped_batch["total"], 2)
        self.assertEqual(wrapped_batch["duplicate_replays"], 1)
        self.assertEqual(wrapped_batch["disposition_counts"], {DISPOSITION_STOP_LOSS_EXECUTED: 2})

    def test_http_get_single_disposition_by_alert_id(self) -> None:
        st, _ = self.app.dispatch("POST", "/api/v1/alerts/late-backfill", self._alert("HTTP-GET-1"))
        self.assertEqual(st, 200)
        st, body = self.app.dispatch(
            "GET", f"/api/v1/alerts/HTTP-GET-1?domain_id={self.domain}", None
        )
        self.assertEqual(st, 200)
        self.assertTrue(body["found"])
        self.assertEqual(body["disposition"]["alert_id"], "HTTP-GET-1")

        st, missing = self.app.dispatch(
            "GET", f"/api/v1/alerts/NOPE?domain_id={self.domain}", None
        )
        self.assertEqual(st, 200)
        self.assertFalse(missing["found"])


class TestLateAlertBackfillCli(unittest.TestCase):
    def test_cli_backfill_sample_batch_persists_ledger(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "cli_late.sqlite3")
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = cli_main(
                    [
                        "backfill-alerts",
                        "--alerts", str(SAMPLE_DIR / "late_alerts.json"),
                        "--db-path", db_path,
                        "--plan", str(SAMPLE_DIR / "initial_slot_plan.json"),
                    ]
                )
            self.assertEqual(rc, 0)
            report = json.loads(buf.getvalue())
            self.assertEqual(report["mode"], "backfill_alerts")
            self.assertEqual(report["total"], 3)
            self.assertEqual(report["duplicate_replays"], 1)
            self.assertEqual(report["disposition_counts"][DISPOSITION_STOP_LOSS_EXECUTED], 3)
            self.assertEqual(report["review_queue_size"], 0)

            store = MutexWalStore(db_path)
            try:
                with store.transaction() as conn:
                    disposition_count = conn.execute("SELECT COUNT(*) FROM alert_dispositions").fetchone()[0]
                    alert_count = conn.execute("SELECT COUNT(*) FROM late_alerts").fetchone()[0]
                    audit_count = conn.execute("SELECT COUNT(*) FROM freeze_audit_log").fetchone()[0]
                self.assertEqual(disposition_count, 2)  # two distinct alert ids
                self.assertEqual(alert_count, 2)
                self.assertEqual(audit_count, 2)  # both distinct breaches landed; retry added nothing
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
