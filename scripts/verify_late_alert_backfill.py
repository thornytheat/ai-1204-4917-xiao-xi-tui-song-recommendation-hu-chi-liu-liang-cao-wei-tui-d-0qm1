#!/usr/bin/env python3
"""End-to-end verification for the late-alert backfill entry (M8).

Runs the complete operator narrative against a temporary (or ``--db-path``)
SQLite WAL database and emits one reviewable JSON report:

  1. a current-version breach alert lands immediate stop-loss + routing fallback;
  2. the same alert retry is an idempotent replay (no extra reclaim/records);
  3. after the schedule is re-versioned (new generation observing), a late
     old-version alert is held for review and never touches the new slots;
  4. the held alert retry also replays;
  5. the review loop can DISMISS a retired-generation alert or CONFIRM a
     same-experiment moved-segment alert against the current generation.

Run from the repository root:

    PYTHONPATH=src python3 scripts/verify_late_alert_backfill.py
    PYTHONPATH=src python3 scripts/verify_late_alert_backfill.py --db-path /tmp/late.sqlite3
"""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from push_ab_governor.core.mutex_wal_db import MutexWalStore  # noqa: E402
from push_ab_governor.holdout_cohort_vault.contracts import HoldoutPolicy  # noqa: E402
from push_ab_governor.holdout_cohort_vault.service import HoldoutCohortVaultService  # noqa: E402
from push_ab_governor.late_alert_intake.contracts import (  # noqa: E402
    DISPOSITION_PENDING_REVIEW_SUPERSEDED,
    DISPOSITION_REVIEW_CONFIRMED_STOP_LOSS,
    DISPOSITION_REVIEW_DISMISSED,
    DISPOSITION_STOP_LOSS_EXECUTED,
)
from push_ab_governor.late_alert_intake.service import LateAlertIntakeService  # noqa: E402
from push_ab_governor.slot_budget_allocator.contracts import SlotDemand  # noqa: E402
from push_ab_governor.slot_budget_allocator.service import SlotBudgetAllocatorService  # noqa: E402
from push_ab_governor.traffic_freeze_switch.service import TrafficFreezeSwitchService  # noqa: E402

BASELINE = "baseline_digest_push"
SALT = "verify_late_alert_salt_2026q4"


def _wire(db_path: str, domain: str):
    store = MutexWalStore(db_path)
    allocator = SlotBudgetAllocatorService(store)
    vault = HoldoutCohortVaultService(store)
    freezer = TrafficFreezeSwitchService(store, allocator, fallback_strategy=BASELINE)
    intake = LateAlertIntakeService(store, allocator, freezer, vault=vault, default_domain=domain)
    vault.upsert_policy(
        HoldoutPolicy(
            domain_id=domain,
            policy_version=1,
            holdout_low=0,
            holdout_high=500,
            salt=SALT,
            baseline_strategy=BASELINE,
        ),
        total_slots=10000,
    )
    return store, allocator, vault, freezer, intake


def _alert(alert_id: str, experiment: str, version: int, *, reason: str = "UNSUB_HARD_CAP_BREACH") -> dict:
    return {
        "alert_id": alert_id,
        "experiment_id": experiment,
        "plan_version": version,
        "alert_ts": 1733300000.0,
        "severity": "HIGH",
        "reason_code": reason,
        "trigger_metric": "unsub_rate",
        "z_score": 4.6,
        "p_value": 0.000002,
        "source": "verify_script",
    }


def run_narrative(db_path: str) -> dict:
    domain = "verify_late_alert_dom"
    store, allocator, _vault, freezer, intake = _wire(db_path, domain)
    checks: list[dict] = []

    def check(name: str, ok: bool, detail: dict | None = None) -> None:
        checks.append({"check": name, "passed": bool(ok), "detail": detail or {}})
        if not ok:
            raise AssertionError(f"verification check failed: {name} :: {detail}")

    try:
        # ---- Plan v1: four experiments sharing 9,500 assignable slots ----
        allocator.commit_plan(
            domain_id=domain,
            demands=[
                SlotDemand("exp_recall_fresh", "app_push", weight=2.5, priority_rank=10, min_slots=500),
                SlotDemand("exp_silent_winback", "app_push", weight=2.0, priority_rank=20, min_slots=500),
                SlotDemand("exp_evening_digest", "app_push", weight=3.0, priority_rank=30, min_slots=500),
                SlotDemand("exp_price_drop", "app_push", weight=1.5, priority_rank=40, min_slots=500),
            ],
            expected_version=0,
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
        )

        # ---- Step 1: current-version late alert -> immediate stop-loss ----
        a1 = intake.intake_alert(_alert("VERIFY-A1", "exp_silent_winback", 1))
        check(
            "current_alert_stop_loss",
            a1.disposition == DISPOSITION_STOP_LOSS_EXECUTED and a1.reclaimed_slots == 2167,
            {"disposition": a1.disposition, "reclaimed": a1.reclaimed_slots, "ticket": a1.ticket_id},
        )
        check(
            "routing_falls_back_to_baseline",
            bool((a1.routing_check or {}).get("all_routed_to_baseline")),
            a1.routing_check or {},
        )

        # ---- Step 2: identical retry -> replay only ----
        a1_retry = intake.intake_alert(_alert("VERIFY-A1", "exp_silent_winback", 1))
        audit_after_first = len(freezer.audit_history(domain))
        a1_retry2 = intake.intake_alert(_alert("VERIFY-A1", "exp_silent_winback", 1))
        check(
            "retry_idempotent",
            a1_retry.duplicate and a1_retry2.duplicate and a1_retry.ticket_id == a1.ticket_id,
            {"ticket": a1_retry.ticket_id},
        )
        check("retry_adds_no_audit", len(freezer.audit_history(domain)) == audit_after_first == 1)

        # ---- Step 3: re-version the schedule (v2 layout -> new generation id) ----
        current_version = allocator.load_snapshot(domain).plan_version  # 2 after reclaim bump
        allocator.commit_plan(
            domain_id=domain,
            demands=[
                SlotDemand("exp_recall_fresh", "app_push", weight=2.5, priority_rank=10, min_slots=500),
                SlotDemand("exp_silent_winback_v2", "app_push", weight=2.0, priority_rank=20, min_slots=500),
                SlotDemand("exp_evening_digest", "app_push", weight=3.0, priority_rank=30, min_slots=500),
                SlotDemand("exp_price_drop", "app_push", weight=1.5, priority_rank=40, min_slots=500),
            ],
            expected_version=current_version,
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
        )
        v2 = allocator.load_snapshot(domain)
        new_gen_band = next(b for b in v2.bands if b.experiment_id == "exp_silent_winback_v2")
        check(
            "new_generation_active",
            v2.plan_version == current_version + 1 and new_gen_band.status == "ACTIVE"
            and new_gen_band.slot_count == 2167,
            {"plan_version": v2.plan_version, "band": [new_gen_band.low, new_gen_band.high]},
        )

        # ---- Step 4: late OLD-version alert for the retired experiment -> held ----
        a2 = intake.intake_alert(_alert("VERIFY-A2", "exp_silent_winback", 1))
        check(
            "old_version_alert_held",
            a2.disposition == DISPOSITION_PENDING_REVIEW_SUPERSEDED and a2.reclaimed_slots == 0
            and a2.ticket_id is None and a2.review_id is not None,
            {"disposition": a2.disposition, "relation": a2.version_relation, "review_id": a2.review_id},
        )
        untouched = allocator.load_snapshot(domain)
        new_band_after = next(b for b in untouched.bands if b.experiment_id == "exp_silent_winback_v2")
        check(
            "new_version_slots_not_reclaimed",
            new_band_after.status == "ACTIVE" and (new_band_after.low, new_band_after.high) == (
                new_gen_band.low, new_gen_band.high
            ),
            {"band": [new_band_after.low, new_band_after.high], "status": new_band_after.status},
        )
        check("no_freeze_for_new_generation", freezer.get_switch(domain, "exp_silent_winback_v2") is None)

        # ---- Step 5: retry of the stale alert replays ----
        a2_retry = intake.intake_alert(_alert("VERIFY-A2", "exp_silent_winback", 1))
        check("stale_retry_replays", a2_retry.duplicate and a2_retry.review_id == a2.review_id)
        check("review_queue_single", [q["alert_id"] for q in intake.list_review_queue(domain)] == ["VERIFY-A2"])

        # ---- Step 6: reviewer dismisses the retired-generation alert ----
        dismissed = intake.resolve_review(
            alert_id="VERIFY-A2", decision="DISMISS", reviewer="verify_oncall",
            note="old generation retired and replaced by exp_silent_winback_v2; not implicated",
        )
        check("review_dismiss", dismissed.disposition == DISPOSITION_REVIEW_DISMISSED)
        check("queue_empty_after_dismiss", intake.list_review_queue(domain) == [])

        # ---- Step 7 (second domain): same experiment id moved segment -> confirm stop-loss ----
        review_domain = "verify_review_confirm_dom"
        store2, alloc2, _vault2, freezer2, intake2 = _wire(
            str(Path(db_path).with_name("verify_review.sqlite3")), review_domain
        )
        try:
            alloc2.commit_plan(
                domain_id=review_domain,
                demands=[
                    SlotDemand("exp_safe", "app_push", weight=3.0, priority_rank=10),
                    SlotDemand("exp_evolving", "app_push", weight=2.0, priority_rank=20),
                ],
                expected_version=0,
                total_slots=10000,
                holdout_low=0,
                holdout_high=500,
            )
            alloc2.commit_plan(
                domain_id=review_domain,
                demands=[
                    SlotDemand("exp_safe", "app_push", weight=3.0, priority_rank=10),
                    SlotDemand("exp_evolving", "app_push", weight=1.0, priority_rank=20),
                    SlotDemand("exp_extra", "app_push", weight=2.0, priority_rank=30),
                ],
                expected_version=1,
                total_slots=10000,
                holdout_low=0,
                holdout_high=500,
            )
            held = intake2.intake_alert(_alert("VERIFY-R1", "exp_evolving", 1))
            moved_band = alloc2.load_snapshot(review_domain)
            evolving = next(b for b in moved_band.bands if b.experiment_id == "exp_evolving")
            check(
                "moved_segment_held",
                held.disposition == DISPOSITION_PENDING_REVIEW_SUPERSEDED
                and (evolving.low, evolving.high) == (5250, 6833) and evolving.status == "ACTIVE",
                {"disposition": held.disposition, "band": [evolving.low, evolving.high]},
            )
            confirmed = intake2.resolve_review(
                alert_id="VERIFY-R1", decision="CONFIRM_STOP_LOSS", reviewer="verify_oncall",
                note="current generation still breaches",
            )
            check(
                "review_confirm_stop_loss",
                confirmed.disposition == DISPOSITION_REVIEW_CONFIRMED_STOP_LOSS
                and confirmed.reclaimed_slots == 1583
                and bool((confirmed.routing_check or {}).get("all_routed_to_baseline")),
                {"ticket": confirmed.ticket_id, "reclaimed": confirmed.reclaimed_slots},
            )
            final_snap = alloc2.load_snapshot(review_domain)
            check("review_domain_conserved", final_snap.is_conserved)
        finally:
            store2.close()

        # ---- Ledger summary for the report ----
        report = {
            "mode": "verify_late_alert_backfill",
            "db_path": db_path,
            "all_checks_passed": all(c["passed"] for c in checks),
            "checks": checks,
            "main_domain_dispositions": [d.to_dict() for d in intake.list_dispositions(domain)],
            "main_domain_audit": [e.to_dict() for e in freezer.audit_history(domain)],
            "main_domain_review_actions": intake.review_actions(domain),
            "final_snapshot": (allocator.load_snapshot(domain).to_dict() if allocator.load_snapshot(domain) else None),
        }
        return report
    finally:
        store.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Verify late-alert backfill adjudication narrative")
    parser.add_argument("--db-path", default=None, help="Persistent SQLite path (default: temp dir)")
    args = parser.parse_args(argv)

    cleanup: tempfile.TemporaryDirectory | None = None
    if args.db_path:
        db_path = args.db_path
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    else:
        cleanup = tempfile.TemporaryDirectory(prefix="verify_late_alert_")
        db_path = str(Path(cleanup.name) / "verify_governor.sqlite3")

    try:
        report = run_narrative(db_path)
    except Exception as exc:  # noqa: BLE001 - report failure as structured JSON
        print(json.dumps({"mode": "verify_late_alert_backfill", "all_checks_passed": False,
                          "error": f"{type(exc).__name__}: {exc}"}, ensure_ascii=False, indent=2))
        return 1
    finally:
        if cleanup is not None:
            cleanup.cleanup()

    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report["all_checks_passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
