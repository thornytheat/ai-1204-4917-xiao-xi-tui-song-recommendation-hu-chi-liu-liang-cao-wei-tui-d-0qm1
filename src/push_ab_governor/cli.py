"""CLI entrypoint for Push A/B Governor (demo, degraded, allocate, evaluate, journal)."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path
from typing import Any, Sequence

from push_ab_governor.core.mutex_wal_db import (
    MutexWalStore,
    OptimisticLockError,
    load_policy_config,
)
from push_ab_governor.holdout_cohort_vault.contracts import HoldoutPolicy
from push_ab_governor.holdout_cohort_vault.service import HoldoutCohortVaultService
from push_ab_governor.mutex_overlap_auditor.contracts import SlotClaim
from push_ab_governor.mutex_overlap_auditor.service import MutexOverlapAuditorService
from push_ab_governor.push_exp_journal.service import PushExpJournalService
from push_ab_governor.late_alert_intake.service import LateAlertIntakeService
from push_ab_governor.slot_budget_allocator.contracts import SlotDemand
from push_ab_governor.slot_budget_allocator.service import SlotBudgetAllocatorService
from push_ab_governor.traffic_freeze_switch.service import TrafficFreezeSwitchService
from push_ab_governor.tripwire_evaluator.service import TripwireEvaluatorService
from push_ab_governor.unsub_guardrail_agg.service import UnsubGuardrailAggService


def _default_sample_dir() -> Path:
    return Path(__file__).resolve().parents[2] / "sample_data"


def _load_json(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def _demands_from_raw(raw_demands: Sequence[dict[str, Any]]) -> list[SlotDemand]:
    return [
        SlotDemand(
            experiment_id=str(item["experiment_id"]),
            channel=str(item.get("channel", "app_push")),
            weight=float(item["weight"]),
            priority_rank=int(item.get("priority_rank", 100)),
            min_slots=int(item.get("min_slots", 0)),
            max_slots=int(item["max_slots"]) if item.get("max_slots") is not None else None,
        )
        for item in raw_demands
    ]


def _discover_user_in_band(
    vault: HoldoutCohortVaultService,
    snapshot: Any,
    target_experiment: str,
    freeze_digest: str,
    max_probe: int = 2000,
) -> tuple[str, Any]:
    """Find a synthetic user routing to target_experiment for end-to-end cache invalidation demo."""
    for idx in range(max_probe):
        uid = f"demo_user_{idx:05d}"
        decision = vault.route_user(
            user_id=uid,
            snapshot=snapshot,
            freeze_digest=freeze_digest,
        )
        if decision.assigned_target == target_experiment:
            return uid, decision
    uid = "demo_user_fallback"
    return uid, vault.route_user(user_id=uid, snapshot=snapshot, freeze_digest=freeze_digest)


def run_demo(db_path: str | None = None, export_path: str | None = None) -> dict[str, Any]:
    """Run full cross-module push traffic governance workflow from allocation to freeze journal."""
    sample_dir = _default_sample_dir()
    plan_doc = _load_json(sample_dir / "initial_slot_plan.json")
    breach_doc = _load_json(sample_dir / "breach_guardrail_stream.json")
    policy_cfg = load_policy_config()

    cleanup_dir: tempfile.TemporaryDirectory[str] | None = None
    if db_path is None:
        cleanup_dir = tempfile.TemporaryDirectory(prefix="push_gov_demo_")
        resolved_db = str(Path(cleanup_dir.name) / "demo_governor.sqlite3")
    else:
        resolved_db = db_path

    try:
        store = MutexWalStore(resolved_db)
        allocator = SlotBudgetAllocatorService(store)
        auditor = MutexOverlapAuditorService()
        vault = HoldoutCohortVaultService(store)
        aggregator = UnsubGuardrailAggService(
            default_welford_eps=float(policy_cfg["guardrail_thresholds"]["welford_eps"])
        )
        tripwire = TripwireEvaluatorService.from_policy_dict(policy_cfg)
        freezer = TrafficFreezeSwitchService(
            store,
            allocator,
            fallback_strategy=str(policy_cfg["freeze_policy"]["fallback_strategy"]),
        )
        journal = PushExpJournalService(store)

        domain_id = str(plan_doc["domain_id"])
        initial_snapshot = allocator.commit_plan(
            domain_id=domain_id,
            demands=_demands_from_raw(plan_doc["demands"]),
            expected_version=0,
            total_slots=int(plan_doc["total_slots"]),
            holdout_low=int(plan_doc["holdout_low"]),
            holdout_high=int(plan_doc["holdout_high"]),
        )
        initial_audit = auditor.audit_snapshot(initial_snapshot, strict_reject=True)

        vault.upsert_policy(
            HoldoutPolicy(
                domain_id=domain_id,
                policy_version=int(plan_doc["policy_version"]),
                holdout_low=int(plan_doc["holdout_low"]),
                holdout_high=int(plan_doc["holdout_high"]),
                salt=str(plan_doc["holdout_salt"]),
                baseline_strategy=str(plan_doc["baseline_strategy"]),
            ),
            total_slots=initial_snapshot.total_slots,
        )

        initial_freeze_digest = freezer.current_freeze_digest(domain_id)
        breach_user_id, before_freeze_route = _discover_user_in_band(
            vault,
            initial_snapshot,
            "exp_silent_winback_aggressive",
            initial_freeze_digest,
        )

        stream_result = aggregator.aggregate_raw_stream(
            breach_doc["events"],
            evaluation_cutoff_ts=float(breach_doc["evaluation_cutoff_ts"]),
        )
        decisions = tripwire.evaluate_stream(
            stream_result,
            baseline_id=str(breach_doc["baseline_id"]),
        )
        breached = tripwire.breached_experiments(decisions)

        stop_loss_orders = [
            freezer.execute_freeze(domain_id=domain_id, decision=dec)
            for dec in breached
        ]

        post_snapshot = allocator.load_snapshot(domain_id)
        assert post_snapshot is not None
        post_audit = auditor.audit_snapshot(post_snapshot, strict_reject=True)
        post_freeze_digest = freezer.current_freeze_digest(domain_id)

        after_freeze_route = vault.route_user(
            user_id=breach_user_id,
            snapshot=post_snapshot,
            freeze_digest=post_freeze_digest,
            frozen_experiments=freezer.blocked_experiments(domain_id),
        )
        purged_stale = vault.purge_stale_cache(
            snapshot=post_snapshot,
            freeze_digest=post_freeze_digest,
        )
        cache_audit = vault.audit_cache_alignment(
            snapshot=post_snapshot,
            freeze_digest=post_freeze_digest,
        )

        journal_entry = journal.record_reconciliation(
            snapshot=post_snapshot,
            audit_summary=post_audit,
            cache_audit=cache_audit,
            freeze_switches=freezer.list_switches(domain_id),
            freeze_digest=post_freeze_digest,
            stop_loss_orders=stop_loss_orders,
            tripwire_decisions=decisions,
        )

        exported_to = None
        if export_path:
            exported_to = str(journal.export_journal_atomic(journal_entry, export_path))

        result = {
            "mode": "demo",
            "wal_journal_mode": store.journal_mode(),
            "initial_allocation": {
                "plan_version": initial_snapshot.plan_version,
                "allocated_slots": initial_snapshot.allocated_slots,
                "holdout_slots": initial_snapshot.holdout_slots,
                "free_slots": initial_snapshot.free_slots,
                "overlap_free": initial_audit.overlap_free,
            },
            "guardrail_stream": {
                "total_events_seen": stream_result.total_events_seen,
                "total_valid_events": stream_result.total_valid_events,
                "future_leaked_filtered": stream_result.total_future_leaked,
            },
            "stop_loss_orders": [o.to_dict() for o in stop_loss_orders],
            "cache_invalidation_check": {
                "probe_user_id": breach_user_id,
                "before_freeze_target": before_freeze_route.assigned_target,
                "after_freeze_target": after_freeze_route.assigned_target,
                "invalidated_stale_entry": after_freeze_route.invalidated_stale_entry,
                "purged_other_stale_entries": purged_stale,
                "cache_aligned": cache_audit.cache_aligned,
            },
            "journal": journal_entry.to_dict(),
            "exported_path": exported_to,
        }
        store.close()
        return result
    finally:
        if cleanup_dir is not None:
            cleanup_dir.cleanup()


def run_degraded() -> dict[str, Any]:
    """Execute all degraded edge-case checks and return structured verification diagnostics."""
    sample_dir = _default_sample_dir()
    degraded_doc = _load_json(sample_dir / "degraded_edge_cases.json")
    overlap_doc = _load_json(sample_dir / "overlap_and_stale_requests.json")

    aggregator = UnsubGuardrailAggService()
    auditor = MutexOverlapAuditorService()
    store = MutexWalStore(":memory:")
    allocator = SlotBudgetAllocatorService(store)

    # 1. Future leakage + causal anomaly guard
    fut_cfg = degraded_doc["future_leakage_scenario"]
    fut_res = aggregator.aggregate_raw_stream(
        fut_cfg["events"],
        evaluation_cutoff_ts=float(fut_cfg["evaluation_cutoff_ts"]),
    )

    # 2. Welford large offset & constant series stability
    welford_cfg = degraded_doc["welford_stability_scenario"]
    large_stats, large_norm = aggregator.summarize_fatigue_series(welford_cfg["large_offset_series"])
    const_stats, const_norm = aggregator.summarize_fatigue_series(welford_cfg["constant_series"])

    # 3. Empty delivery / zero positive / zero click cohorts
    zero_cfg = degraded_doc["empty_positive_scenario"]
    zero_res = aggregator.aggregate_raw_stream(
        zero_cfg["events"],
        evaluation_cutoff_ts=float(zero_cfg["evaluation_cutoff_ts"]),
        known_experiments=zero_cfg["known_experiments"],
    )

    # 4. Fractional Hamilton slot conservation across 7 equal-weight experiments
    ham_cfg = degraded_doc["fractional_hamilton_scenario"]
    ham_snap = allocator.commit_plan(
        domain_id="degraded_hamilton_domain",
        demands=_demands_from_raw(ham_cfg["demands"]),
        expected_version=0,
        total_slots=int(ham_cfg["total_slots"]),
        holdout_low=int(ham_cfg["holdout_low"]),
        holdout_high=int(ham_cfg["holdout_high"]),
    )

    # 5. Stale optimistic lock rejection
    stale_rejected = False
    stale_error_code = ""
    try:
        allocator.commit_plan(
            domain_id="degraded_hamilton_domain",
            demands=_demands_from_raw(overlap_doc["stale_commit_attempt"]["demands"]),
            expected_version=int(overlap_doc["stale_commit_attempt"]["expected_version"]),
            total_slots=10000,
            holdout_low=0,
            holdout_high=500,
        )
    except OptimisticLockError as exc:
        stale_rejected = True
        stale_error_code = exc.error_code

    # 6. Priority arbitration order invariance & half-open endpoint check
    raw_claims = [
        SlotClaim(
            experiment_id=str(c["experiment_id"]),
            channel=str(c["channel"]),
            low=int(c["low"]),
            high=int(c["high"]),
            priority_rank=int(c["priority_rank"]),
            created_seq=int(c["created_seq"]),
        )
        for c in overlap_doc["conflicting_claims"]
    ]
    fwd_audit = auditor.audit_claims(
        domain_id="degraded_mutex",
        claims=raw_claims,
        total_slots=10000,
        holdout_low=0,
        holdout_high=500,
    )
    rev_audit = auditor.audit_claims(
        domain_id="degraded_mutex",
        claims=list(reversed(raw_claims)),
        total_slots=10000,
        holdout_low=0,
        holdout_high=500,
    )

    store.close()
    return {
        "mode": "degraded",
        "future_leakage": fut_res.to_dict(),
        "welford_large_offset": {
            "stats": large_stats.to_dict(),
            "normalized_sample": large_norm,
        },
        "welford_constant_series": {
            "stats": const_stats.to_dict(),
            "normalized_sample": const_norm,
        },
        "empty_positive_cohorts": zero_res.to_dict(),
        "fractional_hamilton": {
            "allocated_slots": ham_snap.allocated_slots,
            "holdout_slots": ham_snap.holdout_slots,
            "free_slots": ham_snap.free_slots,
            "is_conserved": ham_snap.is_conserved,
            "quotas": {b.experiment_id: b.slot_count for b in ham_snap.bands},
        },
        "stale_version_guard": {
            "rejected": stale_rejected,
            "error_code": stale_error_code,
        },
        "priority_order_invariance": {
            "forward_accepted": [c.experiment_id for c in fwd_audit.accepted_claims],
            "reverse_accepted": [c.experiment_id for c in rev_audit.accepted_claims],
            "order_invariant": [c.experiment_id for c in fwd_audit.accepted_claims]
            == [c.experiment_id for c in rev_audit.accepted_claims],
            "conflict_count": len(fwd_audit.conflicts),
        },
    }


def run_backfill_alerts(
    alerts_path: str | Path,
    db_path: str,
    *,
    plan_path: str | Path | None = None,
    domain_override: str | None = None,
) -> dict[str, Any]:
    """Load a late-alert batch file and run version-aware backfill adjudication."""
    alerts_doc = _load_json(Path(alerts_path))
    if isinstance(alerts_doc, list):
        raw_alerts: list[dict[str, Any]] = alerts_doc
        envelope_domain = None
    elif isinstance(alerts_doc, dict):
        if alerts_doc.get("alert_id") and not (
            alerts_doc.get("alerts") or alerts_doc.get("items") or alerts_doc.get("late_alerts")
        ):
            # A single alert object rather than a batch envelope.
            raw_alerts = [alerts_doc]
        else:
            raw_alerts = list(
                alerts_doc.get("alerts")
                or alerts_doc.get("items")
                or alerts_doc.get("late_alerts")
                or []
            )
        envelope_domain = alerts_doc.get("domain_id")
    else:
        raise ValueError("alerts file must contain a JSON object or array")

    policy_cfg = load_policy_config()
    default_domain = str(domain_override or envelope_domain or policy_cfg["domain_id"])

    store = MutexWalStore(db_path)
    try:
        allocator = SlotBudgetAllocatorService(store)
        vault = HoldoutCohortVaultService(store)
        freezer = TrafficFreezeSwitchService(
            store,
            allocator,
            fallback_strategy=str(policy_cfg["freeze_policy"]["fallback_strategy"]),
        )

        if plan_path is not None:
            plan_doc = _load_json(Path(plan_path))
            plan_domain = str(plan_doc.get("domain_id", default_domain))
            snapshot = allocator.commit_plan(
                domain_id=plan_domain,
                demands=_demands_from_raw(plan_doc["demands"]),
                expected_version=int(plan_doc.get("expected_version", 0)),
                total_slots=int(plan_doc.get("total_slots", policy_cfg["total_slots"])),
                holdout_low=int(plan_doc.get("holdout_low", policy_cfg["holdout_band"]["low"])),
                holdout_high=int(plan_doc.get("holdout_high", policy_cfg["holdout_band"]["high"])),
            )
            holdout_cfg = policy_cfg["holdout_band"]
            vault.upsert_policy(
                HoldoutPolicy(
                    domain_id=plan_domain,
                    policy_version=int(plan_doc.get("policy_version", holdout_cfg["policy_version"])),
                    holdout_low=snapshot.holdout_low,
                    holdout_high=snapshot.holdout_high,
                    salt=str(plan_doc.get("holdout_salt", holdout_cfg["salt"])),
                    baseline_strategy=str(
                        plan_doc.get("baseline_strategy", holdout_cfg["baseline_strategy"])
                    ),
                ),
                total_slots=snapshot.total_slots,
            )
            default_domain = plan_domain

        intake = LateAlertIntakeService(
            store,
            allocator,
            freezer,
            vault=vault,
            default_domain=default_domain,
        )

        normalized: list[dict[str, Any]] = []
        for item in raw_alerts:
            if isinstance(item, dict) and not item.get("domain_id"):
                item = {**item, "domain_id": default_domain}
            normalized.append(item)

        dispositions = intake.intake_batch(normalized)
        records = [d.to_dict() for d in dispositions]
        counts: dict[str, int] = {}
        duplicates = 0
        for record in records:
            code = str(record["disposition"])
            counts[code] = counts.get(code, 0) + 1
            if record.get("duplicate"):
                duplicates += 1

        review_queue = intake.list_review_queue(default_domain)
        return {
            "mode": "backfill_alerts",
            "db_path": db_path,
            "domain_id": default_domain,
            "total": len(records),
            "duplicate_replays": duplicates,
            "disposition_counts": counts,
            "results": records,
            "review_queue_size": len(review_queue),
            "review_queue": review_queue,
        }
    finally:
        store.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="push_ab_governor.cli",
        description="Push recommendation mutual-exclusion traffic slot and unsubscribe breaker CLI",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="Run full end-to-end allocation, freeze, and reconciliation demo")
    p_demo.add_argument("--db-path", default=None, help="Optional SQLite WAL path")
    p_demo.add_argument("--export", default=None, help="Optional atomic JSON export path")

    sub.add_parser("degraded", help="Run degraded boundary scenarios and emit diagnostics JSON")

    p_alloc = sub.add_parser("allocate", help="Commit a slot plan JSON via Hamilton method")
    p_alloc.add_argument("--plan", required=True, help="Path to slot plan JSON file")
    p_alloc.add_argument("--db-path", default=":memory:", help="SQLite WAL database path")
    p_alloc.add_argument("--expected-version", type=int, default=None, help="Override expected plan version")

    p_eval = sub.add_parser("evaluate", help="Aggregate guardrail stream and run tripwire evaluation")
    p_eval.add_argument("--stream", required=True, help="Path to guardrail event stream JSON file")
    p_eval.add_argument("--cutoff", type=float, default=None, help="Override evaluation cutoff timestamp")
    p_eval.add_argument("--baseline", default=None, help="Override baseline cohort ID")

    p_jrn = sub.add_parser("journal", help="Reconcile persisted WAL state and optionally export JSON")
    p_jrn.add_argument("--db-path", required=True, help="SQLite WAL database path")
    p_jrn.add_argument("--domain", default="push_global_mutex_v1", help="Mutex domain identifier")
    p_jrn.add_argument("--export", default=None, help="Optional atomic JSON export path")

    def _add_backfill_args(p: argparse.ArgumentParser) -> None:
        p.add_argument("--alerts", required=True, help="Path to late alerts JSON file")
        p.add_argument("--db-path", required=True, help="SQLite WAL database path")
        p.add_argument("--plan", default=None, help="Optional slot plan JSON to commit first")
        p.add_argument("--domain", default=None, help="Override domain identifier")

    p_backfill = sub.add_parser(
        "backfill-alerts",
        help="Receive late circuit-breaker alerts and adjudicate version-scoped stop-loss",
    )
    _add_backfill_args(p_backfill)
    p_backfill_alias = sub.add_parser("backfill", help="Alias for `backfill-alerts`")
    _add_backfill_args(p_backfill_alias)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "demo":
        payload = run_demo(db_path=args.db_path, export_path=args.export)
    elif args.command == "degraded":
        payload = run_degraded()
    elif args.command == "allocate":
        plan_doc = _load_json(Path(args.plan))
        store = MutexWalStore(args.db_path)
        allocator = SlotBudgetAllocatorService(store)
        expected = (
            args.expected_version
            if args.expected_version is not None
            else int(plan_doc.get("expected_version", 0))
        )
        snap = allocator.commit_plan(
            domain_id=str(plan_doc["domain_id"]),
            demands=_demands_from_raw(plan_doc["demands"]),
            expected_version=expected,
            total_slots=int(plan_doc.get("total_slots", 10000)),
            holdout_low=int(plan_doc.get("holdout_low", 0)),
            holdout_high=int(plan_doc.get("holdout_high", 500)),
        )
        store.close()
        payload = snap.to_dict()
    elif args.command == "evaluate":
        stream_doc = _load_json(Path(args.stream))
        cutoff = args.cutoff if args.cutoff is not None else float(stream_doc["evaluation_cutoff_ts"])
        baseline_id = args.baseline or str(stream_doc.get("baseline_id", "holdout_baseline"))
        aggregator = UnsubGuardrailAggService()
        tripwire = TripwireEvaluatorService.from_policy_dict(load_policy_config())
        agg = aggregator.aggregate_raw_stream(stream_doc["events"], evaluation_cutoff_ts=cutoff)
        decisions = tripwire.evaluate_stream(agg, baseline_id=baseline_id)
        payload = {
            "aggregation": agg.to_dict(),
            "decisions": {k: v.to_dict() for k, v in decisions.items()},
        }
    elif args.command == "journal":
        store = MutexWalStore(args.db_path)
        allocator = SlotBudgetAllocatorService(store)
        auditor = MutexOverlapAuditorService()
        vault = HoldoutCohortVaultService(store)
        freezer = TrafficFreezeSwitchService(store, allocator)
        journal_svc = PushExpJournalService(store)

        snapshot = allocator.load_snapshot(args.domain)
        if snapshot is None:
            store.close()
            print(json.dumps({"error": f"domain '{args.domain}' has no committed plan"}, ensure_ascii=False))
            return 1

        audit_summary = auditor.audit_snapshot(snapshot, strict_reject=False)
        freeze_digest = freezer.current_freeze_digest(args.domain)
        if vault.load_policy(args.domain) is None:
            vault.upsert_policy(
                HoldoutPolicy(
                    domain_id=args.domain,
                    policy_version=1,
                    holdout_low=snapshot.holdout_low,
                    holdout_high=snapshot.holdout_high,
                    salt="default_salt",
                ),
                total_slots=snapshot.total_slots,
            )
        cache_audit = vault.audit_cache_alignment(snapshot=snapshot, freeze_digest=freeze_digest)
        entry = journal_svc.record_reconciliation(
            snapshot=snapshot,
            audit_summary=audit_summary,
            cache_audit=cache_audit,
            freeze_switches=freezer.list_switches(args.domain),
            freeze_digest=freeze_digest,
        )
        exported_path = None
        if args.export:
            exported_path = str(journal_svc.export_journal_atomic(entry, args.export))
        store.close()
        payload = {"journal": entry.to_dict(), "exported_path": exported_path}
    elif args.command in ("backfill-alerts", "backfill"):
        payload = run_backfill_alerts(
            args.alerts,
            args.db_path,
            plan_path=args.plan,
            domain_override=args.domain,
        )
    else:
        parser.error(f"unknown command: {args.command}")
        return 2

    print(json.dumps(payload, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
