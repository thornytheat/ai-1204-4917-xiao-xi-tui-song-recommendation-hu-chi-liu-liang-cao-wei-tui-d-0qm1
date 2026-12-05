"""Pure stdlib ThreadingHTTPServer API and in-process request dispatcher for Push A/B Governor."""

from __future__ import annotations

import argparse
import json
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from push_ab_governor.core.mutex_wal_db import (
    FreezeStateError,
    GovernorError,
    GuardrailValidationError,
    HoldoutViolationError,
    InvalidSlotRangeError,
    LateAlertValidationError,
    LateAlertVersionConflict,
    MutexWalStore,
    OptimisticLockError,
    SlotOverlapError,
    load_policy_config,
)
from push_ab_governor.holdout_cohort_vault.contracts import HoldoutPolicy
from push_ab_governor.holdout_cohort_vault.service import HoldoutCohortVaultService
from push_ab_governor.late_alert_intake.service import LateAlertIntakeService
from push_ab_governor.mutex_overlap_auditor.contracts import SlotClaim
from push_ab_governor.mutex_overlap_auditor.service import MutexOverlapAuditorService
from push_ab_governor.push_exp_journal.service import PushExpJournalService
from push_ab_governor.slot_budget_allocator.contracts import SlotDemand
from push_ab_governor.slot_budget_allocator.service import SlotBudgetAllocatorService
from push_ab_governor.traffic_freeze_switch.service import TrafficFreezeSwitchService
from push_ab_governor.tripwire_evaluator.contracts import GuardrailThresholds, TripwireDecision
from push_ab_governor.tripwire_evaluator.service import TripwireEvaluatorService
from push_ab_governor.unsub_guardrail_agg.service import UnsubGuardrailAggService

REGISTERED_ROUTES: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Liveness and SQLite WAL storage check"},
    {"method": "GET", "path": "/routes", "summary": "Registered governance HTTP endpoints"},
    {"method": "POST", "path": "/api/v1/slots/allocate", "summary": "Commit Hamilton slot plan with optimistic lock"},
    {"method": "POST", "path": "/api/v1/mutex/audit", "summary": "Audit half-open slot claims and arbitrate priorities"},
    {"method": "POST", "path": "/api/v1/holdout/route", "summary": "Route user with holdout protection and cache validation"},
    {"method": "POST", "path": "/api/v1/guardrails/aggregate", "summary": "Aggregate point-in-time push guardrail metrics"},
    {"method": "POST", "path": "/api/v1/tripwire/evaluate", "summary": "Evaluate guardrail breach via two-proportion Z-test"},
    {"method": "POST", "path": "/api/v1/freeze/execute", "summary": "Freeze breaching experiment and reclaim traffic slots"},
    {"method": "POST", "path": "/api/v1/alerts/late-backfill", "summary": "Backfill a late circuit-breaker alert with version-relation adjudication"},
    {"method": "GET", "path": "/api/v1/alerts/dispositions", "summary": "List reviewable late-alert disposition records"},
    {"method": "GET", "path": "/api/v1/alerts/review-queue", "summary": "List version-superseded late alerts awaiting manual review"},
    {"method": "POST", "path": "/api/v1/alerts/review/resolve", "summary": "Confirm stop-loss against current generation or dismiss a held alert"},
    {"method": "GET", "path": "/api/v1/journal/reconcile", "summary": "Reconcile cross-module invariants and persist journal"},
)

# Path aliases accepted by the late-alert backfill entry so upstream callers using
# the freeze/backfill or alert vocabulary reach the same adjudication service.
LATE_ALERT_BACKFILL_ROUTES: frozenset[str] = frozenset(
    {
        "/api/v1/alerts/late-backfill",
        "/api/v1/alerts/late-alert",
        "/api/v1/alerts/late-alerts",
        "/api/v1/alerts/backfill",
        "/api/v1/alerts/ingest",
        "/api/v1/alerts",
        "/api/v1/alert/backfill",
        "/api/v1/alert/late-backfill",
        "/api/v1/late-alerts",
        "/api/v1/late-alert/backfill",
        "/api/v1/freeze/backfill",
        "/api/v1/freeze/backfill-alert",
        "/api/v1/freeze/backfill-late-alert",
        "/api/v1/freeze/alert-backfill",
        "/api/v1/freeze/late-alert",
        "/api/v1/freeze/late-alerts",
        "/api/v1/freeze/late-alert-backfill",
        "/api/v1/circuit-breaker/backfill",
        "/api/v1/circuit-breaker/late-alert",
        "/api/v1/circuit-breaker/late-alerts",
        "/api/v1/breaker/backfill",
        "/api/v1/breaker/late-alert",
    }
)
LATE_ALERT_DISPOSITION_ROUTES: frozenset[str] = frozenset(
    {"/api/v1/alerts/dispositions", "/api/v1/alerts/list"}
)
LATE_ALERT_REVIEW_QUEUE_ROUTES: frozenset[str] = frozenset(
    {"/api/v1/alerts/review-queue", "/api/v1/alerts/reviews", "/api/v1/alerts/review"}
)
LATE_ALERT_REVIEW_RESOLVE_ROUTES: frozenset[str] = frozenset(
    {"/api/v1/alerts/review/resolve", "/api/v1/alerts/review/action"}
)

ERROR_STATUS_MAP: dict[type[GovernorError], int] = {
    OptimisticLockError: 409,
    SlotOverlapError: 409,
    FreezeStateError: 409,
    LateAlertVersionConflict: 409,
    InvalidSlotRangeError: 400,
    HoldoutViolationError: 400,
    GuardrailValidationError: 400,
    LateAlertValidationError: 400,
}


class GovernorApplication:
    """Stateful application container wiring all seven domain services behind pure dispatch()."""

    def __init__(self, db_path: str = ":memory:", policy_path: str | None = None) -> None:
        self.policy = load_policy_config(policy_path)
        self.store = MutexWalStore(db_path)
        self.allocator = SlotBudgetAllocatorService(self.store)
        self.auditor = MutexOverlapAuditorService()
        self.vault = HoldoutCohortVaultService(self.store)
        self.aggregator = UnsubGuardrailAggService(
            default_welford_eps=float(self.policy["guardrail_thresholds"]["welford_eps"])
        )
        self.tripwire = TripwireEvaluatorService.from_policy_dict(self.policy)
        self.freezer = TrafficFreezeSwitchService(
            self.store,
            self.allocator,
            fallback_strategy=str(self.policy["freeze_policy"]["fallback_strategy"]),
        )
        self.journal = PushExpJournalService(self.store)
        self.alert_intake = LateAlertIntakeService(
            self.store,
            self.allocator,
            self.freezer,
            vault=self.vault,
            default_domain=str(self.policy["domain_id"]),
        )
        # Convenience aliases for programmatic callers / alternate entry naming.
        self.late_alert_intake = self.alert_intake
        self.backfill_service = self.alert_intake

    def close(self) -> None:
        self.store.close()

    def dispatch(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
    ) -> tuple[int, dict[str, Any]]:
        """Pure in-process HTTP dispatcher returning (status_code, json_body)."""
        verb = method.upper()
        parsed = urlparse(path)
        route = parsed.path
        query = {k: v[0] for k, v in parse_qs(parsed.query).items() if v}
        body = payload or {}

        try:
            if verb == "GET" and route == "/healthz":
                return 200, {
                    "status": "ok",
                    "service": "push_ab_governor",
                    "journal_mode": self.store.journal_mode(),
                }
            if verb == "GET" and route == "/routes":
                return 200, {"routes": list(REGISTERED_ROUTES)}
            if verb == "POST" and route == "/api/v1/slots/allocate":
                return 200, self._handle_allocate(body)
            if verb == "POST" and route == "/api/v1/mutex/audit":
                return 200, self._handle_mutex_audit(body)
            if verb == "POST" and route == "/api/v1/holdout/route":
                return 200, self._handle_holdout_route(body)
            if verb == "POST" and route == "/api/v1/guardrails/aggregate":
                return 200, self._handle_guardrail_aggregate(body)
            if verb == "POST" and route == "/api/v1/tripwire/evaluate":
                return 200, self._handle_tripwire_evaluate(body)
            if verb == "POST" and route == "/api/v1/freeze/execute":
                return 200, self._handle_freeze_execute(body)
            if verb == "POST" and route in LATE_ALERT_BACKFILL_ROUTES:
                return 200, self._handle_late_alert_backfill(body)
            if verb == "GET" and route == "/api/v1/alerts":
                return 200, self._handle_alert_dispositions(
                    query.get("domain_id") or str(self.policy["domain_id"]), None
                )
            if verb == "GET" and route in LATE_ALERT_DISPOSITION_ROUTES:
                return 200, self._handle_alert_dispositions(
                    query.get("domain_id") or str(self.policy["domain_id"]),
                    query.get("alert_id"),
                )
            if verb == "GET" and route in LATE_ALERT_REVIEW_QUEUE_ROUTES:
                domain_id = query.get("domain_id") or str(self.policy["domain_id"])
                return 200, {
                    "domain_id": domain_id,
                    "total": len(self.alert_intake.list_review_queue(domain_id)),
                    "review_queue": self.alert_intake.list_review_queue(domain_id),
                }
            if verb == "GET" and route == "/api/v1/alerts/review-actions":
                domain_id = query.get("domain_id") or str(self.policy["domain_id"])
                return 200, {
                    "domain_id": domain_id,
                    "actions": self.alert_intake.review_actions(domain_id, query.get("alert_id")),
                }
            if verb == "POST" and route in LATE_ALERT_REVIEW_RESOLVE_ROUTES:
                return 200, self._handle_alert_review_resolve(body)
            if verb == "POST" and route in LATE_ALERT_REVIEW_QUEUE_ROUTES:
                return 200, self._handle_alert_review_resolve(body)
            if verb == "GET" and route.startswith("/api/v1/alerts/"):
                alert_id = route.rsplit("/", 1)[-1]
                return 200, self._handle_alert_dispositions(
                    query.get("domain_id") or str(self.policy["domain_id"]), alert_id
                )
            if verb == "GET" and route == "/api/v1/journal/reconcile":
                domain_id = query.get("domain_id") or str(self.policy["domain_id"])
                return 200, self._handle_journal_reconcile(domain_id)
            return 404, {"error": "NOT_FOUND", "message": f"unknown route: {verb} {route}"}
        except GovernorError as exc:
            status = ERROR_STATUS_MAP.get(type(exc), 400)
            return status, {
                "error": exc.error_code,
                "message": exc.message,
                "details": exc.details,
            }
        except (KeyError, TypeError, ValueError) as exc:
            return 400, {"error": "BAD_REQUEST", "message": str(exc)}

    def _handle_allocate(self, body: dict[str, Any]) -> dict[str, Any]:
        domain_id = str(body.get("domain_id", self.policy["domain_id"]))
        total_slots = int(body.get("total_slots", self.policy["total_slots"]))
        holdout_cfg = self.policy["holdout_band"]
        holdout_low = int(body.get("holdout_low", holdout_cfg["low"]))
        holdout_high = int(body.get("holdout_high", holdout_cfg["high"]))
        expected_version = int(body.get("expected_version", 0))
        target_budget = body.get("target_budget_slots")

        demands = [
            SlotDemand(
                experiment_id=str(item["experiment_id"]),
                channel=str(item.get("channel", "app_push")),
                weight=float(item["weight"]),
                priority_rank=int(item.get("priority_rank", 100)),
                min_slots=int(item.get("min_slots", 0)),
                max_slots=int(item["max_slots"]) if item.get("max_slots") is not None else None,
            )
            for item in body["demands"]
        ]
        snapshot = self.allocator.commit_plan(
            domain_id=domain_id,
            demands=demands,
            expected_version=expected_version,
            total_slots=total_slots,
            holdout_low=holdout_low,
            holdout_high=holdout_high,
            target_budget_slots=int(target_budget) if target_budget is not None else None,
        )
        if self.vault.load_policy(domain_id) is None or "holdout_salt" in body or "policy_version" in body:
            self.vault.upsert_policy(
                HoldoutPolicy(
                    domain_id=domain_id,
                    policy_version=int(body.get("policy_version", holdout_cfg["policy_version"])),
                    holdout_low=holdout_low,
                    holdout_high=holdout_high,
                    salt=str(body.get("holdout_salt", holdout_cfg["salt"])),
                    baseline_strategy=str(body.get("baseline_strategy", holdout_cfg["baseline_strategy"])),
                ),
                total_slots=total_slots,
            )
        return snapshot.to_dict()

    def _handle_mutex_audit(self, body: dict[str, Any]) -> dict[str, Any]:
        domain_id = str(body.get("domain_id", self.policy["domain_id"]))
        total_slots = int(body.get("total_slots", self.policy["total_slots"]))
        holdout_low = int(body.get("holdout_low", self.policy["holdout_band"]["low"]))
        holdout_high = int(body.get("holdout_high", self.policy["holdout_band"]["high"]))
        strict_reject = bool(body.get("strict_reject", False))
        claims = [
            SlotClaim(
                experiment_id=str(c["experiment_id"]),
                channel=str(c.get("channel", "app_push")),
                low=int(c["low"]),
                high=int(c["high"]),
                priority_rank=int(c.get("priority_rank", 100)),
                created_seq=int(c.get("created_seq", idx)),
            )
            for idx, c in enumerate(body["claims"])
        ]
        summary = self.auditor.audit_claims(
            domain_id=domain_id,
            claims=claims,
            total_slots=total_slots,
            holdout_low=holdout_low,
            holdout_high=holdout_high,
            strict_reject=strict_reject,
        )
        return summary.to_dict()

    def _handle_holdout_route(self, body: dict[str, Any]) -> dict[str, Any]:
        domain_id = str(body.get("domain_id", self.policy["domain_id"]))
        user_id = str(body["user_id"])
        snapshot = self.allocator.load_snapshot(domain_id)
        if snapshot is None:
            raise InvalidSlotRangeError(f"domain '{domain_id}' has no active slot allocation")
        if "policy_version" in body or "holdout_salt" in body:
            existing = self.vault.load_policy(domain_id)
            self.vault.upsert_policy(
                HoldoutPolicy(
                    domain_id=domain_id,
                    policy_version=int(body.get("policy_version", existing.policy_version if existing else 1)),
                    holdout_low=int(body.get("holdout_low", snapshot.holdout_low)),
                    holdout_high=int(body.get("holdout_high", snapshot.holdout_high)),
                    salt=str(body.get("holdout_salt", existing.salt if existing else self.policy["holdout_band"]["salt"])),
                    baseline_strategy=str(
                        body.get(
                            "baseline_strategy",
                            existing.baseline_strategy if existing else self.policy["holdout_band"]["baseline_strategy"],
                        )
                    ),
                ),
                total_slots=snapshot.total_slots,
            )
        freeze_digest = self.freezer.current_freeze_digest(domain_id)
        decision = self.vault.route_user(
            user_id=user_id,
            snapshot=snapshot,
            freeze_digest=freeze_digest,
            frozen_experiments=self.freezer.blocked_experiments(domain_id),
        )
        return decision.to_dict()

    def _handle_guardrail_aggregate(self, body: dict[str, Any]) -> dict[str, Any]:
        cutoff_ts = float(body["evaluation_cutoff_ts"])
        known = body.get("known_experiments", [])
        result = self.aggregator.aggregate_raw_stream(
            body["events"],
            evaluation_cutoff_ts=cutoff_ts,
            known_experiments=known,
        )
        return result.to_dict()

    def _handle_tripwire_evaluate(self, body: dict[str, Any]) -> dict[str, Any]:
        cutoff_ts = float(body["evaluation_cutoff_ts"])
        baseline_id = str(body.get("baseline_id", "holdout_baseline"))
        agg = self.aggregator.aggregate_raw_stream(
            body["events"],
            evaluation_cutoff_ts=cutoff_ts,
        )
        thresholds = None
        if "thresholds" in body:
            cfg = body["thresholds"]
            thresholds = GuardrailThresholds(
                max_unsub_rate=float(cfg.get("max_unsub_rate", 0.015)),
                max_complaint_rate=float(cfg.get("max_complaint_rate", 0.004)),
                max_unsub_abs_lift=float(cfg.get("max_unsub_abs_lift", 0.006)),
                max_complaint_abs_lift=float(cfg.get("max_complaint_abs_lift", 0.002)),
                alpha=float(cfg.get("alpha", 0.05)),
                min_deliveries=int(cfg.get("min_deliveries", 200)),
            )
        decisions = self.tripwire.evaluate_stream(agg, baseline_id=baseline_id, thresholds=thresholds)
        return {
            "cutoff_ts": cutoff_ts,
            "baseline_id": baseline_id,
            "decisions": {k: v.to_dict() for k, v in decisions.items()},
        }

    def _handle_freeze_execute(self, body: dict[str, Any]) -> dict[str, Any]:
        domain_id = str(body.get("domain_id", self.policy["domain_id"]))
        decision_raw = body["decision"]
        decision = TripwireDecision(
            experiment_id=str(decision_raw["experiment_id"]),
            baseline_id=str(decision_raw.get("baseline_id", "holdout_baseline")),
            verdict=str(decision_raw.get("verdict", "BREACH_FREEZE")),
            should_freeze=bool(decision_raw["should_freeze"]),
            severity=str(decision_raw.get("severity", "HIGH")),
            reason_code=str(decision_raw.get("reason_code", "UNSUB_HARD_CAP_BREACH")),
            trigger_metric=str(decision_raw.get("trigger_metric", "unsub_rate")),
            z_score=float(decision_raw.get("z_score", 0.0)),
            p_value=float(decision_raw.get("p_value", 0.0)),
            treatment_deliveries=int(decision_raw.get("treatment_deliveries", 0)),
            baseline_deliveries=int(decision_raw.get("baseline_deliveries", 0)),
            unsub_test=None,
            complaint_test=None,
            recommended_action=str(decision_raw.get("recommended_action", "FREEZE_AND_RECLAIM_SLOTS")),
        )
        order = self.freezer.execute_freeze(
            domain_id=domain_id,
            decision=decision,
            fallback_strategy=body.get("fallback_strategy"),
            force_override=bool(body.get("force_override", False)),
        )
        snapshot = self.allocator.load_snapshot(domain_id)
        if snapshot is not None and self.vault.load_policy(domain_id) is not None:
            self.vault.purge_stale_cache(
                snapshot=snapshot,
                freeze_digest=order.freeze_digest,
            )
        return order.to_dict()

    @staticmethod
    def _extract_alert_batch(body: Any) -> list[Any] | None:
        """Return the alert list when the envelope is a batch, else None for a single alert."""
        if isinstance(body, list):
            return body
        if isinstance(body, dict):
            for key in ("alerts", "items", "late_alerts", "alert_batch", "events"):
                value = body.get(key)
                if isinstance(value, list):
                    return value
        return None

    def _handle_late_alert_backfill(self, body: dict[str, Any] | list[Any]) -> dict[str, Any]:
        """Receive one late alert or a batch and return reviewable disposition result(s)."""
        # Tolerate a single gateway envelope wrapping the batch/alert under ``data``.
        if (
            isinstance(body, dict)
            and isinstance(body.get("data"), (dict, list))
            and not any(key in body for key in ("alerts", "items", "late_alerts", "alert_batch"))
        ):
            body = body["data"]  # type: ignore[assignment]
        envelope_domain = (
            str(body.get("domain_id") or self.policy["domain_id"])
            if isinstance(body, dict)
            else str(self.policy["domain_id"])
        )
        batch = self._extract_alert_batch(body)
        if batch is not None:
            normalized_batch: list[Any] = []
            for item in batch:
                if isinstance(item, dict) and not item.get("domain_id"):
                    item = {**item, "domain_id": envelope_domain}
                normalized_batch.append(item)
            dispositions = [self.alert_intake.intake_alert(item) for item in normalized_batch]
            records = [item.to_dict() for item in dispositions]
            counts: dict[str, int] = {}
            duplicates = 0
            for record in records:
                code = str(record["disposition"])
                counts[code] = counts.get(code, 0) + 1
                if record.get("duplicate"):
                    duplicates += 1
            return {
                "mode": "batch_backfill",
                "domain_id": envelope_domain,
                "total": len(records),
                "duplicate_replays": duplicates,
                "disposition_counts": counts,
                "results": records,
            }
        if isinstance(body, dict) and not body.get("domain_id"):
            body = {**body, "domain_id": envelope_domain}
        disposition = self.alert_intake.intake_alert(body)  # type: ignore[arg-type]
        return disposition.to_dict()

    def _handle_alert_dispositions(
        self, domain_id: str, alert_id: str | None
    ) -> dict[str, Any]:
        if alert_id:
            disposition = self.alert_intake.get_disposition(alert_id, domain_id)
            if disposition is None:
                return {
                    "domain_id": domain_id,
                    "alert_id": alert_id,
                    "found": False,
                    "disposition": None,
                }
            return {"domain_id": domain_id, "found": True, "disposition": disposition.to_dict()}
        records = self.alert_intake.list_dispositions(domain_id)
        return {
            "domain_id": domain_id,
            "total": len(records),
            "dispositions": [record.to_dict() for record in records],
        }

    def _handle_alert_review_resolve(self, body: dict[str, Any]) -> dict[str, Any]:
        alert_id = str(body["alert_id"])
        decision = str(
            body.get("decision")
            or body.get("action")
            or body.get("review_decision")
            or body.get("resolution")
            or ""
        )
        domain_raw = body.get("domain_id")
        disposition = self.alert_intake.resolve_review(
            alert_id=alert_id,
            decision=decision,
            reviewer=str(body.get("reviewer", body.get("operator", "oncall_reviewer"))),
            note=str(body.get("note", body.get("comment", ""))),
            domain_id=str(domain_raw) if domain_raw is not None else None,
        )
        return disposition.to_dict()

    def _handle_journal_reconcile(self, domain_id: str) -> dict[str, Any]:
        snapshot = self.allocator.load_snapshot(domain_id)
        if snapshot is None:
            raise InvalidSlotRangeError(f"domain '{domain_id}' has no committed slot plan")
        audit = self.auditor.audit_snapshot(snapshot, strict_reject=False)
        freeze_digest = self.freezer.current_freeze_digest(domain_id)
        if self.vault.load_policy(domain_id) is None:
            holdout_cfg = self.policy["holdout_band"]
            self.vault.upsert_policy(
                HoldoutPolicy(
                    domain_id=domain_id,
                    policy_version=int(holdout_cfg["policy_version"]),
                    holdout_low=snapshot.holdout_low,
                    holdout_high=snapshot.holdout_high,
                    salt=str(holdout_cfg["salt"]),
                    baseline_strategy=str(holdout_cfg["baseline_strategy"]),
                ),
                total_slots=snapshot.total_slots,
            )
        cache_audit = self.vault.audit_cache_alignment(snapshot=snapshot, freeze_digest=freeze_digest)
        entry = self.journal.record_reconciliation(
            snapshot=snapshot,
            audit_summary=audit,
            cache_audit=cache_audit,
            freeze_switches=self.freezer.list_switches(domain_id),
            freeze_digest=freeze_digest,
        )
        return entry.to_dict()


_DEFAULT_APP: GovernorApplication | None = None


def dispatch(
    method: str,
    path: str,
    payload: dict[str, Any] | None = None,
    *,
    app: GovernorApplication | None = None,
) -> tuple[int, dict[str, Any]]:
    """Module-level pure dispatch helper for testing and programmatic invocation."""
    global _DEFAULT_APP
    if app is not None:
        return app.dispatch(method, path, payload)
    if _DEFAULT_APP is None:
        _DEFAULT_APP = GovernorApplication(db_path=":memory:")
    return _DEFAULT_APP.dispatch(method, path, payload)


def _make_handler(app: GovernorApplication) -> type[BaseHTTPRequestHandler]:
    class GovernorRequestHandler(BaseHTTPRequestHandler):
        def _send_json(self, status: int, body: dict[str, Any]) -> None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            status, body = app.dispatch("GET", self.path, None)
            self._send_json(status, body)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw_bytes = self.rfile.read(length) if length > 0 else b"{}"
            try:
                parsed = json.loads(raw_bytes.decode("utf-8")) if raw_bytes else {}
            except json.JSONDecodeError as exc:
                self._send_json(400, {"error": "INVALID_JSON", "message": str(exc)})
                return
            status, body = app.dispatch("POST", self.path, parsed)
            self._send_json(status, body)

        def log_message(self, format: str, *args: Any) -> None:
            return

    return GovernorRequestHandler


def create_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    *,
    db_path: str | None = None,
    policy_path: str | None = None,
) -> tuple[ThreadingHTTPServer, GovernorApplication]:
    resolved_db = db_path or os.environ.get("PUSH_GOV_DB_PATH", "./data/push_governor.sqlite3")
    app = GovernorApplication(db_path=resolved_db, policy_path=policy_path)
    server = ThreadingHTTPServer((host, port), _make_handler(app))
    return server, app


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="push_ab_governor.api", description="Push A/B Governor HTTP server")
    parser.add_argument("--host", default=os.environ.get("PUSH_GOV_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("PUSH_GOV_PORT", "8000")))
    parser.add_argument("--db-path", default=os.environ.get("PUSH_GOV_DB_PATH", "./data/push_governor.sqlite3"))
    parser.add_argument("--policy-path", default=os.environ.get("PUSH_GOV_POLICY_PATH"))
    args = parser.parse_args(argv)

    server, app = create_server(args.host, args.port, db_path=args.db_path, policy_path=args.policy_path)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        app.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
