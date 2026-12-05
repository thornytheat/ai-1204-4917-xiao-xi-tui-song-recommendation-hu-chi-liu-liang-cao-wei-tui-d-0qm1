"""End-to-end integration tests covering full M1..M7 pipeline, CLI commands, and HTTP API dispatch."""

from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from push_ab_governor.api import GovernorApplication, dispatch
from push_ab_governor.cli import main as cli_main


def _sample_dir() -> Path:
    return Path(__file__).resolve().parents[1] / "sample_data"


class TestE2EPushGovernor(unittest.TestCase):
    def test_cli_demo_executes_full_conservation_freeze_and_cache_invalidation(self) -> None:
        """CLI `demo` runs M1..M7 end-to-end, freezes breaching experiment, and conserves 10,000 slots."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "demo.sqlite3")
            export_path = str(Path(tmp) / "journal.json")
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = cli_main(["demo", "--db-path", db_path, "--export", export_path])
            self.assertEqual(rc, 0)
            out = json.loads(buf.getvalue())
            self.assertEqual(out["mode"], "demo")
            self.assertEqual(out["wal_journal_mode"], "wal")
            self.assertEqual(out["guardrail_stream"]["future_leaked_filtered"], 3)
            self.assertEqual(len(out["stop_loss_orders"]), 1)
            self.assertEqual(out["stop_loss_orders"][0]["experiment_id"], "exp_silent_winback_aggressive")
            self.assertTrue(out["cache_invalidation_check"]["invalidated_stale_entry"])
            self.assertEqual(out["cache_invalidation_check"]["after_freeze_target"], "baseline_digest_push")
            self.assertTrue(out["journal"]["all_invariants_passed"])
            self.assertEqual(out["journal"]["conservation"]["reconstructed_total"], 10000)
            self.assertTrue(Path(export_path).is_file())

    def test_cli_degraded_validates_all_boundary_scenarios(self) -> None:
        """CLI `degraded` exercises future leakage, Welford stability, zero cohorts, Hamilton, and stale lock."""
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["degraded"])
        self.assertEqual(rc, 0)
        out = json.loads(buf.getvalue())
        self.assertEqual(out["mode"], "degraded")
        self.assertEqual(out["future_leakage"]["total_future_leaked"], 1)
        self.assertEqual(out["future_leakage"]["total_causal_anomalies"], 1)
        self.assertGreaterEqual(out["welford_large_offset"]["stats"]["population_variance"], 0.0)
        self.assertTrue(out["welford_constant_series"]["stats"]["is_constant_series"])
        self.assertEqual(out["empty_positive_cohorts"]["cohorts"]["exp_empty_delivery"]["status_code"], "EMPTY_DELIVERY")
        self.assertTrue(out["fractional_hamilton"]["is_conserved"])
        self.assertTrue(out["stale_version_guard"]["rejected"])
        self.assertTrue(out["priority_order_invariance"]["order_invariant"])

    def test_http_dispatch_healthz_and_routes(self) -> None:
        """Pure HTTP dispatch serves /healthz and /routes with 200 JSON responses."""
        app = GovernorApplication(db_path=":memory:")
        try:
            code_h, body_h = dispatch("GET", "/healthz", app=app)
            self.assertEqual(code_h, 200)
            self.assertEqual(body_h["status"], "ok")
            self.assertEqual(body_h["service"], "push_ab_governor")

            code_r, body_r = dispatch("GET", "/routes", app=app)
            self.assertEqual(code_r, 200)
            paths = {item["path"] for item in body_r["routes"]}
            self.assertIn("/api/v1/slots/allocate", paths)
            self.assertIn("/api/v1/freeze/execute", paths)
            self.assertIn("/api/v1/journal/reconcile", paths)

            code_404, _ = dispatch("GET", "/nonexistent", app=app)
            self.assertEqual(code_404, 404)
        finally:
            app.close()

    def test_http_dispatch_full_cross_module_workflow(self) -> None:
        """HTTP endpoints propagate state across M1 -> M2 -> M3 -> M4 -> M5 -> M6 -> M7."""
        plan_doc = json.loads((_sample_dir() / "initial_slot_plan.json").read_text(encoding="utf-8"))
        breach_doc = json.loads((_sample_dir() / "breach_guardrail_stream.json").read_text(encoding="utf-8"))

        with tempfile.TemporaryDirectory() as tmp:
            app = GovernorApplication(db_path=str(Path(tmp) / "api.sqlite3"))
            try:
                # 1. Allocate
                st1, alloc = app.dispatch("POST", "/api/v1/slots/allocate", plan_doc)
                self.assertEqual(st1, 200)
                self.assertEqual(alloc["plan_version"], 1)
                self.assertTrue(alloc["is_conserved"])

                # 2. Stale optimistic lock rejected with 409
                st_stale, err_stale = app.dispatch("POST", "/api/v1/slots/allocate", plan_doc)
                self.assertEqual(st_stale, 409)
                self.assertEqual(err_stale["error"], "OPTIMISTIC_LOCK_CONFLICT")

                # 3. Audit allocated bands
                claims = [
                    {
                        "experiment_id": b["experiment_id"],
                        "channel": b["channel"],
                        "low": b["low"],
                        "high": b["high"],
                        "priority_rank": b["priority_rank"],
                    }
                    for b in alloc["bands"]
                ]
                st2, audit = app.dispatch(
                    "POST",
                    "/api/v1/mutex/audit",
                    {"domain_id": plan_doc["domain_id"], "claims": claims, "strict_reject": True},
                )
                self.assertEqual(st2, 200)
                self.assertTrue(audit["overlap_free"])

                # 4. Route a user to prime holdout cache
                st3, route_before = app.dispatch(
                    "POST",
                    "/api/v1/holdout/route",
                    {"domain_id": plan_doc["domain_id"], "user_id": "api_user_001"},
                )
                self.assertEqual(st3, 200)
                self.assertFalse(route_before["cache_hit"])

                # 5. Evaluate guardrail stream
                st4, eval_body = app.dispatch("POST", "/api/v1/tripwire/evaluate", breach_doc)
                self.assertEqual(st4, 200)
                breach_dec = eval_body["decisions"]["exp_silent_winback_aggressive"]
                self.assertTrue(breach_dec["should_freeze"])

                # 6. Execute freeze + slot reclamation + stale cache purge
                st5, ticket = app.dispatch(
                    "POST",
                    "/api/v1/freeze/execute",
                    {"domain_id": plan_doc["domain_id"], "decision": breach_dec},
                )
                self.assertEqual(st5, 200)
                self.assertEqual(ticket["new_state"], "FROZEN")
                self.assertGreater(ticket["reclaimed_slots"], 0)

                # 7. Reconcile journal
                st6, jrn = app.dispatch(
                    "GET",
                    f"/api/v1/journal/reconcile?domain_id={plan_doc['domain_id']}",
                )
                self.assertEqual(st6, 200)
                self.assertTrue(jrn["all_invariants_passed"])
                self.assertEqual(jrn["conservation"]["reconstructed_total"], 10000)
            finally:
                app.close()

    def test_cli_allocate_evaluate_and_journal_subcommands(self) -> None:
        """CLI `allocate`, `evaluate`, and `journal` subcommands produce clean structured JSON."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "subcmd.sqlite3")
            export_path = str(Path(tmp) / "sub_jrn.json")

            buf1 = io.StringIO()
            with redirect_stdout(buf1):
                rc1 = cli_main(["allocate", "--plan", str(_sample_dir() / "initial_slot_plan.json"), "--db-path", db_path])
            self.assertEqual(rc1, 0)
            alloc_out = json.loads(buf1.getvalue())
            self.assertEqual(alloc_out["allocated_slots"], 9500)

            buf2 = io.StringIO()
            with redirect_stdout(buf2):
                rc2 = cli_main(["evaluate", "--stream", str(_sample_dir() / "normal_guardrail_stream.json")])
            self.assertEqual(rc2, 0)
            eval_out = json.loads(buf2.getvalue())
            self.assertEqual(eval_out["decisions"]["exp_recall_fresh_rank"]["verdict"], "PASS")

            buf3 = io.StringIO()
            with redirect_stdout(buf3):
                rc3 = cli_main(["journal", "--db-path", db_path, "--export", export_path])
            self.assertEqual(rc3, 0)
            jrn_out = json.loads(buf3.getvalue())
            self.assertTrue(jrn_out["journal"]["all_invariants_passed"])
            self.assertTrue(Path(export_path).is_file())


if __name__ == "__main__":
    unittest.main()
