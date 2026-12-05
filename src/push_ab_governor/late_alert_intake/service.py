"""Service facade for late circuit-breaker alert backfill intake and disposition.

The service is the single entry point used by the HTTP dispatcher and the CLI.
It composes the existing M1 slot allocator and M6 freeze switch behind their
public facades and records every adjudication in SQLite WAL tables:

* ``late_alerts``          - immutable inbound alert envelope ledger (alert identity);
* ``alert_dispositions``   - exactly one reviewable disposition per alert identity;
* ``alert_review_actions`` - reviewer confirm/dismiss trail for held alerts.

Idempotency contract
--------------------
A retry carrying the same ``(domain_id, alert_id)`` never reaches the freeze
engine again and never inserts another disposition row: the stored disposition
is replayed with ``duplicate=True`` / ``idempotent_replay=True``.
"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import replace
from typing import Any, Sequence

from push_ab_governor.core.mutex_wal_db import (
    LateAlertValidationError,
    LateAlertVersionConflict,
    MutexWalStore,
    utc_now_epoch,
)
from push_ab_governor.holdout_cohort_vault.service import HoldoutCohortVaultService
from push_ab_governor.late_alert_intake.contracts import (
    DISPOSITION_PENDING_REVIEW_SUPERSEDED,
    DISPOSITION_REVIEW_CONFIRMED_STOP_LOSS,
    DISPOSITION_REVIEW_DISMISSED,
    DISPOSITION_STOP_LOSS_EXECUTED,
    RELATION_AHEAD_OF_CURRENT,
    RELATION_BEHIND_CURRENT,
    RELATION_BEHIND_SAME_LIVE_SLOTS,
    RELATION_MATCH_CURRENT,
    REVIEW_ACTION_CONFIRM,
    REVIEW_ACTION_CREATED,
    REVIEW_ACTION_DISMISS,
    REVIEW_STATUS_CONFIRMED,
    REVIEW_STATUS_DISMISSED,
    REVIEW_STATUS_OPEN,
    STOP_LOSS_RELATIONS,
    AlertDisposition,
    LateAlert,
    adjudicate_slot_relation,
    make_review_id,
)
from push_ab_governor.slot_budget_allocator.service import SlotBudgetAllocatorService


class LateAlertIntakeService:
    """Adjudicate late alerts against the current slot schedule and land stop-loss safely."""

    def __init__(
        self,
        store: MutexWalStore,
        allocator: SlotBudgetAllocatorService,
        freezer: Any,
        vault: HoldoutCohortVaultService | None = None,
        *,
        default_domain: str | None = None,
    ) -> None:
        self._store = store
        self._allocator = allocator
        # Duck-typed TrafficFreezeSwitchService (M6): execute_freeze / get_switch /
        # current_freeze_digest / blocked_experiments. Injected to keep the M8 -> M6
        # dependency direction explicit and avoid an import cycle at package load.
        self._freezer = freezer
        self._vault = vault or HoldoutCohortVaultService(store)
        self._default_domain = default_domain

    # ------------------------------------------------------------------ intake

    def receive(self, alert: dict[str, Any] | LateAlert) -> AlertDisposition:
        """Receive and adjudicate one late alert (canonical entry method)."""
        return self.intake_alert(alert)

    def intake_alert(self, alert: dict[str, Any] | LateAlert) -> AlertDisposition:
        """Parse, deduplicate, adjudicate, and persist the disposition of one alert."""
        parsed = LateAlert.from_payload(alert, default_domain=self._default_domain)
        now = utc_now_epoch()

        # 1. Idempotent replay: same alert identity -> return stored disposition,
        #    touching neither the freeze engine nor the disposition ledger.
        existing = self._load_disposition_row(parsed.domain_id, parsed.alert_id)
        if existing is not None:
            replay = AlertDisposition.from_dict(json.loads(existing["payload_json"]))
            return replay.with_replay_flags()

        # 2. Load the current effective schedule and adjudicate the alert version
        #    against the current slot generation (version + exact band identity).
        snapshot = self._allocator.load_snapshot(parsed.domain_id)
        if snapshot is None:
            raise LateAlertValidationError(
                f"domain '{parsed.domain_id}' has no committed slot plan; "
                f"cannot adjudicate late alert '{parsed.alert_id}'"
            )
        current_version = snapshot.plan_version
        relation = self._adjudicate_relation(parsed, snapshot)
        if relation == RELATION_AHEAD_OF_CURRENT:
            raise LateAlertVersionConflict(
                f"late alert '{parsed.alert_id}' references plan v{parsed.alert_plan_version} "
                f"but the current schedule is v{current_version}; a backfilled alert cannot "
                f"target a future schedule",
                details={
                    "alert_id": parsed.alert_id,
                    "domain_id": parsed.domain_id,
                    "alert_plan_version": parsed.alert_plan_version,
                    "current_plan_version": current_version,
                },
            )

        # 3. Adjudicate. Stop-loss only when the alerted segment is the currently
        #    effective generation; a moved/replaced/unknown segment is held for review
        #    so the new version's observing traffic is never reclaimed by experiment id.
        if relation in STOP_LOSS_RELATIONS:
            disposition = self._execute_stop_loss(parsed, snapshot, now, relation)
        else:
            disposition = self._hold_superseded_alert_for_review(parsed, snapshot, now, relation)

        # 4. Persist the immutable intake row + the single disposition record atomically.
        try:
            self._persist_disposition(parsed, disposition)
        except _DuplicateAlertRace:
            existing = self._load_disposition_row(parsed.domain_id, parsed.alert_id)
            if existing is None:
                raise LateAlertValidationError(
                    f"alert '{parsed.alert_id}' was rejected concurrently and no disposition exists"
                )
            replay = AlertDisposition.from_dict(json.loads(existing["payload_json"]))
            return replay.with_replay_flags()
        return disposition

    def backfill_alert(self, alert: dict[str, Any] | LateAlert) -> AlertDisposition:
        """Alias matching the 'circuit-breaker backfill entry' vocabulary."""
        return self.intake_alert(alert)

    def backfill(self, alert: dict[str, Any] | LateAlert) -> AlertDisposition:
        """Short verb alias for the backfill entry."""
        return self.intake_alert(alert)

    def submit_alert(self, alert: dict[str, Any] | LateAlert) -> AlertDisposition:
        return self.intake_alert(alert)

    def handle_alert(self, alert: dict[str, Any] | LateAlert) -> AlertDisposition:
        return self.intake_alert(alert)

    def ingest_alert(self, alert: dict[str, Any] | LateAlert) -> AlertDisposition:
        return self.intake_alert(alert)

    def record_late_alert(self, alert: dict[str, Any] | LateAlert) -> AlertDisposition:
        return self.intake_alert(alert)

    def process_alert(self, alert: dict[str, Any] | LateAlert) -> AlertDisposition:
        """Verb alias for programmatic callers."""
        return self.intake_alert(alert)

    def intake_batch(
        self, alerts: Sequence[dict[str, Any] | LateAlert]
    ) -> list[AlertDisposition]:
        """Process a batch of late alerts in order; each alert keeps its own idempotency."""
        return [self.intake_alert(item) for item in alerts]

    def receive_batch(self, alerts: Sequence[dict[str, Any] | LateAlert]) -> list[AlertDisposition]:
        return self.intake_batch(alerts)

    # ------------------------------------------------------------- adjudication

    def _adjudicate_relation(self, alert: LateAlert, snapshot: Any) -> str:
        """Classify version + slot-generation relationship using revision history."""
        current_band = next(
            (band for band in snapshot.bands if band.experiment_id == alert.experiment_id),
            None,
        )
        alert_band_tuple: tuple[int, int, str] | None = None
        revision_band = self._load_revision_band(alert.domain_id, alert.alert_plan_version, alert.experiment_id)
        if revision_band is not None:
            alert_band_tuple = (
                int(revision_band["low"]),
                int(revision_band["high"]),
                str(revision_band["status"]),
            )
        current_band_tuple: tuple[int, int, str] | None = None
        if current_band is not None:
            current_band_tuple = (current_band.low, current_band.high, current_band.status)
        return adjudicate_slot_relation(
            alert_plan_version=alert.alert_plan_version,
            current_plan_version=snapshot.plan_version,
            alert_band=alert_band_tuple,
            current_band=current_band_tuple,
        )

    def _load_revision_band(
        self, domain_id: str, plan_version: int, experiment_id: str
    ) -> dict[str, Any] | None:
        """Load one experiment's band as recorded in an append-only plan revision."""
        with self._store.transaction() as conn:
            row = conn.execute(
                "SELECT bands_json FROM slot_plan_revisions WHERE domain_id = ? AND plan_version = ?",
                (domain_id, plan_version),
            ).fetchone()
        if row is None:
            return None
        try:
            bands = json.loads(str(row["bands_json"]))
        except (json.JSONDecodeError, TypeError):
            return None
        for band in bands:
            if str(band.get("experiment_id")) == experiment_id:
                return band
        return None

    def _execute_stop_loss(
        self,
        alert: LateAlert,
        snapshot: Any,
        now: float,
        relation: str,
    ) -> AlertDisposition:
        """The alerted segment is the live generation: freeze and reclaim immediately."""
        order = self._freezer.execute_freeze(
            domain_id=alert.domain_id,
            decision=alert.to_tripwire_decision(),
            fallback_strategy=alert.fallback_strategy,
            force_override=alert.force_override,
        )

        post_snapshot = self._allocator.load_snapshot(alert.domain_id) or snapshot
        freeze_digest = self._freezer.current_freeze_digest(alert.domain_id)
        blocked = self._freezer.blocked_experiments(alert.domain_id)
        routing_check = self._verify_routing(alert, post_snapshot, freeze_digest, blocked)

        switch = self._freezer.get_switch(alert.domain_id, alert.experiment_id)
        if relation == RELATION_MATCH_CURRENT:
            relation_desc = f"alert version v{alert.alert_plan_version} equals current schedule v{snapshot.plan_version}"
        else:
            relation_desc = (
                f"alert references v{alert.alert_plan_version}, current is v{snapshot.plan_version}; "
                "the exact alerted half-open segment is still the ACTIVE current generation "
                f"({RELATION_BEHIND_SAME_LIVE_SLOTS})"
            )
        rationale = (
            f"alert '{alert.alert_id}' adjudicated {relation} ({relation_desc}); "
            f"breach signal {alert.reason_code} on {alert.trigger_metric} was actioned immediately: "
            f"freeze {alert.experiment_id}, reclaim {order.reclaimed_slots} slots, ticket {order.ticket_id}."
        )
        if order.idempotent_replay:
            rationale += " Freeze switch was already FROZEN; engine replay reclaimed zero additional slots."

        return AlertDisposition(
            alert_id=alert.alert_id,
            domain_id=alert.domain_id,
            experiment_id=alert.experiment_id,
            disposition=DISPOSITION_STOP_LOSS_EXECUTED,
            version_relation=relation,
            alert_plan_version=alert.alert_plan_version,
            current_plan_version=snapshot.plan_version,
            recorded_at=now,
            received_at=now,
            ticket_id=order.ticket_id,
            reclaimed_slots=int(order.reclaimed_slots),
            new_plan_version=int(order.new_plan_version),
            freeze_version=int(switch.freeze_version) if switch is not None else None,
            freeze_digest=order.freeze_digest or freeze_digest,
            review_status=None,
            rationale=rationale,
            fallback_strategy=order.fallback_strategy,
            routing_check=routing_check,
            alert=alert.to_dict(),
        )

    def _hold_superseded_alert_for_review(
        self,
        alert: LateAlert,
        snapshot: Any,
        now: float,
        relation: str = RELATION_BEHIND_CURRENT,
    ) -> AlertDisposition:
        """Alert version/segment superseded by the current schedule: retain traffic, queue review."""
        review_id = make_review_id(alert.domain_id, alert.alert_id)
        current_band = next(
            (band for band in snapshot.bands if band.experiment_id == alert.experiment_id),
            None,
        )
        revision_band = self._load_revision_band(alert.domain_id, alert.alert_plan_version, alert.experiment_id)
        if current_band is None:
            current_generation_desc = (
                f"experiment '{alert.experiment_id}' has no band in the current v"
                f"{snapshot.plan_version} schedule (old generation already retired)"
            )
        elif revision_band is not None and (
            int(revision_band["low"]), int(revision_band["high"])
        ) != (current_band.low, current_band.high):
            current_generation_desc = (
                f"alert-era v{alert.alert_plan_version} band was "
                f"[{revision_band['low']}, {revision_band['high']}) but current v"
                f"{snapshot.plan_version} band is [{current_band.low}, {current_band.high}) "
                f"({current_band.slot_count} slots, status={current_band.status}); the new "
                "generation occupies a different segment"
            )
        else:
            current_generation_desc = (
                f"current v{snapshot.plan_version} schedule carries "
                f"'{alert.experiment_id}' band [{current_band.low}, {current_band.high}) "
                f"({current_band.slot_count} slots, status={current_band.status})"
            )

        rationale = (
            f"late alert '{alert.alert_id}' adjudicated {relation}: it references schedule "
            f"v{alert.alert_plan_version} while the effective schedule is v{snapshot.plan_version}. "
            f"{current_generation_desc}. Automatic reclamation by experiment id would withdraw "
            "slots belonging to the new version that is still observing, so no freeze/reclaim was "
            f"performed; current traffic is retained and the alert is queued for manual review "
            f"({review_id}). A reviewer may CONFIRM_STOP_LOSS against the current generation or DISMISS."
        )
        return AlertDisposition(
            alert_id=alert.alert_id,
            domain_id=alert.domain_id,
            experiment_id=alert.experiment_id,
            disposition=DISPOSITION_PENDING_REVIEW_SUPERSEDED,
            version_relation=relation,
            alert_plan_version=alert.alert_plan_version,
            current_plan_version=snapshot.plan_version,
            recorded_at=now,
            received_at=now,
            review_id=review_id,
            review_status=REVIEW_STATUS_OPEN,
            rationale=rationale,
            fallback_strategy=alert.fallback_strategy,
            alert=alert.to_dict(),
        )

    # ------------------------------------------------------------- review loop

    def resolve_review(
        self,
        *,
        alert_id: str,
        decision: str,
        reviewer: str = "oncall_reviewer",
        note: str = "",
        domain_id: str | None = None,
    ) -> AlertDisposition:
        """Close a held review item: CONFIRM_STOP_LOSS freezes the CURRENT generation."""
        normalized = self._normalize_review_decision(decision)
        row = self._find_disposition_row(alert_id, domain_id)
        if row is None:
            raise LateAlertValidationError(f"no disposition found for alert_id '{alert_id}'")
        disposition = AlertDisposition.from_dict(json.loads(row["payload_json"]))
        if disposition.disposition != DISPOSITION_PENDING_REVIEW_SUPERSEDED:
            raise LateAlertValidationError(
                f"alert '{alert_id}' is not in open review (disposition={disposition.disposition})"
            )

        now = utc_now_epoch()
        domain = disposition.domain_id
        alert_row = self._load_alert_row(domain, alert_id)
        raw_alert = json.loads(alert_row["payload_json"]) if alert_row is not None else {}
        alert = LateAlert.from_payload(raw_alert, default_domain=domain)

        if normalized == REVIEW_ACTION_DISMISS:
            updated = replace(
                disposition,
                disposition=DISPOSITION_REVIEW_DISMISSED,
                review_status=REVIEW_STATUS_DISMISSED,
                recorded_at=now,
                rationale=(
                    disposition.rationale
                    + f" | Reviewer '{reviewer}' DISMISSED at {now:.3f}: {note or 'no note'}"
                ),
            )
            self._update_disposition(row["disposition_id"], updated)
            self._insert_review_action(
                domain=domain,
                alert_id=alert_id,
                action=REVIEW_ACTION_DISMISS,
                reviewer=reviewer,
                note=note,
                disposition_code=updated.disposition,
                ticket_id=None,
                recorded_at=now,
            )
            return updated

        # CONFIRM: the reviewer takes responsibility for stopping the CURRENT generation.
        snapshot = self._allocator.load_snapshot(domain)
        if snapshot is None:
            raise LateAlertValidationError(f"domain '{domain}' has no committed slot plan")
        order = self._freezer.execute_freeze(
            domain_id=domain,
            decision=alert.to_tripwire_decision(),
            fallback_strategy=alert.fallback_strategy,
            force_override=True,
        )
        post_snapshot = self._allocator.load_snapshot(domain) or snapshot
        freeze_digest = self._freezer.current_freeze_digest(domain)
        blocked = self._freezer.blocked_experiments(domain)
        routing_check = self._verify_routing(alert, post_snapshot, order.freeze_digest, blocked)
        switch = self._freezer.get_switch(domain, alert.experiment_id)
        updated = replace(
            disposition,
            disposition=DISPOSITION_REVIEW_CONFIRMED_STOP_LOSS,
            review_status=REVIEW_STATUS_CONFIRMED,
            recorded_at=now,
            ticket_id=order.ticket_id,
            reclaimed_slots=int(order.reclaimed_slots),
            new_plan_version=int(order.new_plan_version),
            freeze_version=int(switch.freeze_version) if switch is not None else None,
            freeze_digest=order.freeze_digest or freeze_digest,
            routing_check=routing_check,
            rationale=(
                disposition.rationale
                + f" | Reviewer '{reviewer}' CONFIRMED_STOP_LOSS at {now:.3f}: {note or 'no note'}"
                + f" -> ticket {order.ticket_id}, reclaimed {order.reclaimed_slots} slots."
            ),
        )
        self._update_disposition(row["disposition_id"], updated)
        self._insert_review_action(
            domain=domain,
            alert_id=alert_id,
            action=REVIEW_ACTION_CONFIRM,
            reviewer=reviewer,
            note=note,
            disposition_code=updated.disposition,
            ticket_id=order.ticket_id,
            recorded_at=now,
        )
        return updated

    @staticmethod
    def _normalize_review_decision(decision: str) -> str:
        text = str(decision or "").strip().upper().replace("-", "_").replace(" ", "_")
        if text in {"CONFIRM_STOP_LOSS", "CONFIRM", "STOP_LOSS", "FREEZE", "APPROVE", "CONFIRM_FREEZE"}:
            return REVIEW_ACTION_CONFIRM
        if text in {"DISMISS", "REJECT", "IGNORE", "CLOSE", "DISMISS_ALERT"}:
            return REVIEW_ACTION_DISMISS
        raise LateAlertValidationError(
            f"unsupported review decision {decision!r}; expected CONFIRM_STOP_LOSS or DISMISS"
        )

    # ----------------------------------------------------------------- queries

    def get_disposition(
        self, alert_id: str, domain_id: str | None = None
    ) -> AlertDisposition | None:
        """Fetch the persisted disposition for one alert identity."""
        row = self._find_disposition_row(alert_id, domain_id)
        if row is None:
            return None
        return AlertDisposition.from_dict(json.loads(row["payload_json"]))

    def list_dispositions(self, domain_id: str) -> list[AlertDisposition]:
        """Return all disposition records for a domain in insertion order."""
        with self._store.transaction() as conn:
            rows = conn.execute(
                """
                SELECT payload_json FROM alert_dispositions
                WHERE domain_id = ?
                ORDER BY created_at ASC, disposition_id ASC
                """,
                (domain_id,),
            ).fetchall()
        return [AlertDisposition.from_dict(json.loads(str(r["payload_json"]))) for r in rows]

    def list_review_queue(self, domain_id: str) -> list[dict[str, Any]]:
        """Return open, version-superseded alerts awaiting reviewer action."""
        with self._store.transaction() as conn:
            rows = conn.execute(
                """
                SELECT payload_json FROM alert_dispositions
                WHERE domain_id = ? AND disposition_code = ? AND review_status = ?
                ORDER BY created_at ASC, disposition_id ASC
                """,
                (domain_id, DISPOSITION_PENDING_REVIEW_SUPERSEDED, REVIEW_STATUS_OPEN),
            ).fetchall()
        return [AlertDisposition.from_dict(json.loads(str(r["payload_json"]))).to_dict() for r in rows]

    def review_actions(self, domain_id: str, alert_id: str | None = None) -> list[dict[str, Any]]:
        """Return the reviewer action trail for a domain (optionally one alert)."""
        sql = (
            "SELECT * FROM alert_review_actions WHERE domain_id = ?"
            + (" AND alert_id = ?" if alert_id is not None else "")
            + " ORDER BY action_id ASC"
        )
        params: tuple[Any, ...] = (domain_id, alert_id) if alert_id is not None else (domain_id,)
        with self._store.transaction() as conn:
            rows = conn.execute(sql, params).fetchall()
        return [dict(r) for r in rows]

    # ------------------------------------------------------------- routing proof

    def _verify_routing(
        self,
        alert: LateAlert,
        snapshot: Any,
        freeze_digest: str,
        blocked: set[str],
    ) -> dict[str, Any]:
        """Prove users in the reclaimed band no longer resolve to the old experiment target."""
        try:
            policy = self._vault.load_policy(alert.domain_id)
            if policy is None:
                return {"checked": False, "reason": "HOLDOUT_POLICY_NOT_CONFIGURED", "probes": []}
            band = next(
                (b for b in snapshot.bands if b.experiment_id == alert.experiment_id),
                None,
            )
            if band is None or band.high <= band.low:
                return {
                    "checked": False,
                    "reason": "EXPERIMENT_BAND_NOT_PRESENT_IN_SNAPSHOT",
                    "experiment_id": alert.experiment_id,
                    "probes": [],
                }
            # Drop digest-stale routing caches (same invalidation contract as M6 endpoint).
            self._vault.purge_stale_cache(snapshot=snapshot, freeze_digest=freeze_digest)
            return self._vault.probe_band_routing(
                snapshot=snapshot,
                band_low=band.low,
                band_high=band.high,
                freeze_digest=freeze_digest,
                frozen_experiments=blocked,
                prefix=f"late_alert_{alert.alert_id}_",
                limit=5,
            )
        except Exception as exc:  # routing verification must not undo a landed stop-loss
            return {"checked": False, "reason": "ROUTING_PROBE_FAILED", "error": str(exc), "probes": []}

    # -------------------------------------------------------------- persistence

    def _persist_disposition(self, alert: LateAlert, disposition: AlertDisposition) -> None:
        payload_json = json.dumps(disposition.to_dict(), ensure_ascii=False, sort_keys=True)
        try:
            with self._store.transaction() as conn:
                conn.execute(
                    """
                    INSERT INTO late_alerts (
                        alert_id, domain_id, experiment_id, alert_plan_version, alert_ts,
                        severity, reason_code, trigger_metric, p_value, source,
                        payload_json, received_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        alert.alert_id,
                        alert.domain_id,
                        alert.experiment_id,
                        alert.alert_plan_version,
                        alert.alert_ts,
                        alert.severity,
                        alert.reason_code,
                        alert.trigger_metric,
                        alert.p_value,
                        alert.source,
                        alert.canonical_payload(),
                        disposition.received_at,
                    ),
                )
                conn.execute(
                    """
                    INSERT INTO alert_dispositions (
                        alert_id, domain_id, experiment_id, disposition_code, version_relation,
                        alert_plan_version, current_plan_version, duplicate, ticket_id,
                        reclaimed_slots, new_plan_version, freeze_version, review_id,
                        review_status, rationale, payload_json, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        alert.alert_id,
                        alert.domain_id,
                        alert.experiment_id,
                        disposition.disposition,
                        disposition.version_relation,
                        alert.alert_plan_version,
                        disposition.current_plan_version,
                        disposition.ticket_id,
                        disposition.reclaimed_slots,
                        disposition.new_plan_version,
                        disposition.freeze_version,
                        disposition.review_id,
                        disposition.review_status,
                        disposition.rationale,
                        payload_json,
                        disposition.recorded_at,
                        disposition.recorded_at,
                    ),
                )
                if disposition.disposition == DISPOSITION_PENDING_REVIEW_SUPERSEDED:
                    conn.execute(
                        """
                        INSERT INTO alert_review_actions (
                            alert_id, domain_id, action, reviewer, note,
                            disposition_code, ticket_id, recorded_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            alert.alert_id,
                            alert.domain_id,
                            REVIEW_ACTION_CREATED,
                            alert.source,
                            "late alert adjudicated as version-superseded; queued for review",
                            disposition.disposition,
                            None,
                            disposition.recorded_at,
                        ),
                    )
        except sqlite3.IntegrityError:
            # Concurrent retry won the race: the unique ledger already holds the
            # original disposition; the caller re-reads it via the duplicate path.
            existing = self._load_disposition_row(alert.domain_id, alert.alert_id)
            if existing is None:
                raise
            replay = AlertDisposition.from_dict(json.loads(existing["payload_json"]))
            raise _DuplicateAlertRace(alert.domain_id, alert.alert_id) from None

    def _update_disposition(self, disposition_id: int, disposition: AlertDisposition) -> None:
        payload_json = json.dumps(disposition.to_dict(), ensure_ascii=False, sort_keys=True)
        with self._store.transaction() as conn:
            conn.execute(
                """
                UPDATE alert_dispositions SET
                    disposition_code = ?, version_relation = ?, ticket_id = ?,
                    reclaimed_slots = ?, new_plan_version = ?, freeze_version = ?,
                    review_status = ?, rationale = ?, payload_json = ?, updated_at = ?
                WHERE disposition_id = ?
                """,
                (
                    disposition.disposition,
                    disposition.version_relation,
                    disposition.ticket_id,
                    disposition.reclaimed_slots,
                    disposition.new_plan_version,
                    disposition.freeze_version,
                    disposition.review_status,
                    disposition.rationale,
                    payload_json,
                    disposition.recorded_at,
                    disposition_id,
                ),
            )

    def _insert_review_action(
        self,
        *,
        domain: str,
        alert_id: str,
        action: str,
        reviewer: str,
        note: str,
        disposition_code: str,
        ticket_id: str | None,
        recorded_at: float,
    ) -> None:
        with self._store.transaction() as conn:
            conn.execute(
                """
                INSERT INTO alert_review_actions (
                    alert_id, domain_id, action, reviewer, note,
                    disposition_code, ticket_id, recorded_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (alert_id, domain, action, reviewer, note, disposition_code, ticket_id, recorded_at),
            )

    def _load_disposition_row(self, domain_id: str, alert_id: str) -> Any | None:
        with self._store.transaction() as conn:
            return conn.execute(
                """
                SELECT * FROM alert_dispositions
                WHERE domain_id = ? AND alert_id = ?
                """,
                (domain_id, alert_id),
            ).fetchone()

    def _find_disposition_row(self, alert_id: str, domain_id: str | None) -> Any | None:
        with self._store.transaction() as conn:
            if domain_id is not None:
                return conn.execute(
                    "SELECT * FROM alert_dispositions WHERE domain_id = ? AND alert_id = ?",
                    (domain_id, alert_id),
                ).fetchone()
            return conn.execute(
                """
                SELECT * FROM alert_dispositions WHERE alert_id = ?
                ORDER BY created_at DESC, disposition_id DESC LIMIT 1
                """,
                (alert_id,),
            ).fetchone()

    def _load_alert_row(self, domain_id: str, alert_id: str) -> Any | None:
        with self._store.transaction() as conn:
            return conn.execute(
                "SELECT * FROM late_alerts WHERE domain_id = ? AND alert_id = ?",
                (domain_id, alert_id),
            ).fetchone()


class _DuplicateAlertRace(Exception):
    """Internal signal that a concurrent intake already persisted this alert."""

    def __init__(self, domain_id: str, alert_id: str) -> None:
        super().__init__(f"duplicate alert race: {domain_id}/{alert_id}")
        self.domain_id = domain_id
        self.alert_id = alert_id
