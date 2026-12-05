"""Service facade for circuit-breaker freeze execution, slot reclamation, and FSM lifecycle."""

from __future__ import annotations

from push_ab_governor.core.mutex_wal_db import (
    FreezeStateError,
    MutexWalStore,
    utc_now_epoch,
)
from push_ab_governor.slot_budget_allocator.service import SlotBudgetAllocatorService
from push_ab_governor.traffic_freeze_switch.breaker_fsm import (
    compute_domain_freeze_digest,
    is_experiment_blocked,
    make_stop_loss_ticket_id,
    validate_transition,
)
from push_ab_governor.traffic_freeze_switch.contracts import (
    FreezeAuditEvent,
    FreezeSwitchRecord,
    StopLossOrder,
)
from push_ab_governor.tripwire_evaluator.contracts import TripwireDecision


class TrafficFreezeSwitchService:
    """Orchestrates experiment freezing, slot reclamation, and FSM state persistence in WAL."""

    def __init__(
        self,
        store: MutexWalStore,
        allocator: SlotBudgetAllocatorService,
        fallback_strategy: str = "baseline_digest_push",
    ) -> None:
        self._store = store
        self._allocator = allocator
        self._fallback_strategy = fallback_strategy

    def list_switches(self, domain_id: str) -> list[FreezeSwitchRecord]:
        """Return all persisted freeze switch records for a domain."""
        with self._store.transaction() as conn:
            rows = conn.execute(
                """
                SELECT * FROM freeze_switches
                WHERE domain_id = ?
                ORDER BY experiment_id ASC
                """,
                (domain_id,),
            ).fetchall()
        return [
            FreezeSwitchRecord(
                domain_id=str(r["domain_id"]),
                experiment_id=str(r["experiment_id"]),
                state=str(r["state"]),
                freeze_version=int(r["freeze_version"]),
                reclaimed_slots=int(r["reclaimed_slots"]),
                fallback_strategy=str(r["fallback_strategy"]),
                reason_code=str(r["reason_code"]),
                trigger_metric=str(r["trigger_metric"]),
                p_value=float(r["p_value"]),
                updated_at=float(r["updated_at"]),
            )
            for r in rows
        ]

    def get_switch(self, domain_id: str, experiment_id: str) -> FreezeSwitchRecord | None:
        """Fetch a single experiment's persisted freeze switch record."""
        for rec in self.list_switches(domain_id):
            if rec.experiment_id == experiment_id:
                return rec
        return None

    def current_freeze_digest(self, domain_id: str) -> str:
        """Compute current domain-level freeze digest for downstream cache invalidation."""
        return compute_domain_freeze_digest(domain_id, self.list_switches(domain_id))

    def blocked_experiments(self, domain_id: str) -> set[str]:
        """Return experiment IDs currently blocked by freeze/cooldown/rollback states."""
        return {
            rec.experiment_id
            for rec in self.list_switches(domain_id)
            if is_experiment_blocked(rec.state)
        }

    def execute_freeze(
        self,
        *,
        domain_id: str,
        decision: TripwireDecision,
        fallback_strategy: str | None = None,
        force_override: bool = False,
    ) -> StopLossOrder:
        """Freeze a breaching experiment, reclaim its slots to free pool, and issue stop-loss ticket."""
        if not decision.should_freeze and not force_override:
            raise FreezeStateError(
                f"refusing to freeze '{decision.experiment_id}' because verdict is '{decision.verdict}'",
                details={"experiment_id": decision.experiment_id, "verdict": decision.verdict},
            )

        fallback = fallback_strategy or self._fallback_strategy
        existing = self.get_switch(domain_id, decision.experiment_id)
        current_state = existing.state if existing is not None else "ACTIVE"
        now = utc_now_epoch()

        if current_state == "FROZEN" and existing is not None:
            snapshot = self._allocator.load_snapshot(domain_id)
            plan_ver = snapshot.plan_version if snapshot else 0
            plan_dig = snapshot.plan_digest if snapshot else ""
            ticket = make_stop_loss_ticket_id(
                domain_id,
                decision.experiment_id,
                existing.freeze_version,
                existing.reason_code,
            )
            return StopLossOrder(
                ticket_id=ticket,
                domain_id=domain_id,
                experiment_id=decision.experiment_id,
                previous_state="FROZEN",
                new_state="FROZEN",
                reclaimed_slots=0,
                fallback_strategy=existing.fallback_strategy,
                reason_code=existing.reason_code,
                trigger_metric=existing.trigger_metric,
                p_value=existing.p_value,
                new_plan_version=plan_ver,
                new_plan_digest=plan_dig,
                freeze_digest=self.current_freeze_digest(domain_id),
                idempotent_replay=True,
                issued_at=now,
            )

        validate_transition(current_state, "FROZEN")
        receipt = self._allocator.reclaim_experiment_slots(
            domain_id=domain_id,
            experiment_id=decision.experiment_id,
        )
        next_freeze_version = (existing.freeze_version + 1) if existing is not None else 1
        ticket_id = make_stop_loss_ticket_id(
            domain_id,
            decision.experiment_id,
            next_freeze_version,
            decision.reason_code,
        )

        with self._store.transaction() as conn:
            conn.execute(
                """
                INSERT INTO freeze_switches (
                    domain_id, experiment_id, state, freeze_version, reclaimed_slots,
                    fallback_strategy, reason_code, trigger_metric, p_value, updated_at
                ) VALUES (?, ?, 'FROZEN', ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(domain_id, experiment_id) DO UPDATE SET
                    state = 'FROZEN',
                    freeze_version = excluded.freeze_version,
                    reclaimed_slots = excluded.reclaimed_slots,
                    fallback_strategy = excluded.fallback_strategy,
                    reason_code = excluded.reason_code,
                    trigger_metric = excluded.trigger_metric,
                    p_value = excluded.p_value,
                    updated_at = excluded.updated_at
                """,
                (
                    domain_id,
                    decision.experiment_id,
                    next_freeze_version,
                    receipt.reclaimed_slots,
                    fallback,
                    decision.reason_code,
                    decision.trigger_metric,
                    decision.p_value,
                    now,
                ),
            )
            conn.execute(
                """
                INSERT INTO freeze_audit_log (
                    domain_id, experiment_id, from_state, to_state,
                    reclaimed_slots, reason_code, ticket_id, recorded_at
                ) VALUES (?, ?, ?, 'FROZEN', ?, ?, ?, ?)
                """,
                (
                    domain_id,
                    decision.experiment_id,
                    current_state,
                    receipt.reclaimed_slots,
                    decision.reason_code,
                    ticket_id,
                    now,
                ),
            )

        new_freeze_digest = self.current_freeze_digest(domain_id)
        return StopLossOrder(
            ticket_id=ticket_id,
            domain_id=domain_id,
            experiment_id=decision.experiment_id,
            previous_state=current_state,
            new_state="FROZEN",
            reclaimed_slots=receipt.reclaimed_slots,
            fallback_strategy=fallback,
            reason_code=decision.reason_code,
            trigger_metric=decision.trigger_metric,
            p_value=decision.p_value,
            new_plan_version=receipt.new_version,
            new_plan_digest=receipt.new_plan_digest,
            freeze_digest=new_freeze_digest,
            idempotent_replay=False,
            issued_at=now,
        )

    def transition_state(
        self,
        *,
        domain_id: str,
        experiment_id: str,
        target_state: str,
        reason_code: str = "MANUAL_LIFECYCLE_TRANSITION",
    ) -> FreezeSwitchRecord:
        """Transition a persisted freeze switch along a legal FSM edge (e.g., FROZEN -> COOLDOWN -> RELEASED)."""
        existing = self.get_switch(domain_id, experiment_id)
        current_state = existing.state if existing is not None else "ACTIVE"
        validate_transition(current_state, target_state)

        next_version = (existing.freeze_version + 1) if existing is not None else 1
        reclaimed = existing.reclaimed_slots if existing is not None else 0
        fallback = existing.fallback_strategy if existing is not None else self._fallback_strategy
        trigger_metric = existing.trigger_metric if existing is not None else "none"
        p_val = existing.p_value if existing is not None else 1.0
        now = utc_now_epoch()
        ticket_id = make_stop_loss_ticket_id(domain_id, experiment_id, next_version, reason_code)

        with self._store.transaction() as conn:
            conn.execute(
                """
                INSERT INTO freeze_switches (
                    domain_id, experiment_id, state, freeze_version, reclaimed_slots,
                    fallback_strategy, reason_code, trigger_metric, p_value, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(domain_id, experiment_id) DO UPDATE SET
                    state = excluded.state,
                    freeze_version = excluded.freeze_version,
                    reason_code = excluded.reason_code,
                    updated_at = excluded.updated_at
                """,
                (
                    domain_id,
                    experiment_id,
                    target_state,
                    next_version,
                    reclaimed,
                    fallback,
                    reason_code,
                    trigger_metric,
                    p_val,
                    now,
                ),
            )
            conn.execute(
                """
                INSERT INTO freeze_audit_log (
                    domain_id, experiment_id, from_state, to_state,
                    reclaimed_slots, reason_code, ticket_id, recorded_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (domain_id, experiment_id, current_state, target_state, 0, reason_code, ticket_id, now),
            )

        updated = self.get_switch(domain_id, experiment_id)
        assert updated is not None
        return updated

    def audit_history(self, domain_id: str) -> list[FreezeAuditEvent]:
        """Return ordered circuit-breaker transition log for a domain."""
        with self._store.transaction() as conn:
            rows = conn.execute(
                """
                SELECT * FROM freeze_audit_log
                WHERE domain_id = ?
                ORDER BY event_id ASC
                """,
                (domain_id,),
            ).fetchall()
        return [
            FreezeAuditEvent(
                event_id=int(r["event_id"]),
                domain_id=str(r["domain_id"]),
                experiment_id=str(r["experiment_id"]),
                from_state=str(r["from_state"]),
                to_state=str(r["to_state"]),
                reclaimed_slots=int(r["reclaimed_slots"]),
                reason_code=str(r["reason_code"]),
                ticket_id=str(r["ticket_id"]),
                recorded_at=float(r["recorded_at"]),
            )
            for r in rows
        ]
