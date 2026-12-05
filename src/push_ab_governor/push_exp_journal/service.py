"""Service facade for WAL persistence and atomic JSON export of governance journals."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Sequence

from push_ab_governor.core.mutex_wal_db import MutexWalStore, atomic_write_json
from push_ab_governor.holdout_cohort_vault.contracts import CacheAuditReport
from push_ab_governor.mutex_overlap_auditor.contracts import AuditSummary
from push_ab_governor.push_exp_journal.contracts import GovernanceJournalEntry
from push_ab_governor.push_exp_journal.reconciler import build_governance_journal
from push_ab_governor.slot_budget_allocator.contracts import AllocationSnapshot
from push_ab_governor.traffic_freeze_switch.contracts import (
    FreezeSwitchRecord,
    StopLossOrder,
)
from push_ab_governor.tripwire_evaluator.contracts import TripwireDecision


class PushExpJournalService:
    """Reconciles, persists, queries, and atomically exports push governance journals."""

    def __init__(self, store: MutexWalStore) -> None:
        self._store = store

    def record_reconciliation(
        self,
        *,
        snapshot: AllocationSnapshot,
        audit_summary: AuditSummary,
        cache_audit: CacheAuditReport,
        freeze_switches: Sequence[FreezeSwitchRecord],
        freeze_digest: str,
        stop_loss_orders: Sequence[StopLossOrder] = (),
        tripwire_decisions: dict[str, TripwireDecision] | None = None,
    ) -> GovernanceJournalEntry:
        """Build a cross-module reconciliation entry and persist it into SQLite WAL."""
        entry = build_governance_journal(
            snapshot=snapshot,
            audit_summary=audit_summary,
            cache_audit=cache_audit,
            freeze_switches=freeze_switches,
            freeze_digest=freeze_digest,
            stop_loss_orders=stop_loss_orders,
            tripwire_decisions=tripwire_decisions,
        )
        payload_json = json.dumps(entry.to_dict(), sort_keys=True, ensure_ascii=False)
        with self._store.transaction() as conn:
            conn.execute(
                """
                INSERT INTO governance_journals (
                    journal_id, domain_id, plan_version, total_slots, holdout_slots,
                    allocated_slots, free_slots, conserved, overlap_free, cache_aligned,
                    payload_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(journal_id) DO UPDATE SET
                    payload_json = excluded.payload_json,
                    conserved = excluded.conserved,
                    overlap_free = excluded.overlap_free,
                    cache_aligned = excluded.cache_aligned,
                    created_at = excluded.created_at
                """,
                (
                    entry.journal_id,
                    entry.domain_id,
                    entry.plan_version,
                    entry.conservation.total_slots,
                    entry.conservation.holdout_slots,
                    entry.conservation.active_allocated_slots,
                    snapshot.free_slots,
                    1 if entry.conservation.exact_match else 0,
                    1 if entry.overlap_free else 0,
                    1 if entry.cache_aligned else 0,
                    payload_json,
                    entry.created_at,
                ),
            )
        return entry

    def export_journal_atomic(
        self,
        entry: GovernanceJournalEntry,
        output_path: str | Path,
    ) -> Path:
        """Atomically write the journal entry as formatted JSON."""
        return atomic_write_json(output_path, entry.to_dict())

    def load_latest_journal(self, domain_id: str) -> dict[str, Any] | None:
        """Load the most recent persisted governance journal payload for domain_id."""
        with self._store.transaction() as conn:
            row = conn.execute(
                """
                SELECT payload_json
                FROM governance_journals
                WHERE domain_id = ?
                ORDER BY created_at DESC, plan_version DESC
                LIMIT 1
                """,
                (domain_id,),
            ).fetchone()
        if row is None:
            return None
        return json.loads(str(row["payload_json"]))

    def list_journals(self, domain_id: str, limit: int = 20) -> list[dict[str, Any]]:
        """List summary metadata of recent governance journals persisted in SQLite WAL."""
        with self._store.transaction() as conn:
            rows = conn.execute(
                """
                SELECT journal_id, domain_id, plan_version, total_slots, holdout_slots,
                       allocated_slots, free_slots, conserved, overlap_free, cache_aligned, created_at
                FROM governance_journals
                WHERE domain_id = ?
                ORDER BY created_at DESC, plan_version DESC
                LIMIT ?
                """,
                (domain_id, limit),
            ).fetchall()
        return [
            {
                "journal_id": str(r["journal_id"]),
                "domain_id": str(r["domain_id"]),
                "plan_version": int(r["plan_version"]),
                "total_slots": int(r["total_slots"]),
                "holdout_slots": int(r["holdout_slots"]),
                "allocated_slots": int(r["allocated_slots"]),
                "free_slots": int(r["free_slots"]),
                "conserved": bool(r["conserved"]),
                "overlap_free": bool(r["overlap_free"]),
                "cache_aligned": bool(r["cache_aligned"]),
                "created_at": float(r["created_at"]),
            }
            for r in rows
        ]
