"""Service facade for slot budget allocation with SQLite WAL optimistic locking."""

from __future__ import annotations

import json
from typing import Sequence

from push_ab_governor.core.mutex_wal_db import (
    InvalidSlotRangeError,
    MutexWalStore,
    OptimisticLockError,
    utc_now_epoch,
)
from push_ab_governor.slot_budget_allocator.contracts import (
    AllocationSnapshot,
    ReclamationReceipt,
    SlotBand,
    SlotDemand,
)
from push_ab_governor.slot_budget_allocator.hamilton_allocator import (
    compute_hamilton_quotas,
    compute_plan_digest,
    pack_non_overlapping_bands,
)


class SlotBudgetAllocatorService:
    """Persists conserved slot allocation snapshots guarded by monotonic version CAS."""

    def __init__(self, store: MutexWalStore) -> None:
        self._store = store

    def commit_plan(
        self,
        *,
        domain_id: str,
        demands: Sequence[SlotDemand],
        expected_version: int,
        total_slots: int = 10000,
        holdout_low: int = 0,
        holdout_high: int = 500,
        target_budget_slots: int | None = None,
    ) -> AllocationSnapshot:
        """Allocate slots via Hamilton method and commit atomically with optimistic lock.

        Enforces  (optimistic concurrency control): commits whose expected_version
        lags behind persisted plan_version are rejected without mutating stored bands.
        """
        assignable = total_slots - (holdout_high - holdout_low)
        if target_budget_slots is None:
            budget = assignable
        else:
            if target_budget_slots < 0 or target_budget_slots > assignable:
                raise InvalidSlotRangeError(
                    f"target_budget_slots={target_budget_slots} outside [0, {assignable}]"
                )
            budget = target_budget_slots

        quotas, adjustments = compute_hamilton_quotas(demands, budget)
        bands = pack_non_overlapping_bands(
            demands=demands,
            quotas=quotas,
            total_slots=total_slots,
            holdout_low=holdout_low,
            holdout_high=holdout_high,
        )

        now = utc_now_epoch()
        with self._store.transaction() as conn:
            row = conn.execute(
                "SELECT plan_version FROM slot_plans WHERE domain_id = ?",
                (domain_id,),
            ).fetchone()
            current_version = int(row["plan_version"]) if row is not None else 0
            if expected_version != current_version:
                raise OptimisticLockError(
                    f"stale plan version for domain '{domain_id}': "
                    f"expected={expected_version}, current={current_version}",
                    details={
                        "domain_id": domain_id,
                        "expected_version": expected_version,
                        "current_version": current_version,
                    },
                )

            next_version = current_version + 1
            digest = compute_plan_digest(
                domain_id=domain_id,
                plan_version=next_version,
                total_slots=total_slots,
                holdout_low=holdout_low,
                holdout_high=holdout_high,
                bands=bands,
            )

            conn.execute(
                """
                INSERT INTO slot_plans (
                    domain_id, plan_version, total_slots, holdout_low, holdout_high, plan_digest, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(domain_id) DO UPDATE SET
                    plan_version = excluded.plan_version,
                    total_slots = excluded.total_slots,
                    holdout_low = excluded.holdout_low,
                    holdout_high = excluded.holdout_high,
                    plan_digest = excluded.plan_digest,
                    updated_at = excluded.updated_at
                """,
                (domain_id, next_version, total_slots, holdout_low, holdout_high, digest, now),
            )
            conn.execute("DELETE FROM slot_allocations WHERE domain_id = ?", (domain_id,))
            conn.executemany(
                """
                INSERT INTO slot_allocations (
                    domain_id, experiment_id, channel, priority_rank,
                    slot_low, slot_high, slot_count, requested_weight, status, plan_version
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        domain_id,
                        band.experiment_id,
                        band.channel,
                        band.priority_rank,
                        band.low,
                        band.high,
                        band.slot_count,
                        band.requested_weight,
                        band.status,
                        next_version,
                    )
                    for band in bands
                ],
            )
            conn.execute(
                """
                INSERT INTO slot_plan_revisions (
                    domain_id, plan_version, total_slots, holdout_low, holdout_high,
                    plan_digest, bands_json, committed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(domain_id, plan_version) DO UPDATE SET
                    plan_digest = excluded.plan_digest,
                    bands_json = excluded.bands_json,
                    committed_at = excluded.committed_at
                """,
                (
                    domain_id,
                    next_version,
                    total_slots,
                    holdout_low,
                    holdout_high,
                    digest,
                    json.dumps([b.to_dict() for b in bands], ensure_ascii=False, sort_keys=True),
                    now,
                ),
            )

        snapshot = AllocationSnapshot(
            domain_id=domain_id,
            plan_version=next_version,
            total_slots=total_slots,
            holdout_low=holdout_low,
            holdout_high=holdout_high,
            bands=bands,
            plan_digest=digest,
            updated_at=now,
            remainder_adjustments=adjustments,
        )
        if not snapshot.is_conserved:
            raise InvalidSlotRangeError(f"slot conservation invariant violated for {domain_id}")
        return snapshot

    def load_snapshot(self, domain_id: str) -> AllocationSnapshot | None:
        """Load the latest committed slot allocation snapshot from SQLite WAL."""
        with self._store.transaction() as conn:
            plan_row = conn.execute(
                "SELECT * FROM slot_plans WHERE domain_id = ?",
                (domain_id,),
            ).fetchone()
            if plan_row is None:
                return None

            alloc_rows = conn.execute(
                """
                SELECT experiment_id, channel, priority_rank, slot_low, slot_high, requested_weight, status
                FROM slot_allocations
                WHERE domain_id = ?
                ORDER BY slot_low ASC, experiment_id ASC
                """,
                (domain_id,),
            ).fetchall()

        bands = tuple(
            SlotBand(
                experiment_id=str(r["experiment_id"]),
                channel=str(r["channel"]),
                priority_rank=int(r["priority_rank"]),
                low=int(r["slot_low"]),
                high=int(r["slot_high"]),
                requested_weight=float(r["requested_weight"]),
                status=str(r["status"]),
            )
            for r in alloc_rows
        )
        return AllocationSnapshot(
            domain_id=str(plan_row["domain_id"]),
            plan_version=int(plan_row["plan_version"]),
            total_slots=int(plan_row["total_slots"]),
            holdout_low=int(plan_row["holdout_low"]),
            holdout_high=int(plan_row["holdout_high"]),
            bands=bands,
            plan_digest=str(plan_row["plan_digest"]),
            updated_at=float(plan_row["updated_at"]),
        )

    def reclaim_experiment_slots(
        self,
        *,
        domain_id: str,
        experiment_id: str,
        expected_version: int | None = None,
    ) -> ReclamationReceipt:
        """Mark an active experiment's slots as FROZEN_RECLAIMED and advance plan_version."""
        now = utc_now_epoch()
        with self._store.transaction() as conn:
            plan_row = conn.execute(
                "SELECT * FROM slot_plans WHERE domain_id = ?",
                (domain_id,),
            ).fetchone()
            if plan_row is None:
                raise InvalidSlotRangeError(f"domain '{domain_id}' has no committed slot plan")

            current_version = int(plan_row["plan_version"])
            if expected_version is not None and expected_version != current_version:
                raise OptimisticLockError(
                    f"stale plan version during reclamation: expected={expected_version}, current={current_version}"
                )

            target_row = conn.execute(
                """
                SELECT slot_low, slot_high, status
                FROM slot_allocations
                WHERE domain_id = ? AND experiment_id = ?
                """,
                (domain_id, experiment_id),
            ).fetchone()
            if target_row is None:
                raise InvalidSlotRangeError(
                    f"experiment '{experiment_id}' not found in domain '{domain_id}'"
                )

            reclaimed = int(target_row["slot_high"]) - int(target_row["slot_low"]) if target_row["status"] == "ACTIVE" else 0
            next_version = current_version + 1
            conn.execute(
                """
                UPDATE slot_allocations
                SET status = 'FROZEN_RECLAIMED', plan_version = ?
                WHERE domain_id = ? AND experiment_id = ?
                """,
                (next_version, domain_id, experiment_id),
            )

            alloc_rows = conn.execute(
                """
                SELECT experiment_id, channel, priority_rank, slot_low, slot_high, requested_weight, status
                FROM slot_allocations
                WHERE domain_id = ?
                ORDER BY slot_low ASC, experiment_id ASC
                """,
                (domain_id,),
            ).fetchall()
            bands = tuple(
                SlotBand(
                    experiment_id=str(r["experiment_id"]),
                    channel=str(r["channel"]),
                    priority_rank=int(r["priority_rank"]),
                    low=int(r["slot_low"]),
                    high=int(r["slot_high"]),
                    requested_weight=float(r["requested_weight"]),
                    status=str(r["status"]),
                )
                for r in alloc_rows
            )

            total_slots = int(plan_row["total_slots"])
            holdout_low = int(plan_row["holdout_low"])
            holdout_high = int(plan_row["holdout_high"])
            new_digest = compute_plan_digest(
                domain_id=domain_id,
                plan_version=next_version,
                total_slots=total_slots,
                holdout_low=holdout_low,
                holdout_high=holdout_high,
                bands=bands,
            )
            conn.execute(
                """
                UPDATE slot_plans
                SET plan_version = ?, plan_digest = ?, updated_at = ?
                WHERE domain_id = ?
                """,
                (next_version, new_digest, now, domain_id),
            )
            conn.execute(
                """
                INSERT INTO slot_plan_revisions (
                    domain_id, plan_version, total_slots, holdout_low, holdout_high,
                    plan_digest, bands_json, committed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(domain_id, plan_version) DO UPDATE SET
                    plan_digest = excluded.plan_digest,
                    bands_json = excluded.bands_json,
                    committed_at = excluded.committed_at
                """,
                (
                    domain_id,
                    next_version,
                    total_slots,
                    holdout_low,
                    holdout_high,
                    new_digest,
                    json.dumps([b.to_dict() for b in bands], ensure_ascii=False, sort_keys=True),
                    now,
                ),
            )

        active_sum = sum(b.slot_count for b in bands if b.status == "ACTIVE")
        holdout_size = holdout_high - holdout_low
        free_slots = total_slots - holdout_size - active_sum
        return ReclamationReceipt(
            domain_id=domain_id,
            experiment_id=experiment_id,
            reclaimed_slots=reclaimed,
            previous_version=current_version,
            new_version=next_version,
            new_plan_digest=new_digest,
            remaining_free_slots=free_slots,
        )
