"""Service facade for holdout cohort protection and WAL-persisted routing cache."""

from __future__ import annotations

from push_ab_governor.core.mutex_wal_db import (
    HoldoutViolationError,
    MutexWalStore,
    utc_now_epoch,
)
from push_ab_governor.holdout_cohort_vault.cohort_guard import (
    assert_holdout_band_unbreached,
    compute_routing_cache_digest,
    resolve_user_assignment,
)
from push_ab_governor.holdout_cohort_vault.contracts import (
    CacheAuditReport,
    HoldoutPolicy,
    UserRoutingDecision,
)
from push_ab_governor.slot_budget_allocator.contracts import AllocationSnapshot


class HoldoutCohortVaultService:
    """Manages holdout cohort policy persistence and digest-invalidated routing cache."""

    def __init__(self, store: MutexWalStore) -> None:
        self._store = store

    def upsert_policy(
        self,
        policy: HoldoutPolicy,
        *,
        total_slots: int = 10000,
    ) -> HoldoutPolicy:
        """Persist or update a domain's holdout cohort policy in SQLite WAL."""
        policy.validate(total_slots)
        now = utc_now_epoch()
        with self._store.transaction() as conn:
            conn.execute(
                """
                INSERT INTO holdout_policies (
                    domain_id, policy_version, holdout_low, holdout_high, salt, baseline_strategy, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(domain_id) DO UPDATE SET
                    policy_version = excluded.policy_version,
                    holdout_low = excluded.holdout_low,
                    holdout_high = excluded.holdout_high,
                    salt = excluded.salt,
                    baseline_strategy = excluded.baseline_strategy,
                    updated_at = excluded.updated_at
                """,
                (
                    policy.domain_id,
                    policy.policy_version,
                    policy.holdout_low,
                    policy.holdout_high,
                    policy.salt,
                    policy.baseline_strategy,
                    now,
                ),
            )
        return policy

    def load_policy(self, domain_id: str) -> HoldoutPolicy | None:
        """Load persisted holdout cohort policy for domain_id."""
        with self._store.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM holdout_policies WHERE domain_id = ?",
                (domain_id,),
            ).fetchone()
        if row is None:
            return None
        return HoldoutPolicy(
            domain_id=str(row["domain_id"]),
            policy_version=int(row["policy_version"]),
            holdout_low=int(row["holdout_low"]),
            holdout_high=int(row["holdout_high"]),
            salt=str(row["salt"]),
            baseline_strategy=str(row["baseline_strategy"]),
        )

    def route_user(
        self,
        *,
        user_id: str,
        snapshot: AllocationSnapshot,
        freeze_digest: str = "no_freeze",
        frozen_experiments: set[str] | None = None,
    ) -> UserRoutingDecision:
        """Route user with holdout enforcement and automatic stale cache invalidation."""
        policy = self.load_policy(snapshot.domain_id)
        if policy is None:
            raise HoldoutViolationError(f"holdout policy not configured for domain '{snapshot.domain_id}'")

        assert_holdout_band_unbreached(policy, snapshot.bands)
        expected_digest = compute_routing_cache_digest(policy, snapshot, freeze_digest)
        now = utc_now_epoch()

        with self._store.transaction() as conn:
            cached = conn.execute(
                """
                SELECT bucket_id, assigned_target, is_holdout, cache_digest
                FROM routing_cache_entries
                WHERE domain_id = ? AND user_id = ?
                """,
                (snapshot.domain_id, user_id),
            ).fetchone()

            if cached is not None and str(cached["cache_digest"]) == expected_digest:
                return UserRoutingDecision(
                    domain_id=snapshot.domain_id,
                    user_id=user_id,
                    bucket_id=int(cached["bucket_id"]),
                    assigned_target=str(cached["assigned_target"]),
                    is_holdout=bool(cached["is_holdout"]),
                    cache_digest=expected_digest,
                    cache_hit=True,
                    invalidated_stale_entry=False,
                )

            invalidated = cached is not None
            bucket_id, assigned_target, is_holdout = resolve_user_assignment(
                user_id=user_id,
                policy=policy,
                snapshot=snapshot,
                frozen_experiments=frozen_experiments,
            )
            conn.execute(
                """
                INSERT INTO routing_cache_entries (
                    domain_id, user_id, bucket_id, assigned_target, is_holdout, cache_digest, computed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(domain_id, user_id) DO UPDATE SET
                    bucket_id = excluded.bucket_id,
                    assigned_target = excluded.assigned_target,
                    is_holdout = excluded.is_holdout,
                    cache_digest = excluded.cache_digest,
                    computed_at = excluded.computed_at
                """,
                (
                    snapshot.domain_id,
                    user_id,
                    bucket_id,
                    assigned_target,
                    1 if is_holdout else 0,
                    expected_digest,
                    now,
                ),
            )

        return UserRoutingDecision(
            domain_id=snapshot.domain_id,
            user_id=user_id,
            bucket_id=bucket_id,
            assigned_target=assigned_target,
            is_holdout=is_holdout,
            cache_digest=expected_digest,
            cache_hit=False,
            invalidated_stale_entry=invalidated,
        )

    def purge_stale_cache(
        self,
        *,
        snapshot: AllocationSnapshot,
        freeze_digest: str = "no_freeze",
    ) -> int:
        """Delete all cached routing entries whose digest no longer matches upstream state."""
        policy = self.load_policy(snapshot.domain_id)
        if policy is None:
            raise HoldoutViolationError(f"holdout policy not configured for domain '{snapshot.domain_id}'")
        expected_digest = compute_routing_cache_digest(policy, snapshot, freeze_digest)
        with self._store.transaction() as conn:
            cursor = conn.execute(
                """
                DELETE FROM routing_cache_entries
                WHERE domain_id = ? AND cache_digest != ?
                """,
                (snapshot.domain_id, expected_digest),
            )
            return int(cursor.rowcount)

    def audit_cache_alignment(
        self,
        *,
        snapshot: AllocationSnapshot,
        freeze_digest: str = "no_freeze",
    ) -> CacheAuditReport:
        """Check whether all persisted routing cache entries align with current upstream digest."""
        policy = self.load_policy(snapshot.domain_id)
        if policy is None:
            raise HoldoutViolationError(f"holdout policy not configured for domain '{snapshot.domain_id}'")
        expected_digest = compute_routing_cache_digest(policy, snapshot, freeze_digest)
        with self._store.transaction() as conn:
            rows = conn.execute(
                "SELECT cache_digest FROM routing_cache_entries WHERE domain_id = ?",
                (snapshot.domain_id,),
            ).fetchall()
        total = len(rows)
        fresh = sum(1 for row in rows if str(row["cache_digest"]) == expected_digest)
        stale = total - fresh
        return CacheAuditReport(
            domain_id=snapshot.domain_id,
            expected_digest=expected_digest,
            total_cached_entries=total,
            fresh_entries=fresh,
            stale_entries=stale,
            cache_aligned=(stale == 0),
        )
