"""M8 late_alert_intake: version-aware backfill intake for late circuit-breaker alerts.

Public facade for the late-alert supplementary recording entry.  The service
adjudicates each alert against the current slot schedule version, executes
immediate stop-loss only when the alert references the current generation,
and otherwise parks the alert in the review queue without touching new-version
slots.  Alert identity deduplication makes retries idempotent.
"""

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
    classify_version_relation,
    make_review_id,
)
from push_ab_governor.late_alert_intake.service import LateAlertIntakeService

__all__ = [
    "AlertDisposition",
    "LateAlert",
    "LateAlertIntakeService",
    "classify_version_relation",
    "adjudicate_slot_relation",
    "make_review_id",
    "STOP_LOSS_RELATIONS",
    "DISPOSITION_STOP_LOSS_EXECUTED",
    "DISPOSITION_PENDING_REVIEW_SUPERSEDED",
    "DISPOSITION_REVIEW_CONFIRMED_STOP_LOSS",
    "DISPOSITION_REVIEW_DISMISSED",
    "RELATION_MATCH_CURRENT",
    "RELATION_BEHIND_CURRENT",
    "RELATION_BEHIND_SAME_LIVE_SLOTS",
    "RELATION_AHEAD_OF_CURRENT",
    "REVIEW_STATUS_OPEN",
    "REVIEW_STATUS_CONFIRMED",
    "REVIEW_STATUS_DISMISSED",
    "REVIEW_ACTION_CREATED",
    "REVIEW_ACTION_CONFIRM",
    "REVIEW_ACTION_DISMISS",
]
