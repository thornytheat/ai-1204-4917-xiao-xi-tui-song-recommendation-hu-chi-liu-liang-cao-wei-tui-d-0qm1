"""Compatibility facade for the late-alert backfill entry (``late_alert_backfill``).

The canonical implementation lives in
:mod:`push_ab_governor.late_alert_intake`; this package re-exports it under the
"熔断补录" (circuit-breaker backfill) vocabulary used by the entry contract.
"""

from push_ab_governor.late_alert_intake.contracts import (
    DISPOSITION_PENDING_REVIEW_SUPERSEDED,
    DISPOSITION_REVIEW_CONFIRMED_STOP_LOSS,
    DISPOSITION_REVIEW_DISMISSED,
    DISPOSITION_STOP_LOSS_EXECUTED,
    AlertDisposition,
    LateAlert,
    classify_version_relation,
)
from push_ab_governor.late_alert_intake.service import LateAlertIntakeService

#: Backfill-named service alias.
LateAlertBackfillService = LateAlertIntakeService

__all__ = [
    "LateAlert",
    "AlertDisposition",
    "LateAlertIntakeService",
    "LateAlertBackfillService",
    "classify_version_relation",
    "DISPOSITION_STOP_LOSS_EXECUTED",
    "DISPOSITION_PENDING_REVIEW_SUPERSEDED",
    "DISPOSITION_REVIEW_CONFIRMED_STOP_LOSS",
    "DISPOSITION_REVIEW_DISMISSED",
]
