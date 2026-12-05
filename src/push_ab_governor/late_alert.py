"""Top-level convenience facade for the late-alert backfill entry."""

from push_ab_governor.late_alert_intake.contracts import (
    AlertDisposition,
    LateAlert,
    classify_version_relation,
)
from push_ab_governor.late_alert_intake.service import LateAlertIntakeService

LateAlertBackfillService = LateAlertIntakeService

__all__ = [
    "LateAlert",
    "AlertDisposition",
    "LateAlertIntakeService",
    "LateAlertBackfillService",
    "classify_version_relation",
]
