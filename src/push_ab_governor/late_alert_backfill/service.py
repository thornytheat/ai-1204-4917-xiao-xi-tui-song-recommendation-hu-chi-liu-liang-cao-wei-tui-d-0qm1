"""Service alias module for ``push_ab_governor.late_alert_backfill.service``."""

from push_ab_governor.late_alert_intake.service import LateAlertIntakeService

LateAlertBackfillService = LateAlertIntakeService

__all__ = ["LateAlertIntakeService", "LateAlertBackfillService"]
