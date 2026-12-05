"""Compatibility location for the late-alert backfill service inside M6.

The canonical implementation is ``push_ab_governor.late_alert_intake`` (M8);
this module re-exports it so callers that look for the backfill entry next to
the circuit-breaker switch can import
``push_ab_governor.traffic_freeze_switch.late_alert_backfill``.
"""

from push_ab_governor.late_alert_intake.contracts import AlertDisposition, LateAlert
from push_ab_governor.late_alert_intake.service import LateAlertIntakeService

LateAlertBackfillService = LateAlertIntakeService

__all__ = [
    "LateAlertIntakeService",
    "LateAlertBackfillService",
    "LateAlert",
    "AlertDisposition",
]
