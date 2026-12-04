"""M6 stale_detector public facade."""

from venue_slot_index.stale_detector.contracts import (
    CacheProbeResult,
    CacheProbeStatus,
    DriftAlertRecord,
    DriftSweepReport,
    VersionFingerprint,
)
from venue_slot_index.stale_detector.service import StaleDetectorService

__all__ = [
    "CacheProbeResult",
    "CacheProbeStatus",
    "DriftAlertRecord",
    "DriftSweepReport",
    "StaleDetectorService",
    "VersionFingerprint",
]
