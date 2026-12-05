"""Short-name compatibility facade for the M8 traffic handover entry.

Canonical implementation lives in :mod:`mutex_holdout_guard.traffic_handover`.
This module re-exports its public surface so callers can use either
``mutex_holdout_guard.traffic_handover`` or ``mutex_holdout_guard.handover``.
"""

from __future__ import annotations

from mutex_holdout_guard.traffic_handover import *  # noqa: F401,F403
from mutex_holdout_guard.traffic_handover import (
    HandoverDecision,
    HandoverOrderRecord,
    HandoverRequest,
    HandoverRequestError,
    LateStopLossReceipt,
    PendingCapacityDemand,
    TrafficHandoverService,
    adjudicate,
)

__all__ = [
    "HandoverDecision",
    "HandoverOrderRecord",
    "HandoverRequest",
    "HandoverRequestError",
    "LateStopLossReceipt",
    "PendingCapacityDemand",
    "TrafficHandoverService",
    "adjudicate",
]
