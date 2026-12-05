"""M8 traffic handover entry: retiring experiment -> takeover experiment.

Adjudicates reuse of settled retiring buckets versus fresh reserve-pool
allocation under settlement, cohort-contamination, and pending-capacity
conditions, persists idempotent handover orders, and neutralizes late
stop-loss records that cannot override an effective takeover allocation.
"""

from .contracts import (
    LATE_ORDER_STATUS_SUPERSEDED,
    STATUS_COMMITTED,
    STATUS_DEFERRED,
    STATUS_DRY_RUN,
    STATUS_REJECTED,
    STATUS_REPLAY,
    STRATEGY_ALIASES,
    STRATEGY_RESERVE,
    STRATEGY_REUSE,
    DecisionReason,
    HandoverDecision,
    HandoverOrderRecord,
    HandoverRequest,
    HandoverRequestError,
    LateStopLossReceipt,
    PendingCapacityDemand,
    StrategyFeasibility,
    buckets_to_ranges,
    normalize_strategy,
)
from .handover_arbiter import adjudicate, carve_from_segments, coalesce_union, subtract_ranges
from .service import DEFAULT_HANDOVER_CONFIG_HASH, TrafficHandoverService

# Convenience aliases for callers that prefer a domain-specific class name.
HandoverService = TrafficHandoverService
TrafficHandoverOrchestrator = TrafficHandoverService
HandoverOrchestrator = TrafficHandoverService

__all__ = [
    "DEFAULT_HANDOVER_CONFIG_HASH",
    "LATE_ORDER_STATUS_SUPERSEDED",
    "STATUS_COMMITTED",
    "STATUS_DEFERRED",
    "STATUS_DRY_RUN",
    "STATUS_REJECTED",
    "STATUS_REPLAY",
    "STRATEGY_ALIASES",
    "STRATEGY_RESERVE",
    "STRATEGY_REUSE",
    "DecisionReason",
    "HandoverDecision",
    "HandoverOrderRecord",
    "HandoverRequest",
    "HandoverRequestError",
    "HandoverOrchestrator",
    "HandoverService",
    "LateStopLossReceipt",
    "PendingCapacityDemand",
    "StrategyFeasibility",
    "TrafficHandoverOrchestrator",
    "TrafficHandoverService",
    "adjudicate",
    "buckets_to_ranges",
    "carve_from_segments",
    "coalesce_union",
    "normalize_strategy",
    "subtract_ranges",
]
