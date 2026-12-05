"""Contracts for the global-mutex traffic handover entry (retiring -> takeover experiment).

A handover order (交接单) adjudicates between two transfer paths:

* ``reuse_retiring_buckets`` -- the takeover experiment inherits the retiring
  experiment's settled bucket slices directly, giving immediate traffic;
* ``reserve_pool_new_buckets`` -- the takeover is carved fresh from the
  reserve pool, keeping the cohort free of users who already saw the old
  strategy, at the cost of reserve capacity protected for pending experiments.

Hard invariants enforced by every adjudication:

* buckets of the retiring experiment with unsettled in-flight exposures are
  never assigned to the takeover experiment;
* long-term holdout ranges never participate in any handover rearrangement;
* every produced plan stays integer-conserved and half-open disjoint.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any, Sequence

from mutex_holdout_guard.breach_tripwire.contracts import StopLossOrder
from mutex_holdout_guard.core.holdout_db import HoldoutGuardError
from mutex_holdout_guard.domain_slot_allocator.contracts import (
    BucketRange,
    DomainAllocationPlan,
    SlotAllocation,
)

STRATEGY_REUSE = "reuse_retiring_buckets"
STRATEGY_RESERVE = "reserve_pool_new_buckets"

STRATEGY_ALIASES: dict[str, str] = {
    "auto": "auto",
    "": "auto",
    "reuse": STRATEGY_REUSE,
    "reuse_retiring": STRATEGY_REUSE,
    "reuse_retiring_buckets": STRATEGY_REUSE,
    "inherit": STRATEGY_REUSE,
    "inherit_retiring_buckets": STRATEGY_REUSE,
    "in_place": STRATEGY_REUSE,
    "same_buckets": STRATEGY_REUSE,
    "reserve": STRATEGY_RESERVE,
    "reserve_pool": STRATEGY_RESERVE,
    "reserve_pool_new_buckets": STRATEGY_RESERVE,
    "fresh_buckets": STRATEGY_RESERVE,
    "new_buckets": STRATEGY_RESERVE,
    "from_reserve": STRATEGY_RESERVE,
}

STATUS_COMMITTED = "committed"
STATUS_REPLAY = "idempotent_replay"
STATUS_DRY_RUN = "dry_run"
STATUS_REJECTED = "rejected"
STATUS_DEFERRED = "deferred"

# Stop-loss records that arrive after the handover is effective are retained
# for audit but never reclaim/override the takeover allocation.
LATE_ORDER_STATUS_SUPERSEDED = "superseded_by_handover"


class HandoverRequestError(HoldoutGuardError):
    """Raised when a handover request is missing or malformed."""

    error_code = "HANDOVER_INVALID_REQUEST"


def normalize_strategy(raw: Any) -> str:
    """Map caller-supplied strategy/mode aliases to canonical strategy keys."""
    if raw is None:
        return "auto"
    key = str(raw).strip().lower().replace("-", "_").replace(" ", "_")
    if key in STRATEGY_ALIASES:
        return STRATEGY_ALIASES[key]
    raise HandoverRequestError(
        f"Unsupported handover strategy: {raw!r}",
        details={"supported": ["auto", STRATEGY_REUSE, STRATEGY_RESERVE]},
    )


def _first_present(raw: dict[str, Any], keys: Sequence[str]) -> Any:
    for key in keys:
        if key in raw and raw[key] is not None:
            return raw[key]
    return None


def _as_int(raw: Any, default: int | None = None) -> int | None:
    if raw is None:
        return default
    if isinstance(raw, bool):
        return int(raw)
    return int(raw)


def _as_bool(raw: Any, default: bool = False) -> bool:
    if raw is None:
        return default
    if isinstance(raw, bool):
        return raw
    text = str(raw).strip().lower()
    if text in {"1", "true", "yes", "y", "on", "required", "mandatory"}:
        return True
    if text in {"0", "false", "no", "n", "off"}:
        return False
    return bool(raw)


@dataclass(frozen=True)
class PendingCapacityDemand:
    """A bucket-capacity reservation held by another upcoming experiment."""

    experiment_id: str
    required_buckets: int

    def __post_init__(self) -> None:
        if not self.experiment_id.strip():
            raise HandoverRequestError("pending_demands[].experiment_id must be non-empty")
        if self.required_buckets < 0:
            raise HandoverRequestError(
                f"pending demand for {self.experiment_id} cannot be negative: {self.required_buckets}"
            )

    def to_dict(self) -> dict[str, Any]:
        return {"experiment_id": self.experiment_id, "required_buckets": self.required_buckets}

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> PendingCapacityDemand:
        exp_id = str(
            _first_present(raw, ("experiment_id", "experiment", "id", "name")) or ""
        ).strip()
        buckets = _as_int(
            _first_present(
                raw,
                ("required_buckets", "buckets", "reserved_buckets", "need_buckets", "need", "capacity"),
            ),
            0,
        ) or 0
        return cls(experiment_id=exp_id, required_buckets=int(buckets))


@dataclass(frozen=True)
class HandoverRequest:
    """Normalized handover order request (the 交接单 submitted at the entry)."""

    handover_order_id: str
    domain_id: str
    retiring_experiment_id: str
    takeover_experiment_id: str
    timestamp: int | None = None
    strategy: str = "auto"
    target_buckets: int | None = None
    cohort_clean_required: bool = False
    allow_carryover: bool = True
    carryover_cleared: bool = False
    protect_pending_capacity: bool = True
    allow_contamination_fallback: bool = False
    unsettled_ranges: tuple[BucketRange, ...] = field(default_factory=tuple)
    unsettled_buckets: tuple[int, ...] = field(default_factory=tuple)
    pending_demands: tuple[PendingCapacityDemand, ...] = field(default_factory=tuple)
    takeover_owner: str = ""
    takeover_priority: int | None = None
    expected_version: int | None = None
    config_hash: str | None = None
    dry_run: bool = False
    extra: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        for name, value in (
            ("handover_order_id", self.handover_order_id),
            ("domain_id", self.domain_id),
            ("retiring_experiment_id", self.retiring_experiment_id),
            ("takeover_experiment_id", self.takeover_experiment_id),
        ):
            if not isinstance(value, str) or not value.strip():
                raise HandoverRequestError(f"{name} is required and must be a non-empty string")
        if self.retiring_experiment_id == self.takeover_experiment_id:
            raise HandoverRequestError(
                "retiring_experiment_id and takeover_experiment_id must differ"
            )
        if self.target_buckets is not None and self.target_buckets <= 0:
            raise HandoverRequestError("target_buckets must be positive when provided")
        if self.expected_version is not None and self.expected_version < 0:
            raise HandoverRequestError("expected_version must be >= 0")

    @property
    def request_hash(self) -> str:
        """Stable hash of adjudication-relevant terms (timestamp/order id excluded)."""
        canonical = {
            "domain_id": self.domain_id,
            "retiring_experiment_id": self.retiring_experiment_id,
            "takeover_experiment_id": self.takeover_experiment_id,
            "strategy": self.strategy,
            "target_buckets": self.target_buckets,
            "cohort_clean_required": self.cohort_clean_required,
            "allow_carryover": self.allow_carryover,
            "carryover_cleared": self.carryover_cleared,
            "protect_pending_capacity": self.protect_pending_capacity,
            "allow_contamination_fallback": self.allow_contamination_fallback,
            "unsettled_ranges": [r.to_dict() for r in sorted(self.unsettled_ranges, key=lambda r: (r.start, r.end))],
            "unsettled_buckets": sorted(self.unsettled_buckets),
            "pending_demands": [d.to_dict() for d in sorted(self.pending_demands, key=lambda d: d.experiment_id)],
            "takeover_owner": self.takeover_owner,
            "takeover_priority": self.takeover_priority,
        }
        blob = json.dumps(canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:24]

    def to_dict(self) -> dict[str, Any]:
        return {
            "handover_order_id": self.handover_order_id,
            "domain_id": self.domain_id,
            "retiring_experiment_id": self.retiring_experiment_id,
            "takeover_experiment_id": self.takeover_experiment_id,
            "timestamp": self.timestamp,
            "strategy": self.strategy,
            "target_buckets": self.target_buckets,
            "cohort_clean_required": self.cohort_clean_required,
            "allow_carryover": self.allow_carryover,
            "carryover_cleared": self.carryover_cleared,
            "protect_pending_capacity": self.protect_pending_capacity,
            "allow_contamination_fallback": self.allow_contamination_fallback,
            "unsettled_ranges": [r.to_dict() for r in self.unsettled_ranges],
            "unsettled_buckets": list(self.unsettled_buckets),
            "pending_demands": [d.to_dict() for d in self.pending_demands],
            "takeover_owner": self.takeover_owner,
            "takeover_priority": self.takeover_priority,
            "expected_version": self.expected_version,
            "config_hash": self.config_hash,
            "dry_run": self.dry_run,
            "request_hash": self.request_hash,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> HandoverRequest:
        """Parse a caller payload accepting the project's domain alias vocabulary."""
        if not isinstance(raw, dict):
            raise HandoverRequestError("Handover request body must be a JSON object")

        order_id = _first_present(
            raw,
            ("handover_order_id", "handover_id", "handover_order_no", "order_id",
             "ho_order_id", "request_id", "idempotency_key", "idempotencyKey"),
        )
        domain_id = _first_present(raw, ("domain_id", "domain"))
        retiring = _first_present(
            raw,
            ("retiring_experiment_id", "retiring_id", "retiring", "old_experiment_id",
             "exit_experiment_id", "source_experiment_id", "from_experiment_id",
             "previous_experiment_id"),
        )
        takeover = _first_present(
            raw,
            ("takeover_experiment_id", "takeover_id", "takeover", "new_experiment_id",
             "successor_experiment_id", "target_experiment_id", "to_experiment_id",
             "next_experiment_id", "replacement_experiment_id"),
        )
        if order_id is None:
            raise HandoverRequestError(
                "handover_order_id (交接单号) is required for idempotent handover execution"
            )
        if domain_id is None:
            raise HandoverRequestError("domain_id is required")
        if retiring is None:
            raise HandoverRequestError("retiring_experiment_id (退场实验) is required")
        if takeover is None:
            raise HandoverRequestError("takeover_experiment_id (接管实验) is required")

        strategy_raw = _first_present(raw, ("strategy", "handover_strategy", "preferred_strategy", "mode", "path"))
        strategy = normalize_strategy(strategy_raw)

        target = _as_int(
            _first_present(raw, ("target_buckets", "takeover_buckets", "requested_buckets", "buckets", "traffic_buckets")),
            None,
        )

        clean_required = _as_bool(
            _first_present(
                raw,
                ("cohort_clean_required", "require_clean_cohort", "clean_cohort_required",
                 "isolation_required", "require_isolation", "need_clean_population",
                 "clean_population_required", "fresh_cohort_required"),
            ),
            False,
        )
        allow_carryover_raw = _first_present(
            raw, ("allow_carryover", "carryover_allowed", "permit_carryover", "accept_carryover")
        )
        allow_carryover = True if allow_carryover_raw is None else _as_bool(allow_carryover_raw, True)
        carryover_cleared = _as_bool(
            _first_present(
                raw,
                ("carryover_cleared", "cooldown_elapsed", "carryover_settled",
                 "old_strategy_cleared", "cohort_cooldown_elapsed", "carryover_expired"),
            ),
            False,
        )
        protect = _as_bool(
            _first_present(raw, ("protect_pending_capacity", "protect_reserve_capacity", "reserve_protection")),
            True,
        )
        fallback = _as_bool(
            _first_present(
                raw,
                ("allow_contamination_fallback", "contamination_fallback_allowed",
                 "allow_reuse_fallback", "waiver_carryover"),
            ),
            False,
        )
        dry_run = _as_bool(_first_present(raw, ("dry_run", "preview", "adjudicate_only")), False)

        unsettled_ranges = _parse_range_list(
            _first_present(
                raw,
                ("unsettled_ranges", "unsettled_bucket_ranges", "in_flight_ranges",
                 "in_flight_exposure_ranges", "pending_exposure_ranges", "unsettled_slices",
                 "inflight_ranges"),
            )
        )
        unsettled_buckets = _parse_bucket_list(
            _first_present(
                raw,
                ("unsettled_buckets", "unsettled_bucket_ids", "in_flight_buckets",
                 "inflight_buckets", "pending_buckets", "unsettled_bucket_set"),
            )
        )
        pending_raw = _first_present(
            raw,
            ("pending_demands", "pending_experiments", "upcoming_experiments",
             "capacity_demands", "reserve_reservations", "pending_capacity",
             "other_experiments", "waiting_experiments"),
        ) or []
        pending_demands = tuple(
            PendingCapacityDemand.from_dict(item) if isinstance(item, dict)
            else PendingCapacityDemand(experiment_id=str(item), required_buckets=0)
            for item in pending_raw
        )

        timestamp = _as_int(_first_present(raw, ("timestamp", "decision_ts", "ts", "handover_ts")), None)
        expected_version = _as_int(_first_present(raw, ("expected_version", "base_version", "if_version")), None)
        config_hash = _first_present(raw, ("config_hash",))
        owner = str(_first_present(raw, ("takeover_owner", "new_owner", "owner")) or "")
        priority = _as_int(_first_present(raw, ("takeover_priority", "new_priority", "priority")), None)

        known = set(cls.__dataclass_fields__.keys())
        extra = {k: v for k, v in raw.items() if k not in known}
        return cls(
            handover_order_id=str(order_id),
            domain_id=str(domain_id),
            retiring_experiment_id=str(retiring),
            takeover_experiment_id=str(takeover),
            timestamp=timestamp,
            strategy=strategy,
            target_buckets=target,
            cohort_clean_required=clean_required,
            allow_carryover=allow_carryover,
            carryover_cleared=carryover_cleared,
            protect_pending_capacity=protect,
            allow_contamination_fallback=fallback,
            unsettled_ranges=tuple(unsettled_ranges),
            unsettled_buckets=tuple(int(b) for b in unsettled_buckets),
            pending_demands=pending_demands,
            takeover_owner=owner,
            takeover_priority=priority,
            expected_version=expected_version,
            config_hash=str(config_hash) if config_hash is not None else None,
            dry_run=dry_run,
            extra=extra,
        )


def _parse_range_list(raw: Any) -> list[BucketRange]:
    if not raw:
        return []
    ranges: list[BucketRange] = []
    for item in raw:
        if isinstance(item, BucketRange):
            ranges.append(item)
        elif isinstance(item, (list, tuple)) and len(item) == 2:
            ranges.append(BucketRange(int(item[0]), int(item[1])))
        elif isinstance(item, dict):
            start = item.get("start", item.get("from", item.get("bucket_start")))
            end = item.get("end", item.get("to", item.get("bucket_end")))
            if start is None and end is None and "buckets" in item:
                # {"buckets": [12, 13, ...]} style settled/unsettled bucket set
                ranges.extend(buckets_to_ranges([int(b) for b in item["buckets"]]))
                continue
            if start is None or end is None:
                raise HandoverRequestError(f"Malformed unsettled range: {item!r}")
            ranges.append(BucketRange(int(start), int(end)))
        else:
            raise HandoverRequestError(f"Unsupported range specification: {item!r}")
    return ranges


def _parse_bucket_list(raw: Any) -> list[int]:
    if not raw:
        return []
    buckets: list[int] = []
    for item in raw:
        if isinstance(item, dict):
            bucket = item.get("bucket_id", item.get("bucket", item.get("id", item.get("bucketId"))))
            if bucket is None:
                raise HandoverRequestError(f"Malformed unsettled bucket entry: {item!r}")
            buckets.append(int(bucket))
        else:
            buckets.append(int(item))
    return buckets


def buckets_to_ranges(bucket_ids: Sequence[int]) -> tuple[BucketRange, ...]:
    """Run-length encode a set of bucket ids into maximal half-open ranges."""
    ordered = sorted(set(int(b) for b in bucket_ids))
    if not ordered:
        return ()
    ranges: list[BucketRange] = []
    start = prev = ordered[0]
    for bucket in ordered[1:]:
        if bucket == prev + 1:
            prev = bucket
            continue
        ranges.append(BucketRange(start, prev + 1))
        start = prev = bucket
    ranges.append(BucketRange(start, prev + 1))
    return tuple(ranges)


@dataclass(frozen=True)
class DecisionReason:
    """One adjudicated basis line (裁决依据) with a stable machine code."""

    code: str
    message: str
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {"code": self.code, "message": self.message, "details": self.details}

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> DecisionReason:
        return cls(
            code=str(raw["code"]),
            message=str(raw["message"]),
            details=dict(raw.get("details", {})),
        )


@dataclass(frozen=True)
class StrategyFeasibility:
    """Feasibility assessment of one candidate handover path."""

    strategy: str
    physically_feasible: bool
    policy_allowed: bool
    selected: bool
    blockers: tuple[str, ...] = field(default_factory=tuple)
    metrics: dict[str, Any] = field(default_factory=dict)

    @property
    def feasible(self) -> bool:
        return self.physically_feasible and self.policy_allowed

    def to_dict(self) -> dict[str, Any]:
        return {
            "strategy": self.strategy,
            "feasible": self.feasible,
            "physically_feasible": self.physically_feasible,
            "policy_allowed": self.policy_allowed,
            "selected": self.selected,
            "blockers": list(self.blockers),
            "metrics": self.metrics,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> StrategyFeasibility:
        return cls(
            strategy=str(raw["strategy"]),
            physically_feasible=bool(raw.get("physically_feasible", raw.get("feasible", False))),
            policy_allowed=bool(raw.get("policy_allowed", raw.get("feasible", False))),
            selected=bool(raw.get("selected", False)),
            blockers=tuple(raw.get("blockers", ())),
            metrics=dict(raw.get("metrics", {})),
        )


@dataclass
class HandoverDecision:
    """Full adjudication outcome plus the projected/committed final allocation."""

    handover_order_id: str
    domain_id: str
    status: str
    strategy: str | None
    requested_strategy: str
    reasons: tuple[DecisionReason, ...]
    retiring_experiment_id: str
    takeover_experiment_id: str
    retiring_range: BucketRange | None = None
    unsettled_ranges: tuple[BucketRange, ...] = field(default_factory=tuple)
    settled_ranges: tuple[BucketRange, ...] = field(default_factory=tuple)
    takeover_ranges: tuple[BucketRange, ...] = field(default_factory=tuple)
    quarantined_buckets: int = 0
    transferred_buckets: int = 0
    contamination: dict[str, Any] = field(default_factory=dict)
    capacity: dict[str, Any] = field(default_factory=dict)
    candidates: tuple[StrategyFeasibility, ...] = field(default_factory=tuple)
    plan_before: DomainAllocationPlan | None = None
    plan_after: DomainAllocationPlan | None = None
    commit: dict[str, Any] | None = None
    snapshot_version: int | None = None
    replayed: bool = False
    replay_info: dict[str, Any] = field(default_factory=dict)
    warnings: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "handover_order_id": self.handover_order_id,
            "domain_id": self.domain_id,
            "status": self.status,
            "strategy": self.strategy,
            "requested_strategy": self.requested_strategy,
            "replayed": self.replayed,
            "replay_info": self.replay_info,
            "reasons": [r.to_dict() for r in self.reasons],
            "retiring_experiment_id": self.retiring_experiment_id,
            "takeover_experiment_id": self.takeover_experiment_id,
            "retiring_range": self.retiring_range.to_dict() if self.retiring_range else None,
            "unsettled_ranges": [r.to_dict() for r in self.unsettled_ranges],
            "settled_ranges": [r.to_dict() for r in self.settled_ranges],
            "takeover_ranges": [r.to_dict() for r in self.takeover_ranges],
            "quarantined_buckets": self.quarantined_buckets,
            "transferred_buckets": self.transferred_buckets,
            "contamination": self.contamination,
            "capacity": self.capacity,
            "candidates": [c.to_dict() for c in self.candidates],
            "plan_before": self.plan_before.to_dict() if self.plan_before else None,
            "final_allocation": self.plan_after.to_dict() if self.plan_after else None,
            "commit": self.commit,
            "snapshot_version": self.snapshot_version,
            "warnings": list(self.warnings),
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> HandoverDecision:
        plan_after_raw = raw.get("final_allocation") or raw.get("plan_after")
        plan_before_raw = raw.get("plan_before")
        return cls(
            handover_order_id=str(raw["handover_order_id"]),
            domain_id=str(raw["domain_id"]),
            status=str(raw["status"]),
            strategy=raw.get("strategy"),
            requested_strategy=str(raw.get("requested_strategy", "auto")),
            reasons=tuple(DecisionReason.from_dict(item) for item in raw.get("reasons", ())),
            retiring_experiment_id=str(raw["retiring_experiment_id"]),
            takeover_experiment_id=str(raw["takeover_experiment_id"]),
            retiring_range=BucketRange.from_dict(raw["retiring_range"]) if raw.get("retiring_range") else None,
            unsettled_ranges=tuple(BucketRange.from_dict(r) for r in raw.get("unsettled_ranges", ())),
            settled_ranges=tuple(BucketRange.from_dict(r) for r in raw.get("settled_ranges", ())),
            takeover_ranges=tuple(BucketRange.from_dict(r) for r in raw.get("takeover_ranges", ())),
            quarantined_buckets=int(raw.get("quarantined_buckets", 0)),
            transferred_buckets=int(raw.get("transferred_buckets", 0)),
            contamination=dict(raw.get("contamination", {})),
            capacity=dict(raw.get("capacity", {})),
            candidates=tuple(StrategyFeasibility.from_dict(c) for c in raw.get("candidates", ())),
            plan_before=DomainAllocationPlan.from_dict(plan_before_raw) if plan_before_raw else None,
            plan_after=DomainAllocationPlan.from_dict(plan_after_raw) if plan_after_raw else None,
            commit=raw.get("commit"),
            snapshot_version=int(raw["snapshot_version"]) if raw.get("snapshot_version") is not None else None,
            replayed=bool(raw.get("replayed", False)),
            replay_info=dict(raw.get("replay_info", {})),
            warnings=tuple(raw.get("warnings", ())),
        )


@dataclass(frozen=True)
class HandoverOrderRecord:
    """Persisted handover order row used for idempotent retry and audit lookup."""

    handover_order_id: str
    domain_id: str
    retiring_experiment_id: str
    takeover_experiment_id: str
    strategy: str
    status: str
    snapshot_version: int
    request_hash: str
    decision: HandoverDecision
    created_at: int
    updated_at: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "handover_order_id": self.handover_order_id,
            "domain_id": self.domain_id,
            "retiring_experiment_id": self.retiring_experiment_id,
            "takeover_experiment_id": self.takeover_experiment_id,
            "strategy": self.strategy,
            "status": self.status,
            "snapshot_version": self.snapshot_version,
            "request_hash": self.request_hash,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "decision": self.decision.to_dict(),
        }

    @classmethod
    def from_row(cls, row: Any) -> HandoverOrderRecord:
        decision_raw = json.loads(row["decision_json"])
        return cls(
            handover_order_id=str(row["handover_order_id"]),
            domain_id=str(row["domain_id"]),
            retiring_experiment_id=str(row["retiring_experiment_id"]),
            takeover_experiment_id=str(row["takeover_experiment_id"]),
            strategy=str(row["strategy"]),
            status=str(row["status"]),
            snapshot_version=int(row["snapshot_version"]),
            request_hash=str(row["request_hash"]),
            decision=HandoverDecision.from_dict(decision_raw),
            created_at=int(row["created_at"]),
            updated_at=int(row["updated_at"]),
        )


@dataclass(frozen=True)
class LateStopLossReceipt:
    """Outcome of a stop-loss record arriving after the handover was effective."""

    domain_id: str
    experiment_id: str
    accepted: bool
    superseded: bool
    applied_reclaim: bool
    handover_order_id: str | None
    takeover_experiment_id: str | None
    effective_snapshot_version: int | None
    stop_loss_order: StopLossOrder | None
    reasons: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "experiment_id": self.experiment_id,
            "accepted": self.accepted,
            "superseded_by_handover": self.superseded,
            "applied_reclaim": self.applied_reclaim,
            "handover_order_id": self.handover_order_id,
            "takeover_experiment_id": self.takeover_experiment_id,
            "effective_snapshot_version": self.effective_snapshot_version,
            "stop_loss_order": self.stop_loss_order.to_dict() if self.stop_loss_order else None,
            "reasons": list(self.reasons),
        }
