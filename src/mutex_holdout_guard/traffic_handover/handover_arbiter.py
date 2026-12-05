"""Pure handover adjudication: settlement geometry, capacity ledger, and strategy ruling.

The arbiter never touches SQLite: it takes the latest committed
``DomainAllocationPlan`` plus a normalized ``HandoverRequest`` and returns a
``HandoverDecision`` describing the selected path, every gate evaluation, the
rationale (裁决依据), and the projected conserved plan.
"""

from __future__ import annotations

from typing import Any, Sequence

from mutex_holdout_guard.core.holdout_db import ConflictRejectedError, HoldoutGuardError
from mutex_holdout_guard.domain_slot_allocator.contracts import (
    BucketRange,
    DomainAllocationPlan,
    SlotAllocation,
)
from mutex_holdout_guard.mutex_conflict_checker.service import MutexConflictCheckerService

from .contracts import (
    STATUS_DEFERRED,
    STATUS_REJECTED,
    STRATEGY_RESERVE,
    STRATEGY_REUSE,
    DecisionReason,
    HandoverDecision,
    HandoverRequest,
    StrategyFeasibility,
)


def coalesce_union(ranges: Sequence[BucketRange]) -> tuple[BucketRange, ...]:
    """Union overlapping or touching half-open ranges into maximal slices."""
    non_empty = sorted((r for r in ranges if r.width > 0), key=lambda r: (r.start, r.end))
    merged: list[BucketRange] = []
    for current in non_empty:
        if not merged:
            merged.append(current)
            continue
        last = merged[-1]
        if current.start <= last.end:
            merged[-1] = BucketRange(last.start, max(last.end, current.end))
        else:
            merged.append(current)
    return tuple(merged)


def subtract_ranges(base: BucketRange, holes: Sequence[BucketRange]) -> tuple[BucketRange, ...]:
    """Return the pieces of ``base`` not covered by any ``hole`` half-open range."""
    pieces: list[BucketRange] = [base]
    for hole in sorted(holes, key=lambda r: (r.start, r.end)):
        next_pieces: list[BucketRange] = []
        for piece in pieces:
            if hole.end <= piece.start or hole.start >= piece.end:
                next_pieces.append(piece)
                continue
            if hole.start > piece.start:
                next_pieces.append(BucketRange(piece.start, min(hole.start, piece.end)))
            if hole.end < piece.end:
                next_pieces.append(BucketRange(max(hole.end, piece.start), piece.end))
        pieces = [p for p in next_pieces if p.width > 0]
    return tuple(pieces)


def carve_from_segments(
    segments: Sequence[BucketRange],
    need: int,
) -> tuple[tuple[BucketRange, ...], tuple[BucketRange, ...]]:
    """Greedily carve ``need`` buckets from the earliest reserve segments.

    Returns ``(taken_ranges, remaining_ranges)`` where taken ranges total
    exactly ``need`` when the pool has enough capacity. Carving starts at each
    segment's left edge so every leftover stays a valid contiguous slice.
    """
    if need < 0:
        raise ValueError("carve need must be non-negative")
    taken: list[BucketRange] = []
    remaining: list[BucketRange] = []
    outstanding = need
    for seg in sorted(segments, key=lambda r: (r.start, r.end)):
        if outstanding <= 0:
            remaining.append(seg)
            continue
        take = min(seg.width, outstanding)
        taken.append(BucketRange(seg.start, seg.start + take))
        tail_start = seg.start + take
        if tail_start < seg.end:
            remaining.append(BucketRange(tail_start, seg.end))
        outstanding -= take
    if outstanding > 0:
        # Pool exhausted before the demand was met; return what was carved and
        # let the feasibility check reject the path.
        return tuple(taken), tuple(remaining)
    return tuple(taken), tuple(remaining)


def _reason(code: str, message: str, **details: object) -> DecisionReason:
    return DecisionReason(code=code, message=message, details=details)


def _assemble_plan(
    plan: DomainAllocationPlan,
    allocations: list[SlotAllocation],
    reserve_ranges: Sequence[BucketRange],
    allocator: Any,
) -> DomainAllocationPlan:
    """Build a spatially sorted, conserved plan and run the conservation check."""
    sorted_slots = tuple(sorted(allocations, key=lambda s: (s.bucket_range.start, s.bucket_range.end)))
    new_plan = DomainAllocationPlan(
        domain_id=plan.domain_id,
        total_buckets=plan.total_buckets,
        holdout_range=plan.holdout_range,
        allocations=sorted_slots,
        reserve_ranges=tuple(reserve_ranges),
    )
    allocator.verify_conservation(new_plan)
    return new_plan


def adjudicate(
    plan: DomainAllocationPlan,
    req: HandoverRequest,
    *,
    checker: MutexConflictCheckerService | None = None,
    allocator: Any | None = None,
) -> HandoverDecision:
    """Rule on the handover and construct the final projected allocation."""
    if allocator is None:
        from mutex_holdout_guard.domain_slot_allocator.service import DomainSlotAllocatorService

        allocator = DomainSlotAllocatorService(total_buckets=plan.total_buckets)
    reasons: list[DecisionReason] = []
    warnings: list[str] = []

    r_slots = [s for s in plan.allocations if s.experiment_id == req.retiring_experiment_id]
    if not r_slots:
        raise HoldoutGuardError(
            f"Retiring experiment {req.retiring_experiment_id!r} has no active slot in "
            f"the latest snapshot of domain {req.domain_id}; it may already have been handed over",
            details={
                "domain_id": req.domain_id,
                "retiring_experiment_id": req.retiring_experiment_id,
                "snapshot_active_ids": sorted({s.experiment_id for s in plan.allocations}),
            },
        )
    r_slot = next((s for s in r_slots if s.status != "draining"), r_slots[0])
    retiring_range = r_slot.bucket_range
    holdout = plan.holdout_range

    reasons.append(
        _reason(
            "HOLDOUT_EXCLUDED_FROM_HANDOVER",
            f"长期反转对照留白区间 [{holdout.start}, {holdout.end}) 共 {holdout.width} 桶为不可变留白，"
            "不参与任何交接重排，新分流中原样保留。",
            holdout_range=holdout.to_dict(),
            holdout_buckets=holdout.width,
        )
    )
    reasons.append(
        _reason(
            "RETIRING_SLOT_LOCATED",
            f"定位退场实验 {req.retiring_experiment_id} 的现行槽位 [{retiring_range.start}, "
            f"{retiring_range.end})，共 {retiring_range.width} 桶（owner={r_slot.owner}, "
            f"priority={r_slot.priority}）。",
            retiring_range=retiring_range.to_dict(),
            owner=r_slot.owner,
            priority=r_slot.priority,
        )
    )

    # ---- Settlement gate: unsettled in-flight buckets are hard-excluded ----
    raw_holes: list[BucketRange] = list(req.unsettled_ranges)
    if req.unsettled_buckets:
        from .contracts import buckets_to_ranges

        raw_holes.extend(buckets_to_ranges(req.unsettled_buckets))

    clipped_holes: list[BucketRange] = []
    for hole in raw_holes:
        clipped_start = max(hole.start, retiring_range.start)
        clipped_end = min(hole.end, retiring_range.end)
        if clipped_start < clipped_end:
            clipped_holes.append(BucketRange(clipped_start, clipped_end))
        if hole.start < retiring_range.start or hole.end > retiring_range.end:
            warnings.append(
                f"Unsettled range [{hole.start},{hole.end}) extends outside retiring slot "
                f"[{retiring_range.start},{retiring_range.end}); clipped to the slot"
            )
    unsettled_ranges = coalesce_union(clipped_holes)
    settled_ranges = subtract_ranges(retiring_range, unsettled_ranges)
    quarantined_buckets = sum(r.width for r in unsettled_ranges)
    settled_buckets = sum(r.width for r in settled_ranges)

    if quarantined_buckets > 0:
        reasons.append(
            _reason(
                "IN_FLIGHT_SETTLEMENT_GATE",
                f"退场实验尚有 {quarantined_buckets} 个桶存在未结清在途曝光（区间 "
                f"{[r.to_dict() for r in unsettled_ranges]}）。按硬约束这些桶不得进入接管实验，"
                "本次保留在退场实验的 draining 隔离切片中继续结清，其余 "
                f"{settled_buckets} 个已结清桶方可交接。",
                unsettled_ranges=[r.to_dict() for r in unsettled_ranges],
                quarantined_buckets=quarantined_buckets,
                settled_buckets=settled_buckets,
            )
        )
    else:
        reasons.append(
            _reason(
                "SETTLEMENT_ALL_CLEAR",
                "退场实验全部桶均无未结清在途曝光，结算闸门放行整个退场槽位。",
                settled_buckets=settled_buckets,
            )
        )

    # ---- Contamination / cohort condition ----
    clean_required = bool(req.cohort_clean_required or not req.allow_carryover)
    contamination_blocked = bool(clean_required and not req.carryover_cleared)
    contamination = {
        "cohort_clean_required": clean_required,
        "allow_carryover": req.allow_carryover,
        "carryover_cleared": req.carryover_cleared,
        "reuse_blocked_by_contamination": contamination_blocked,
    }
    if contamination_blocked:
        reasons.append(
            _reason(
                "CARRYOVER_CONTAMINATION_BLOCKS_REUSE",
                "交接条件要求接管人群保持干净（cohort_clean_required=true 且旧策略结转冷却未完成）。"
                "直接沿用退场桶会让仍看过旧策略的用户进入接管实验结论，存在人群污染，"
                "因此沿用退场桶路径在政策上被否决，应改从备用池分配干净桶。",
                **contamination,
            )
        )
    elif clean_required and req.carryover_cleared:
        reasons.append(
            _reason(
                "CARRYOVER_COOLDOWN_CLEARED",
                "交接条件要求干净人群，但旧策略暴露结转冷却已完成（carryover_cleared=true），"
                "沿用退场桶的污染风险视为已解除。",
                **contamination,
            )
        )
    else:
        reasons.append(
            _reason(
                "CARRYOVER_POLICY_ACCEPTED",
                "交接条件未强制要求干净人群（或显式允许旧策略结转），沿用退场桶可让接管实验"
                "立刻接量且不占用备用池容量，按效率优先裁决。",
                **contamination,
            )
        )

    # ---- Reserve capacity ledger with pending-demand protection ----
    reserve_segments = tuple(plan.reserve_ranges)
    reserve_before = sum(r.width for r in reserve_segments)
    protected_pending = sum(d.required_buckets for d in req.pending_demands)
    available_for_handover = (
        reserve_before - protected_pending if req.protect_pending_capacity else reserve_before
    )
    target_buckets = int(req.target_buckets or retiring_range.width)

    carved_taken, carved_remaining = carve_from_segments(reserve_segments, target_buckets)
    carved_total = sum(r.width for r in carved_taken)
    carve_ok = carved_total == target_buckets
    capacity_sufficient = carve_ok and (
        not req.protect_pending_capacity or available_for_handover >= target_buckets
    )
    capacity = {
        "reserve_buckets_before": reserve_before,
        "reserve_segments_before": [r.to_dict() for r in reserve_segments],
        "protect_pending_capacity": req.protect_pending_capacity,
        "protected_pending_buckets": protected_pending,
        "pending_demands": [d.to_dict() for d in req.pending_demands],
        "available_for_handover": available_for_handover,
        "target_buckets": target_buckets,
        "carved_ranges": [r.to_dict() for r in carved_taken],
        "capacity_sufficient": capacity_sufficient,
    }
    reasons.append(
        _reason(
            "RESERVE_CAPACITY_LEDGER",
            f"备用池现有 {reserve_before} 桶；其它待上实验容量需求合计 {protected_pending} 桶"
            f"（{[d.to_dict() for d in req.pending_demands]}），保护后可用于本次交接 "
            f"{max(available_for_handover, 0)} 桶；接管目标 {target_buckets} 桶，"
            f"备用池路径容量{'充足' if capacity_sufficient else '不足'}。",
            **{k: v for k, v in capacity.items() if k != "reserve_segments_before"},
        )
    )

    # ---- Candidate feasibility ----
    reuse_physical = settled_buckets > 0
    reuse_policy_allowed = not contamination_blocked
    reuse_blockers: list[str] = []
    if not reuse_physical:
        reuse_blockers.append("NO_SETTLED_BUCKETS")
    if contamination_blocked:
        reuse_blockers.append("CLEAN_COHORT_REQUIRED_NOT_CLEARED")
    reuse_feasibility = StrategyFeasibility(
        strategy=STRATEGY_REUSE,
        physically_feasible=reuse_physical,
        policy_allowed=reuse_policy_allowed,
        selected=False,
        blockers=tuple(reuse_blockers),
        metrics={
            "retiring_buckets": retiring_range.width,
            "settled_transferable_buckets": settled_buckets,
            "quarantined_unsettled_buckets": quarantined_buckets,
            "settled_ranges": [r.to_dict() for r in settled_ranges],
        },
    )

    reserve_blockers: list[str] = []
    if not carve_ok:
        reserve_blockers.append("RESERVE_POOL_TOO_SMALL_FOR_TARGET")
    if req.protect_pending_capacity and available_for_handover < target_buckets:
        reserve_blockers.append("PENDING_DEMAND_CAPACITY_PROTECTED")
    reserve_feasibility = StrategyFeasibility(
        strategy=STRATEGY_RESERVE,
        physically_feasible=carve_ok,
        policy_allowed=not any(b == "PENDING_DEMAND_CAPACITY_PROTECTED" for b in reserve_blockers),
        selected=False,
        blockers=tuple(reserve_blockers),
        metrics={
            "reserve_buckets_before": reserve_before,
            "protected_pending_buckets": protected_pending,
            "available_for_handover": available_for_handover,
            "target_buckets": target_buckets,
            "carved_ranges": [r.to_dict() for r in carved_taken],
        },
    )

    # ---- Deterministic ruling ----
    force = req.strategy
    chosen: str | None = None
    final_status = "adjudicated"

    if force == STRATEGY_REUSE:
        if reuse_feasibility.feasible:
            chosen = STRATEGY_REUSE
        else:
            final_status = STATUS_REJECTED
            reasons.append(
                _reason(
                    "FORCED_REUSE_INFEASIBLE",
                    "请求显式指定沿用退场桶，但该路径未通过结算/人群条件闸门，交接裁决拒绝执行。",
                    blockers=list(reuse_blockers),
                )
            )
    elif force == STRATEGY_RESERVE:
        if reserve_feasibility.feasible:
            chosen = STRATEGY_RESERVE
        else:
            final_status = STATUS_DEFERRED
            reasons.append(
                _reason(
                    "FORCED_RESERVE_INFEASIBLE",
                    "请求显式指定备用池新开桶，但保护待上实验容量后备用池无法满足接管目标，"
                    "交接单裁决为暂缓，需释放容量或调整待上实验排期后重试。",
                    blockers=list(reserve_blockers),
                )
            )
    elif contamination_blocked:
        if reserve_feasibility.feasible:
            chosen = STRATEGY_RESERVE
        elif reuse_physical and req.allow_contamination_fallback:
            chosen = STRATEGY_REUSE
            reasons.append(
                _reason(
                    "CONTAMINATION_FALLBACK_WAIVED",
                    "干净人群所需的备用池容量不足，但请求显式允许污染兜底，"
                    "本次沿用已结清退场桶并在结论中标注结转风险。",
                )
            )
        else:
            final_status = STATUS_DEFERRED
            reasons.append(
                _reason(
                    "CLEAN_COHORT_CAPACITY_CONFLICT",
                    "交接条件要求干净人群：沿用退场桶被污染闸门否决，而备用池在保护其它待上实验后"
                    f"仅剩 {max(available_for_handover, 0)} 桶、不足接管目标 {target_buckets} 桶。"
                    "系统不擅自突破任一交接条件，交接裁决暂缓；请释放备用容量、下调目标桶数或"
                    "出具人群结转豁免后以同一交接单重试。",
                    available_for_handover=available_for_handover,
                    target_buckets=target_buckets,
                    pending_demands=[d.to_dict() for d in req.pending_demands],
                )
            )
    elif reuse_feasibility.feasible:
        chosen = STRATEGY_REUSE
    elif reserve_feasibility.feasible:
        chosen = STRATEGY_RESERVE
        reasons.append(
            _reason(
                "REUSE_UNAVAILABLE_FALLBACK_RESERVE",
                "沿用退场桶路径无已结清桶可交接，自动改裁决为备用池新开干净桶。",
                blockers=list(reuse_blockers),
            )
        )
    else:
        final_status = STATUS_REJECTED
        reasons.append(
            _reason(
                "NO_FEASIBLE_HANDOVER_PATH",
                "两条交接路径均不满足硬性闸门：退场桶全部卡在未结清在途曝光，且备用池容量不足。"
                "本次不产生任何新分流。",
                reuse_blockers=list(reuse_blockers),
                reserve_blockers=list(reserve_blockers),
            )
        )

    candidates = [
        StrategyFeasibility(
            strategy=reuse_feasibility.strategy,
            physically_feasible=reuse_feasibility.physically_feasible,
            policy_allowed=reuse_feasibility.policy_allowed,
            selected=chosen == STRATEGY_REUSE,
            blockers=reuse_feasibility.blockers,
            metrics=reuse_feasibility.metrics,
        ),
        StrategyFeasibility(
            strategy=reserve_feasibility.strategy,
            physically_feasible=reserve_feasibility.physically_feasible,
            policy_allowed=reserve_feasibility.policy_allowed,
            selected=chosen == STRATEGY_RESERVE,
            blockers=reserve_feasibility.blockers,
            metrics=reserve_feasibility.metrics,
        ),
    ]

    if chosen is None:
        return HandoverDecision(
            handover_order_id=req.handover_order_id,
            domain_id=req.domain_id,
            status=final_status,
            strategy=None,
            requested_strategy=force,
            reasons=tuple(reasons),
            retiring_experiment_id=req.retiring_experiment_id,
            takeover_experiment_id=req.takeover_experiment_id,
            retiring_range=retiring_range,
            unsettled_ranges=unsettled_ranges,
            settled_ranges=settled_ranges,
            quarantined_buckets=quarantined_buckets,
            contamination=contamination,
            capacity=capacity,
            candidates=tuple(candidates),
            plan_before=plan,
            plan_after=None,
            warnings=tuple(warnings),
        )

    # ---- Build the final conserved plan ----
    owner = req.takeover_owner or r_slot.owner
    takeover_priority = (
        req.takeover_priority if req.takeover_priority is not None else r_slot.priority
    )
    kept_slots = [s for s in plan.allocations if s.experiment_id != req.retiring_experiment_id]

    for hole in unsettled_ranges:
        kept_slots.append(
            SlotAllocation(
                experiment_id=req.retiring_experiment_id,
                owner=r_slot.owner,
                bucket_range=hole,
                priority=r_slot.priority,
                frozen=r_slot.frozen,
                status="draining",
            )
        )

    if chosen == STRATEGY_REUSE:
        takeover_ranges = settled_ranges
        for piece in settled_ranges:
            kept_slots.append(
                SlotAllocation(
                    experiment_id=req.takeover_experiment_id,
                    owner=owner,
                    bucket_range=piece,
                    priority=takeover_priority,
                    frozen=False,
                    status="active",
                )
            )
        new_reserve: Sequence[BucketRange] = plan.reserve_ranges
        reasons.append(
            _reason(
                "STRATEGY_SELECTED_REUSE",
                f"裁决采用「沿用退场桶」路径：接管实验 {req.takeover_experiment_id} 原位继承 "
                f"{settled_buckets} 个已结清桶 {[r.to_dict() for r in settled_ranges]}，"
                "接管即刻接量，备用池与其它待上实验容量不受影响；未结清的 "
                f"{quarantined_buckets} 桶保留 draining 隔离。",
                transferred_buckets=settled_buckets,
                takeover_ranges=[r.to_dict() for r in settled_ranges],
            )
        )
        reasons.append(
            _reason(
                "PATH_NOT_SELECTED_RESERVE",
                f"备用池新开桶路径未选中：其虽能保证人群干净，但需占用 {target_buckets} 个备用桶"
                "（在保护待上实验需求后评估），在当前交接条件下沿用路径已满足全部闸门且更优。",
                reserve_blockers=list(reserve_blockers),
            )
        )
    else:
        takeover_ranges = carved_taken
        for piece in carved_taken:
            kept_slots.append(
                SlotAllocation(
                    experiment_id=req.takeover_experiment_id,
                    owner=owner,
                    bucket_range=piece,
                    priority=takeover_priority,
                    frozen=False,
                    status="active",
                )
            )
        returned_to_reserve = list(settled_ranges)
        new_reserve = allocator.merge_reserve_ranges(list(carved_remaining) + returned_to_reserve)
        reasons.append(
            _reason(
                "STRATEGY_SELECTED_RESERVE",
                f"裁决采用「备用池另找桶」路径：从干净备用池为接管实验 "
                f"{req.takeover_experiment_id} 切出 {carved_total} 个桶 "
                f"{[r.to_dict() for r in carved_taken]}，接管人群未接触过旧策略；"
                f"退场已结清的 {settled_buckets} 桶归还备用池，未结清 {quarantined_buckets} 桶"
                "保留 draining 隔离；待上实验的 "
                f"{protected_pending} 桶容量 reservation 已在裁决前扣除保护。",
                transferred_buckets=carved_total,
                takeover_ranges=[r.to_dict() for r in carved_taken],
                reserve_after=sum(r.width for r in new_reserve),
            )
        )
        reasons.append(
            _reason(
                "PATH_NOT_SELECTED_REUSE",
                "沿用退场桶路径未选中：交接条件要求干净人群且旧策略结转未冷却，"
                "原位继承会把看过旧策略的人群带入新结论（污染闸门拦截）。",
                reuse_blockers=list(reuse_blockers),
            )
        )

    plan_after = _assemble_plan(plan, kept_slots, new_reserve, allocator)

    checker_svc = checker or MutexConflictCheckerService(total_buckets=plan.total_buckets)
    scan = checker_svc.verify_plan(plan_after)
    if not scan.is_mutually_exclusive:
        raise ConflictRejectedError(
            "Handover-produced plan failed the mutual-exclusion scan",
            details={"scan": scan.to_dict()},
        )

    return HandoverDecision(
        handover_order_id=req.handover_order_id,
        domain_id=req.domain_id,
        status=final_status,
        strategy=chosen,
        requested_strategy=force,
        reasons=tuple(reasons),
        retiring_experiment_id=req.retiring_experiment_id,
        takeover_experiment_id=req.takeover_experiment_id,
        retiring_range=retiring_range,
        unsettled_ranges=unsettled_ranges,
        settled_ranges=settled_ranges,
        takeover_ranges=takeover_ranges,
        quarantined_buckets=quarantined_buckets,
        transferred_buckets=sum(r.width for r in takeover_ranges),
        contamination=contamination,
        capacity={**capacity, "reserve_buckets_after": plan_after.reserve_buckets},
        candidates=tuple(candidates),
        plan_before=plan,
        plan_after=plan_after,
        warnings=tuple(warnings),
    )
