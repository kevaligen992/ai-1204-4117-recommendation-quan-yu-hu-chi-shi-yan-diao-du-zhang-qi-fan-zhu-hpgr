"""Service facade for the traffic handover entry (M8).

Coordinates adjudication, optimistic snapshot commit, idempotent handover-order
replay, and neutralization of late stop-loss records that arrive after the
takeover allocation has become effective.
"""

from __future__ import annotations

import hashlib
import time
from typing import Any

from mutex_holdout_guard.breach_tripwire.contracts import StopLossOrder
from mutex_holdout_guard.core.holdout_db import (
    HandoverOrderConflictError,
    HoldoutDatabase,
    HoldoutGuardError,
    compute_config_hash,
)
from mutex_holdout_guard.mutex_conflict_checker.service import MutexConflictCheckerService
from mutex_holdout_guard.traffic_snapshot_store.service import TrafficSnapshotStoreService

from .contracts import (
    LATE_ORDER_STATUS_SUPERSEDED,
    STATUS_COMMITTED,
    STATUS_DRY_RUN,
    STATUS_REPLAY,
    HandoverDecision,
    HandoverOrderRecord,
    HandoverRequest,
    LateStopLossReceipt,
)
from .handover_arbiter import adjudicate

DEFAULT_HANDOVER_CONFIG_HASH = compute_config_hash({"module": "traffic_handover", "policy": "v1"})


class TrafficHandoverService:
    """Execute and replay retire->takeover traffic handovers under WAL persistence."""

    def __init__(
        self,
        db: HoldoutDatabase,
        snapshot_store: TrafficSnapshotStoreService,
        allocator: Any | None = None,
        checker: MutexConflictCheckerService | None = None,
    ) -> None:
        self.db = db
        self.snapshot_store = snapshot_store
        self.allocator = allocator
        self._checker = checker

    # ------------------------------------------------------------------ entry
    def execute_handover(
        self,
        request: HandoverRequest | dict[str, Any],
        *,
        config_hash: str | None = None,
    ) -> HandoverDecision:
        """Adjudicate and (when feasible) commit the handover for one order.

        Repeated submission of the same ``handover_order_id`` with the same
        adjudication terms returns the originally committed decision without
        creating a new snapshot version. A same-id request with different
        terms raises :class:`HandoverOrderConflictError` (HTTP 409).
        """
        req = request if isinstance(request, HandoverRequest) else HandoverRequest.from_dict(request)
        ts = int(req.timestamp) if req.timestamp is not None else int(time.time())

        existing = self.get_order(req.handover_order_id)
        if existing is not None:
            if existing.request_hash != req.request_hash:
                raise HandoverOrderConflictError(
                    f"Handover order {req.handover_order_id!r} was already executed with "
                    "different request terms; the effective takeover allocation cannot be overridden",
                    details={
                        "handover_order_id": req.handover_order_id,
                        "stored_request_hash": existing.request_hash,
                        "incoming_request_hash": req.request_hash,
                        "effective_snapshot_version": existing.snapshot_version,
                    },
                )
            decision = existing.decision
            decision.status = STATUS_REPLAY
            decision.replayed = True
            decision.replay_info = {
                "original_status": existing.status,
                "original_snapshot_version": existing.snapshot_version,
                "original_created_at": existing.created_at,
                "snapshot_version_returned": decision.snapshot_version,
                "strategy": existing.strategy,
            }
            return decision

        latest = self.snapshot_store.get_latest_snapshot(req.domain_id)
        if latest is None:
            raise HoldoutGuardError(
                f"Cannot execute handover for domain {req.domain_id}: no committed traffic snapshot"
            )

        checker = self._checker or MutexConflictCheckerService(total_buckets=latest.plan.total_buckets)
        allocator = self.allocator
        if allocator is None:
            from mutex_holdout_guard.domain_slot_allocator.service import DomainSlotAllocatorService

            allocator = DomainSlotAllocatorService(total_buckets=latest.plan.total_buckets)
        decision = adjudicate(latest.plan, req, checker=checker, allocator=allocator)

        if decision.strategy is None:
            # Rejected/deferred ruling: nothing is committed and no order is
            # recorded, so the caller may adjust conditions and resubmit.
            return decision

        if req.dry_run:
            decision.status = STATUS_DRY_RUN
            return decision

        expected_version = (
            req.expected_version if req.expected_version is not None else latest.version
        )
        effective_hash = config_hash or req.config_hash or DEFAULT_HANDOVER_CONFIG_HASH
        commit_res = self.snapshot_store.commit_plan(
            domain_id=req.domain_id,
            plan=decision.plan_after,  # type: ignore[arg-type]
            expected_version=expected_version,
            config_hash=effective_hash,
            reason=(
                f"traffic_handover:{decision.strategy}:"
                f"{req.retiring_experiment_id}->{req.takeover_experiment_id}"
            ),
            timestamp=ts,
        )
        decision.status = STATUS_COMMITTED
        decision.snapshot_version = commit_res.snapshot.version
        decision.commit = commit_res.to_dict()

        record = HandoverOrderRecord(
            handover_order_id=req.handover_order_id,
            domain_id=req.domain_id,
            retiring_experiment_id=req.retiring_experiment_id,
            takeover_experiment_id=req.takeover_experiment_id,
            strategy=str(decision.strategy),
            status=STATUS_COMMITTED,
            snapshot_version=commit_res.snapshot.version,
            request_hash=req.request_hash,
            decision=decision,
            created_at=ts,
            updated_at=ts,
        )
        self._persist_order(record)
        return decision

    # Flexible aliases for callers that prefer verb-style or kwargs entry.
    def handover(
        self,
        payload: HandoverRequest | dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> HandoverDecision:
        """Accept a request object/dict or keyword arguments at the entry."""
        if payload is None:
            payload = kwargs
        elif isinstance(payload, HandoverRequest):
            return self.execute_handover(payload)
        elif kwargs:
            merged = dict(payload)
            merged.update(kwargs)
            payload = merged
        return self.execute_handover(payload)

    submit_handover = execute_handover
    run_handover = execute_handover
    execute = execute_handover
    submit = execute_handover
    execute_order = execute_handover
    process_handover = execute_handover
    transfer_traffic = execute_handover

    # ------------------------------------------------------------ persistence
    def _persist_order(self, record: HandoverOrderRecord) -> None:
        import json

        with self.db.write_transaction() as conn:
            conn.execute(
                "INSERT INTO handover_orders "
                "(handover_order_id, domain_id, retiring_experiment_id, takeover_experiment_id, "
                "strategy, status, snapshot_version, request_hash, decision_json, "
                "created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    record.handover_order_id,
                    record.domain_id,
                    record.retiring_experiment_id,
                    record.takeover_experiment_id,
                    record.strategy,
                    record.status,
                    record.snapshot_version,
                    record.request_hash,
                    json.dumps(record.decision.to_dict(), sort_keys=True, ensure_ascii=False),
                    record.created_at,
                    record.updated_at,
                ),
            )

    def get_order(self, handover_order_id: str) -> HandoverOrderRecord | None:
        """Load one persisted handover order by its order id."""
        with self.db.read_connection() as conn:
            row = conn.execute(
                "SELECT * FROM handover_orders WHERE handover_order_id = ?",
                (handover_order_id,),
            ).fetchone()
        return HandoverOrderRecord.from_row(row) if row is not None else None

    def list_orders(self, domain_id: str) -> list[HandoverOrderRecord]:
        """List handover orders for a domain in descending creation order."""
        with self.db.read_connection() as conn:
            rows = conn.execute(
                "SELECT * FROM handover_orders WHERE domain_id = ? "
                "ORDER BY created_at DESC, handover_order_id ASC",
                (domain_id,),
            ).fetchall()
        return [HandoverOrderRecord.from_row(row) for row in rows]

    def find_effective_handover(
        self,
        domain_id: str,
        retiring_experiment_id: str,
    ) -> HandoverOrderRecord | None:
        """Find the effective committed handover whose source was this retiring experiment."""
        with self.db.read_connection() as conn:
            row = conn.execute(
                "SELECT * FROM handover_orders WHERE domain_id = ? AND retiring_experiment_id = ? "
                "AND status = ? ORDER BY created_at DESC, rowid DESC LIMIT 1",
                (domain_id, retiring_experiment_id, STATUS_COMMITTED),
            ).fetchone()
        return HandoverOrderRecord.from_row(row) if row is not None else None

    # --------------------------------------------- late stop-loss neutralizer
    def record_late_stop_loss(
        self,
        *,
        domain_id: str,
        experiment_id: str,
        metric_name: str = "manual_stop_loss",
        severity: str = "breach",
        relative_drop: float = 0.0,
        z_score: float = 0.0,
        order_id: str | None = None,
        timestamp: int | None = None,
    ) -> LateStopLossReceipt | None:
        """Archive a late stop-loss for a handed-over experiment without mutating traffic.

        Returns ``None`` when no effective handover exists for the experiment,
        in which case the caller should run the normal tripwire reclaim path.
        """
        record = self.find_effective_handover(domain_id, experiment_id)
        if record is None:
            return None

        ts = int(timestamp) if timestamp is not None else int(time.time())
        digest = hashlib.sha256(
            f"{domain_id}:{experiment_id}:{metric_name}:{ts}:late-stop-loss".encode("utf-8")
        ).hexdigest()[:10]
        slo_id = order_id or f"slo_late_{digest}"
        order = StopLossOrder(
            order_id=slo_id,
            domain_id=domain_id,
            experiment_id=experiment_id,
            metric_name=metric_name,
            severity=severity,
            relative_drop=float(relative_drop),
            z_score=float(z_score),
            reclaimed_buckets=0,
            snapshot_version=record.snapshot_version,
            status=LATE_ORDER_STATUS_SUPERSEDED,
            created_at=ts,
        )
        self._persist_stop_loss_order(order)

        reasons = (
            f"晚到止损记录 {slo_id} 针对退场实验 {experiment_id}（指标 {metric_name}），"
            f"但其交接单 {record.handover_order_id} 已在快照 v{record.snapshot_version} 生效，"
            f"接管实验为 {record.takeover_experiment_id}（裁决路径 {record.strategy}）。",
            "依据交接不可覆盖规则：该晚到止损仅落账留痕（status=superseded_by_handover），"
            "不回收任何桶、不提交新快照，已生效的接管分流保持不变。",
        )
        return LateStopLossReceipt(
            domain_id=domain_id,
            experiment_id=experiment_id,
            accepted=True,
            superseded=True,
            applied_reclaim=False,
            handover_order_id=record.handover_order_id,
            takeover_experiment_id=record.takeover_experiment_id,
            effective_snapshot_version=record.snapshot_version,
            stop_loss_order=order,
            reasons=reasons,
        )

    def _persist_stop_loss_order(self, order: StopLossOrder) -> None:
        with self.db.write_transaction() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO stop_loss_orders "
                "(order_id, domain_id, experiment_id, metric_name, severity, relative_drop, "
                "z_score, reclaimed_buckets, snapshot_version, status, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    order.order_id,
                    order.domain_id,
                    order.experiment_id,
                    order.metric_name,
                    order.severity,
                    order.relative_drop,
                    order.z_score,
                    order.reclaimed_buckets,
                    order.snapshot_version,
                    order.status,
                    order.created_at,
                ),
            )
