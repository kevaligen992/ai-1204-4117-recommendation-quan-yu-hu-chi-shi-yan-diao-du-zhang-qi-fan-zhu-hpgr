"""Tests for the M8 traffic handover entry (retiring -> takeover).

Covers the adjudication trade-off (reuse retiring buckets vs fresh reserve
buckets), the hard in-flight settlement gate, holdout immutability, integer
conservation/mutex safety, idempotent order retry, same-id payload conflict,
and neutralization of late stop-loss records via both service and HTTP entry.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from mutex_holdout_guard.api import handle_holdout_api
from mutex_holdout_guard.cli import run_handover_workflow
from mutex_holdout_guard.core import (
    HandoverOrderConflictError,
    HoldoutDatabase,
    StaleSnapshotError,
    compute_config_hash,
    load_domain_config,
)
from mutex_holdout_guard.domain_slot_allocator import (
    BucketRange,
    DomainSlotAllocatorService,
    ExperimentSlotRequest,
)
from mutex_holdout_guard.holdout_audit_report import HoldoutAuditReportService
from mutex_holdout_guard.mutex_conflict_checker import MutexConflictCheckerService
from mutex_holdout_guard.traffic_handover import (
    STRATEGY_RESERVE,
    STRATEGY_REUSE,
    HandoverRequest,
    TrafficHandoverService,
)
from mutex_holdout_guard.traffic_snapshot_store import TrafficSnapshotStoreService

CONFIG_PATH = Path(__file__).resolve().parents[1] / "configs" / "mutex_domains.json"
SAMPLE_SCENARIO = Path(__file__).resolve().parents[1] / "sample_data" / "traffic_handover_scenario.json"


class HandoverTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="handover_test_")
        self.db_path = Path(self._tmp.name) / "handover.sqlite3"
        self.config = load_domain_config(CONFIG_PATH)
        self.config_hash = compute_config_hash(self.config)
        self.total = int(self.config.get("total_buckets", 10000))
        self.db = HoldoutDatabase(self.db_path)
        self.allocator = DomainSlotAllocatorService(total_buckets=self.total)
        self.checker = MutexConflictCheckerService(total_buckets=self.total)
        self.store = TrafficSnapshotStoreService(self.db)
        self.auditor = HoldoutAuditReportService(self.db, self.store)
        self.handover = TrafficHandoverService(
            self.db, self.store, allocator=self.allocator, checker=self.checker
        )
        self.holdout = BucketRange(
            int(self.config["domains"]["home_feed_ranker"]["holdout_start"]),
            int(self.config["domains"]["home_feed_ranker"]["holdout_end"]),
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def seed_plan(self, requests, *, fill_ratio: float = 1.0, reason: str = "test_seed", ts: int = 1000):
        plan = self.allocator.allocate_domain(
            domain_id="home_feed_ranker",
            requests=requests,
            holdout_range=self.holdout,
            fill_ratio=fill_ratio,
        )
        commit = self.store.commit_plan(
            domain_id="home_feed_ranker",
            plan=plan,
            expected_version=0,
            config_hash=self.config_hash,
            reason=reason,
            timestamp=ts,
        )
        return plan, commit

    def handover_payload(self, **overrides):
        payload = {
            "handover_order_id": "HO-TEST-0001",
            "domain_id": "home_feed_ranker",
            "retiring_experiment_id": "exp_old",
            "takeover_experiment_id": "exp_new",
            "timestamp": 2000,
        }
        payload.update(overrides)
        return payload

    def slot_map(self, plan):
        return {s.experiment_id: s for s in plan.allocations}


class TestHandoverAdjudication(HandoverTestBase):
    def test_reserve_route_chosen_when_clean_cohort_required_and_capacity_protected(self) -> None:
        """Scenario fixture geometry: R=[500,2210), unsettled tail [2050,2210)."""
        self.seed_plan(
            [
                ExperimentSlotRequest("exp_recall_v3", "rec_retrieval", 0.30, priority=85),
                ExperimentSlotRequest("exp_rerank_din_v2", "rec_ranking", 0.45, priority=80),
                ExperimentSlotRequest("exp_diversity_mmr", "rec_merch", 0.25, priority=70),
            ],
            fill_ratio=0.6,
        )
        decision = self.handover.execute_handover(
            self.handover_payload(
                handover_order_id="HO-RESERVE-1",
                retiring_experiment_id="exp_recall_v3",
                takeover_experiment_id="exp_recall_v4_clean",
                cohort_clean_required=True,
                carryover_cleared=False,
                unsettled_ranges=[{"start": 2050, "end": 2210}],
                pending_demands=[
                    {"experiment_id": "exp_uv_router_next", "required_buckets": 900},
                    {"experiment_id": "exp_ads_blend_v1", "required_buckets": 600},
                ],
            ),
            config_hash=self.config_hash,
        )

        self.assertEqual(decision.status, "committed")
        self.assertEqual(decision.strategy, STRATEGY_RESERVE)
        self.assertEqual(decision.snapshot_version, 2)
        self.assertEqual(decision.quarantined_buckets, 160)
        self.assertEqual(decision.transferred_buckets, 1710)
        codes = {r.code for r in decision.reasons}
        self.assertIn("CARRYOVER_CONTAMINATION_BLOCKS_REUSE", codes)
        self.assertIn("IN_FLIGHT_SETTLEMENT_GATE", codes)
        self.assertIn("STRATEGY_SELECTED_RESERVE", codes)
        self.assertIn("HOLDOUT_EXCLUDED_FROM_HANDOVER", codes)

        final = self.store.get_latest_snapshot("home_feed_ranker").plan
        self.assertTrue(final.conserved)
        self.assertEqual(final.holdout_range, self.holdout)
        by_id: dict[str, list] = {}
        for slot in final.allocations:
            by_id.setdefault(slot.experiment_id, []).append(slot)

        # Unsettled tail stays under the retiring experiment as draining.
        draining = by_id["exp_recall_v3"]
        self.assertEqual(len(draining), 1)
        self.assertEqual(draining[0].status, "draining")
        self.assertEqual(draining[0].bucket_range, BucketRange(2050, 2210))

        # Takeover gets a clean contiguous slice carved from the old reserve [6200,10000).
        takeover = by_id["exp_recall_v4_clean"]
        self.assertEqual(len(takeover), 1)
        self.assertEqual(takeover[0].bucket_range, BucketRange(6200, 7910))
        # Hard gate: no takeover range intersects any unsettled bucket.
        for t_slot in takeover:
            self.assertFalse(t_slot.bucket_range.overlaps(BucketRange(2050, 2210)))

        reserve = [(r.start, r.end) for r in final.reserve_ranges]
        self.assertIn((500, 2050), reserve)  # settled R buckets returned
        self.assertIn((7910, 10000), reserve)  # uncarved reserve tail

        scan = self.checker.verify_plan(final)
        self.assertTrue(scan.is_mutually_exclusive, scan.to_dict())

        # Pending demand capacity remains protected in the aggregate ledger.
        self.assertGreaterEqual(final.reserve_buckets, 1500)

    def test_reuse_route_inherits_settled_buckets_immediately(self) -> None:
        """Without a clean-cohort condition the system picks in-place reuse."""
        plan, _ = self.seed_plan(
            [
                ExperimentSlotRequest("exp_old", "team_old", 0.5, priority=90),
                ExperimentSlotRequest("exp_other", "team_other", 0.5, priority=80),
            ],
            fill_ratio=1.0,
        )
        old_range = self.slot_map(plan)["exp_old"].bucket_range
        decision = self.handover.execute_handover(
            self.handover_payload(
                handover_order_id="HO-REUSE-1",
                cohort_clean_required=False,
            ),
            config_hash=self.config_hash,
        )
        self.assertEqual(decision.strategy, STRATEGY_REUSE)
        self.assertEqual(decision.status, "committed")
        self.assertEqual(decision.transferred_buckets, old_range.width)
        self.assertEqual(decision.takeover_ranges, (old_range,))

        final = self.store.get_latest_snapshot("home_feed_ranker").plan
        ids = {s.experiment_id for s in final.allocations}
        self.assertNotIn("exp_old", ids)  # fully settled, no draining remnant
        t_slot = next(s for s in final.allocations if s.experiment_id == "exp_new")
        self.assertEqual(t_slot.bucket_range, old_range)
        self.assertEqual(t_slot.status, "active")
        # Reserve untouched by the reuse path.
        self.assertEqual(final.reserve_ranges, plan.reserve_ranges)
        self.assertTrue(final.conserved)
        self.assertTrue(self.checker.verify_plan(final).is_mutually_exclusive)

    def test_reuse_with_edge_unsettled_subrange_excludes_only_that_slice(self) -> None:
        """Unsettled tail at the slot edge: T inherits the contiguous settled head."""
        self.seed_plan(
            [ExperimentSlotRequest("exp_old", "team_old", 1.0, priority=90)],
            fill_ratio=0.8,
        )
        # holdout [0,500); non-holdout 9500 * 0.8 = 7600 -> exp_old [500, 8100);
        # reserve [8100, 10000) width 1900.
        decision = self.handover.execute_handover(
            self.handover_payload(
                handover_order_id="HO-REUSE-PARTIAL",
                strategy="reuse",
                unsettled_buckets=list(range(7800, 8100)),  # 300 tail buckets via ids
            ),
            config_hash=self.config_hash,
        )
        self.assertEqual(decision.strategy, STRATEGY_REUSE)
        self.assertEqual(decision.quarantined_buckets, 300)
        self.assertEqual(decision.takeover_ranges, (BucketRange(500, 7800),))
        final = self.store.get_latest_snapshot("home_feed_ranker").plan
        draining = [s for s in final.allocations if s.experiment_id == "exp_old"]
        self.assertEqual(len(draining), 1)
        self.assertEqual(draining[0].bucket_range, BucketRange(7800, 8100))
        takeover = [s for s in final.allocations if s.experiment_id == "exp_new"]
        self.assertEqual(takeover[0].bucket_range, BucketRange(500, 7800))
        self.assertTrue(final.conserved)

    def test_clean_required_but_reserve_capacity_conflict_defers_without_commit(self) -> None:
        """Clean mandate + over-large pending protection -> deferred, no new snapshot."""
        self.seed_plan(
            [ExperimentSlotRequest("exp_old", "team_old", 1.0, priority=90)],
            fill_ratio=0.5,
        )
        # exp_old gets floor(9500*0.5)=4750 -> [500,5250); reserve [5250,10000)=4750.
        before_version = self.store.get_latest_snapshot("home_feed_ranker").version
        decision = self.handover.execute_handover(
            self.handover_payload(
                handover_order_id="HO-DEFER-1",
                cohort_clean_required=True,
                pending_demands=[
                    {"experiment_id": "p1", "required_buckets": 4000},
                    {"experiment_id": "p2", "required_buckets": 2000},
                ],
            ),
            config_hash=self.config_hash,
        )
        self.assertIn(decision.status, ("deferred", "rejected"))
        self.assertIsNone(decision.strategy)
        self.assertIsNone(decision.plan_after)
        codes = {r.code for r in decision.reasons}
        self.assertIn("CLEAN_COHORT_CAPACITY_CONFLICT", codes)
        after = self.store.get_latest_snapshot("home_feed_ranker")
        self.assertEqual(after.version, before_version)
        self.assertEqual(self.handover.get_order("HO-DEFER-1"), None)

    def test_contamination_fallback_waives_and_commits_reuse(self) -> None:
        self.seed_plan(
            [ExperimentSlotRequest("exp_old", "team_old", 1.0, priority=90)],
            fill_ratio=0.5,
        )
        decision = self.handover.execute_handover(
            self.handover_payload(
                handover_order_id="HO-WAIVER-1",
                cohort_clean_required=True,
                allow_contamination_fallback=True,
                pending_demands=[{"experiment_id": "p1", "required_buckets": 9000}],
            ),
            config_hash=self.config_hash,
        )
        self.assertEqual(decision.strategy, STRATEGY_REUSE)
        self.assertEqual(decision.status, "committed")
        self.assertIn("CONTAMINATION_FALLBACK_WAIVED", {r.code for r in decision.reasons})

    def test_forced_reserve_infeasible_returns_decision(self) -> None:
        self.seed_plan(
            [ExperimentSlotRequest("exp_old", "team_old", 1.0, priority=90)],
            fill_ratio=0.2,
        )
        # active 1900 -> old [500,2400); reserve [2400,10000)=7600.
        decision = self.handover.execute_handover(
            self.handover_payload(
                handover_order_id="HO-FORCE-RES-BAD",
                strategy="reserve_pool",
                target_buckets=9000,
                protect_pending_capacity=False,
            ),
            config_hash=self.config_hash,
        )
        self.assertEqual(decision.status, "deferred")
        self.assertIsNone(decision.strategy)

    def test_dry_run_adjudicates_without_persisting_order_or_snapshot(self) -> None:
        self.seed_plan([ExperimentSlotRequest("exp_old", "team_old", 1.0)], fill_ratio=1.0)
        before = self.store.get_latest_snapshot("home_feed_ranker").version
        decision = self.handover.execute_handover(
            self.handover_payload(handover_order_id="HO-DRY", dry_run=True),
            config_hash=self.config_hash,
        )
        self.assertEqual(decision.status, "dry_run")
        self.assertIsNotNone(decision.plan_after)
        self.assertEqual(self.store.get_latest_snapshot("home_feed_ranker").version, before)
        self.assertIsNone(self.handover.get_order("HO-DRY"))

    def test_missing_retiring_slot_raises(self) -> None:
        self.seed_plan([ExperimentSlotRequest("exp_other", "team", 1.0)])
        with self.assertRaises(Exception):
            self.handover.execute_handover(self.handover_payload(), config_hash=self.config_hash)

    def test_request_alias_vocabulary_is_accepted(self) -> None:
        req = HandoverRequest.from_dict(
            {
                "order_id": "HO-ALIAS",
                "domain": "home_feed_ranker",
                "old_experiment_id": "exp_old",
                "new_experiment_id": "exp_new",
                "mode": "fresh_buckets",
                "clean_population_required": True,
                "in_flight_buckets": [500, 501, 502],
                "upcoming_experiments": [{"experiment": "p9", "reserved_buckets": 10}],
                "ts": 42,
            }
        )
        self.assertEqual(req.handover_order_id, "HO-ALIAS")
        self.assertEqual(req.domain_id, "home_feed_ranker")
        self.assertEqual(req.retiring_experiment_id, "exp_old")
        self.assertEqual(req.takeover_experiment_id, "exp_new")
        self.assertEqual(req.strategy, STRATEGY_RESERVE)
        self.assertTrue(req.cohort_clean_required)
        self.assertEqual(req.unsettled_buckets, (500, 501, 502))
        self.assertEqual(req.pending_demands[0].experiment_id, "p9")
        self.assertEqual(req.pending_demands[0].required_buckets, 10)
        self.assertEqual(req.timestamp, 42)


class TestHandoverIdempotencyAndLateStopLoss(HandoverTestBase):
    def _seed_reserve_scenario(self, order_id="HO-IDEM-1"):
        self.seed_plan(
            [
                ExperimentSlotRequest("exp_recall_v3", "rec_retrieval", 0.30, priority=85),
                ExperimentSlotRequest("exp_rerank_din_v2", "rec_ranking", 0.45, priority=80),
                ExperimentSlotRequest("exp_diversity_mmr", "rec_merch", 0.25, priority=70),
            ],
            fill_ratio=0.6,
        )
        payload = self.handover_payload(
            handover_order_id=order_id,
            retiring_experiment_id="exp_recall_v3",
            takeover_experiment_id="exp_recall_v4_clean",
            cohort_clean_required=True,
            unsettled_ranges=[{"start": 2050, "end": 2210}],
            pending_demands=[{"experiment_id": "p_router", "required_buckets": 1500}],
        )
        decision = self.handover.execute_handover(payload, config_hash=self.config_hash)
        return payload, decision

    def test_same_order_retry_replays_without_new_snapshot(self) -> None:
        payload, first = self._seed_reserve_scenario()
        self.assertEqual(first.status, "committed")
        version_after_first = self.store.get_latest_snapshot("home_feed_ranker").version

        retry = self.handover.execute_handover(payload, config_hash=self.config_hash)
        self.assertEqual(retry.status, "idempotent_replay")
        self.assertTrue(retry.replayed)
        self.assertEqual(retry.snapshot_version, first.snapshot_version)
        self.assertEqual(
            self.store.get_latest_snapshot("home_feed_ranker").version, version_after_first
        )
        # The persisted order count stays one.
        orders = self.handover.list_orders("home_feed_ranker")
        self.assertEqual(len(orders), 1)
        self.assertEqual(orders[0].handover_order_id, payload["handover_order_id"])

        # A second retry via the flexible kwargs/dict entry behaves identically.
        retry2 = self.handover.handover(dict(payload))
        self.assertTrue(retry2.replayed)
        self.assertEqual(retry2.snapshot_version, 2)

    def test_same_order_id_different_terms_conflicts_409(self) -> None:
        payload, _ = self._seed_reserve_scenario(order_id="HO-CONFLICT")
        changed = dict(payload)
        changed["takeover_experiment_id"] = "exp_other_takeover"
        with self.assertRaises(HandoverOrderConflictError) as ctx:
            self.handover.execute_handover(changed, config_hash=self.config_hash)
        self.assertEqual(ctx.exception.error_code, "HANDOVER_ORDER_CONFLICT")
        # Original effective allocation is untouched.
        final = self.store.get_latest_snapshot("home_feed_ranker").plan
        self.assertIn("exp_recall_v4_clean", {s.experiment_id for s in final.allocations})
        self.assertNotIn("exp_other_takeover", {s.experiment_id for s in final.allocations})

    def test_late_stop_loss_is_archived_and_does_not_move_takeover(self) -> None:
        payload, decision = self._seed_reserve_scenario()
        final_before = self.store.get_latest_snapshot("home_feed_ranker").plan.to_dict()

        receipt = self.handover.record_late_stop_loss(
            domain_id="home_feed_ranker",
            experiment_id="exp_recall_v3",
            metric_name="gmv_per_impression",
            severity="breach",
            relative_drop=0.052,
            z_score=-3.1,
            timestamp=5000,
        )
        self.assertIsNotNone(receipt)
        self.assertTrue(receipt.superseded)
        self.assertFalse(receipt.applied_reclaim)
        self.assertEqual(receipt.handover_order_id, payload["handover_order_id"])
        self.assertEqual(receipt.takeover_experiment_id, "exp_recall_v4_clean")
        self.assertEqual(receipt.effective_snapshot_version, decision.snapshot_version)
        self.assertEqual(receipt.stop_loss_order.status, "superseded_by_handover")

        latest = self.store.get_latest_snapshot("home_feed_ranker")
        self.assertEqual(latest.version, decision.snapshot_version)
        self.assertEqual(latest.plan.to_dict(), final_before)

        # The late record is persisted alongside the other stop-loss orders.
        with self.db.read_connection() as conn:
            rows = conn.execute(
                "SELECT status FROM stop_loss_orders WHERE experiment_id = ?",
                ("exp_recall_v3",),
            ).fetchall()
        self.assertEqual([r["status"] for r in rows], ["superseded_by_handover"])

        # Audit still passes with the superseded record and the handover ledger.
        report = self.auditor.generate_audit_report("home_feed_ranker")
        self.assertTrue(report.overall_passed, report.to_dict())

    def test_late_stop_loss_for_unhanded_experiment_returns_none(self) -> None:
        self.seed_plan([ExperimentSlotRequest("exp_solo", "team", 1.0)])
        receipt = self.handover.record_late_stop_loss(
            domain_id="home_feed_ranker", experiment_id="exp_solo"
        )
        self.assertIsNone(receipt)

    def test_stale_expected_version_is_rejected(self) -> None:
        self.seed_plan([ExperimentSlotRequest("exp_old", "team", 1.0)])
        payload = self.handover_payload(
            handover_order_id="HO-STALE", expected_version=99,
        )
        with self.assertRaises(StaleSnapshotError):
            self.handover.execute_handover(payload, config_hash=self.config_hash)


class TestHandoverHttpEntry(HandoverTestBase):
    def _seed_via_api(self):
        status, body = handle_holdout_api(
            "POST",
            "/api/slots/allocate",
            {
                "domain_id": "home_feed_ranker",
                "fill_ratio": 0.6,
                "slot_requests": [
                    {"experiment_id": "exp_recall_v3", "owner": "rec_retrieval", "weight": 0.30, "priority": 85},
                    {"experiment_id": "exp_rerank_din_v2", "owner": "rec_ranking", "weight": 0.45, "priority": 80},
                    {"experiment_id": "exp_diversity_mmr", "owner": "rec_merch", "weight": 0.25, "priority": 70},
                ],
            },
            db_path=self.db_path,
            config_path=CONFIG_PATH,
        )
        self.assertEqual(status, 200, body)
        self.assertEqual(body["commit"]["new_version"], 1)

    def test_http_handover_execute_retry_late_reclaim_and_audit(self) -> None:
        self._seed_via_api()
        handover_body = {
            "handover_order_id": "HO-HTTP-1",
            "domain_id": "home_feed_ranker",
            "retiring_experiment_id": "exp_recall_v3",
            "takeover_experiment_id": "exp_recall_v4_clean",
            "timestamp": 3000,
            "cohort_clean_required": True,
            "unsettled_ranges": [{"start": 2050, "end": 2210}],
            "pending_demands": [{"experiment_id": "p_router", "required_buckets": 1500}],
        }
        status, resp = handle_holdout_api(
            "POST", "/api/handover/execute", handover_body,
            db_path=self.db_path, config_path=CONFIG_PATH,
        )
        self.assertEqual(status, 200, resp)
        self.assertEqual(resp["status"], "committed")
        self.assertEqual(resp["strategy"], STRATEGY_RESERVE)
        self.assertEqual(resp["snapshot_version"], 2)
        final_t = next(
            s for s in resp["final_allocation"]["allocations"]
            if s["experiment_id"] == "exp_recall_v4_clean"
        )
        self.assertEqual((final_t["start"], final_t["end"]), (6200, 7910))

        # Retry over the HTTP alias route is idempotent.
        status2, retry = handle_holdout_api(
            "POST", "/api/handover", handover_body,
            db_path=self.db_path, config_path=CONFIG_PATH,
        )
        self.assertEqual(status2, 200, retry)
        self.assertEqual(retry["status"], "idempotent_replay")
        self.assertEqual(retry["snapshot_version"], 2)

        # Late reclaim for the retiring experiment is guarded at the API layer.
        status3, rec = handle_holdout_api(
            "POST",
            "/api/slots/reclaim",
            {"domain_id": "home_feed_ranker", "experiment_id": "exp_recall_v3",
             "metric_name": "gmv_per_impression", "timestamp": 3100},
            db_path=self.db_path, config_path=CONFIG_PATH,
        )
        self.assertEqual(status3, 200, rec)
        self.assertTrue(rec["handover_protected"])
        self.assertEqual(rec["reclaimed_buckets"], 0)
        self.assertTrue(rec["late_stop_loss"]["superseded_by_handover"])

        # Dedicated late-stop-loss endpoint also works.
        status4, late = handle_holdout_api(
            "POST",
            "/api/handover/late-stop-loss",
            {"domain_id": "home_feed_ranker", "experiment_id": "exp_recall_v3", "timestamp": 3200},
            db_path=self.db_path, config_path=CONFIG_PATH,
        )
        self.assertEqual(status4, 200, late)
        self.assertTrue(late["superseded_by_handover"])

        # Orders listing.
        status5, orders = handle_holdout_api(
            "GET", "/api/handover/orders?domain_id=home_feed_ranker",
            db_path=self.db_path, config_path=CONFIG_PATH,
        )
        self.assertEqual(status5, 200)
        self.assertEqual(orders["count"], 1)

        # Final snapshot is still the handover v2 allocation; audit is green.
        status6, audit = handle_holdout_api(
            "GET", "/api/audit?domain_id=home_feed_ranker",
            db_path=self.db_path, config_path=CONFIG_PATH,
        )
        self.assertEqual(status6, 200, audit)
        self.assertTrue(audit["overall_passed"], audit)
        self.assertEqual(audit["latest_version"], 2)

    def test_http_same_order_different_payload_returns_409(self) -> None:
        self._seed_via_api()
        body = {
            "handover_order_id": "HO-HTTP-CONF",
            "domain_id": "home_feed_ranker",
            "retiring_experiment_id": "exp_recall_v3",
            "takeover_experiment_id": "exp_new_a",
        }
        st1, r1 = handle_holdout_api(
            "POST", "/api/handover/execute", body, db_path=self.db_path, config_path=CONFIG_PATH
        )
        self.assertEqual(st1, 200, r1)
        body2 = dict(body, takeover_experiment_id="exp_new_b")
        st2, r2 = handle_holdout_api(
            "POST", "/api/handover/execute", body2, db_path=self.db_path, config_path=CONFIG_PATH
        )
        self.assertEqual(st2, 409, r2)
        self.assertEqual(r2["error_code"], "HANDOVER_ORDER_CONFLICT")

    def test_http_invalid_request_returns_400(self) -> None:
        status, body = handle_holdout_api(
            "POST", "/api/handover/execute",
            {"domain_id": "home_feed_ranker"},
            db_path=self.db_path, config_path=CONFIG_PATH,
        )
        self.assertEqual(status, 400)
        self.assertEqual(body["error_code"], "HANDOVER_INVALID_REQUEST")

    def test_routes_catalog_lists_handover_entry(self) -> None:
        status, body = handle_holdout_api(
            "GET", "/routes", db_path=self.db_path, config_path=CONFIG_PATH
        )
        self.assertEqual(status, 200)
        paths = {r["path"] for r in body["routes"]}
        self.assertIn("/api/handover/execute", paths)
        self.assertIn("/api/handover/late-stop-loss", paths)
        self.assertIn("/api/handover/orders", paths)

    def test_http_evaluate_auto_reclaim_for_handed_over_experiment_is_guarded(self) -> None:
        self._seed_via_api()
        handle_holdout_api(
            "POST", "/api/handover/execute",
            {
                "handover_order_id": "HO-EVAL-GUARD",
                "domain_id": "home_feed_ranker",
                "retiring_experiment_id": "exp_recall_v3",
                "takeover_experiment_id": "exp_recall_v4_clean",
                "cohort_clean_required": False,
            },
            db_path=self.db_path, config_path=CONFIG_PATH,
        )
        # Reuse route with no unsettled buckets removes exp_recall_v3 entirely,
        # so a breaching auto-reclaim evaluation must be neutralized by the guard.
        status, resp = handle_holdout_api(
            "POST", "/api/guardrail/evaluate",
            {
                "domain_id": "home_feed_ranker",
                "experiment_id": "exp_recall_v3",
                "metric_name": "gmv_per_impression",
                "auto_reclaim": True,
                "window_index": 2,
                "total_windows": 4,
                "previous_breach_streak": 1,
                "control": {"values": [10.0] * 30, "conversions": 20, "exposures": 30},
                "treatment": {"values": [8.4] * 30, "conversions": 10, "exposures": 30},
            },
            db_path=self.db_path, config_path=CONFIG_PATH,
        )
        self.assertEqual(status, 200, resp)
        self.assertTrue(resp["handover_protected"])
        self.assertTrue(resp["late_stop_loss"]["superseded_by_handover"])
        latest = self.store.get_latest_snapshot("home_feed_ranker")
        self.assertEqual(latest.version, 2)
        self.assertIn("exp_recall_v4_clean", {s.experiment_id for s in latest.plan.allocations})


class TestHandoverCliWorkflow(unittest.TestCase):
    def test_handover_demo_workflow_delivers_conserved_result(self) -> None:
        with tempfile.TemporaryDirectory(prefix="handover_cli_") as tmp:
            db_path = Path(tmp) / "cli.sqlite3"
            out = run_handover_workflow(db_path=db_path, config_path=CONFIG_PATH)
        self.assertEqual(out["mode"], "handover")
        inv = out["delivery_invariants"]
        self.assertTrue(inv["allocation_unchanged_after_late_and_retry"])
        self.assertTrue(inv["retry_was_replay"])
        self.assertTrue(inv["late_stop_loss_did_not_reclaim"])
        self.assertTrue(inv["holdout_unchanged"])
        self.assertTrue(inv["conserved"])
        self.assertTrue(inv["audit_overall_passed"])
        self.assertEqual(inv["final_snapshot_version"], 2)

        final = out["final_allocation"]["plan"]
        self.assertEqual(
            [(s["experiment_id"], s["start"], s["end"]) for s in final["allocations"]],
            [
                ("exp_recall_v3", 2050, 2210),
                ("exp_rerank_din_v2", 2210, 4775),
                ("exp_diversity_mmr", 4775, 6200),
                ("exp_recall_v4_clean", 6200, 7910),
            ],
        )
        self.assertEqual(
            [(r["start"], r["end"]) for r in final["reserve_ranges"]],
            [(500, 2050), (7910, 10000)],
        )
        # The shipped fixture stays consistent with the documented expectation.
        scenario = json.loads(SAMPLE_SCENARIO.read_text(encoding="utf-8"))
        expected = scenario["expected_final_allocation"]
        self.assertEqual(out["handover_decision"]["strategy"], expected["strategy"])
        self.assertEqual(out["handover_decision"]["snapshot_version"], expected["snapshot_version"])


if __name__ == "__main__":
    unittest.main()
