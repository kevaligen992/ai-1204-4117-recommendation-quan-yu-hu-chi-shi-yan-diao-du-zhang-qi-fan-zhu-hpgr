# M8 全域互斥实验交接入口（Traffic Handover）

退场实验（retiring）向接管实验（takeover）的流量交接子系统，模块包：
[`src/mutex_holdout_guard/traffic_handover/`](../src/mutex_holdout_guard/traffic_handover/)。
它在 M1–M7 之上提供一个**有裁决、有账本、可重放、防覆盖**的交接入口，并把最终分流
作为新版本快照提交到既有 SQLite WAL 仓与 SHA-256 审计链。

## 1. 入口

| 形态 | 入口 |
|---|---|
| 服务门面 | `TrafficHandoverService(db, snapshot_store, allocator=..., checker=...)`，主方法 `execute_handover(request)`（别名 `handover` / `submit_handover` / `execute` / `submit` / `execute_order` / `process_handover` / `transfer_traffic`） |
| 短名兼容模块 | `mutex_holdout_guard.handover`（re-export 全部公开契约） |
| HTTP | `POST /api/handover/execute`（别名 `/api/handover`、`/api/traffic-handover/execute`、`/api/traffic_handover/execute`） |
| 晚到止损 | `POST /api/handover/late-stop-loss`；既有 `POST /api/slots/reclaim` 与 `POST /api/guardrail/evaluate`（`auto_reclaim=true`）对已交接退场实验自动转入同一保护 |
| 交接单查询 | `GET /api/handover/orders?domain_id=` |
| CLI 场景 | `python -m mutex_holdout_guard.cli handover-demo`（读取 `sample_data/traffic_handover_scenario.json` 全链路演示） |
| CLI  operational | `python -m mutex_holdout_guard.cli handover --input <HandoverRequest.json>` |

请求字段接受领域别名（`order_id/handover_id/request_id`、`old_experiment_id/exit_experiment_id`、
`new_experiment_id/successor_experiment_id`、`in_flight_ranges/unsettled_buckets`、
`upcoming_experiments/pending_demands` 等），完整归一化见 `HandoverRequest.from_dict`。

## 2. 裁决规则（系统按交接条件裁决并交代依据）

仲裁器 `handover_arbiter.adjudicate` 先过**硬闸门**，再做**条件裁决**：

1. **留白硬隔离**：`holdout_range` 不参与任何重排，新快照中与基线逐值相等（依据码
   `HOLDOUT_EXCLUDED_FROM_HANDOVER`）。
2. **在途曝光结算硬闸门**：退场槽位 `R=[r0,r1)` 内，由 `unsettled_ranges`（半开区间）或
   `unsettled_buckets`（桶号，游程编码）声明的未结清桶被裁剪、合并为 `U`；`R \\ U` 为已结清
   切片 `S`。`U` 永远不出现在接管实验区间中，而是以 `status="draining"` 的退场实验隔离切片
   保留（`IN_FLIGHT_SETTLEMENT_GATE` / `SETTLEMENT_ALL_CLEAR`）。
3. **人群污染条件**：`cohort_clean_required=true`（或 `allow_carryover=false`）且
   `carryover_cleared=false` 时，沿用退场桶被政策否决
   （`CARRYOVER_CONTAMINATION_BLOCKS_REUSE`）；冷却已清或条件允许结转时，复用路径政策放行
   （`CARRYOVER_COOLDOWN_CLEARED` / `CARRYOVER_POLICY_ACCEPTED`）。
4. **备用池容量保护**：`pending_demands[]` 声明其它待上实验的桶数 reservation；
   `protect_pending_capacity=true` 时 `available = reserve_buckets_before - Σ required_buckets`，
   备用池路径要求可贪心切出 `target_buckets`（默认 = 退场槽位宽度）且
   `available >= target`（`RESERVE_CAPACITY_LEDGER`）。
5. **选路**（`strategy="auto"` 默认；也可显式 `reuse_retiring_buckets` / `reserve_pool_new_buckets`）：
   - 未要求干净人群且有已结清桶 → **沿用退场桶**：T 原位继承 `S`，立即接量、不占备用池；
   - 要求干净人群且备用池在保护后容量充足 → **备用池新开桶**：从交接前 reserve 最早段贪心切出
     T 的连续切片，R 的已结清切片归还 reserve；
   - 干净强制但备用池不足 → 裁决 `deferred`（`CLEAN_COHORT_CAPACITY_CONFLICT`），不提交快照；
     仅当显式 `allow_contamination_fallback=true` 才带 `CONTAMINATION_FALLBACK_WAIVED` 兜底复用；
   - 显式指定路径不可行 → `rejected`/`deferred` 并给出 blocker 码；
   - 所有候选路径的可行性、blocker 与量化指标都在 `candidates[]` 与 `reasons[]` 中返回。
6. 产出计划经 `verify_plan_conservation`（10,000 桶守恒、无重叠无空洞）与
   `MutexConflictCheckerService.verify_plan` 扫描双重校验后，才经
   `TrafficSnapshotStoreService.commit_plan` 以乐观锁提交新版本。

## 3. 不可覆盖与幂等

- **同一交接单重试**：`handover_orders` 以 `handover_order_id` 为主键，存 `request_hash`
  （裁决条款规范化 SHA-256，不含时间戳）与完整 `decision_json`。重试命中同一单号且 hash 一致
  → 返回原决策并置 `status=idempotent_replay`，**不新增快照版本、不写第二条订单**；同单号不同
  条款 → `409 HANDOVER_ORDER_CONFLICT`（`HandoverOrderConflictError`）。
- **晚到止损记录**：交接生效后，针对退场实验的止损经
  `TrafficHandoverService.record_late_stop_loss`（或 API 保护分支）写入
  `stop_loss_orders`，状态 `superseded_by_handover`、`reclaimed_buckets=0`，**不调用快照提交**；
  审计对账 `reconcile_holdout_and_tripwires` 跳过该状态，哈希链照常追加
  `late_stop_loss_superseded` 事件。因此晚到止损与同单重试都不能覆盖已生效的接管分流。

## 4. 本次交付场景（`sample_data/traffic_handover_scenario.json`）

域 `home_feed_ranker`（总桶 10,000，长期留白 `[0,500)` 500 桶）。种子快照 v1 以
`fill_ratio=0.6` 分配：

| 实验 | 角色 | 权重/优先级 | 区间 | 桶数 |
|---|---|---|---|---|
| `exp_recall_v3` | 退场 | 0.30 / 85 | `[500, 2210)` | 1710 |
| `exp_rerank_din_v2` | 在线保留 | 0.45 / 80 | `[2210, 4775)` | 2565 |
| `exp_diversity_mmr` | 在线保留 | 0.25 / 70 | `[4775, 6200)` | 1425 |
| reserve | 备用池 | — | `[6200, 10000)` | 3800 |

交接单 `HO-20261205-home-recall-v3-to-v4clean-0001` 条件：

- 接管实验 `exp_recall_v4_clean`；`cohort_clean_required=true`、`carryover_cleared=false`
  → 沿用退场桶会把看过旧策略的人群带入新结论，污染闸门拦截 reuse；
- 退场尾部 `[2050,2210)` 160 桶仍有在途曝光未结清 → 硬闸门隔离为 R 的 `draining` 切片；
  已结清 `[500,2050)` 1550 桶；
- 其它待上实验 reservation：`exp_uv_router_next` 900 + `exp_ads_blend_v1` 600 = 1500；
  保护后备用池可用 `3800-1500=2300 ≥ 目标 1710`，且 `[6200,10000)` 单段连续空间充足。

**裁决：`reserve_pool_new_buckets`，提交快照 v2**，最终分流：

| 切片 | 归属 | 状态 | 区间 | 桶数 |
|---|---|---|---|---|
| 长期留白 | `longterm_holdout` | immutable | `[0, 500)` | 500 |
| 在途隔离 | `exp_recall_v3` | draining | `[2050, 2210)` | 160 |
| 在线实验 | `exp_rerank_din_v2` | active | `[2210, 4775)` | 2565 |
| 在线实验 | `exp_diversity_mmr` | active | `[4775, 6200)` | 1425 |
| **接管实验** | **`exp_recall_v4_clean`** | active | **`[6200, 7910)`** | **1710** |
| 备用池 | reserve（R 已结清归还） | — | `[500, 2050)` | 1550 |
| 备用池 | reserve（切分剩余） | — | `[7910, 10000)` | 2090 |

守恒核对：`500 + (160+2565+1425+1710) + (1550+2090) = 10000`，半开区间连续无重叠无空洞，
冲突扫描通过。

交接后注入晚到止损（`exp_recall_v3 / gmv_per_impression`，drop 5.21%，z=-3.12）→
回执 `superseded_by_handover=true, applied_reclaim=false`，快照仍为 v2；同一交接单重试 →
`idempotent_replay`，版本仍为 v2；最终审计 `overall_passed=true`（账本 3 条事件哈希链完整、
留白跨版本不变、守恒通过）。

复现：

```bash
PYTHONPATH=src python3 -m mutex_holdout_guard.cli handover-demo
python3 -m pytest tests/test_traffic_handover.py -q
```

机器可读交付报告见 `deliverables/handover_delivery_report.json`（全链路输出）与
`deliverables/handover_final_allocation.json`（最终分流摘要）。
