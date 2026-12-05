# 技术契约规范（SPEC）

## 1. 数据模型与不变量

### 1.1 流量域与半开桶区间（`BucketRange`）

- 全域总桶数固定由配置 `total_buckets` 决定（默认 `10000`），合法桶编号集合为 `{0, 1, ..., total_buckets - 1}`。
- 所有区间（留白区间、实验槽位、备用池片段）均采用左闭右开半开表示 `[start, end)`：
  - 成员判定：`start <= bucket_id < end`；
  - 重叠判定：`max(s1, s2) < min(e1, e2)`；
  - 紧邻区间 `[500, 2000)` 与 `[2000, 4000)` 共享边界值 `2000`，重叠宽度为 `0`，严格互斥。
- 整型守恒不变量：任意已提交快照必须满足：
  - `holdout_range.width + sum(active_slots) + sum(reserve_ranges) == total_buckets`；
  - 所有区间按起点排序后从 `0` 连续覆盖至 `total_buckets`，既无重叠也无空洞。

### 1.2 长期反转对照留白（`HoldoutPolicy`）

- 留白分配仅由 `(hash_salt, cohort_epoch, user_id)` 经 SHA-256 截断取模确定，与任何实验状态或用户历史转化无关。
- 时间屏障规则：任何用于基线校准或人群汇总的观测事件必须满足 `event_ts <= cutoff_ts` 且（若提供）`feature_ts <= cutoff_ts`；超前事件被标记为未来泄漏并剥离（严格模式下抛出 `LeakageViolationError`）。

### 1.3 护栏指标与序贯熔断（`GuardrailComparison` / `StopLossOrder`）

- 连续指标采用 Welford 在线递推累积 `(count, mean, M2)`，分片合并采用 Chan 并行公式，确保大偏置数值（如 `1e9 + delta`）下样本方差非负且无精度塌陷。
- 二项转化率采用 Wilson 置信区间；当任意实验组样本为空、样本数低于阈值或对照组均值为 0 时，返回显式状态（`insufficient_data` / `zero_conversion` / `zero_baseline`），不触发除零异常或误熔断。
- 序贯边界遵循 O'Brien-Fleming 信息比例缩放：`z_crit(t) = base_z / sqrt(window_index / total_windows)`；仅当相对跌幅和统计显著性同时满足且连续命中窗口数达到 `consecutive_windows_to_trip` 时才签发止损单并回收槽位。

### 1.4 实验交接（`HandoverRequest` / `HandoverDecision`，M8）

- 交接单以 `handover_order_id` 为幂等键：同一单号且裁决条款哈希（`request_hash`，不含时间戳）一致的重试，必须原样返回首次生效的 `HandoverDecision`（`status=idempotent_replay`），不得新增快照版本、不得改动分流；同一单号携带不同条款返回 `409 HANDOVER_ORDER_CONFLICT`。
- 两条候选路径由交接条件确定性裁决，并在 `reasons` 中逐条给出机器码与依据：
  - `reuse_retiring_buckets`（沿用退场桶）：接管实验原位继承退场槽位中**已结清**的半开切片，立即接量且不占用备用池；
  - `reserve_pool_new_buckets`（备用池另找桶）：从交接前 `reserve_ranges` 贪心切出连续桶给接管实验，保持人群未接触旧策略；退场已结清切片归还备用池。
- **在途曝光硬闸门**：退场槽位内任何 `unsettled_ranges` / `unsettled_buckets`（尚有在途曝光未结清）都不得出现在接管实验的任何区间中；这些桶以 `status="draining"` 的退场实验隔离切片保留，直至结清。
- **长期留白硬隔离**：`holdout_range` 在交接前后逐字节相等，绝不参与交接重排。
- **容量保护**：当 `protect_pending_capacity=true` 时，备用池可用于交接的桶数为 `reserve_buckets_before - sum(pending_demands.required_buckets)`；不足接管目标时备用池路径不可行。若洁净人群为强制条件而两条路径均不满足，裁决为 `deferred`/`rejected` 且不提交快照（除非显式 `allow_contamination_fallback=true` 出具污染兜底豁免）。
- **晚到止损不可覆盖**：交接生效后到达的、针对退场实验的止损记录写入 `stop_loss_orders.status='superseded_by_handover'`（`reclaimed_buckets=0`），不调用快照提交、不回收接管桶；审计对账跳过该状态订单。
- 交接产出的新快照必须再次满足 §1.1 整型守恒与半开互斥，并通过 `MutexConflictCheckerService.verify_plan` 扫描。

## 2. SQLite WAL 持久化表结构

| 表名 | 主键 | 关键字段与约束 |
|---|---|---|
| `domain_versions` | `domain_id` | `current_version`, `config_hash`, `updated_at`（乐观并发锁原子递增值） |
| `traffic_snapshots` | `(domain_id, version)` | `config_hash`, `total_buckets`, `holdout_start`, `holdout_end`, `allocations_json`, `reserve_ranges_json`, `reason`, `created_at` |
| `stop_loss_orders` | `order_id` | `domain_id`, `experiment_id`, `metric_name`, `severity`, `relative_drop`, `z_score`, `reclaimed_buckets`, `snapshot_version`, `status`, `created_at` |
| `audit_ledger` | `seq_id` | `domain_id`, `event_type`, `snapshot_version`, `holdout_buckets`, `active_buckets`, `reserve_buckets`, `conserved`, `payload_json`, `prev_hash`, `entry_hash`, `created_at` |
| `handover_orders` | `handover_order_id` | `domain_id`, `retiring_experiment_id`, `takeover_experiment_id`, `strategy`, `status`, `snapshot_version`, `request_hash`, `decision_json`, `created_at`, `updated_at`（交接单幂等账本；晚到止损复用 `stop_loss_orders` 并以 `status='superseded_by_handover'` 留痕） |

## 3. HTTP JSON API 契约

| 方法与路径 | 请求体 / 查询参数 | 成功响应 | 错误码 |
|---|---|---|---|
| `GET /healthz` | 无 | `200 {"status":"ok","journal_mode":"wal"}` | — |
| `GET /routes` | 无 | `200 {"routes":[...]}` | — |
| `POST /api/slots/allocate` | `domain_id`, `slot_requests[]`, 可选 `expected_version`, `fill_ratio` | `200 {"commit":...,"conflict_scan":...,"ledger_entry":...}` | `400` 参数非法；`404` 域不存在；`409` 版本冲突或互斥失败 |
| `POST /api/guardrail/evaluate` | `domain_id`, `experiment_id`, `metric_name`, `control`, `treatment`, 可选 `auto_reclaim` | `200 {"comparison":...,"evaluation"|"reclaim_execution":...}` | `400` 参数缺失；`404` 域不存在 |
| `POST /api/slots/reclaim` | `domain_id`, `experiment_id`, 可选 `metric_name` | `200 ReclaimExecutionReport`；若该实验已有生效交接则返回 `200 {"handover_protected":true,"reclaimed_buckets":0,"late_stop_loss":...}` | `400` 域尚无快照或参数缺失 |
| `POST /api/handover/execute` | `handover_order_id`, `domain_id`, `retiring_experiment_id`, `takeover_experiment_id`，可选 `strategy`(`auto`/`reuse_retiring_buckets`/`reserve_pool_new_buckets`)、`cohort_clean_required`、`carryover_cleared`、`unsettled_ranges[]`/`unsettled_buckets[]`、`pending_demands[]`、`target_buckets`、`expected_version`、`dry_run` | `200 HandoverDecision`（含 `status`、`strategy`、`reasons[]` 裁决依据、`final_allocation` 最终分流、`snapshot_version`；同单重试 `status=idempotent_replay`） | `400` 参数非法/退场槽位不存在；`404` 域不存在；`409` 版本冲突或同单号条款冲突 |
| `POST /api/handover/late-stop-loss` | `domain_id`, `experiment_id`(退场), `metric_name`，可选 `severity`/`relative_drop`/`z_score`/`timestamp` | `200 LateStopLossReceipt`（`superseded_by_handover=true`, `applied_reclaim=false`） | `400` 参数缺失；`409` 该退场实验无生效交接 |
| `GET /api/handover/orders` | 查询 `domain_id` | `200 {"domain_id":...,"count":N,"orders":[...]}` | `400` 域参数缺失 |
| `GET /api/audit` | 查询参数 `domain_id` | `200 DomainAuditReport` | `400` 域尚无快照记录 |

## 4. 模块依赖拓扑（有向无环图）

- `domain_slot_allocator` -> 无兄弟模块依赖
- `guardrail_metric_agg` -> 无兄弟模块依赖
- `mutex_conflict_checker` -> `domain_slot_allocator.contracts`
- `longterm_holdout_pool` -> `domain_slot_allocator.contracts`
- `traffic_snapshot_store` -> `domain_slot_allocator.contracts`
- `breach_tripwire` -> `domain_slot_allocator.{contracts,service}`, `longterm_holdout_pool.contracts`, `guardrail_metric_agg.contracts`, `traffic_snapshot_store.service`
- `traffic_handover` (M8) -> `domain_slot_allocator.{contracts,service}`（区间守恒/合并经由公开门面）, `mutex_conflict_checker.service`（公开门面扫描）, `traffic_snapshot_store.service`, `breach_tripwire.contracts`, `core.holdout_db`
- `holdout_audit_report` -> `domain_slot_allocator.contracts`, `longterm_holdout_pool.contracts`, `traffic_snapshot_store.{contracts,service}`, `breach_tripwire.contracts`

所有跨模块调用均严格经由公开 `contracts` / `service` 门面，禁止穿透兄弟模块私有算法实现文件。
