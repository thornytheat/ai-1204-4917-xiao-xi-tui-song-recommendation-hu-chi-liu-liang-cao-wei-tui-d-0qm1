# 系统设计文档 · 消息推送推荐互斥流量槽位与退订率熔断治理（`push_ab_governor`）

## 1. 系统定位与架构概览

- 领域：AI/ML - 搜索与推荐
- 核心机制：面向全域 `10,000` 个互斥推送流量槽位，实现最大余额法整数守恒分配与 SQLite WAL 乐观锁版本提交、半开区间 `[low, high)` 零重叠裁决、长期 Holdout 保护与上游摘要联动缓存失效、防未来穿越的 Welford 单趟退订/投诉护栏流聚合、双比例上尾 Z 检验熔断裁决、止损状态机槽位回收，以及跨模块守恒核验与原子 JSON 台账导出。
- 使用者与场景：推荐策略工程师与实验治理值班人员在发布多路推送实验前核验零重叠流量分配，并在退订率或投诉率触及红线时自动冻结越界实验、回收槽位并生成可复核止损台账。
- **业务对象与输出**：对象：全域推送互斥流量槽位与实时退订/投诉护栏指标；结果：零重叠互斥分配快照与负向退订超限熔断止损单
- **运行与存储基线**：零第三方运行时依赖；持久化采用本地 SQLite WAL 事务与原子 JSON 快照写入，支持只读目录挂载下自动回退临时运行目录。

## 2. 子系统职责与模块边界

各功能子系统采用物理子包隔离，仅通过公开契约（`contracts.py` / `service.py` / `__init__.py`）交互，模块依赖保持严格有向无环图（DAG）。

| 子系统 | 核心职责 | 调用入口 | 关键源码 | 对应测试 |
| --- | --- | --- | --- | --- |
| 槽位预算守恒分配 (`slot_budget_allocator`) | 按权重与上下限执行最大余额法整数分桶并带版本号提交 SQLite WAL | `POST /api/v1/slots/allocate` | `src/push_ab_governor/slot_budget_allocator/contracts.py` `src/push_ab_governor/slot_budget_allocator/hamilton_allocator.py` `src/push_ab_governor/slot_budget_allocator/service.py` | `tests/test_slot_budget_allocator.py` |
| 互斥区间冲突审计 (`mutex_overlap_auditor`) | 检验半开区间 `[low, high)` 零重叠并按显式优先级消解冲突 | `POST /api/v1/mutex/audit` | `src/push_ab_governor/mutex_overlap_auditor/contracts.py` `src/push_ab_governor/mutex_overlap_auditor/interval_arbiter.py` `src/push_ab_governor/mutex_overlap_auditor/service.py` | `tests/test_mutex_overlap_auditor.py` |
| 长期留出池守护 (`holdout_cohort_vault`) | 执行用户 SHA-256 确定性分桶、Holdout 绝对隔离与上游摘要缓存失效 | `POST /api/v1/holdout/route` | `src/push_ab_governor/holdout_cohort_vault/contracts.py` `src/push_ab_governor/holdout_cohort_vault/cohort_guard.py` `src/push_ab_governor/holdout_cohort_vault/service.py` | `tests/test_holdout_cohort_vault.py` |
| 退订护栏流聚合 (`unsub_guardrail_agg`) | 按截断时刻过滤未来穿越事件、单趟 Welford 方差归约与空样本安全指标汇总 | `POST /api/v1/guardrails/aggregate` | `src/push_ab_governor/unsub_guardrail_agg/contracts.py` `src/push_ab_governor/unsub_guardrail_agg/welford_stream.py` `src/push_ab_governor/unsub_guardrail_agg/service.py` | `tests/test_unsub_guardrail_agg.py` |
| 护栏熔断检验 (`tripwire_evaluator`) | 相对留出基线执行双比例单侧上尾 Z 检验与最小样本门控裁决 | `POST /api/v1/tripwire/evaluate` | `src/push_ab_governor/tripwire_evaluator/contracts.py` `src/push_ab_governor/tripwire_evaluator/guardrail_test.py` `src/push_ab_governor/tripwire_evaluator/service.py` | `tests/test_tripwire_evaluator.py` |
| 流量熔断开关 (`traffic_freeze_switch`) | 按有限状态机冻结越界实验、回收流量槽位回退基线并签发止损工单 | `POST /api/v1/freeze/execute` | `src/push_ab_governor/traffic_freeze_switch/contracts.py` `src/push_ab_governor/traffic_freeze_switch/breaker_fsm.py` `src/push_ab_governor/traffic_freeze_switch/service.py` | `tests/test_traffic_freeze_switch.py` |
| 实验治理对账台账 (`push_exp_journal`) | 跨模块核验 10,000 槽位守恒、零重叠与缓存对齐并原子导出 JSON | `GET /api/v1/journal/reconcile` | `src/push_ab_governor/push_exp_journal/contracts.py` `src/push_ab_governor/push_exp_journal/reconciler.py` `src/push_ab_governor/push_exp_journal/service.py` | `tests/test_push_exp_journal.py` |
| 迟到告警补录裁定 (`late_alert_intake`) | 接收熔断迟到告警，按告警版本与现行排槽（版本+槽段身份）裁定立即止损或保留流量待复核；`alert_id` 幂等回放，旧版告警不撤新版槽位，止损后路由回退基线并留可复核台账与复核闭环 | `POST /api/v1/alerts/late-backfill`（兼容 `/api/v1/freeze/alert-backfill` 等别名）、`GET /api/v1/alerts/review-queue`、`POST /api/v1/alerts/review/resolve` | `src/push_ab_governor/late_alert_intake/contracts.py` `src/push_ab_governor/late_alert_intake/service.py` | `tests/test_late_alert_intake.py` |

## 3. 边界条件与可靠性设计

下表汇总系统在数值计算、时间窗口、并发版本、数据隔离及状态同步等关键边界上的工程保护策略：

| 边界场景 | 异常风险与背景 | 工程实现方案 | 代码位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| 规则优先级冲突仲裁 | 多条推送实验槽位规则重叠命中同一区间；直觉处理易导致：按输入列表顺序先到先得或后写覆盖，结果随顺序漂移 | 按 `(priority_rank, created_seq, experiment_id)` 显式优先级排序裁决并输出冲突清单 | `src/push_ab_governor/mutex_overlap_auditor/interval_arbiter.py:83` | `tests/test_mutex_overlap_auditor.py::TestMutexOverlapAuditor::test_priority_arbitration_is_order_invariant` |
| 半开时间与数值区间边界 | 相邻互斥槽位段共享端点（如 3500）；直觉处理易导致：闭区间 `[low, high]` 把端点同时计入两段或误判重叠 | 全链路统一半开区间 `[low, high)`，`max(a,c) < min(b,d)` 严格判定交集 | `src/push_ab_governor/mutex_overlap_auditor/interval_arbiter.py:15` | `tests/test_mutex_overlap_auditor.py::TestMutexOverlapAuditor::test_adjacent_half_open_intervals_have_zero_overlap` |
| 离散配额舍入守恒分配 | 非整除权重（如 7 路均分 9,500 槽位）产生舍入尾差；直觉处理易导致：各自 `round()` 导致合计多出或少出若干槽位 | Decimal 精确计算商与余数，按最大余额法分配余票并做总额守恒断言 | `src/push_ab_governor/slot_budget_allocator/hamilton_allocator.py:20` | `tests/test_slot_budget_allocator.py::TestSlotBudgetAllocator::test_hamilton_largest_remainder_exact_conservation` |
| 并发更新乐观锁冲突拦截 | 并发修改流量方案时陈旧版本覆盖最新分配；直觉处理易导致：无条件覆盖表记录，丢失后发版本的槽位与熔断状态 | SQLite WAL 事务内校验 `expected_version == current_version`，滞后提交抛出 `OptimisticLockError` | `src/push_ab_governor/slot_budget_allocator/service.py:74` | `tests/test_slot_budget_allocator.py::TestSlotBudgetAllocator::test_optimistic_lock_rejects_stale_version` |
| 单趟方差归约与零方差保护 | 疲劳度指标含 `1e5+eps` 大偏移或全常量序列；直觉处理易导致：`E[x^2]-E[x]^2` 灾难性抵消出负方差或零方差除零产生 `NaN` | Welford 单趟中心化在线归约，`eps` 置于 `sqrt(variance + eps)` 内 | `src/push_ab_governor/unsub_guardrail_agg/welford_stream.py:17` | `tests/test_unsub_guardrail_agg.py::TestUnsubGuardrailAgg::test_welford_large_offset_and_constant_series` |
| 时序防穿越与折外隔离 | 历史评估窗口混入截断时刻之后的未来退订/投诉事件；直觉处理易导致：未按 `evaluation_cutoff_ts` 截断，未来事件反向污染历史指标 | 严格拦截 `event_ts > evaluation_cutoff_ts` 与早于送达的因果异常事件并单独计数 | `src/push_ab_governor/unsub_guardrail_agg/welford_stream.py:149` | `tests/test_unsub_guardrail_agg.py::TestUnsubGuardrailAgg::test_future_unsubscribe_leakage_excluded` |
| 空集与零正样本安全评测 | 零送达、零点击或零退订分组触发除零或虚假零宽区间；直觉处理易导致：直接计算 `unsub / deliveries` 或 `unsub / clicks` 抛出 `ZeroDivisionError` | 显式区分 `EMPTY_DELIVERY` / `ZERO_ENGAGEMENT` / `ZERO_POSITIVE_EVENTS` 并附 Wilson 区间 | `src/push_ab_governor/unsub_guardrail_agg/welford_stream.py:187` | `tests/test_unsub_guardrail_agg.py::TestUnsubGuardrailAgg::test_empty_delivery_and_zero_positive_cohorts_safe` |
| 版本与参数变更缓存自动失效 | 实验熔断或 Holdout 盐值/区间变更后继续命中旧路由缓存；直觉处理易导致：仅按 `user_id` 查缓存，导致被冻结实验流量继续泄露 | 缓存键绑定 `policy_version + salt + holdout + plan_digest + freeze_digest`，上游变动即失效重算 | `src/push_ab_governor/holdout_cohort_vault/cohort_guard.py:24` | `tests/test_holdout_cohort_vault.py::TestHoldoutCohortVault::test_stale_cache_invalidated_on_policy_or_freeze_change` |

## 4. 核心不变式与一致性约束

- **全域槽位守恒**：任意时刻 `active_allocated_slots + holdout_slots + free_slots == total_slots`（默认 `10,000`），且 `free_slots == reclaimed_frozen_slots + unallocated_free_slots`。
- **互斥零重叠与 Holdout 不可侵犯**：所有 `ACTIVE` 槽位段与 `[holdout_low, holdout_high)` 两两半开交集为空。
- **跨模块状态同步**：任一在 `traffic_freeze_switch` 处于 `FROZEN`/`COOLDOWN`/`ROLLED_BACK` 的实验，不得在 `slot_budget_allocator` 中仍保持 `ACTIVE` 槽位，且 `holdout_cohort_vault` 缓存摘要与最新 `plan_digest`、`freeze_digest` 对齐。

## 5. 运行边界与非目标范围

- 本服务面向单节点 SQLite WAL 持久化与纯标准库同步/线程 HTTP 服务，不包含跨机房分布式锁或外部消息队列（如 Kafka）连接器。
