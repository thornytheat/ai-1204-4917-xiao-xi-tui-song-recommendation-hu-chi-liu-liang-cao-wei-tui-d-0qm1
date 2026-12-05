# 架构与核心设计 · Push A/B Governor (`push_ab_governor`)

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）
- **核心机制**：面向全域 `10,000` 个互斥推送流量槽位，实现最大余额法整数守恒分配与 SQLite WAL 乐观锁版本提交、半开区间 `[low, high)` 零重叠裁决、长期 Holdout 保护与上游摘要联动缓存失效、防未来穿越的 Welford 单趟退订/投诉护栏流聚合、双比例上尾 Z 检验熔断裁决、止损状态机槽位回收，以及跨模块守恒核验与原子 JSON 台账导出。
- **业务场景**：推荐策略工程师与实验治理值班人员在发布多路推送实验前核验零重叠流量分配，并在退订率或投诉率触及红线时自动冻结越界实验、回收槽位并生成可复核止损台账。

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| 槽位预算守恒分配 (`slot_budget_allocator`) | 按权重与上下限执行最大余额法整数分桶并带版本号提交 SQLite WAL | `src/push_ab_governor/slot_budget_allocator/contracts.py` `src/push_ab_governor/slot_budget_allocator/hamilton_allocator.py` `src/push_ab_governor/slot_budget_allocator/service.py` | `tests/test_slot_budget_allocator.py` |
| 检验半开区间 `[low, high)` 零重叠并按显式优先级消解冲突 | `POST /api/v1/mutex/audit` | `src/push_ab_governor/mutex_overlap_auditor/contracts.py` `src/push_ab_governor/mutex_overlap_auditor/interval_arbiter.py` `src/push_ab_governor/mutex_overlap_auditor/service.py` | `tests/test_mutex_overlap_auditor.py` |
| 长期留出池守护 (`holdout_cohort_vault`) | 执行用户 SHA-256 确定性分桶、Holdout 绝对隔离与上游摘要缓存失效 | `src/push_ab_governor/holdout_cohort_vault/contracts.py` `src/push_ab_governor/holdout_cohort_vault/cohort_guard.py` `src/push_ab_governor/holdout_cohort_vault/service.py` | `tests/test_holdout_cohort_vault.py` |
| 退订护栏流聚合 (`unsub_guardrail_agg`) | 按截断时刻过滤未来穿越事件、单趟 Welford 方差归约与空样本安全指标汇总 | `src/push_ab_governor/unsub_guardrail_agg/contracts.py` `src/push_ab_governor/unsub_guardrail_agg/welford_stream.py` `src/push_ab_governor/unsub_guardrail_agg/service.py` | `tests/test_unsub_guardrail_agg.py` |
| 护栏熔断检验 (`tripwire_evaluator`) | 相对留出基线执行双比例单侧上尾 Z 检验与最小样本门控裁决 | `src/push_ab_governor/tripwire_evaluator/contracts.py` `src/push_ab_governor/tripwire_evaluator/guardrail_test.py` `src/push_ab_governor/tripwire_evaluator/service.py` | `tests/test_tripwire_evaluator.py` |
| 流量熔断开关 (`traffic_freeze_switch`) | 按有限状态机冻结越界实验、回收流量槽位回退基线并签发止损工单 | `src/push_ab_governor/traffic_freeze_switch/contracts.py` `src/push_ab_governor/traffic_freeze_switch/breaker_fsm.py` `src/push_ab_governor/traffic_freeze_switch/service.py` | `tests/test_traffic_freeze_switch.py` |
| 实验治理对账台账 (`push_exp_journal`) | 跨模块核验 10,000 槽位守恒、零重叠与缓存对齐并原子导出 JSON | `src/push_ab_governor/push_exp_journal/contracts.py` `src/push_ab_governor/push_exp_journal/reconciler.py` `src/push_ab_governor/push_exp_journal/service.py` | `tests/test_push_exp_journal.py` |
| 迟到告警补录裁定 (`late_alert_intake`) | 接收迟到熔断告警，按告警版本与现行排槽的版本+槽段关系裁定立即止损或保留流量待复核；`alert_id` 幂等、旧版不撤新版槽位、止损后路由回退基线并留复核台账 | `src/push_ab_governor/late_alert_intake/contracts.py` `src/push_ab_governor/late_alert_intake/service.py` | `tests/test_late_alert_intake.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | 多条推送实验槽位规则重叠命中同一区间：按 `(priority_rank, created_seq, experiment_id)` 显式优先级排序裁决并输出冲突清单 | `src/push_ab_governor/mutex_overlap_auditor/interval_arbiter.py:83` | `tests/test_mutex_overlap_auditor.py::TestMutexOverlapAuditor::test_priority_arbitration_is_order_invariant` |
| INV-02 | 相邻互斥槽位段共享端点（如 3500）：全链路统一半开区间 `[low, high)`，`max(a,c) < min(b,d)` 严格判定交集 | `src/push_ab_governor/mutex_overlap_auditor/interval_arbiter.py:15` | `tests/test_mutex_overlap_auditor.py::TestMutexOverlapAuditor::test_adjacent_half_open_intervals_have_zero_overlap` |
| INV-03 | 非整除权重（如 7 路均分 9,500 槽位）产生舍入尾差：Decimal 精确计算商与余数，按最大余额法分配余票并做总额守恒断言 | `src/push_ab_governor/slot_budget_allocator/hamilton_allocator.py:20` | `tests/test_slot_budget_allocator.py::TestSlotBudgetAllocator::test_hamilton_largest_remainder_exact_conservation` |
| INV-04 | 并发修改流量方案时陈旧版本覆盖最新分配：SQLite WAL 事务内校验 `expected_version == current_version`，滞后提交抛出 `OptimisticLockError` | `src/push_ab_governor/slot_budget_allocator/service.py:74` | `tests/test_slot_budget_allocator.py::TestSlotBudgetAllocator::test_optimistic_lock_rejects_stale_version` |
| INV-05 | 疲劳度指标含 `1e5+eps` 大偏移或全常量序列：Welford 单趟中心化在线归约，`eps` 置于 `sqrt(variance + eps)` 内 | `src/push_ab_governor/unsub_guardrail_agg/welford_stream.py:17` | `tests/test_unsub_guardrail_agg.py::TestUnsubGuardrailAgg::test_welford_large_offset_and_constant_series` |
| INV-06 | 历史评估窗口混入截断时刻之后的未来退订/投诉事件：严格拦截 `event_ts > evaluation_cutoff_ts` 与早于送达的因果异常事件并单独计数 | `src/push_ab_governor/unsub_guardrail_agg/welford_stream.py:149` | `tests/test_unsub_guardrail_agg.py::TestUnsubGuardrailAgg::test_future_unsubscribe_leakage_excluded` |
| INV-07 | 零送达、零点击或零退订分组触发除零或虚假零宽区间：显式区分 `EMPTY_DELIVERY` / `ZERO_ENGAGEMENT` / `ZERO_POSITIVE_EVENTS` 并附 Wilson 区间 | `src/push_ab_governor/unsub_guardrail_agg/welford_stream.py:187` | `tests/test_unsub_guardrail_agg.py::TestUnsubGuardrailAgg::test_empty_delivery_and_zero_positive_cohorts_safe` |
| INV-08 | 实验熔断或 Holdout 盐值/区间变更后继续命中旧路由缓存：缓存键绑定 `policy_version + salt + holdout + plan_digest + freeze_digest`，上游变动即失效重算 | `src/push_ab_governor/holdout_cohort_vault/cohort_guard.py:24` | `tests/test_holdout_cohort_vault.py::TestHoldoutCohortVault::test_stale_cache_invalidated_on_policy_or_freeze_change` |
| INV-09 | 迟到旧版告警按现行实验 ID 直接回收会撤掉换版后新版仍在观察的流量；同告警重试还可能重复回收/重复落处置：补录入口以 `(domain_id, alert_id)` 唯一台账幂等回放，并按「告警版本 × 现行排槽版本与槽段身份」裁定——版本一致或告警槽段仍是现行 ACTIVE 段才立即止损，版本落后且槽段已迁移/换版则只入复核队列、零回收；止损后 `freeze_digest` 联动缓存失效且槽段用户路由回退基线 | `src/push_ab_governor/late_alert_intake/service.py` | `tests/test_late_alert_intake.py::TestLateAlertIntakeService` |
