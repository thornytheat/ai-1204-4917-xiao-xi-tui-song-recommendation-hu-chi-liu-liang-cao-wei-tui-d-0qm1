# 技术规格与数据契约 (`docs/SPEC.md`)

## 1. 系统边界与架构分层

`push_ab_governor` 采用 Python 3.11 纯标准库实现，无任何第三方运行依赖。系统由核心 WAL 持久化原语（`core/mutex_wal_db.py`）与 7 个物理隔离的领域子包组成，依赖关系保持严格有向无环图（DAG）：

```text
M1 slot_budget_allocator ◄── M2 mutex_overlap_auditor (contracts)
          ▲                  M3 holdout_cohort_vault  (contracts)
          │
          ├── (service) ◄─── M6 traffic_freeze_switch ◄── M5 tripwire_evaluator (contracts)
          │                                                    │
          │                                                    ▼ (contracts)
          │                                               M4 unsub_guardrail_agg
          │
          └────────────────── M7 push_exp_journal (仅引用 M1..M6 的 contracts)
```

M8 `late_alert_intake`（熔断补录入口）编排 M1/M3/M6 的公开门面与 M5 contracts，持久化 `late_alerts`、`alert_dispositions`、`alert_review_actions` 与 `slot_plan_revisions`，不被 M1..M7 反向依赖。

跨模块导入仅允许经由目标模块的公开门面（`__init__.py`、`contracts.py`、`service.py`），禁止穿透内部引擎文件。

## 2. 核心数学公式与数值容限

### 2.1 最大余额法槽位分配（M1 `slot_budget_allocator`）

设总槽位数为 $N$（默认 $10{,}000$），Holdout 占用区间为 $[H_{\text{low}}, H_{\text{high}})$，可分配预算为 $B = N - (H_{\text{high}} - H_{\text{low}})$。给定 $k$ 个实验的最小保底 $m_i$、上限 $u_i$ 及权重 $w_i \ge 0$：

1. 校验 $\sum_i m_i \le B$，剩余可分配额度 $R = B_{\text{eff}} - \sum_i m_i$。
2. 使用 `Decimal` 精确计算每个未封顶实验的理论配额 $q_i = \frac{w_i}{\sum_j w_j} R$，取整 $f_i = \lfloor q_i \rfloor$ 与余数 $r_i = q_i - f_i$。
3. 将尾差余票 $R - \sum_i f_i$ 按 $(-r_i, \text{priority\_rank}_i, \text{experiment\_id}_i)$ 确定性排序逐个加 1，保证 $\sum_i s_i = B_{\text{eff}}$ 严格成立。

### 2.2 半开区间与优先级裁决（M2 `mutex_overlap_auditor`）

任意两个槽位段 $[a, b)$ 与 $[c, d)$ 的交集定义为 $[\max(a, c), \min(b, d))$；当且仅当 $\max(a, c) < \min(b, d)$ 时判定重叠。所有候选规则在裁决前按 `precedence_key = (priority_rank, created_seq, experiment_id)` 升序排列，Holdout 区间享有最高保护优先级。

### 2.3 用户分桶与缓存失效摘要（M3 `holdout_cohort_vault`）

用户桶号由确定性哈希计算：

$$
\text{bucket}(u) = \text{uint64\_be}(\text{SHA256}(\text{salt} \Vert \text{":"} \Vert u)[0:8]) \bmod N
$$

路由缓存失效键 `cache_digest` 为以下规范化 JSON 字段的 SHA-256 摘要：
`domain_id`, `policy_version`, `holdout_band`, `salt`, `baseline_strategy`, `plan_version`, `plan_digest`, `freeze_digest`。任一上游字段变更即导致旧缓存失效重算。

### 2.4 点时刻流聚合与 Welford 单趟方差（M4 `unsub_guardrail_agg`）

1. **点时刻截断**：仅接收同时满足 `delivery_ts <= evaluation_cutoff_ts`、`event_ts <= evaluation_cutoff_ts` 且 `event_ts >= delivery_ts` 的有效事件。
2. **Welford 单趟在线归约**：对第 $t$ 个样本 $x_t$：
   $\delta_1 = x_t - \mu_{t-1}$，$\mu_t = \mu_{t-1} + \delta_1 / t$，$\delta_2 = x_t - \mu_t$，$M_{2,t} = M_{2,t-1} + \delta_1 \delta_2$。
   总体方差 $\sigma^2 = \max(0, M_{2,n}/n)$，安全标准差 $\tilde{\sigma} = \sqrt{\sigma^2 + \varepsilon}$（默认 $\varepsilon = 10^{-12}$），对 $10^5 + \varepsilon$ 大偏移序列误差 $< 10^{-12}$，常量序列标准化精确输出 `0.0`。
3. **Wilson 置信区间**（$z = 1.959963984540054$）：在零退订但有效送达的场景仍给出非零上界以刻画样本不确定性。

### 2.5 双比例单侧上尾 Z 检验（M5 `tripwire_evaluator`）

对比实验组 $(x_t, n_t)$ 与留出基线 $(x_b, n_b)$，仅当 $n_t \ge n_{\min}$ 且 $n_b \ge n_{\min}$ 时执行检验：

$$
\hat{p} = \frac{x_t + x_b}{n_t + n_b}, \quad
Z = \frac{\hat{p}_t - \hat{p}_b}{\sqrt{\hat{p}(1-\hat{p})(1/n_t + 1/n_b)}}, \quad
p = \frac{1}{2}\operatorname{erfc}\!\left(\frac{Z}{\sqrt{2}}\right)
$$

触发条件：超过硬上限（`rate >= hard_cap` 且高于基线）或同时满足统计显著性（`p < alpha`）与实际增幅门槛（`abs_lift >= lift_cap`）。

## 3. 状态机与错误码表

### 3.1 熔断开关有限状态机（M6 `traffic_freeze_switch`）

合法状态转移：`ACTIVE -> {FROZEN, ROLLED_BACK}`，`FROZEN -> {COOLDOWN, ROLLED_BACK}`，`COOLDOWN -> {RELEASED, FROZEN}`，`RELEASED -> {ACTIVE, ROLLED_BACK}`，`ROLLED_BACK -> {ACTIVE}`。处于 `FROZEN`、`COOLDOWN`、`ROLLED_BACK` 的实验流量均回退至 `baseline_strategy`。

### 3.2 退化状态码与异常码

| 编码 | 所属模块 | 含义与处理语义 |
|---|---|---|
| `EMPTY_DELIVERY` | M4 | 送达数为 0，全部比率置 `None`，避免 `0/0` 崩溃 |
| `ZERO_POSITIVE_EVENTS` | M4 | 有送达有点击，退订/投诉均为 0，比率为 `0.0` 并附 Wilson 上界 |
| `ZERO_ENGAGEMENT` | M4 | 有送达但点击为 0，`unsub_per_click` 置 `None` |
| `ZERO_ENGAGEMENT_AND_ZERO_POSITIVE` | M4 | 有送达，点击/退订/投诉均为 0 |
| `OPTIMISTIC_LOCK_CONFLICT` (HTTP 409) | M1 | 提交版本号滞后于 WAL 持久版本，拒绝覆盖 |
| `MUTEX_SLOT_OVERLAP` (HTTP 409) | M2 | 严格模式下检出半开区间重叠或侵入 Holdout |
| `HOLDOUT_BAND_VIOLATION` (HTTP 400) | M1/M3 | 实验段侵犯 Holdout 或策略参数非法 |
| `INVALID_FREEZE_TRANSITION` (HTTP 409) | M6 | 非法熔断状态跳转或试图对 `PASS` 实验强行冻结 |
| `LATE_ALERT_INVALID` (HTTP 400) | M8 | 迟到告警缺少稳定 `alert_id`/`experiment_id`/排槽版本，或版本/时间戳/数值字段结构非法 |
| `ALERT_VERSION_CONFLICT` (HTTP 409) | M8 | 迟到告警引用的排槽版本新于现行 `plan_version`（无法对应任何已提交排槽） |

### 3.3 迟到告警补录裁定与幂等契约（M8 `late_alert_intake`）

补录入口 `POST /api/v1/alerts/late-backfill`（及 `/api/v1/freeze/alert-backfill`、`/api/v1/alerts/backfill`、`/api/v1/late-alerts` 等别名）接收单条告警或 `{"alerts": [...]}` 批次。告警身份键为 `(domain_id, alert_id)`，排槽版本字段接受 `plan_version`/`alert_plan_version`/`slot_plan_version`/`schedule_version`/`alert_version` 别名。

1. **版本+槽段关系裁定**：载入现行 `slot_plans.plan_version` 与 `slot_allocations`，并经只增表 `slot_plan_revisions` 取回告警版本对应的历史槽段。
   - `alert_version == current_version` → `ALERT_VERSION_MATCHES_CURRENT_SCHEDULE`，执行 M6 冻结 + M1 回收（`STOP_LOSS_EXECUTED`）。
   - `alert_version < current_version` 且告警版本记录的实验半开槽段 `[low, high)` 与现行 `ACTIVE` 槽段逐坐标一致（版本前进仅来自其他实验回收或等价重排）→ `ALERT_VERSION_BEHIND_CURRENT_SAME_LIVE_SLOTS`，同样立即止损；回收的就是告警所指仍在线的槽段。
   - `alert_version < current_version` 但槽段迁移、实验换版/退役或历史无法核验 → `ALERT_VERSION_BEHIND_CURRENT_SCHEDULE`，只写处置与复核队列（`PENDING_REVIEW_VERSION_SUPERSEDED`），**不调用回收、不新增冻结**，新版槽位保持 `ACTIVE`。
   - `alert_version > current_version` → 抛 `ALERT_VERSION_CONFLICT`（409），不落记录。
2. **重试幂等**：`alert_dispositions` 对 `(domain_id, alert_id)` 有唯一约束；命中既有处置时直接回放其序列化结果并置 `duplicate=true, idempotent_replay=true`，不再进入冻结引擎、不写 `late_alerts`/`alert_dispositions`/`alert_review_actions`/`freeze_audit_log`。并发同键提交由唯一约束 + 竞态重读兜底。
3. **止损后路由收敛**：止损事务提交后重算 `freeze_digest`，清理摘要失配的 `routing_cache_entries`，并对回收槽段内确定性哈希命中的用户执行 `probe_band_routing`；处置结果内含 `routing_check.all_routed_to_baseline` 与探针明细，证明相关用户不再命中实验旧去向。
4. **复核闭环**：`POST /api/v1/alerts/review/resolve` 对 `OPEN` 复核项执行 `CONFIRM_STOP_LOSS`（以复核者授权对**现行**槽段走 M6/M1 止损，处置码 `REVIEW_CONFIRMED_STOP_LOSS`）或 `DISMISS`（`REVIEW_DISMISSED`）；每次动作写入 `alert_review_actions`，处置行原地更新且每告警仍只有一条处置记录。

## 4. 存储表结构与原子导出

SQLite WAL 模式（`PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON; PRAGMA busy_timeout=5000;`）维护 11 张表：`slot_plans`、`slot_allocations`、`holdout_policies`、`routing_cache_entries`、`freeze_switches`、`freeze_audit_log`、`governance_journals`，以及 M8 的只增排槽历史 `slot_plan_revisions`（每个 `plan_version` 的全量 bands JSON，供旧告警版本关系核验）、告警入账台账 `late_alerts`（`(domain_id, alert_id)` 主键）、每告警唯一处置表 `alert_dispositions`（`UNIQUE(domain_id, alert_id)`，存裁定码/关系/工单/回收数/路由核验/完整 payload）与复核动作 trail `alert_review_actions`。JSON 台账导出采用同目录临时文件 + `fsync` + `os.replace` 原子替换，确保断电或并发读取不出现半截文件。
