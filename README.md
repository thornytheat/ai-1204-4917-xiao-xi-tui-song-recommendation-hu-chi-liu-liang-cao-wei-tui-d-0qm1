> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# Push A/B Governor (`push_ab_governor`)

消息推送推荐互斥流量槽位与退订率熔断治理服务（Python 3.11 纯标准库实现）。

## 业务定位与核心流转

在高频消息推送推荐场景中，多个推送策略实验（促活召回、个性化内容推荐、沉默唤醒、折扣提醒）共享有限的全局互斥流量槽位（默认 `10,000` 桶 `[0, 10000)`）。若分配出现区间重叠或舍入尾差，将造成用户重复收到冲突推送；若某个策略实验引发退订率或投诉率异常飙升而未能及时止损，会持续损害全局触达通道健康度。

本服务围绕以下七个独立领域模块组织数据与控制流：

1. **`slot_budget_allocator`**：基于最大余额法（Hamilton Method）对全局槽位执行守恒整数分配，并借助 SQLite WAL + 乐观锁版本号提交变更。
2. **`mutex_overlap_auditor`**：基于半开区间 `[low, high)` 校验互斥域槽位冲突，按显式优先级元组执行与输入顺序无关的冲突裁决。
3. **`holdout_cohort_vault`**：隔离长期留出对照组（Holdout）槽位与用户分桶，基于槽位摘要、熔断摘要与策略配置哈希自动失效陈旧路由缓存。
4. **`unsub_guardrail_agg`**：按评测截断时刻过滤未来退订/投诉穿越事件，采用 Welford 单趟在线归约计算推送疲劳度方差，并对零曝光/零退订/零点击分组提供安全状态码与 Wilson 区间。
5. **`tripwire_evaluator`**：执行双比例单侧上尾 Z 检验与最小样本门槛核验，判定实验是否触及退订率或投诉率熔断线。
6. **`traffic_freeze_switch`**：维护熔断止损状态机，冻结越界实验、回收流量槽位回退基线策略并落盘止损工单。
7. **`push_exp_journal`**：跨模块核验 `allocated + holdout + free == total_slots` 槽位守恒、零重叠与缓存摘要一致性，并原子导出 JSON 治理台账。
8. **`late_alert_intake`（迟到告警补录入口 M8）**：接收熔断系统迟到的告警补录，按「告警引用排槽版本 × 现行排槽版本与槽段身份」裁定**立即止损**或**保留流量待复核**；以 `alert_id` 幂等去重，重试不重复回收槽位、不新增处置记录；旧版告警只入复核队列，绝不撤掉新版已生效槽位；止损后联动缓存失效与用户路由回退基线，并产出可复核的处置台账与路由核验。

## 快速运行（Python 3.11 纯标准库）

无需安装任何第三方依赖，在项目根目录即可直接执行：

```bash
# 运行完整单元测试（覆盖 7 个独立模块与端到端链路）
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 运行正常与越界熔断全流程演示
PYTHONPATH=src python3 -m push_ab_governor.cli demo

# 运行退化与边界场景核验（未来穿越、大偏移常量方差、零样本、小数预算守恒）
PYTHONPATH=src python3 -m push_ab_governor.cli degraded

# 启动本地 HTTP API 服务（默认监听 0.0.0.0:8000）
PYTHONPATH=src python3 -m push_ab_governor.api --host 0.0.0.0 --port 8000
```

## CLI 子命令

- `python3 -m push_ab_governor.cli demo`：加载初始槽位方案、运行互斥核验与退订越界熔断并输出对账台账 JSON。
- `python3 -m push_ab_governor.cli degraded`：运行四类退化边界样例并输出诊断报告 JSON。
- `python3 -m push_ab_governor.cli allocate --plan sample_data/initial_slot_plan.json`：按权重执行最大余额法槽位分配。
- `python3 -m push_ab_governor.cli evaluate --stream sample_data/breach_guardrail_stream.json --cutoff 1733300000`：聚合护栏事件并执行熔断统计检验。
- `python3 -m push_ab_governor.cli journal --db-path /tmp/push_governor.db --export /tmp/journal.json`：对当前治理库执行守恒对账并原子导出 JSON。
- `python3 -m push_ab_governor.cli backfill-alerts --alerts sample_data/late_alerts.json --db-path /tmp/push_governor.db --plan sample_data/initial_slot_plan.json`：从熔断补录入口批量接收迟到告警，输出版本裁定、幂等回放与复核队列 JSON。
- `PYTHONPATH=src python3 scripts/verify_late_alert_backfill.py`：跑通「现行告警止损 → 重试幂等 → 换版旧告警待复核 → 复核确认/驳回」全叙事并输出 15 项不变量核验报告。

## HTTP API 端点

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/healthz` | 服务与 SQLite WAL 存储健康检查 |
| `GET` | `/routes` | 返回全部已注册路由与契约说明 |
| `POST` | `/api/v1/slots/allocate` | 提交权重方案并执行守恒分配与乐观锁落盘 |
| `POST` | `/api/v1/mutex/audit` | 校验槽位区间重叠并按显式优先级裁决 |
| `POST` | `/api/v1/holdout/route` | 查询用户分桶与 Holdout 保护结果（带缓存失效校验） |
| `POST` | `/api/v1/guardrails/aggregate` | 聚合防穿越退订/投诉指标与 Welford 统计量 |
| `POST` | `/api/v1/tripwire/evaluate` | 对聚合指标执行熔断统计检验 |
| `POST` | `/api/v1/freeze/execute` | 触发熔断开关冻结实验并回收槽位 |
| `POST` | `/api/v1/alerts/late-backfill` | 熔断补录入口：接收迟到告警并按版本关系裁定止损/待复核（兼容 `/api/v1/freeze/alert-backfill`、`/api/v1/alerts/backfill`、`/api/v1/late-alerts` 等别名） |
| `GET` | `/api/v1/alerts/dispositions` | 查询可复核的迟到告警处置记录（可带 `alert_id`、`domain_id`） |
| `GET` | `/api/v1/alerts/review-queue` | 查询版本已换版、保留流量待人工复核的告警队列 |
| `POST` | `/api/v1/alerts/review/resolve` | 复核闭环：`CONFIRM_STOP_LOSS` 对现行版本落地止损，或 `DISMISS` 驳回 |
| `GET` | `/api/v1/journal/reconcile` | 生成并核验跨模块槽位守恒治理台账 |

### 迟到告警补录裁定契约（M8）

- 每条告警必须携带稳定 `alert_id` 与它生成时依据的排槽版本（`plan_version`，兼容 `alert_plan_version`/`slot_plan_version`/`schedule_version` 等别名）。
- 裁定矩阵：

  | 告警版本与现行排槽关系 | 裁定 | 槽位/路由动作 | 处置码 |
  |---|---|---|---|
  | `alert_version == current_plan_version` | 立即止损 | M6 冻结 + M1 回收该实验现行槽位，缓存摘要变更并清理，带宽用户路由回退 `baseline_strategy` | `STOP_LOSS_EXECUTED` |
  | `alert_version < current` 且告警引用的半开槽段与现行 `ACTIVE` 槽段完全一致（版本号仅因其他实验回收/等价重排前进） | 立即止损 | 同上，回收的正是告警所指的仍在线槽段 | `STOP_LOSS_EXECUTED`（关系码 `..._SAME_LIVE_SLOTS`） |
  | `alert_version < current` 且槽段已迁移/实验已换版/无法核验 | 保留流量待复核 | **不调用回收**，写入 `alert_dispositions` 与复核队列，新版槽位保持 `ACTIVE`；复核可确认对现行版本止损或驳回 | `PENDING_REVIEW_VERSION_SUPERSEDED` |
  | `alert_version > current` | 拒绝 | 409 `ALERT_VERSION_CONFLICT`，不落记录 | — |

- 幂等：`(domain_id, alert_id)` 唯一约束 + 处置表预读；同告警重试直接回放原处置（`duplicate=true`），不再次回收、不新增处置/审计记录。
- 每条处置持久化完整裁定理由、版本关系、工单 ID、回收槽数与路由核验结果（`routing_check.all_routed_to_baseline`），可经 `GET /api/v1/alerts/dispositions` 与 `alert_review_actions` 审计 trail 复核。

## Docker 运行

```bash
docker compose up --build
# 宿主端口映射到 18217 -> 容器 8000
curl -s http://127.0.0.1:18217/healthz
```

详细技术契约与不变量见 [docs/SPEC.md](docs/SPEC.md)。
