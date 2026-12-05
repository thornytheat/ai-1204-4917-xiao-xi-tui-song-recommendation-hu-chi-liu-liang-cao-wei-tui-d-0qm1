# 迟到熔断告警补录入口（M8 `late_alert_intake`）

> 对应需求：从熔断补录入口接收迟到告警，交出可复核的止损处置结果；依据告警版本与现行排槽的关系裁定立即止损或保留流量待复核；同一告警重试不重复回收槽位、不新增处置记录；迟到旧版告警不撤新版已生效槽位；止损落地后相关实验用户路由不再命中旧去向。

## 1. 入口

| 表面 | 入口 |
| --- | --- |
| HTTP 主入口 | `POST /api/v1/alerts/late-backfill` |
| HTTP 兼容别名 | `POST /api/v1/alerts/backfill`、`POST /api/v1/alerts/ingest`、`POST /api/v1/alerts`、`POST /api/v1/late-alerts`、`POST /api/v1/late-alert/backfill`、`POST /api/v1/freeze/backfill`、`POST /api/v1/freeze/backfill-alert`、`POST /api/v1/freeze/alert-backfill`、`POST /api/v1/freeze/late-alert`、`POST /api/v1/freeze/late-alerts`、`POST /api/v1/circuit-breaker/late-alert`、`POST /api/v1/breaker/backfill` |
| 处置查询 | `GET /api/v1/alerts/dispositions?domain_id=&alert_id=`、`GET /api/v1/alerts/{alert_id}` |
| 复核队列 | `GET /api/v1/alerts/review-queue?domain_id=`（别名 `/api/v1/alerts/reviews`） |
| 复核动作 trail | `GET /api/v1/alerts/review-actions?domain_id=&alert_id=` |
| 复核闭环 | `POST /api/v1/alerts/review/resolve`（别名 `/api/v1/alerts/review/action`） |
| CLI | `python3 -m push_ab_governor.cli backfill-alerts --alerts sample_data/late_alerts.json --db-path <db> [--plan <plan.json>]` |
| 服务门面 | `push_ab_governor.late_alert_intake.LateAlertIntakeService`（别名包 `push_ab_governor.late_alert_backfill.LateAlertBackfillService`） |
| 叙事核验 | `PYTHONPATH=src python3 scripts/verify_late_alert_backfill.py` |

请求体可以是单条告警对象，或批次 `{"domain_id": "...", "alerts": [...]}`（也接受 `items`/`late_alerts`/裸 JSON 数组）。

## 2. 告警载荷契约

必填：`alert_id`（稳定幂等键；兼容 `alert_uid`/`id`/`dedup_key`/`event_id`）、`experiment_id`（兼容 `exp_id`）、排槽版本 `plan_version`（兼容 `alert_plan_version`/`slot_plan_version`/`schedule_version`/`alert_version`）。`domain_id` 缺省时取应用策略域或服务构造默认域。

可选：`alert_ts`/`occurred_at`、`severity`、`reason_code`、`trigger_metric`、`z_score`、`p_value`、`source`、`fallback_strategy`、`force_override`，以及内嵌 `decision`（M5 `TripwireDecision` 形态，用于透传统计字段）。

```json
{
  "alert_id": "LATE-ALT-20261205-0001",
  "domain_id": "push_global_mutex_v1",
  "experiment_id": "exp_silent_winback_aggressive",
  "plan_version": 1,
  "alert_ts": 1733300123.5,
  "severity": "HIGH",
  "reason_code": "UNSUB_HARD_CAP_BREACH",
  "trigger_metric": "unsub_rate",
  "z_score": 4.87,
  "p_value": 0.00000056,
  "source": "tripwire_late_backfill"
}
```

## 3. 版本关系裁定矩阵

裁定同时使用版本号与 `slot_plan_revisions` 中的历史槽段身份（半开区间 `[low, high)` 与状态）：

| 关系码 `version_relation` | 条件 | 处置码 `disposition` | 系统动作 |
| --- | --- | --- | --- |
| `ALERT_VERSION_MATCHES_CURRENT_SCHEDULE` | `alert_plan_version == current_plan_version` | `STOP_LOSS_EXECUTED` | M6 `execute_freeze` → M1 回收该实验现行 ACTIVE 槽位、`plan_version` 前进、写 `freeze_switches`/`freeze_audit_log`、签发 `SLT-...` 工单；清理失配路由缓存并探针核验回退 |
| `ALERT_VERSION_BEHIND_CURRENT_SAME_LIVE_SLOTS` | `alert_version < current`，但告警版本记录的该实验槽段与现行 ACTIVE 槽段坐标完全一致（版本前进由其他实验回收或等价重排引起） | `STOP_LOSS_EXECUTED` | 同上；回收的恰是告警所指仍在线的槽段 |
| `ALERT_VERSION_BEHIND_CURRENT_SCHEDULE` | `alert_version < current` 且槽段坐标变化、实验换版/退役，或历史无法核验 | `PENDING_REVIEW_VERSION_SUPERSEDED` | **零回收、零冻结**；写处置与 `alert_review_actions(CREATED)`，进入复核队列；现行新版槽位保持 `ACTIVE` |
| `ALERT_VERSION_AHEAD_OF_CURRENT_SCHEDULE` | `alert_version > current` | HTTP 409 `ALERT_VERSION_CONFLICT` | 拒绝且不落任何记录 |

为什么不能「一律按现行实验回收」：`commit_plan` 会整体重写 `slot_allocations`，换版后同一 `experiment_id`（或新 `*_v2` 实验）可能占据新槽段且仍在观察；按实验 ID 盲回收会撤掉新版流量。为什么也不能「全部拒收」：版本一致或槽段未变的告警对应的伤害仍在现行流量上，必须立即止损。中间路径是「旧版换版告警入队待复核 + 复核授权后对现行版本止损」。

## 4. 幂等与台账

- `late_alerts`：每个 `(domain_id, alert_id)` 一行不可变入账（原始信封 JSON + 接收时间）。
- `alert_dispositions`：每个告警恰好一条处置（`UNIQUE(domain_id, alert_id)`），含裁定码、关系码、双版本号、工单、回收数、新计划版本、复核 ID/状态、理由、`routing_check` 与完整结果 JSON。
- 重试命中既有处置：返回原处置的回放副本（`duplicate=true`、`idempotent_replay=true`），响应中 `ticket_id` 等与首次一致；不调用冻结引擎、不新增任何表记录。并发同键由唯一约束 + `IntegrityError` 竞态重读兜底。
- `alert_review_actions`：记录 `CREATED`/`CONFIRM_STOP_LOSS`/`DISMISS` 及复核人、备注、工单。

## 5. 止损后的路由收敛

止损处置返回前，服务以最新快照与 `freeze_digest`：

1. 调用 `HoldoutCohortVaultService.purge_stale_cache` 删除摘要失配的 `routing_cache_entries`；
2. 用与路由相同的 SHA-256 分桶盐，在被回收槽段 `[low, high)` 内确定性发现探针用户并重新路由；
3. 结果写入 `routing_check`：`{checked, band, baseline_strategy, probed_users, all_routed_to_baseline, distinct_targets, probes:[{user_id,bucket_id,assigned_target,...}]}`。

M3 路由本身对 `FROZEN/COOLDOWN/ROLLED_BACK` 实验跳过其 ACTIVE 槽段并回退 `holdout_policies.baseline_strategy`，缓存键绑定 `plan_digest + freeze_digest`，因此止损后旧去向不可能继续命中（已缓存条目也会因摘要变化失效重算）。

## 6. 复核闭环

```bash
# 队列
curl -s "http://127.0.0.1:8000/api/v1/alerts/review-queue?domain_id=push_global_mutex_v1"

# 复核确认：对现行（新版）槽段执行止损（force 授权）
curl -s -X POST http://127.0.0.1:8000/api/v1/alerts/review/resolve \
  -H 'Content-Type: application/json' \
  -d '{"alert_id":"LATE-2","domain_id":"push_global_mutex_v1","decision":"CONFIRM_STOP_LOSS","reviewer":"oncall_7","note":"新版仍有同样伤害"}'

# 或驳回（保留流量）
curl -s -X POST http://127.0.0.1:8000/api/v1/alerts/review/resolve \
  -H 'Content-Type: application/json' \
  -d '{"alert_id":"LATE-2","domain_id":"push_global_mutex_v1","decision":"DISMISS","reviewer":"oncall_2","note":"旧版本实验已下线"}'
```

`decision` 接受 `CONFIRM_STOP_LOSS`/`CONFIRM`/`STOP_LOSS`/`APPROVE` 与 `DISMISS`/`REJECT`/`IGNORE`/`CLOSE`。已终结的复核项再次 resolve 返回 400 `LATE_ALERT_INVALID`。

## 7. 结果响应示例（现行告警）

```json
{
  "alert_id": "LIVE-1",
  "domain_id": "push_global_mutex_v1",
  "experiment_id": "exp_silent_winback_aggressive",
  "disposition": "STOP_LOSS_EXECUTED",
  "status": "STOP_LOSS_EXECUTED",
  "outcome": "STOP_LOSS_EXECUTED",
  "action": "FREEZE_EXPERIMENT_AND_RECLAIM_CURRENT_SLOTS",
  "version_relation": "ALERT_VERSION_MATCHES_CURRENT_SCHEDULE",
  "alert_plan_version": 1,
  "current_plan_version": 1,
  "duplicate": false,
  "idempotent_replay": false,
  "ticket_id": "SLT-exp_silent_winback_aggressive-001-b00f8848efb7",
  "reclaimed_slots": 2167,
  "new_plan_version": 2,
  "freeze_version": 1,
  "review_id": null,
  "needs_manual_review": false,
  "stop_loss_executed": true,
  "routing_check": {"checked": true, "all_routed_to_baseline": true, "distinct_targets": ["baseline_digest_push"], "probed_users": 5}
}
```

旧版换版告警的响应中 `disposition` 为 `PENDING_REVIEW_VERSION_SUPERSEDED`、`review_id` 非空、`reclaimed_slots=0`、`ticket_id=null`，`rationale` 给出双版本号与槽段坐标对比，可供值班与审计直接复核。

## 8. 测试与核验

- 回归：`.venv/bin/python -m pytest -q`（新增 `tests/test_late_alert_intake.py` 共 17 个用例，覆盖服务裁定、幂等、换版保护、复核闭环、路由收敛、HTTP 别名/错误码、CLI 台账）。
- 叙事核验：`PYTHONPATH=src python3 scripts/verify_late_alert_backfill.py`，15 项不变量全部 PASS 并输出完整 JSON 报告。
