---
name: incident-and-rollback-runbook
description: GTM Agent 事故响应与回滚操作手册，涵盖禁用 Deep Research、停止 Celery dispatch、撤销 grants、轮换凭据、审计保留与 postmortem。当发生安全事故、预算超限、模型中断或数据质量事件时使用。
---

# Incident and Rollback Runbook

## 紧急禁用 Deep Research

1. **立即操作**: 将 `research_tasks` 表中对应 tenant 的行状态冻结为 `CANCELLED`，写入 audit 记录。
2. **切断新请求**: 通过 feature flag / config toggle 禁用 Deep Research task kind 的创建入口。
3. **确认**: 验证无新的 `QUEUED`/`RUNNING` 状态 Deep Research task 在 60 秒内出现。

## 停止新 Celery Dispatch

1. 设置 runtime flag `celery_dispatch_enabled = false`。
2. 等待当前 inflight worker 完成或由 soft/hard time limit 终止。
3. 禁止新的 `apply_async` 调用；Publisher 在 dispatch 前检查 flag。

## 允许原子阶段 Settle

- 不强制 kill 正在运行的 stage worker。
- 允许当前 stage 运行到终态（succeeded/failed/timeout）。
- 新建 recovery reconciler 应检测到 flag 并为未完成 stage 写入 CANCELLED outbox。

## 撤销 Report Grants

1. `UPDATE report_grants SET revoked_at = statement_timestamp()`
2. 确认所有活跃 grant token 在下次 `GET /reports/{report_id}/versions/{version}` 请求中返回 404。
3. 写入 audit 记录，保留 revocation timestamp。

## 轮换泄露凭据

| 凭据类型 | 操作 |
|---|---|
| Feishu App Secret | 在 Feishu 开放平台重新生成，更新 config |
| 模型 API Key | 在模型提供商重新生成，更新 config |
| 对象存储 Access Key | 在 S3 兼容存储重新生成，更新 config |
| 报告 Token Secret | 轮换 HMAC signing key；所有旧 token 立即失效 |
| Redis 密码 | 轮换密码，更新 config |

轮换后重启所有 worker 以加载新凭据。

## 保留 Audit 记录

- **绝对不删除** audit_events 表中的任何行。
- 事故期间的 audit 记录标记 `incident = true` 以方便检索。
- 事故结束后生成 `CorrelationReport` 关联所有受影响的 task_id / report_id / session_id。

## 从 PostgreSQL 恢复

1. **停止所有 writer**: 设置 write_lock flag。
2. **验证数据库完整性**: `SELECT count(*) FROM tasks WHERE state = 'RUNNING' AND …`
3. **回滚有问题的数据**: 根据 audit trail 将受影响的 task / report / stage 恢复到事故发生前快照。
4. **重新启用**: 确认 gates 通过后移除 lock flag，逐步恢复 dispatch。

## 通信模板 — PARTIAL / STALE 不删除证据

```
标题: [GTM Agent] Incident #<id> — <summary>
时间: <incident_start> UTC
影响范围: <affected_tenant_keys / report_ids>
当前状态: Deep Research disabled | Report grants revoked | Celery dispatch halted
用户可见: 已发送的 PARTIAL/STALE 回答不会被撤回。受影响报告显示 "Data incomplete — under review"。
不删除: 所有 evidence / claim / audit 记录保留完整，供 postmortem 分析。
下一步: Incident owner 将在 2 小时内发布恢复时间线。
```

## Postmortem 要求

事故解决后 7 天内完成 postmortem 文档，包含：
- 时间线（发现 → 响应 → 缓解 → 恢复）
- 根因分析（至少 3 个为什么）
- 影响量化（受影响 task/report/user 数量）
- 修复措施（代码 / config / 流程）
- 门禁更新（是否新增 Quality Gate）
