---
name: incident-and-rollback-runbook
description: GTM Agent 事故响应与回滚操作手册，涵盖禁用 Deep Research、停止 Celery dispatch、撤销 grants、轮换凭据、审计保留与 postmortem。当发生安全事故、预算超限、模型中断或数据质量事件时使用。
---

# Incident and Rollback Runbook

## 紧急禁用 Deep Research

1. **立即操作**: 将 `research_tasks` 表中对应 tenant 的行状态冻结为 `CANCELLED`，写入 audit 记录（新事件携带本次事故的 `correlation_id`）。
2. **切断新请求**: 代码中没有 Deep Research task kind 的 feature flag。真实开关是预算配置 fail-closed：从 `.env` 移除 `DEEP_RESEARCH_MAX_COST_USD` 与 `DEEP_RESEARCH_MAX_WALL_MINUTES`（两项必须同时缺失才禁用；只删一项服务拒绝启动），然后重启应用进程使新 settings 生效。
3. **确认**: 验证无新的 `QUEUED`/`RUNNING` 状态 Deep Research task 在 60 秒内出现。

## 停止新 Celery Dispatch

1. 代码中不存在 `celery_dispatch_enabled` 之类的 dispatch flag。真实的停止方式是通过进程监管（systemd/supervisor）停止 Celery worker 进程：dispatch 与 outbox publisher 只在 worker 内运行，worker 停止即停止新 dispatch。
2. 等待当前 inflight worker 完成或由 `CELERY_STAGE_SOFT_TIME_LIMIT_SECONDS`/`CELERY_STAGE_HARD_TIME_LIMIT_SECONDS` 终止。
3. stage/work 的 lease liveness、publisher claim 与 retry 到期都以 PostgreSQL `statement_timestamp()` 为 fence；worker 停止后 lease 到期的行由 recovery reconciler 重新变为可执行，不会丢行。
4. composition 注册是 fail-closed 的：部署 composition 未显式注册的 task 名（含 `gtm.invalidate_knowledge`、卡片渲染 consumer）publisher 会拒绝发送，不会静默丢弃。

## 允许原子阶段 Settle

- 不强制 kill 正在运行的 stage worker。
- 允许当前 stage 运行到终态（succeeded/failed/timeout）。
- worker 终态与同 attempt worker-run 终态在同一 PostgreSQL 事务收敛；未完成 stage 由 reconciler 按 DB 时钟的 lease/retry fence 处理。

## 撤销 Report Grants 与令牌

1. Grant 撤销没有应用层 API；真实手段是 DB owner/admin 角色直接执行（不得使用应用角色 `gtm_agent_app`）：

   ```sql
   UPDATE report_grants SET revoked_at = statement_timestamp()
   WHERE tenant_key = '<tenant>' AND report_id = '<report_uuid>';
   ```

   读路径在每次请求事务内重新核对 `revoked_at` 与 ACL epoch，因此撤销立即生效；手工 UPDATE 绕过了应用审计，必须在事故记录（hash-chain audit 之外）补记操作者、时间与原因。
2. 立即拒绝的第二杠杆是推进 `principal_acl_epochs` epoch；epoch 变化使既有 grant（`acl_epoch_at_issue` 不匹配）与后续授权全部 fail closed。
3. 单个令牌的即时撤销走应用服务 `DatabaseReportAccessService.revoke()`（按 raw token 定位 digest 后置 `revoked_at`；库中只存 HMAC digest，无 raw token 可枚举）。
4. 确认：metadata 路由 `GET /reports/{report_id}/versions/{report_version}/metadata` 与内容路由 `GET /reports/{report_id}/versions/{report_version}`（仅当认证 bridge 挂载时存在）对被撤销对象返回 404。
5. 区分两类事件：ACL 撤销/forbidden/deleted 使内容访问立即失败；内容变旧（content/revision/locator change）走 staleness，内容在 ACL 仍允许时保留可读并显示 stale 标注。历史 HTML/版本行不被修改。

## 轮换泄露凭据

| 凭据类型 | 操作 |
|---|---|
| Feishu App Secret | 在 Feishu 开放平台重新生成，更新 config |
| 模型 API Key | 在模型提供商重新生成，更新 config |
| 对象存储 Access Key | 在 S3 兼容存储重新生成，更新 config |
| 报告 Token Secret | 轮换 `REPORT_TOKEN_ACTIVE_KEY_ID` 到新 key 并重启：新签发只用新 key。旧 pepper 保留在 `REPORT_TOKEN_PEPPERS` 时旧 token 在其 TTL 内仍可验证；需要立即作废旧 token 时（事故裁决）从 keyring 移除旧 pepper 或对单个 token 调用 `DatabaseReportAccessService.revoke()` |
| Redis 密码 | 轮换密码，更新 config |

轮换后重启所有 worker 以加载新凭据。

## 保留 Audit 记录

- **绝对不删除** audit_events 表中的任何行。`audit_events` 是 per-tenant 序列 + `event_hash` 链式 append-only，无法也不得改写历史行；不存在 `incident` 标记列。
- 事故期间产生的新 audit 事件统一携带本次事故的 `correlation_id`。
- 事故结束后用 `correlation_id` 跨表关联受影响事实：`audit_events`、`outbox_events`、`research_tasks`、`report_version_state_events`、`session_decisions`。仓库中没有名为 `CorrelationReport` 的组件；关联查询需要自行按 `correlation_id` 执行。

## 从 PostgreSQL 恢复

1. **停止所有 writer**: 代码中不存在 write_lock flag；真实手段是停止应用与 Celery worker 进程（进程监管）。
2. **验证数据库完整性**: 确认 `pg_stat_activity` 无应用连接残留、无非终态且 lease 仍存活的 `task_stage_runs` 行。
3. **备份**: 本机 `pg_dump` 不可用；用 asyncpg 做逻辑清单备份（表行数 + 关键坐标，样例见 `.audit/dev-pre-0019.sql`）后再动库。
4. **回滚有问题的数据**: report lineage（manifest/claims/evidence/state events）、Claim/Evidence、audit 与 outbox 均为 append-only，禁止按行改写或"恢复到事故前快照"。恢复语义只有两种：通过新增 state event / staleness 传播前向修正，或整库备份还原到全新数据库后切换连接串。
5. **重新启用**: 确认 gates 通过后按顺序重启 worker 与应用，逐步恢复 dispatch。

## 0019 Report Migration 回滚边界

`migrations/versions/0019_m1a_report_integrity.py` 的 `downgrade()` 有两道拒绝门：

1. 非 `_test` 结尾的数据库名直接拒绝（生产库不可 downgrade 0019）。
2. 四张新 lineage 表（`report_version_manifests` / `report_version_claims` / `report_version_evidence` / `report_version_state_events`）任一非空时拒绝：`0019 report lineage facts are nonempty; forward fix is required`。

因此 0019 的生产回滚语义是 **forward fix（追加纠正 migration）**，不是 downgrade。四张表对应用角色只有 SELECT/INSERT 权限且带 append-only 触发器。迁移前用 asyncpg 逻辑清单备份（样例 `.audit/dev-pre-0019.sql`）；迁移演练用一次性 `_test` 库回放。本机没有 `createdb`/`psql`/`pg_dump`，一次性数据库经 asyncpg 创建（R 系列 integration 测试即按此配方回放 0001→`0019_m1a_report_integrity`）：

```bash
rtk .venv/bin/python - <<'PY'
import asyncio, asyncpg
async def main():
    conn = await asyncpg.connect("postgresql://<user>:<pass>@127.0.0.1:55433/postgres")
    await conn.execute("CREATE DATABASE gtm_agent_replay_test")
    await conn.close()
asyncio.run(main())
PY
ALEMBIC_DATABASE_URL="postgresql+asyncpg://<user>:<pass>@127.0.0.1:55433/gtm_agent_replay_test" \
  rtk .venv/bin/python -m alembic upgrade head
ALEMBIC_DATABASE_URL="postgresql+asyncpg://<user>:<pass>@127.0.0.1:55433/gtm_agent_replay_test" \
  rtk .venv/bin/python -m alembic check
```

（R 系列 integration 测试即按此配方对一次性数据库回放 0001→`0019_m1a_report_integrity`。）

## Report Staleness Consumer

- 部署 composition 必须注册 `gtm.invalidate_knowledge`；未注册时 publisher fail closed，不发送未知 task。
- consumer 路径：Source 事件 → `outbox_events` → `gtm.invalidate_knowledge` → `DatabaseStalenessService.propagate_from_source` 在单事务内完成：锁定 outbox 事件并校验 payload/cause/correlation，定位 `report_version_evidence` 命中的精确版本，按需失效 `claim_evidence`、推进 Claim/Report 聚合、追加 `report_version_state_events`、hash-chain audit 与下游 invalidation outbox。`report_versions` 历史行永不改写。
- 幂等：同一 outbox 事件重复投递只产生一条 state event（idempotency key 冲突 do-nothing）。
- 运维排查入口：`report_version_state_events`（state/reason_code）、被失效的 `claim_evidence`、下游 outbox 事件。superseded 只会在后续 validated 版本发布并引用旧版本后出现。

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
