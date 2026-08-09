# Deep Research Task 3 离线验收报告

日期：2026-08-03  
迁移：`0015_runtime_integrity_replay`  
结论：**Task 3 recoverable work-item runtime 的实现、真实本地 PostgreSQL/Redis 回归、migration replay 与分层对抗审计已通过；已知 Critical/Important 清单为零。真实私有化 Feishu、外部 connector、企业模型和生产级 Celery 故障演练未启用，本批次停在 Task 4 之前。**

## 已交付

### PostgreSQL 事实源与执行 fence

- Celery delivery kwargs 只携带 `stage_run_id` 或 `work_item_id`，header 只保留 trace/correlation context；worker 从 PostgreSQL 重载 tenant、task、canonical `correlation_id`、payload hash、attempt 与执行坐标，不接收 `tenant_key`/`outbox_event_id` header、凭据、source body 或 prompt body。
- stage、work item、worker run 与 outbox 都使用 persisted attempt、lease owner、lease generation、lease expiry 和 row lock/CAS；lease liveness、publisher claim/completion、retry availability 与 stage replay due 由 PostgreSQL `statement_timestamp()` 判定。Celery `STARTED`、result backend 或 Redis 状态不参与业务终态判断。
- executor 只能返回 prepared result；业务输出 writer、result hash、当前执行终态、worker-run 终态和后续 outbox 在同一 PostgreSQL 事务提交。fence、deadline 或 parent state 在提交前失效时整笔回滚。
- work item 的 `succeeded`、`failed_final`、`skipped_cancelled` 与同 attempt `research_worker_runs` 同事务收敛；推进新 attempt 前所有旧 attempt worker-run 必须已终止，不留下 terminal/new-attempt work item 对应旧 `running` worker evidence。

### 幂等、outbox 与恢复

- stage/work item identity 由 PostgreSQL unique key 固化；重复 enqueue 返回同一 ID。每个 runtime aggregate/event 只有一条 logical outbox，caller 更换 idempotency key 仍由 `uq_outbox_logical_runtime_dispatch` 拒绝。
- publisher claim、publish attempt、lease generation、dead-letter、cancel marker 与 retry due 都持久化。stage retry 与 live publisher 并发时不会清除或替换 publisher fence，原 generation 仍可 ACK；只有 persisted retry due 后 reconciler 才 rearm。
- maintenance 可恢复 Redis 丢失、已发布但未消费、过期 stage/work lease、retry exhaustion、cancel requested 和 dead-letter stage；replay 在 SQL `LIMIT` 前过滤 terminal、不可执行、未到期 retry 与 DB-live lease，旧历史行不能饥饿 actionable dispatch。PostgreSQL 状态优先于 Celery delivery/result state。
- stage executable policy 只有一份：`QUEUED/RUNNING/VERIFYING` 可执行正常 stage；`AWAITING_APPROVAL` 只允许 `AWAIT_APPROVAL`。repository 的 enqueue/claim/finish 与 outbox rearm 共用该策略。
- 取消采用 cooperative cancellation：waiting work 进入 `SKIPPED_CANCELLED`，live 原子操作可在有效 lease 内结算，崩溃 worker 在 lease expiry 后收敛；取消/终态 parent 不得创建新 stage 或 orphan dispatch。未使用 `terminate=True`。

### Celery composition

- stage、work-item 与 maintenance consumer 必须由 deployment composition 注入 executor 并显式注册；未知 consumer 在 broker publish 前 fail closed。
- `acks_late=True`、`task_reject_on_worker_lost=True`、`worker_prefetch_multiplier=1`、`task_track_started=True` 与 bounded full-jitter retry 已固化，但它们只增强 delivery，不替代 PostgreSQL 幂等。
- 本地测试使用真实 Redis 与非 eager embedded `solo` worker，先发布 work item、清空 Redis 模拟 broker 丢失，再由 maintenance 重建 dispatch；正式 worker 将一次 retryable failure 收敛到第二次成功。

## Migration 与权限门禁

- `0009_recoverable_work_items` 建立 recoverable runtime schema、lease、consistency constraints、transition triggers 与 app-role column grants。
- `0010_task3_runtime_hardening` 加固 work/stage/outbox fence 与 worker-output binding。
- `0011_task3_stamp_hardening` 对已存在旧 stamp 重放 work/outbox guards；revision ID 已缩短到 Alembic 默认 `VARCHAR(32)` 可存范围。
- `0012_unique_runtime_dispatch` 在建唯一索引前检查 duplicate logical dispatch；发现重复时保留旧 stamp 和业务行，要求人工处置。
- `0013_task3_guard_replay` 对已 stamp `0012` 但函数、trigger、constraint 或 role grant 漂移的数据库做前向纠正；非法历史行使整次 migration 回滚，不做静默删除。
- `0014_stage_hash_replay` 为已 stamp `0013` 的数据库恢复 canonical SHA-256 result-hash constraint；非法 hash 会保留 `0013` stamp 与原业务行，人工处置后才能继续升级。
- `0015_runtime_integrity_replay` 恢复 work-item SHA-256/global opaque-ID guards、logical dispatch unique index、deferred work/worker pair trigger、outbox DB-clock guard 与五张 runtime 表的 exact app-role ACL。duplicate dispatch、非法 hash/ID、旧 attempt 仍 running 或不一致 pair 会保留 `0014` stamp 与业务行，人工修复后才能升级。
- runtime 连接强制 `SET ROLE gtm_agent_app`；集成测试证明应用角色不能绕过 identity、attempt、terminal、fence、result binding、logical dispatch uniqueness 或 task deadline guards。

## TDD 与对抗审计

初始 Task 3 RED 覆盖 duplicate stage/work、ACK loss、durable output、heartbeat expiry、outbox replay、retry exhaustion、cancel requested、Redis loss 与 Celery/PostgreSQL disagreement。最终对抗审计进一步关闭：

1. Alembic revision ID 超过默认 version column 长度，导致 migration chain 无法落 stamp；缩短 ID 并加入全链长度回归。
2. deadline、cancel、max-attempt 与 terminal-parent 路径可让 work item 已终态但同 attempt worker run 仍为 `running`；改为同事务关闭。
3. 只从空库升级不能修复已 stamp `0010/0012/0013` 的弱函数、缺失 constraint 或 role grant；加入前向 replay migrations、旧 stamp 回放与 app-role 对抗测试。
4. `AWAITING_APPROVAL` 最初完全不能执行 `AWAIT_APPROVAL`；修复后又发现 outbox reconciler 仍复制旧 runnable-state allowlist。真实 RED 证明 retry due 返回 `0`，随后收敛为 repository/reconciler 共用的 stage policy。
5. retryable stage failure 与已 claim 的 publisher 并发时可能误清 fence；受控 happens-before 测试锁定 generation、ACK 与 due rearm。
6. work recovery、stage cancellation 与 outbox publisher 可被应用 fake future 提前回收/抢占，或用 fake past ACK 已物理过期 fence；实现与 fixture 均改为 `statement_timestamp()`，同时覆盖 live/expired 正反例、batch 饥饿与 retry availability。
7. closed-parent 的旧 outbox 断言通过空 stage 子查询反查，属于恒真；改为拒绝前后 logical dispatch/correlation 快照和 orphan left join。
8. raw duplicate 负例只断言通用 `DBAPIError`；现同时锁定 SQLSTATE `23505` 与目标 constraint，避免因无关 guard 失败而假绿。
9. stale stage worker 在 fence CAS 前仍可调用 output writer；现先完成 fenced terminal update，再执行同事务 writer，same-hash stale redelivery 不再触发 writer。
10. `AWAITING_APPROVAL` stage dead-letter 会留下悬空 parent，`QUEUED` work exhaustion 又可能非法转 `PARTIAL`；现分别收敛到 `STALE` 与 `FAILED_FINAL`。
11. replay 先 `LIMIT` 历史 terminal row、再用 Python 跳过会饥饿新 actionable row；现把 aggregate、payload、task/stage policy、retry/lease due 全部下推到 SQL-before-`LIMIT`。
12. runtime stage/work Celery header 曾额外暴露 `tenant_key` 与 `outbox_event_id`；现从空 header 仅注入 trace/correlation context，generic outbox consumer 的 ID reload contract 保持不变。
13. 已 stamp 数据库可缺失 logical-dispatch index、work hash/global-ID guards，app role 还可能保留 `TRUNCATE` 漂移权限；`0015` 先 preflight 再恢复 guards，并 canonicalize exact table/column ACL。
14. work item 与 worker-run deferred pair trigger 最初只看 current attempt，且跨表读取 `NEW.status` 会打断正常 reclaim；现按触发表分支，并拒绝任一 prior attempt 仍 `running`，正常 expired reclaim 正例同步通过。
15. work-item recovery/direct claim 与 stage direct claim 仍可用应用 fake future 提前越过 persisted retry due；现把 `next_retry_at`、`dispatch_ready_at`、replay cutoff 的可执行判断统一绑定 PostgreSQL `statement_timestamp()`，并用真实数据库 RED 证明伪造调用方时间不能提前重试。

分层对抗审计已将上述问题逐项转成 PostgreSQL/runtime regression；最终 fresh 全量、migration replay、app-role、真实 Redis worker、Ruff、mypy 与 schema drift 门禁全部通过，当前无已知未关闭 Critical/Important。

## Fresh 验证

| 验证 | 结果 |
|---|---|
| `rtk .venv/bin/python -m pytest tests/integration/tasks/test_recoverable_stage_machine.py -q` | `45 passed in 10.23s` |
| `rtk .venv/bin/python -m pytest tests/integration/tasks tests/unit/tasks tests/integration/channel/test_research_approval.py -q` | `92 passed in 25.00s` |
| `rtk .venv/bin/python -m pytest tests/integration/tasks/test_task3_migration_replay.py -q` | `15 passed in 13.04s` |
| `rtk .venv/bin/python -m pytest tests/integration/tasks/test_recoverable_stage_machine.py::test_formal_runtime_retries_through_registered_maintenance_and_real_worker -q` | `1 passed in 4.48s` |
| `rtk .venv/bin/python -m pytest -q` | `418 passed, 2 warnings in 42.36s` |
| `rtk .venv/bin/python -m ruff check app tests migrations` | `All checks passed!` |
| `rtk .venv/bin/python -m mypy app` | `Success: no issues found in 109 source files` |
| `rtk .venv/bin/python -m alembic heads` | `0015_runtime_integrity_replay (head)` |
| `rtk env ALEMBIC_DATABASE_URL=... .venv/bin/python -m alembic check` | `No new upgrade operations detected.` |
| `rtk docker compose ps` | PostgreSQL、Redis、MinIO `3/3 healthy` |

两条 warning 均来自既有第三方 `lark_channel` 的 deprecated datetime/event-loop API，不是 Task 3 回归。

## 未覆盖与禁止外推

- 未构造或连接真实私有化 Feishu transport；未验证真实签名/加密、协议 ACK、card delivery retry、scopes、API/account URL 或企业用户权限。
- 未调用真实外部 connector、企业模型、SEC/news/social API；Task 4 尚未开始，因此本验收不证明 Deep Research 能完成真实资料收集或洞察生成。
- embedded `solo` worker 证明真实 Redis delivery、flush 后恢复与 retry 闭环，不等于 prefork child `SIGKILL`、多 worker/multi-node race、生产 broker persistence、network partition 或灾备切换。
- 本地权限测试由 test owner 建连后 `SET ROLE gtm_agent_app`；生产仍需独立 non-superuser LOGIN app role 与 migrator role、凭据轮换和连接池 reset 验收。
- 生产 migration 仍需 maintenance window、停止并 drain 旧 worker、duplicate/invalid-row preflight、备份/恢复演练、锁等待监控和失败 runbook。测试库 downgrade 保护不等于生产 rollback 策略。
- 本结果只证明 Task 3 的本地 recoverable runtime contract，不能表述为生产可用、真实 Feishu 连通、生产 broker 容灾或端到端 GTM 洞察质量完成。

## 官方依据

- [Celery optimizing — late ACK and prefetch](https://docs.celeryq.dev/en/stable/userguide/optimizing.html)
- [Celery testing — embedded worker](https://docs.celeryq.dev/en/main/userguide/testing.html)
- [Celery configuration](https://docs.celeryq.dev/en/stable/userguide/configuration.html)
- [PostgreSQL SELECT / row locking](https://www.postgresql.org/docs/current/sql-select.html)
- [PostgreSQL CREATE FUNCTION](https://www.postgresql.org/docs/current/sql-createfunction.html)
- [PostgreSQL ALTER TABLE](https://www.postgresql.org/docs/16/sql-altertable.html)
- [PostgreSQL REVOKE](https://www.postgresql.org/docs/current/sql-revoke.html)
- [Alembic replaceable objects](https://alembic.sqlalchemy.org/en/latest/cookbook.html#replaceable-objects)
