# 数据层

## 职责

保存身份、权限、Source lineage、Evidence、Claim、运行时状态、预算和报告事实，并为幂等、lease、fence、审计与可回放提供唯一权威。

## 存储角色

| 存储 | 允许职责 | 禁止职责 |
|---|---|---|
| PostgreSQL | Task、权限、Evidence、Claim、Report、Budget、Gate、Case、Lesson、Release 的事实源 | 不允许由缓存或消息反向覆盖事实 |
| Object Storage | 不可变 Artifact/Report blob 与完整性校验 | 不单独决定业务状态或发布状态 |
| Redis | retrieval ID/rank cache、Celery broker 等可丢弃辅助 | 不保存 Evidence 正文、locator、ACL 或业务状态 |
| Celery message/header | 传 `stage_run_id`/`work_item_id` 与 trace/correlation context | 不复制 tenant、outbox id、正文或成为幂等事实 |

## 当前模型族

- Identity/ACL：`app/db/models/identity.py`。
- Source/Evidence/Claim：`app/db/models/evidence.py`。
- Session/Task/Stage/Outbox：`app/db/models/runtime.py`。
- Research contract/approval/budget/work/dossier：`app/db/models/research.py`。
- Migration：`migrations/versions/`。

## 不变量

- 应用连接强制使用受限 role；migration 使用独立 URL/identity。
- ACL snapshot run/entry 是 append-only Evidence；成功 fingerprint 由 PostgreSQL 对排序 allowed IDs 计算。
- Retrieval 必须持有 persisted succeeded snapshot 与 current epoch，tenant/ACL/status/current revision/model/dimension 过滤先于 `LIMIT`。
- task/stage/work/outbox 的 lease 与 retry 时间使用 PostgreSQL `statement_timestamp()`。
- Logical outbox、worker attempt 与 terminal convergence 受 DB constraint 和 transaction 约束。
- Budget 绑定 exact approved contract revision；Decimal 输入必须能精确表示。

## Schema 状态

- 已接受的 canonical migration boundary 仍是 `0015_runtime_integrity_replay`。
- 当前 working tree 出现 `0016`–`0018` 及配套 ledger/dossier/worker 改动，但仍属于 M1-A 待验收范围。
- 代码或 Alembic head 的出现不自动修改 `project-status.json`。
- Reverse Core 的 Case/ArtifactSnapshot/EvidenceUnit/CapabilityGraph 等目标模型属于 M1-B，当前不得提前声明 canonical。

## 风险与缺口

- dirty tree 内 migration head 与已验收 0015 边界存在阶段性差异，需要 M1-A clean-install/upgrade 验证。
- 尚无 canonical Reverse Core schema。
- 未来文档路径迁移涉及 Evidence path/hash，必须原子更新 ledger 与生成视图。

## 验收要求

数据层重大变更必须覆盖空库升级、`0015 → head`、exact ACL、app/migrator role、constraint negative cases、transaction rollback 和 replay/hash 验证；未执行的生产身份、备份恢复与多节点故障保持 `NOT_EVALUATED`。
