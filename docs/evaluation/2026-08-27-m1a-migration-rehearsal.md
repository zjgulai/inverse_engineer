# M1-A 0015 → 0018 本地隔离 Migration 演练

日期：2026-08-27

状态：`PARTIAL_LOCAL_VERIFICATION`（不是 Acceptance）

范围：在可丢弃的本地 PostgreSQL 16 + pgvector 0.8.1 环境验证
`0015_runtime_integrity_replay → 0018_m1a_worker_execution`。本文件不接受完整
M1-A、Integration、CI、Deployment、Live 或 production migration。

## 结论

- 同一随机 `_test` child database 从已 stamp 的 0015 一次升级到 0018，既有
  tenant 事实保留，最终 stamp、0016/0017/0018 代表性 catalog 与
  `alembic check` 通过。
- schema、ACL、trigger、负例、逐版本 upgrade/downgrade 与 Task 3 replay 共
  `125 passed`。
- Worker model replay、budget binding 与 delivery 共 `13 passed`。
- 扩展的 Ledger/Dossier/Worker/Adjudication PostgreSQL 矩阵收集 `240` 项，但
  未通过：首个可稳定复现失败是 Red Team fixture 缺少 canonical Opportunity
  dependency edge，Ledger 正确返回 `LEDGER_BINDING_INVALID`。该 Root A fixture
  缺口不属于 migration DDL 修复范围，因此本轮停止扩展矩阵，不升级状态。

## Target 与隔离

- Docker Compose project：`ie-m1a-migration-20260827`。
- Container：`ie-m1a-migration-20260827-pg`。
- Network：`ie-m1a-migration-20260827-net`，不加入任何既有 project network。
- Volume：`ie-m1a-migration-20260827-pgdata`。
- Endpoint：仅 `127.0.0.1:55433`。
- Base database/role：`gtm_agent_test`；role 为 `NOSUPERUSER`，只为测试 harness
  保留 `CREATEDB`、`CREATEROLE`、显式 `SET ROLE gtm_agent_app` 和
  `pg_signal_backend` cleanup 权限。
- `pg_signal_backend` 仅用于本地随机 child DB 的 `DROP DATABASE ... WITH
  (FORCE)` teardown；它不是 production migrator 建议或验收证据。
- 没有 worker、Redis、Object Storage、Feishu、model、connector 或外部网络调用。

启动前 Docker daemon 为 stopped。启动后冻结的邻居 baseline 为：13 个既有
container 全部 stopped、6 个 network、8 个 volume、3 个 Compose project 全部
exited。销毁本轮 project 后，container ID/state、network ID、volume 名和 Compose
project 清单与 baseline 完全一致；`55433` 释放，Docker Desktop 再次停止。

## Fresh 验证

| 验证 | 结果 | 边界 |
| --- | --- | --- |
| `alembic heads/history` | 单 head `0018_m1a_worker_execution`；0015→0016→0017→0018 | code-only |
| Offline schema contract | `57 passed, 52 deselected` | 不连接 DB |
| Whole-chain 0015→head | `1 passed` | tenant 事实、stamp、catalog、`alembic check` |
| Schema/ACL/negative/Task3 | `125 passed` | disposable PostgreSQL |
| Worker replay/budget/delivery | `13 passed` | disposable PostgreSQL；无真实 provider |
| Extended DB matrix | `FAIL / interrupted`；240 collected | Root A dependency fixture 未闭合 |
| Ruff | 通过 | 两个本轮修改文件 |
| mypy | 通过 | `app/db/models/research.py` |
| `git diff --check` | 通过 | 当前 tracked diff |

## 发现与最小修正

1. 新增 whole-chain regression：
   `test_postgresql_0015_to_head_preserves_baseline_fact_and_catalog`。
2. 首次 `alembic check` 发现 `budget_reservations` 两个 UniqueConstraint 的 ORM
   名称与 0018 migration 已创建名称不一致。只在 ORM metadata 补齐 canonical
   constraint name；数据库约束列与语义未改变。
3. Disposable harness 必须把 `vector`/`pg_trgm` 放入 `template1`，否则
   non-superuser role 创建的随机 child DB 无法在 0002 创建 vector extension。
4. PostgreSQL 16 role membership 必须显式允许测试 owner `SET ROLE
   gtm_agent_app`；这只支持 ACL 测试，不代表 production 身份验收。

## Source identity

| 文件 | SHA-256 |
| --- | --- |
| `app/db/models/research.py` | `671b663884089e54a5341e313f1006a556ee6b159bb07f5b2689df16397d1eed` |
| `tests/integration/db/test_m1a_worker_execution_integrity_schema.py` | `666057f292d7de686496b268b5764830ec7d51a47666f76e94ab25e13458fc05` |
| `migrations/versions/0016_m1a_evidence_integrity.py` | `294b20163a032674361c41dc2aa58b00a1095175237da61af92332d791951ff0` |
| `migrations/versions/0017_m1a_dossier_integrity.py` | `e86f704f4f2dcbeefc3fabecd957b2318728d0138043fcecd611686e0962979b` |
| `migrations/versions/0018_m1a_worker_execution_integrity.py` | `f1ff7221368a2be7019ff7c10e3cbfa994888819a1caa87a58abcd25a499746f` |

当前 working tree 仍是既有 M1-A dirty checkout；上述 hashes 绑定本轮实际被测
文件，不能用 baseline commit `5d1b0ff` 单独代替。

## 未接受边界与下一门禁

- 0018 仍未部署，canonical accepted migration boundary 仍是 0015。
- 完整 Root A dependency fixture/finalizer PostgreSQL matrix 尚未绿色。
- 没有共享 staging/production data preflight、worker drain、lock-wait rehearsal、
  physical backup/restore、RPO/RTO、CI receipt、deployment identity 或 rollback drill。
- production 和任何含业务事实的数据库仍禁止 Alembic downgrade；只允许已批准
  的 forward-fix 或升级前物理快照恢复。
- 未 commit、push 或 deploy。
