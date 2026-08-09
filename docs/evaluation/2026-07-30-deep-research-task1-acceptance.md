# Deep Research Task 1 / DR-D1 离线验收报告

日期：2026-07-30  
迁移：`0007_deep_research_runtime`  
结论：**Task 1 离线实现与对抗门禁通过。后续状态：用户已于 2026-07-30 确认 DR-D1 方案 A，Task 2 离线验收亦已通过，见 `2026-07-30-deep-research-task2-acceptance.md`。**

## 已交付边界

- `ResearchContract` 明确建模市场、UTC 时间窗、来源包含/排除、1–8 个子问题、最多 2 轮扩展、停止条件、访问限制、批准人与过期时间。
- canonical JSON/SHA-256 不受 set 插入顺序影响；wire contract frozen，数据库 revision 从 INSERT 起禁止 UPDATE/DELETE。
- Deep Research 缺少管理员 cost/wall 任一配置时保持 disabled；单任务合同只能收窄管理员上限。
- cost 使用 `Decimal`，事务前验证能否被 `NUMERIC(24,12)` 精确表示，不允许依赖 PostgreSQL 静默舍入。
- `PostgresBudgetStore` 使用独立 `AsyncSession`/事务与 budget row lock，支持 reserve/settle 幂等、冲突拒绝、cost/source 双重上限。
- `0007` 新增 13 张 tenant/task-scoped 表，覆盖合同/批准、预算、work DAG、worker run、source lease/lineage、反证、确定性 metric computation 与 dossier version。
- budget row 通过复合 FK 绑定 exact approved contract revision；work dependency 通过 task row lock 和 recursive CTE 阻止顺序及并发成环。

## TDD 与对抗审计

主任务 RED 为 `16 failed, 4 passed`，证明 contracts、budget store 与 schema 尚不存在；settle 与 exact-approved-revision 各有独立 RED。首轮实现后，独立审查发现并推动关闭三个 P1：

1. approval 未提交时仍可能修改 revision；修复为所有 revision 从 INSERT 起 append-only，并收窄 app role 权限。
2. 高于 12 位小数可能在写库时舍入并破坏幂等；修复为事务前 exact-representability 校验。
3. dependency 只拒绝 self-loop，不能阻止多节点或并发 cycle；修复为同 task 串行化与递归可达性检查。

修复后专项复核结论：3 项全部 `ADDRESSED`，未发现修复引入的新 breakage。

## 主控 fresh 验证

| 验证 | 结果 |
|---|---|
| `rtk .venv/bin/python -m pytest tests/unit/research/test_contracts.py -q` | `29 passed in 0.81s` |
| `rtk .venv/bin/python -m pytest -q` | `340 passed, 2 warnings in 15.20s` |
| `rtk .venv/bin/python -m ruff check app tests migrations` | `All checks passed!` |
| `rtk .venv/bin/python -m mypy app` | `Success: no issues found in 103 source files` |
| 全新临时 `*_test` 数据库 | `0001 → 0007 → 0006 → 0007` 通过；`alembic check` 无漂移 |

两个 warning 均来自既有第三方 `lark_channel` deprecation，不是本任务回归。

## 未覆盖与禁止外推

- 本验收只覆盖 Task 1 的离线 contract、schema 和 budget concurrency，不证明真实 Feishu、企业模型、外部 connector、社媒 API 或生产延迟/成本。
- Task 2 已实现飞书计划卡 action、actor/revision/token 校验和批准后的业务状态转换；真实 transport 仍未启动。
- work item、source lease、worker、lineage、counterevidence、metric computation 与 dossier 本轮只建立 canonical persistence boundary，后续行为仍按 Task 2–10 实施。
- KQ-D1/KQ-D2 与 DR-D2 继续 deferred；不得以私有化部署为由绕过 scopes、current-user permission、只读 connector 或 commercial-use 门禁。

## DR-D1 已确认参数

用户已确认 A（保守 Pilot）：默认单任务 cost `USD 5.00`、wall `30 分钟`、source count `30`；保留硬上限 8 个子问题、2 轮扩展。计划卡展示实际合同值，并使用以下语义：

> 预计 {low}-{high} 分钟；最多 {source_count} 个来源；成本上限 USD {cost}。仅使用已批准的只读来源；不可用来源会标记 `SOURCE_UNAVAILABLE`，并可能生成 `PARTIAL`。确认后开始，可修改计划或取消。

默认值仍不得高于管理员配置上限；管理员 cost/wall 任一未配置时，Deep Research 继续 fail closed。

## 实施依据

- [Pydantic serialization](https://pydantic.dev/docs/validation/latest/concepts/serialization/)
- [SQLAlchemy Session basics](https://docs.sqlalchemy.org/en/20/orm/session_basics.html)
- [PostgreSQL explicit locking](https://www.postgresql.org/docs/current/explicit-locking.html)
- [Alembic operation directives](https://alembic.sqlalchemy.org/en/latest/ops.html)
