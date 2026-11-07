# M1-A Runtime/Evidence 有界离线验收

日期：2026-11-07

状态：`ACCEPTED_OFFLINE`

范围：M1-A Runtime/Evidence 子系统 —— Worker evidence 契约与 typed draft、
0016/0017/0018 additive migration 链、原子 exact Ledger（v2 membership manifest）、
Decimal Metric 引擎与一次性 terminalization、tenant/task-scoped independence 与
adjudication、immutable Dossier assembly、六类 Worker execution spec/budget/
dependency 编排，以及覆盖上述全部面的测试 harness（含三路径拆分与本轮两个
preflight 修正）。本文件不是完整 M1-A、Report/Pilot、composition root、真实
Model/Connector、CI、Deployment、Live 或 production Acceptance。

## 结论

Runtime/Evidence 子系统在本机离线环境通过验收：三次身份冻结、原子终态、
append-once、fail-closed 与确定性重放边界在一次性 PostgreSQL 上的完整扩展
矩阵（388 项）与 T8 三条 focused 命令集（482 项）全部通过，integration
preflight READY，静态门禁全绿。独立对抗式 review（七问裁决）为 SHIP、零
代码修复。

本结论不外推：真实 Feishu、真实 OpenAI-compatible model、外部 connector、
生产 broker、prefork/multi-node 恢复、production composition root、Report、
Shadow/Pilot、CI、Deployment 与 Live 均不在本验收范围内（见"明确不覆盖"）。

## Repository 与冻结身份

- Repository：`/Users/lute/project/inverse_engineer`。
- Branch：`main`。
- Baseline/HEAD：`5d1b0ff7c5f20508eabb0ecfe8d4f0d95039cfd0`。
- 当前是既有 dirty working tree（M1-A 待验收工作 + 本轮 harness 拆分与生产
  修正）；本验收不声称 `git clean`，被测内容由下列 SHA-256 冻结。
- 未 stage、commit、push、访问 network、Feishu、model 或 connector；数据库
  仅限本机一次性 Docker PostgreSQL 16/pgvector 0.8.1（127.0.0.1:55433 test /
  127.0.0.1:55432 dev）。

### 被测工作树 manifest

| 文件 | SHA-256 |
| --- | --- |
| `app/workers/contracts.py` | `4b4840ea453e4177ddd0f5361c023c4b02843a46308a4e5722dde781fcc0aeea` |
| `app/workers/projector.py` | `427e371583cc2808fceae4bc1350f8c2274abffd7bb86db6bae7050cbbc4269a` |
| `app/evidence/identity.py` | `b23e0ee0129da603ea2e1117bc77fb7f962667dc9b4fd49cc63fe9e93a5b546d` |
| `app/evidence/ledger.py` | `6cda17bad659589ae9e0b782e900ea6327b4ec2b4e721f7c89fdf3b42db30c41` |
| `app/operations/preflight.py` | `5a98a651630532f85ce04ed1b7ca52ab064c59422882a4a829fcd84c5da642f6` |
| `scripts/project_preflight_worker.py` | `a0b81f28bedb0e5f494ef023bbbef16d735764129c8fbe7c5a1e2d9616d07330` |
| `tests/contracts/test_worker_evidence_contracts.py` | `09202fa3a33189fd6d7e2940414a993c925843a680f29c9fa1ec5cc6752ac91c` |
| `tests/integration/validation/test_research_adjudication.py` | `d690b4f9b185939c7381500ec860a7268b93d8f191d17fe271cc2e8f6550ab7f` |
| `tests/integration/research/test_dossier_builder.py` | `65e85029e3f5d4e322a5cd40a784282b40e6e9196791ef2f12ef2a946f74ec42` |
| `tests/integration/db/test_m1a_worker_execution_integrity_schema.py` | `14bcdaa0a5f596a74687599f70a600d20ff39f6dd46350bc2b306b03b7576f07` |
| `tests/integration/workers/test_red_team_ledger_binding.py` | `d3cf7153b730a7862bb223e8fdedc4695476f7c6005b7ee9eac1ea0faa61a389` |
| `tests/integration/workers/test_worker_evidence_pipeline.py` | `b38875a59a7f9252c6597ad789cb376cdc1fa4391f312300fab0c609beeca9e9` |
| `tests/unit/operations/test_preflight.py` | `438c48278541d0bfbf1596b43d732220295a6fa84684a2152faad97555f21628` |

本轮验收期间新增的生产改动（均已按 tests-first 纪律先红后绿，并经独立
review）：

1. typed draft 契约与 projector 支持 MetricRequest/Contradiction 投影（用户
   明确批准的 amendment，关闭 T3/T4→T7 桥）；ID 派生提取至
   `app/evidence/identity.py`（行为保持）；`LedgerWriteResult` 统一为持久化
   canonical（sorted-unique）序，根因修复间歇性 counterreview 验证失败。
2. preflight worker `_load_settings` 捕获全部 settings 构造异常（原仅
   `ValidationError`，`pydantic_settings.SettingsError` 会杀死 worker 致
   supervisor 报 socket closed early）。
3. `MIGRATION_HEAD` 钉值 0015→0018，对齐本计划 T8 明文 "Expected migration
   head: 0018_m1a_worker_execution"（RED 测试先行；M0 时代常量未随 M1-A
   migration 更新）。

上述 1 的完整决策与 hash 记录见
[`2026-11-07-m1a-harness-three-path-split.md`](2026-11-07-m1a-harness-three-path-split.md)
与其 `.audit` 轨迹；本文件 manifest 已包含其全部 9 个文件且 hash 未变。

## Preflight 与迁移状态

- Integration preflight：`integration: ready`，exit `0`，五项 integration
  检查（docker.daemon / postgres.connectivity / postgres.migration_head /
  redis.connectivity / object_storage.connectivity）全部 `ready`
  （报告快照 `.audit/pf-t8.json`，2026-11-07）。
- Migration head：`alembic heads` → `0018_m1a_worker_execution (head)`；
  `alembic current`（dev DB）一致；`alembic check` →
  `No new upgrade operations detected.`。
- 本地 dirty working tree 的 `git diff --check` 通过。

## 验证命令与结果

执行环境：一次性 PostgreSQL 16/pgvector 0.8.1 容器（loopback-only，
digest-pinned），`M1A_EVIDENCE_TEST_DATABASE_APPROVED=approved` +
`M1A_EVIDENCE_TEST_DATABASE_URL` 门控；无 provider/connector/网络。

| 命令（计划 T8 原文） | 结果 |
| --- | --- |
| `pytest tests/contracts/test_worker_evidence_contracts.py tests/unit/workers tests/unit/validation/test_metric_engine.py -q` | `248 passed` |
| `pytest tests/integration/db/test_m1a_evidence_integrity_schema.py tests/integration/validation/test_research_adjudication.py tests/integration/research/test_dossier_builder.py tests/integration/workers/test_worker_evidence_pipeline.py -q` | `186 passed`（165.90s） |
| `pytest tests/adversarial/test_ledger_atomicity.py tests/adversarial/test_numeric_traps.py tests/adversarial/test_root_source_independence.py tests/adversarial/test_cross_tenant_adjudication.py tests/adversarial/test_budget_timeout_cancel.py -q` | `48 passed` |
| 全扩展矩阵（15 文件，含 schema/ACL/grant/负例/投影矩阵/runtime finalize/orchestrator/adversarial） | `388 passed / 0 failed`（241.13s） |
| `ruff check`（T8 文件清单） | 全部通过 |
| `mypy`（`app/workers app/evidence/ledger.py app/validation app/research app/db/models`，strict） | `no issues found in 37 source files` |
| `alembic heads` / `alembic check` / `git diff --check` | 见上节 |
| 独立 review | SHIP；七问 PASS（投影校验、身份提取行为保持、canonical 序一致性、fixture 生产序保真、反门禁弱化审计、向后兼容、计划不变量） |

Schema/grant 证据由 T8 命令集内的 `tests/integration/db/test_m1a_*_schema.py`
承担：表/列/约束存在性、append-once 与 terminal-state 触发器、
`SECURITY INVOKER` + 固定 `search_path`、`gtm_agent_app` 精确
SELECT/INSERT/受限 UPDATE、payload UPDATE/DELETE 拒绝、NUMERIC(38,12)
精度、0015→0018 升级与空库回放、nonempty downgrade 拒绝。

Harness 三路径语义（历史事实仅 raw SQL @0016/0017、同库升级、current 代码仅
@0018）由 15 个 seed-then-upgrade dossier 用例、P2 exemplar（0017 raw-SQL v1
seed → 升级 → v1 replay 幂等）与 0016→0017 legacy-manifest 负例共同证明。

## 明确不覆盖

- 真实 OpenAI-compatible / Feishu / 外部 connector（全部 fake 或 absent）。
- Production broker（Redis/Celery 真实部署）、prefork `SIGKILL`、multi-node
  故障恢复、掉电恢复。
- Production composition root（`build_production_composition()`）与 I 系列集成验收。
- Report（`0019_m1a_report_integrity` 未实施）、Shadow/Pilot、RP 门。
- CI、Deployment、Live 环境与任何真实凭据。
- 本机已知范围外既有失败（不属本子系统，未修复）：
  `tests/unit/operations/test_preflight_rpc.py` 两个 command-runner 信号清理
  用例（环境相关）、`tests/contracts/test_shared_contracts.py` 的 pre-M1-A
  `Observation` round-trip、`tests/contracts/test_artifact_store.py`（需本地
  S3 endpoint）。

## 生效条件与后续

- 本验收即时生效于上列 hash 冻结的 working tree；任一文件变化需重新验证。
- M1-A 整体、composition root 与 Report 仍按各自计划推进；真实环境验收
（F-D1/KQ-D1/KQ-D2/DR-D2 等 deferred 门）不在本文件范围内。
- 未 commit、push 或 deploy。
