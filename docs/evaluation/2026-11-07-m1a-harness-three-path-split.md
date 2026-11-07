# M1-A Runtime/Evidence Harness 三路径拆分证据

```yaml
status: draft
canonical_owner: docs/superpowers/plans/2026-08-09-reverse-engineering-m1a-runtime-evidence.md
authority_required: Runtime/Evidence Acceptance (T8)
last_verified_against: current dirty M1-A working tree（本会话开始时 5 个矩阵文件与 2026-08-28 remediation 文档 Source identity 逐一吻合）
supersedes: none
```

日期：2026-11-07

状态：`PARTIAL_LOCAL_VERIFICATION`（不是 Acceptance）

## 结论

- 2026-08-28 remediation 处方中的 harness 三路径拆分已完成：所有 DB 门控测试现在
  满足 —— 历史事实只经 revision-native raw SQL 在 0016/0017 写入（相位 1）、
  同库 `command.upgrade` 升级且 v1 身份经升级保留（相位 2）、current ORM/Ledger/
  Dossier/Projector 只在 `0018_m1a_worker_execution` schema 上运行（相位 3）。
- 最终扩展矩阵 **388 passed / 0 failed**（15 个文件，一次性 PostgreSQL 16/pgvector
  0.8.1 @127.0.0.1:55433，`M1A_EVIDENCE_TEST_DATABASE_APPROVED=approved` 门）。
  计数从 2026-08-28 文档的 241 增至 388 是历次 remediation 轮的套件自然增长，
  非选择集变更；无 skip/xfail。
- 拆分过程暴露一个真实生产缺口并经用户明确批准修复（见下方生产修正记录）：
  projector 此前硬编码 `metric_requests=()` / `contradictions=()`，使 T3/T4 的
  Ledger-Metric 集成在 0018 canonical world 下不可达。
- 一处真实非确定性缺陷被根因修复：`LedgerWriteResult` 回显 entry 序而
  manifest/verifier 规范化为 sorted-unique 序，两个 review 时序随机对调概率约
  50%（即"flake"）。三条路径现已统一到同一 canonical 序契约。
- `project-status.json` 与 Runtime/Evidence Acceptance 未更新；0018 仍未部署；
  canonical accepted migration boundary 仍是 0015。T8（含 preflight READY、
  T8 命令集、状态账本更新）是显式的下一步。

## 生产修正（用户批准的 amendment）

用户在决策点明确批准"生产修复"以关闭 projector 缺口。实际改动共四项，前两项
为批准的直接对象，后两项是实施中暴露的必要伴随修正，一并在此记录边界：

1. `app/workers/contracts.py`：新增 `WorkerDraftMetricOperand` /
   `WorkerDraftMetricRequest` / `WorkerDraftContradiction`（claim 按序号绑定，
   ID 为派生值）；`WorkerStructuredDraft` 增加可选 `metric_requests` /
   `contradictions` 字段，缺省为空元组，旧 draft 逐字节兼容。
2. `app/workers/projector.py`：投影新成员，校验全部 fail-closed —— scope 只从
   context seed 推导且 draft 回显必须精确相等；operand chunk 必须 observed 且
   source 与 material 绑定一致；request→calculation-claim 序号绑定双向恰一；
   canonical 构造复用既有 `MetricOperand`/`MetricRequest` 校验（Decimal
   NUMERIC(38,12)、role/cardinality）。`gap_output` 仍输出空元组。
3. `app/evidence/identity.py`（新增）：从 ledger 提取 ID 派生模块。动因是
   ledger 导入 projector 产生的循环导入；行为保持，ledger 以私有名别名兼容。
4. `app/evidence/ledger.py`：`_result` 经 `_canonical_uuid_members`（与
   `_membership_payload_v2` 同源排序去重、重复即失败）填充全部 ID 族，使写入
   结果上报持久化 manifest 真值而非 entry 序 —— flake 的修复点；插入路径未动。

TDD 纪律：实现前 13 个新契约测试全部 RED（pydantic `extra_forbidden` 实证），
实现后全绿。独立 review（全新代理，七问裁决）结论 **SHIP，零代码修复**。

## 本轮变更文件（tests 为主，生产四文件如上）

- `tests/integration/validation/test_research_adjudication.py`：25 个用例供给
  0017→0018 翻转；`_prepare_ledger_fixture` plain 分支补全 v2 链（policy+spec+
  reservation+model_runs+typed+uses+settle）；`test_legacy_v1_commit...` 重写为
  0017 raw-SQL v1 seed + 同库升级（P2 exemplar）；四个 review-ID 断言钉到
  canonical 序。
- `tests/integration/research/test_dossier_builder.py`：15 个 DOS-only 用例转为
  seed-at-0017 + `command.upgrade` 形态；RED-2 场景改从 plan 绑定取 calculation
  claim。
- `tests/integration/db/test_m1a_worker_execution_integrity_schema.py`：v2
  helper 确保canonical v1 bundle member 存在（0018 spec trigger 要求）。
- `tests/integration/workers/test_red_team_ledger_binding.py`：
  `_seed_approved_budget` 复用已存在契约（修复 `uq_research_contracts` 冲突）。
- `tests/contracts/test_worker_evidence_contracts.py`：+13 个契约测试。

明确保留的判定：`missing_model` 用例的攻击模拟从 DELETE model_runs 行改为撤销
succeeded 状态（0016/0018 使 typed 行 append-only、DELETE 非法）；新旧行为均落
入 fail-closed 分支，零行断言不变。

## Fresh 验证

| 验证 | 结果 | 边界 |
| --- | --- | --- |
| 最终全矩阵（15 文件） | `388 passed / 0 failed`，241.13s | 一次性 PostgreSQL；无 provider/connector |
| 契约 + 单测 | contracts `42 passed`；`tests/unit/workers` `176 passed` | 纯离线 |
| Integration workers 全套 | `99 passed` | Root-C 投影矩阵与 atomic-finalize 原文件未编辑 |
| Dossier 全文件 | `56 passed`（含 8 个原 RED-2 全绿） | 同上 |
| Adversarial 五件套 | `47 passed`，无 skip | 纯离线 |
| Flake 修复验证 | `test_v2_counterreview...` 连续 5 次独立运行全绿 | 修复前 3/3 复现失败 |
| Ruff / mypy strict / `git diff --check` / py_compile | 全部通过（9 个触碰文件） | mypy 覆盖 4 个生产文件 |
| 独立 review | SHIP；七问全 PASS；反门禁弱化审计无发现 | 全新代理，引用 file:line |

已知范围外既有失败（与本轮无关，未触碰）：
`tests/contracts/test_shared_contracts.py` Observation round-trip（构造缺
`source_id`/`chunk_id` 的 pre-M1-A Observation）、`tests/contracts/test_artifact_store.py`
（需本地 S3 endpoint）。preflight CLI 包装器存在吞异常的 internal error
（exit 3），但其五项 integration 检查项逐一验证 ready，已记为独立 finding。

## 明确保留边界

- 本证据只覆盖 M1-A Runtime/Evidence 的离线 harness 正确性；不构成完整 M1-A
  Acceptance（I 系列、R 系列、Report 0019 仍开放）。
- 真实 Feishu/模型/外网/生产部署/CI 仍全部 NOT_EVALUATED。
- 兼容性注意：`canonical_typed_model_output` 会把 draft dump 一起哈希，旧 draft
  的 typed payload 现在多出两个空键 —— 若复用 amendment 之前的 typed 行，replay
  等值将 fail closed（0018 未部署，此类行不存在；若未来复用需 bump draft schema
  version 字符串）。
- metric scope 语义：unit=market_currency、grain=market_locale、window=context
  日期跨度、timezone=market_timezone，与既有 claim 映射约定一致；单点在
  `_context_metric_scope`。

## Source identity

| 文件 | SHA-256 |
| --- | --- |
| `tests/integration/validation/test_research_adjudication.py` | `d690b4f9b185939c7381500ec860a7268b93d8f191d17fe271cc2e8f6550ab7f` |
| `tests/integration/research/test_dossier_builder.py` | `65e85029e3f5d4e322a5cd40a784282b40e6e9196791ef2f12ef2a946f74ec42` |
| `tests/integration/db/test_m1a_worker_execution_integrity_schema.py` | `14bcdaa0a5f596a74687599f70a600d20ff39f6dd46350bc2b306b03b7576f07` |
| `tests/integration/workers/test_red_team_ledger_binding.py` | `d3cf7153b730a7862bb223e8fdedc4695476f7c6005b7ee9eac1ea0faa61a389` |
| `tests/contracts/test_worker_evidence_contracts.py` | `09202fa3a33189fd6d7e2940414a993c925843a680f29c9fa1ec5cc6752ac91c` |
| `app/workers/contracts.py` | `4b4840ea453e4177ddd0f5361c023c4b02843a46308a4e5722dde781fcc0aeea` |
| `app/workers/projector.py` | `427e371583cc2808fceae4bc1350f8c2274abffd7bb86db6bae7050cbbc4269a` |
| `app/evidence/identity.py` | `b23e0ee0129da603ea2e1117bc77fb7f962667dc9b4fd49cc63fe9e93a5b546d` |
| `app/evidence/ledger.py` | `6cda17bad659589ae9e0b782e900ea6327b4ec2b4e721f7c89fdf3b42db30c41` |

这些 hashes 绑定当前 dirty checkout 中本轮实际验证文件。决策轨迹：
`.audit/m1a-harness-split.tsv`（含用户批准记录行）与
`.audit/m1a-harness-split.todo.md`。未 commit、push 或 deploy。
