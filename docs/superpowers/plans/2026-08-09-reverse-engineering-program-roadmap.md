# Reverse Engineering & Skill Factory Program Roadmap

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在不重写现有可靠性与权限底座的前提下，把当前固定 GTM Agent 渐进演进为通用 Reverse Engineering & Skill Factory，并用可审计门禁严格区分“文件存在、离线实现、真实集成和生产验收”。

**Architecture:** 先完成 M0 事实冻结和 M1-A 正确性修复，再以 PBK 报告驱动 Reverse Core 的第一个纵向闭环；通过 Workflow IR、Artifact Adapter、Domain Pack 和 Skill Compiler 分离平台能力与 GTM 特例。PostgreSQL 继续承载业务事实，Object Storage 承载不可变 Artifact，Redis 只做可丢弃辅助。

**Tech Stack:** Python 3.12、Pydantic v2、FastAPI、SQLAlchemy 2/Alembic、PostgreSQL 16、Celery/Redis、HTTPX、Jinja2、OpenTelemetry、pytest、Ruff、mypy；首个 Model Gateway Adapter 为 OpenAI，首个 Skill Adapter 为 Codex `SKILL.md`。

## Global Constraints

- 所有 shell 命令以 `rtk` 开头；项目测试统一使用 `rtk .venv/bin/python -m pytest ...`。
- 只在 `main` 开发，不创建 worktree，不 push；任何 commit 必须在执行时再次取得用户明确授权。
- 每个写入 Task 开始前运行 `rtk git status --short --branch`，发现非本 Task 变更立即停止并询问，不覆盖或顺手格式化。
- 实施顺序固定为 `M0 → M1-A → M1-B → M2 → M3`；上一阶段 Acceptance 未通过并留存证据时，不开始下一阶段。
- Foundation、Knowledge QA 和 Deep Research Task 1–3 的既有离线证据保留；Deep Research Task 4–10、Report/Pilot 与 `app/reverse/*` 仍按 draft/disputed 处理。
- PostgreSQL 是 Task、权限、Evidence、Claim、Report、预算、Gate、Case、Lesson 和 Release 的事实源；Redis/Celery/TraceContext 不得成为业务事实源。
- Phase 1 连接器继续只读；未经批准不得连接真实 Feishu、外部模型、社媒 API 或启动输入仓库/Skill 自带代码。
- 动态执行默认关闭；以后启用时必须绑定一次性 approval receipt、隔离 sandbox 和 deny-by-default 网络策略。
- 每个功能 Task 先写失败测试，再做最小实现；不得用 Mock、冻结输出、字符串存在或零样本代替能力证明。
- Gate 只有 `PASS`、`FAIL`、`NOT_EVALUATED`；任一 release-blocking Gate 不是 `PASS` 时不得发布。
- 所有数值使用可精确表示的 `Decimal`；所有 Claim 必须绑定 exact Evidence material，不得生成随机 Evidence ID 或把模型总结当 SourceSpan。
- Secret、PII、客户原文、私有代码、内部 Prompt 和商业敏感数据不得进入共享 Expert Playbook。
- 不新增依赖，除非已有标准库/项目依赖无法安全完成，并先依据官方文档形成单独设计决策。
- 若需重建依赖，只使用 `rtk uv sync --locked --python 3.12 --extra dev --no-cache`。

## Program Evidence Baseline

| 领域 | 当前可声明状态 | 不得声明 |
|---|---|---|
| Foundation | 离线 Acceptance 已完成 | 真实 Feishu 或生产部署已验收 |
| Knowledge QA | synthetic contract fixture 的离线 Acceptance 已完成 | 真实文档、真实模型或生产质量 |
| Deep Research Task 1–3 | 合同、审批、预算和可恢复 runtime 的离线 Acceptance 已完成 | 外部采集、Worker 洞察、Dossier 或报告已完成 |
| Deep Research Task 4–10 | draft / unaccepted implementation | phase complete |
| Report/Pilot | disputed draft | Shadow、Pilot 或 production ready |
| `app/reverse/*` 与 `docs/reverse_engineering/*` | baseline-preserved draft input | canonical Reverse Core 或已发布 Skill Factory |

Baseline commit：`5d1b0ff chore: establish project baseline`。该 commit 只建立可审计起点，不代表其中所有代码已验收。

## Plan Set and Dependency Graph

```text
M0 Fact Baseline
  └─ M1-A Quality Foundations (Q1–Q4)
       └─ M1-A Runtime & Evidence Correctness
            └─ M1-A Report & Access Boundaries
                 └─ M1-A Production Composition
                      └─ PBK Validator Replay (Q5–Q6)
                           └─ M1-A Integrated Acceptance
                                └─ M1-B PBK Vertical Slice
                                     └─ M2 Skill + Repository Generalization
                                          └─ M3 Live Production Validation
```

Detailed executable plans in the current approved batch:

1. `docs/superpowers/plans/2026-08-09-reverse-engineering-m0-fact-baseline.md`
2. `docs/superpowers/plans/2026-08-09-reverse-engineering-m1a-quality-gates.md`
3. `docs/superpowers/plans/2026-08-09-reverse-engineering-m1a-runtime-evidence.md`
4. `docs/superpowers/plans/2026-08-09-reverse-engineering-m1a-report-boundaries.md`
5. `docs/superpowers/plans/2026-08-09-reverse-engineering-m1a-integration-acceptance.md`

M1-B、M2、M3 只在前置 Acceptance 后写成细化实施计划，避免基于尚未稳定的接口制造过期任务清单。本路线图已经冻结它们的目标、边界和进入条件。

## Milestone M0: Fact Baseline

**Outcome:** 任何 Agent、开发者或审阅者都能从一个 machine-readable status ledger 和无副作用 preflight 得到相同的当前事实；未知环境不会被伪装为绿色。

**Required artifacts:**

- 版本化项目状态合同与 `docs/evaluation/project-status.json`
- 环境/依赖/服务/Secret scanner 的三态 preflight
- 可重复验证命令目录
- `docs/evaluation/2026-08-09-m0-fact-baseline-acceptance.md`

**Exit gate:** baseline 内容无已知 Secret/本机会话/cache/runtime 产物；所有 draft、disputed、deferred 和 NOT_EVALUATED 都显式记录；状态文件与引用 Evidence hash 一致。

## Milestone M1-A: Correctness Repair

**Outcome:** 先让现有 GTM 系统不再假绿、不再写入随机/虚构事实，并形成唯一、可验证的生产 composition root；仍不宣称真实外部连接已验收。

### M1-A1 Quality Gate Semantics

- Gate 三态化，零分母/零样本/缺环境为 `NOT_EVALUATED`。
- Runner 从原始 typed observations 现场计算，不读取 `gate_results.json` 当输入。
- KQ frozen replay 明确标记 `synthetic_contract_fixture`；其输出不能升级为 production evidence。
- PBK 八类陷阱经过 numeric、independence、temporality 和 counterevidence validator，而不是字符串断言。
- CLI 在 FAIL 与 NOT_EVALUATED 时使用非零退出码并输出 evidence refs。

### M1-A2 Runtime and Evidence

- `app/main.py` 与 `scripts/serve.py` 使用同一个 composition root；移除 logging-only 生产 handler。
- Worker 输入绑定 exact material；Worker 输出通过 Model Gateway structured schema 与决定性验证器产生。
- 删除固定 `364/193`、固定 opportunity score、随机 Claim target 和 PBK 专用 numeric rule。
- Ledger 原子持久化 Worker write、MetricRequest/MetricResult、Gap、Contradiction 与 exact ClaimEvidence。
- Decimal Metric Engine 实现 allowlisted operations、unit/window/grain/timezone/entity/source 校验和 replay hash。
- Adjudicator 全查询 tenant-scoped；Calculation 只有在已持久化的成功 replay 证明后才能提升置信度。
- Dossier 绑定 tenant、task、approved contract revision、budget、source outcome、gap 和 contradiction。

### M1-A3 Report and Access

- Executive 与正文统一过滤 rejected/stale/insufficient Claim；contested 同时保留双方 Evidence。
- Report summary 保存真实摘要，不保存 bundle hash；完成卡只读取 PostgreSQL facts。
- 报告链接必须绑定 grant/token、actor、tenant、report/version 和 expiry。
- Staleness 查询对齐真实 schema，按 tenant + lineage 有界、幂等传播。
- 跨 thread 默认 `REVISE`，不复用 Working Context 或 Evidence Bundle；同 thread 也必须通过 freshness/ACL revalidation。

### M1-A4 Integrated Acceptance

- 数据库 migration 从空库升级与 `0015 → head` 升级均通过。
- 相关 unit/contract/adversarial/integration/E2E 全通过。
- `rtk ruff check .` 与 `rtk .venv/bin/python -m mypy app` 通过。
- Docker/服务不可用时相关验证必须是 `NOT_EVALUATED`，不得写 Acceptance PASS。
- 生成新的 M1-A Acceptance，不修改或复用 disputed Report/Pilot acceptance 来制造完成状态。

**Exit gate:** M1-A 正确性实施硬门全部 PASS，且 Acceptance 清楚分开 local、CI、deployment 和 live。产品 release Gate 仍可因缺少 live 样本而正确保持 `NOT_EVALUATED`；未执行的 CI/deployment/live 也保持 `NOT_EVALUATED`。

## Milestone M1-B: PBK Generic Vertical Slice

**Entry condition:** M1-A Acceptance 通过并经用户确认。

**Planned scope:**

- 建立 canonical `ReverseEngineeringContractRevision`、`ReverseEngineeringCase`、`ArtifactSnapshot`、`EvidenceUnit`、`CapabilityGraphRevision`、`MethodologyRevision`、`WorkflowRevision`、`EvaluationRun`、`ExpertLesson`、`SkillRelease`。
- AI Report Adapter 对 PBK 生成 Report AST、Claim/Evidence/Calculation/Inference/Recommendation 映射。
- 同时产出 As-Is 和 Improved；原缺陷不可被 Improved 静默覆盖。
- 编译 Workflow IR、SOP 和首个 Codex Skill package。
- original differential、mutation、counterexample、ablation、holdout、fresh-agent 和 security eval。
- ExpertLesson 只能停在 `candidate` 或 `verified`；单一 PBK Case 不得晋升为全局 playbook。

**Exit gate:** RG0–RG6 全 PASS，加权分数 `>= 85`，专家审批 receipt 存在，fresh agent 无隐藏上下文完成规定任务。

## Milestone M2: Cross-Type Generalization

**Entry condition:** M1-B Acceptance 通过；系统分别提出 3 个 Skill 和 3 个 GitHub 候选，用户批准各一个。

**Planned scope:**

- Codex Skill Adapter：frontmatter、trigger、步骤、资源路由、工具、权限、失败边界和 forward test。
- Git Repository Adapter：commit/tree、license、module/API/data/state/side effect、tests/CI/runtime/security graph。
- 默认静态；任何 install/test/start/network 都需要独立批准。
- 三类 Artifact 分别运行 holdout、mutation、fresh-agent、cross-version regression。
- 至少一条 ExpertLesson 在独立 Case 重现、通过反例与回归并经专家审批后晋升。

**Exit gate:** Report、Skill、Repository 三类分别满足硬门与 `>= 85`；不得以 PBK 分数替代另两类。

## Milestone M3: Live Production Validation

**Entry condition:** M2 Acceptance 通过；真实 Feishu、OpenAI、Connector、sandbox 和生产基础设施分别完成 Owner/credential/scope 批准。

**Planned scope:**

- 真实 Feishu transport/signature/ACK/card retry/scopes。
- 真实 OpenAI Model Gateway 成本、超时、区域、保留和 fallback 边界。
- 只读 Connector live auth/quota/robots/SSRF/data license。
- prefork `SIGKILL`、broker durability、multi-node lease/fence、network partition 和 disaster recovery。
- 真实 Shadow、5–20 seat limited Pilot、SLO、事故演练和回滚。

**Exit gate:** live 证据独立于 offline/CI；生产身份使用 non-superuser roles；所有 Pilot 输出保持权限和审计闭环。

## Cross-Milestone Capability Map

| Capability | M0 | M1-A | M1-B | M2 | M3 |
|---|---|---|---|---|---|
| Fact/status governance | complete | enforce | consume | consume | operate |
| Gate engine | baseline | correct G1–G7 | add RG0–RG6/score | cross-type | live |
| GTM runtime/evidence | inventory | correct | domain pack | regression | live |
| Report adapter | inventory | safe publish | PBK parser | holdout reports | live |
| Reverse Core | no implementation | no implementation | first contracts/workflow | generalized | hardened |
| Skill Factory | no implementation | no implementation | Codex first release | cross-type | production release |
| Expert memory | draft blocked | promotion blocked | candidate/verified | first promoted | governed operation |

## Program Decision Gates

- **P-D1 — M0 start:** choose execution mode and commit policy.
- **P-D2 — M1-A database tasks:** confirm local PostgreSQL/Redis/MinIO may be started; absence keeps DB gates NOT_EVALUATED.
- **P-D3 — M1-B start:** review M1-A Acceptance and approve Reverse Core implementation.
- **P-D4 — M2 benchmark selection:** approve one Skill and one GitHub repository from controlled shortlists.
- **P-D5 — Dynamic execution:** separately approve dependency install, tests, service start and network for each Artifact.
- **P-D6 — M3 live:** approve real credentials/scopes, Pilot users, cost ceiling and rollback owner.

## Definition of Done for the Program

The program is not complete merely because a `SKILL.md` exists. It is complete only when:

- PBK report, Codex Skill and Git repository each produce a full immutable Case Package.
- Every high-impact capability and methodology rule has exact Evidence provenance.
- All release-blocking gates are PASS and each type scores at least 85 on an unseen holdout.
- Workflow IR can start, stop, retry and recover without duplicate side effects.
- A fresh agent succeeds without original discussion or answer leakage.
- At least one lesson is independently reproduced, adversarially validated, expert-approved and regression-protected.
- local、CI、deployment、live evidence remain separate, with unexecuted environments marked NOT_EVALUATED.

## Execution Handoff

After this roadmap and its detailed M0/M1-A plans are approved, execute exactly one plan at a time. At the end of each Task:

1. show the failing test that established the gap;
2. show the minimal diff and passing targeted test;
3. run the prescribed broader regression;
4. update durable status/acceptance evidence;
5. stop at the next decision gate rather than silently expanding scope.
