# gtm-research-agent

> Permission-aware GTM knowledge and deep research agent for Feishu —— 面向飞书的权限感知 GTM 知识问答与深度研究 Agent 平台，同时承载「逆向工程 Skill Factory」长期演进计划（M0 → M3）。

## ⚠️ 状态边界（先读这个）

本项目所有能力目前仅获得**本地离线（offline）验收**：基于 synthetic contract fixture、disposable PostgreSQL 与 fake SDK boundary。以下均**未验收**，不能由离线结果代替：

- CI、Deployment、Live 与生产环境
- 真实私有化飞书 transport、真实模型调用、真实外部 Connector
- 多节点 / prefork / 灾难恢复验收

离线基准中的数字（如 P95、成本）只证明 contract/gate regression，不代表生产质量。机器可读状态事实源：[`docs/evaluation/project-status.json`](docs/evaluation/project-status.json)。

## 已完成能力（均为 offline 验收）

| 能力 | 范围 | 验收证据 |
|---|---|---|
| **M0 Fact Baseline** | 本地离线事实治理与有界 preflight 证据 | [验收记录](docs/evaluation/2026-08-09-m0-fact-baseline-acceptance.md) |
| **GTM Foundation** | 飞书通道框架（任务/会话/卡片/事件 outbox），1,000 事件离线基准 | [Execution Checkpoint](docs/superpowers/plans/2026-07-29-gtm-agent-foundation.md) |
| **Knowledge QA（Task 1–8）** | 只读连接器（Wiki/Docx/Bitable/Sheets）、Chunk 归一化、ACL 快照与 epoch、pgvector exact + PostgreSQL FTS 检索、Rerank、`CitationVerifier` 引用验证、五段键 Decision Memory | [验收记录](docs/evaluation/2026-07-30-knowledge-qa-acceptance.md) |
| **Deep Research（Task 1–3）** | 研究合同/预算 revision 审批（domain-separated HMAC action token + 飞书卡片回调）、可恢复 runtime（PostgreSQL lease + outbox + 幂等键） | [Task 1](docs/evaluation/2026-07-30-deep-research-task1-acceptance.md) · [Task 2](docs/evaluation/2026-07-30-deep-research-task2-acceptance.md) · [Task 3](docs/evaluation/2026-08-03-deep-research-task3-acceptance.md) |
| **M1-A Quality Gates** | 三态质量门禁引擎、PBK typed-validator replay | [验收记录](docs/evaluation/2026-08-09-m1a-quality-gates-acceptance.md) |
| **M1-A Runtime/Evidence** | 精确 Evidence ledger（v2 membership）、decimal metric 引擎、tenant/task adjudication、不可变 dossier、六类 execution spec、三段式测试 harness | [验收记录](docs/evaluation/2026-08-09-m1a-runtime-evidence-acceptance.md) |
| **M1-A Report Correctness** | 报告发布策略与确定性渲染、不可变报告 lineage（migration `0019`）、幂等并发发布、lineage staleness 传播、单次线性化授权读、签名动作卡片、五段键 follow-up 隔离 | [验收记录](docs/evaluation/2026-08-09-m1a-report-correctness-acceptance.md) |
| **M1-B PBK 纵向闭环** | Reverse Core canonical 合同（纯 Pydantic）、append-only lineage（migration `0020`）、确定性 PBK 解析器 + Report AST、As-Is Capability Graph（8 个 golden 缺陷绑定）、Improved Methodology（11 个显式映射）、typed Workflow IR + receipt-based 幂等执行、RG0–RG6 三态 gate 全 PASS、首个 Codex Skill Release（22 文件 package）、fresh-agent/安全对抗证据、ExpertLesson timeline | [验收记录](docs/evaluation/2026-12-05-m1b-pbk-vertical-slice-acceptance.md) |

## 系统架构

四层结构（详见 [`docs/architecture/system-overview.md`](docs/architecture/system-overview.md)）：

```
采集层（连接器，Phase 1 只读） → 数据层 → 应用层 → 生产环境层
```

- **PostgreSQL 是唯一业务事实源**：Task、权限、Evidence、Claim、Report、预算与 Reverse Case 状态。
- Redis / Celery / OpenTelemetry TraceContext 只承担可丢弃协调与上下文传递。
- 关键工程约束：append-only 证据与 audit、ACL epoch + snapshot fail-closed、outbox + PostgreSQL lease + 幂等键 + `correlation_id`、UUIDv5 Chunk 身份、hash-chain audit event、`NUMERIC(24,12)` 精确成本。

**技术栈**：Python 3.12 · FastAPI · SQLAlchemy (async) + asyncpg · Alembic · Celery + Redis · pgvector · lark-channel-sdk · OpenTelemetry · uvicorn。

## 待完成任务

### 当前批次

- **Deep Research Task 4–10**：执行/扩展/报告生成部分，目前为未验收 draft（本批次停在 Task 4 之前）。
- **Knowledge QA G5/G7**：fresh replay 中仍是 `NOT_EVALUATED`。
- **RP-D1**：飞书 → Web 报告 auth bridge 未批准（无可点击链接）。
- **Report/Pilot**：历史验收结论已标记 `disputed`，需按 M1-A 新规格重新验收。

### M1-B 已知边界（记录在验收文档）

- **B-D5 holdout 未决**：未见样本未提供，generalization 维度保持 `NOT_EVALUATED`，加权总分如实为 `None`，**首个 Skill Release 保持 blocked**——提供未见 PBK 风格报告后补评即可解锁。
- **ExpertLesson**：8 条 candidate、1 条 verified；promotion 需独立 Case 证据（M2）。
- **数据库预留行**：测试库中 append-only 保护的历史行属环境状态，按设计要求 owner 前向修复。

### 后续里程碑

- **M2（Cross-Type Generalization）**：Codex Skill Adapter + Git Repository Adapter；前置条件 P-D4（3 个 Skill 候选 + 3 个 GitHub 仓库候选经用户批准）。
- **M3（Live Production）**：真实 Feishu / OpenAI / Connector / prefork / DR（前置 P-D6）。
- **文档目录重构**：按 [`docs/roadmap/document-restructure-plan.md`](docs/roadmap/document-restructure-plan.md) 批次推进。

### Live / 生产边界（所有能力的共同欠账）

- 真实私有化飞书 transport、文档同步与连通性门禁（F-D1）。
- 真实模型调用与真实外部 Connector（连接器当前全部只读）。
- CI、Deployment、Live 环境、生产 migrator 身份、多节点 / prefork / DR 验收。

## 文档导航

- [`docs/README.md`](docs/README.md) —— 文档统一入口与阅读路线
- [`docs/evaluation/project-status.json`](docs/evaluation/project-status.json) —— 机器可读状态事实源
- [`docs/evaluation/status-register.md`](docs/evaluation/status-register.md) —— 状态登记（生成视图）
- [`docs/governance/document-lifecycle.md`](docs/governance/document-lifecycle.md) —— 文档生命周期与 Evidence 规则
- [`AGENTS.md`](AGENTS.md) —— 实施前必读的项目约束

## 开发

```bash
# 安装依赖（Python 3.12）
rtk uv sync --locked --python 3.12 --extra dev

# 运行测试（统一入口，勿直接调用 .venv/bin/pytest）
rtk .venv/bin/python -m pytest tests/...

# 数据库迁移（当前 head：0020_m1b_reverse_core）
rtk .venv/bin/alembic upgrade head
```

所有 shell 命令以 `rtk` 开头（见 [`AGENTS.md`](AGENTS.md)）。实施顺序固定为 Foundation → Knowledge QA → Deep Research → Report and Pilot，每个 Task 先写失败测试再做最小实现。

## 许可证

本项目目前未附带开源许可证。仓库为 public 仅用于托管与协作，未授予再分发或商用权利；如需使用请先联系仓库所有者。
