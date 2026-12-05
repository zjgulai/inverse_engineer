# 项目文档导航

本目录是项目文档的统一入口。它提供阅读顺序、文档状态解释和拟议目录迁移路线；当前 canonical 路径仍以 `AGENTS.md`、批准的设计规格和 `docs/evaluation/project-status.json` 为准。

## 当前事实边界

- Git baseline：`main@5d1b0ff7c5f20508eabb0ecfe8d4f0d95039cfd0`。
- M0、Foundation、Knowledge QA、Deep Research Task 1–3 只有各自 Evidence 明确覆盖的 offline Acceptance。
- M1-A Quality Gates 目前只接受本地三态 engine 与 PBK typed-validator
  replay；fresh KQ replay 的 G5/G7 和 overall 仍是 `NOT_EVALUATED`。
- Deep Research Task 4–10、Report/Pilot、Reverse Core 与 Skill Factory 尚未获得对应 Acceptance。
- 当前 working tree 的 M1-A runtime/evidence 与 report correctness 批次已离线验收（见 `evaluation/project-status.json`）；其余 M1-A 工作、计划与 Deployment/Live 仍属待验收范围，不因文件存在而升级状态。
- CI、Deployment、Live、真实 Feishu、真实模型和真实外部 Connector 不能由本地或 synthetic fixture 代替。
- PostgreSQL 是 Task、权限、Evidence、Claim、Report、预算及后续 Reverse Case 状态的唯一业务事实源；Redis/Celery/TraceContext 只承担可丢弃协调或上下文传递。

机器可读状态以 [`evaluation/project-status.json`](evaluation/project-status.json) 为准；[`evaluation/status-register.md`](evaluation/status-register.md) 是生成视图，不能反向修改。

## 阅读路线

### 开始任何实现前

1. 阅读根目录 `AGENTS.md`。
2. 阅读 [`superpowers/specs/2026-08-09-reverse-engineering-skill-factory-design.md`](superpowers/specs/2026-08-09-reverse-engineering-skill-factory-design.md)。
3. 阅读 [`superpowers/plans/2026-08-09-reverse-engineering-program-roadmap.md`](superpowers/plans/2026-08-09-reverse-engineering-program-roadmap.md) 与当前里程碑计划。
4. 阅读 [`evaluation/project-status.json`](evaluation/project-status.json) 和对应 Acceptance。
5. 按 [`operations/development-verification.md`](operations/development-verification.md) 区分 Local、Integration、CI、Deployment 与 Live 证据。

### 理解系统架构

- [`architecture/system-overview.md`](architecture/system-overview.md)：四层总体边界和跨层数据流。
- [`architecture/layers/collection.md`](architecture/layers/collection.md)：采集层。
- [`architecture/layers/data.md`](architecture/layers/data.md)：数据层。
- [`architecture/layers/application.md`](architecture/layers/application.md)：应用层。
- [`architecture/layers/production.md`](architecture/layers/production.md)：生产环境层。
- 本地 Understand-Anything 图谱：`.ua/knowledge-graph.json`。该文件是可再生的本地理解产物，不是 canonical 架构或 Acceptance Evidence。

### 理解治理与外部能力

- [`governance/document-lifecycle.md`](governance/document-lifecycle.md)：文档状态、权威性、迁移和删除规则。
- [`governance/external-capability-integration.md`](governance/external-capability-integration.md)：Understand-Anything、Product Teardown、reverse-skill、grill-with-docs 的能力比较与融合边界。

### 运行手册

- [`operations/quality-gates.md`](operations/quality-gates.md)：M1-A 质量门禁（三态 gate 与 PBK replay）的运行说明。
- [`operations/shadow-and-pilot-runbook.md`](operations/shadow-and-pilot-runbook.md)：Shadow/Pilot 阶段的运行边界与手册。

### 执行文档重构

- [`roadmap/document-restructure-plan.md`](roadmap/document-restructure-plan.md)：目标目录、阶段和回滚点。
- [`assurance/document-migration-checklist.md`](assurance/document-migration-checklist.md)：每批迁移的可验证门禁。

## 文档状态图例

| 状态 | 含义 | 可以作为何种依据 |
|---|---|---|
| `canonical` | 当前批准的规范或机器事实源 | 实施合同与状态判断 |
| `accepted_offline` | 只在 Evidence 明确范围内通过离线验收 | 对应 offline 范围 |
| `generated` | 由 canonical 输入确定性生成 | 只读导航或投影 |
| `draft` | 设计、计划或实现草稿 | 讨论输入，不能证明能力 |
| `disputed` | 历史结论已被反证或范围表达不实 | 保留审计，不可当 Acceptance |
| `archive` | 不再 active，但因历史或 Evidence 价值保留 | 历史追溯 |
| `local-derived` | 本地工具生成、可再生且未纳入事实账本 | 辅助理解，不得升级状态 |

完整规则见 [`governance/document-lifecycle.md`](governance/document-lifecycle.md)。

## 当前目录重构策略

本轮只建立目标信息架构与治理入口，不移动旧文件。原因是现有 Acceptance、计划、测试和 `project-status.json` 含路径与 hash 绑定；在 M1-A dirty 阶段移动会制造无关 churn，并可能破坏证据链。

后续固定顺序为：

1. 建立导航与 lifecycle。
2. 迁移低耦合 Operations。
3. 归档 Acceptance 与 disputed 历史，但不改写正文。
4. 原子迁移 hash-bound Evidence，并同步 ledger、生成视图、测试和链接。
5. M1-B Acceptance 后再处理旧 Reverse 草稿。

具体批次与停止条件见 [`roadmap/document-restructure-plan.md`](roadmap/document-restructure-plan.md)。
