# 外部能力比较与融合方案

## 状态与边界

```yaml
status: draft
canonical_owner: docs/superpowers/specs/2026-08-09-reverse-engineering-skill-factory-design.md
authority_required: user approval at milestone gates
last_verified_against: main@5d1b0ff and current M1-A working tree
supersedes: none
```

本方案比较四类外部能力，并把可借鉴方法映射到现有 M0 → M3 路线。它不授予安装依赖、执行外部仓库代码、联网调用、发布 Skill 或进入 M1-B/M2 的权限。

调研对象：

- [Understand-Anything](https://github.com/Egonex-AI/Understand-Anything)
- [product-teardown-skill](https://github.com/yanliudesign/product-teardown-skill)
- [reverse-skill](https://github.com/zhaoxuya520/reverse-skill)；用户提供的 `girethub.com` 近似拼写不作为可信来源。
- [grill-with-docs](https://github.com/mattpocock/skills) 及其 `grilling`、`domain-modeling` 组合。

## 项目 canonical 语义

外部术语进入项目之前必须映射到以下对象，禁止创建近似重复类型：

| 对象 | 本项目定义 |
|---|---|
| Artifact | 被分析的报告、Skill 目录、Git 仓库或其不可变 snapshot；原对象不是 Evidence 本身。 |
| EvidenceUnit | 指向精确 SourceSpan、带 lineage、权限、信任与 `observed/inferred` 状态的最小证据单元。 |
| Capability | 在输入、输出、前置条件、不变量、副作用、失败模式和 Evidence refs 下描述的能力节点。 |
| Methodology | 从多个 Capability 与 Evidence 推导的候选或已验证方法；单一 Case 的总结不能自动晋升。 |
| Workflow IR | 平台无关、可验证、可编译到 Codex `SKILL.md` 的工作流中间表示。 |
| Domain Pack | 通过稳定 Protocol 注册 ontology、rule、evaluator 与 output profile 的领域适配包；GTM 是第一个。 |
| Acceptance | 对明确 scope 的硬门、Evidence 与限制声明；文件存在、本地生成、Mock 或 synthetic fixture 不能替代。 |

## 能力对比

| 维度 | Understand-Anything | Product Teardown | reverse-skill | grill-with-docs | 本项目要求 |
|---|---|---|---|---|---|
| 核心价值 | 静态扫描代码、文档、配置和依赖，生成可交互知识图谱 | 从产品体验推导 JTBD、核心循环、对象模型、指标与机会 | 对目标进行逆向、案例沉淀、工具路由和复盘 | 用高压访谈暴露规格空洞，再以 Domain Model/ADR 固化决策 | Evidence-first 的通用 Reverse Core 与受门禁 Skill Factory |
| 输入真实性 | 主要依赖仓库当前文件与 import graph | 很多结论来自研究者体验与推断 | 可混合文件、网页、工具和运行结果 | 以用户陈述和文档为主 | ArtifactSnapshot + SourceSpan + provenance；观察与推断分离 |
| 输出 | file/function/class graph、layers、tour | teardown 页面/报告与机会列表 | case、journal、skill/工具路由产物 | CONTEXT/ADR 或经确认的决策 | As-Is、Improved、Capability Graph、Workflow IR、Evaluation、Skill Release |
| 执行副作用 | 图谱生成写本地 `.ua`，可保持纯静态 | 示例脚本会写本地文件、打开页面并可能引用远程图片 | 可能自动安装/启动工具、MCP、写 case/journal | 访谈后可写 CONTEXT/ADR | 默认静态；动态执行、网络和外部写入逐项审批 |
| 证据门禁 | 图谱有结构校验，但不是业务 Acceptance | prompt 驱动，缺少本项目所需 provenance/holdout | 具备复盘思路，但不满足 PostgreSQL 事实和晋升门禁 | 擅长决策澄清，不负责能力验收 | PostgreSQL append-only Evidence、holdout、反例/消融、回归、专家审批 |
| 许可/供应链 | 作为本地分析工具隔离使用 | README 宣称 MIT，但仓库未提供 LICENSE 且 API 未识别 license | 只审计官方 GitHub 仓库，不执行危险路径 | 本机已安装且与审计的官方版本一致 | 未核清许可不得 vendor、复制模板或进入发布包 |
| 适用里程碑 | M0/M1-A 辅助理解；M2 可作为 Repository Adapter 的结构信号 | M2 候选 evaluator 输入 | M1-B/M2 的治理模式参考 | 任何重大规格决策前 | 不得绕过当前 M1-A Acceptance 与 M1-B/M2 entry gate |

## 采用决策

### Understand-Anything：采用本地只读图谱能力

已在本机核验并用于当前仓库生成中文图谱。采用：

- 全仓文件与 import graph 的确定性扫描。
- file/function/class/config/document/service 等节点。
- architecture layers 与 onboarding tour。
- scan/batch/merge/validate 的可复验流水线。

不采用：

- 把 `.ua/knowledge-graph.json` 当作 canonical Capability Graph。
- 把文件关系直接解释为业务能力已验证。
- 用本地图谱替代 PostgreSQL Evidence、Acceptance 或 production topology 验收。

融合方式：M0/M1-A 仅作为 `local-derived` 导航；M2 Repository Adapter 可以消费其结构投影，但必须重新绑定 ArtifactSnapshot、EvidenceUnit 和 parser version。

### Product Teardown：采用评测框架，不 vendor 代码或模板

采用的分析维度：

- JTBD 与用户动机。
- Core Loop 与关键反馈回路。
- Object Model 与状态转换。
- North Star、Input Metrics、Guardrail Metrics。
- Friction、Risk、Opportunity 与可证伪假设。

不采用：

- 未有 LICENSE 文件时复制 prompt、HTML template、脚本或示例资产。
- 将视觉完成度、研究者体验或“看起来合理”的指标当作 Evidence。
- 运行写 Desktop、自动打开浏览器、热链图片或依赖固定本机路径的示例脚本。

融合方式：M2 新增 `ProductBehaviorEvaluator` 候选，只消费已经脱敏并绑定 Evidence 的 observation；它输出 `candidate finding`，不能直接写 Methodology 或 Opportunity 的验证状态。

### reverse-skill：只借鉴治理模式，不整包安装

采用：

- 先声明 scope contract，再开始分析。
- 显式工具/能力 registry 与路由条件。
- `Evidence → Finding → Path` 的可追溯表达。
- Case review、失败记录和工具 manifest 元数据。

拒绝：

- 自动安装/启动工具或 MCP。
- 默认联网、主动侦察、扫描或任何 offensive workflow。
- 以文件 journal/case 取代 PostgreSQL 唯一事实源。
- 单次复盘自动写入共享经验或绕过 holdout 晋升。
- 外部 Skill 自行决定权限、执行或发布。

融合方式：将 scope、routing、manifest 建模为 Workflow IR 与 Adapter metadata；Case/Evidence/lesson 状态仍落 PostgreSQL，执行仍由 approval receipt、sandbox 和 deny-by-default network 控制。

### grill-with-docs：采用决策压力测试，按项目路径落文档

本机 `grill-with-docs`、`grilling`、`domain-modeling` 已核验，无需重复安装。采用：

- 对目标、用户、边界、失败条件、权限、兼容性和验收持续追问。
- 把未决问题区分为低风险假设和必须由用户批准的架构/数据/权限决策。
- 在需要长期固化时生成 Domain Model 或 ADR。

本项目适配：

- 不默认新建根目录 `CONTEXT.md` 或任意 `docs/adr`。
- 领域术语先写入批准的设计规格或未来 `docs/governance/decisions/`。
- 访谈结论只是 decision input；必须通过项目 status/Evidence 门禁才能成为 Acceptance。

## 融合后的能力链

```text
grill-with-docs
  → 明确 Contract、未知项、审批点与验收标准

Understand-Anything
  → 静态 Structure Graph + imports + layers + tour

Repository / Report / Skill Adapter
  → ArtifactSnapshot + EvidenceUnit + As-Is Reconstruction

reverse-skill 可取模式
  → scope routing + tool manifest + Evidence→Finding→Path

Product Teardown 可取模式
  → JTBD/Core Loop/Object Model/KPI/Risk 候选评估

Reverse Core
  → Capability Graph + candidate Methodology + Workflow IR

Evaluation
  → counterexample + ablation + holdout + regression + fresh-agent

Expert approval
  → versioned Skill Release / promoted Lesson
```

所有箭头都必须保留 provenance；任何外部工具输出进入下一阶段前都只具有 `candidate` 或 `local-derived` 地位。

## 分阶段实施

### 当前 M1-A

- 保留 Understand-Anything 本地图谱，用于发现模块与文档断点。
- 固化本文件中的供应链、安全、许可和语义映射。
- 不把 Product Teardown 或 reverse-skill 引入 runtime。
- 不创建 Reverse Core schema，也不绕过 M1-A integrated Acceptance。

### M1-B

- 在已批准的 canonical contracts 上实现 ArtifactSnapshot、EvidenceUnit、Capability Graph 与 Workflow IR。
- 把 `scope contract`、routing 和 tool manifest 作为受控字段，而非可执行 prompt 约定。
- grill 结论作为 contract revision 的审批输入。

### M2

- 用户从受控候选中批准一个 Skill 与一个 GitHub 仓库。
- 分别实现 Skill Adapter、Repository Adapter 和 Evidence-bound Product Behavior evaluator。
- 许可证、安全、静态分析与动态执行审批分开。

### M3

- 只有 Owner、credential、scope、network 和 sandbox 分别批准后，才运行真实 Feishu、OpenAI、Connector 与生产故障验证。

## 验收标准

- 外部能力没有新增未经批准的 runtime dependency。
- 无外部仓库代码、模板或资产因不明许可进入项目。
- `.ua` 图谱与 canonical Capability Graph 的地位被清楚区分。
- 每个借鉴能力都有对应本项目对象、里程碑和禁止边界。
- Reverse Case、Evidence、Lesson、Release 的事实仍唯一落 PostgreSQL。
- M1-A、M1-B、M2、M3 的 entry/exit gate 未被工具安装或文档生成绕过。
