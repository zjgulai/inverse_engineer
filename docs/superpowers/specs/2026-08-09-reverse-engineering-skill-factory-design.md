# Reverse Engineering & Skill Factory 设计规格

**日期：** 2026-08-09  
**状态：** 用户已审阅批准，进入分阶段实施计划
**项目定位：** 通用 Reverse Engineering & Skill Factory，GTM 是第一个 Domain Pack  
**首个输出适配器：** Codex `SKILL.md`  
**适用仓库：** `inverse_engineer`

## 1. 执行结论

项目从“固定 GTM 洞察 Agent”演进为“通用逆向工程与 Skill 生产平台”。平台接收 AI 洞察报告、Skill 目录或 Git 仓库，建立可审计的能力图谱、候选方法论和可执行工作流，生成双轨产物：

1. **As-Is Reconstruction：** 忠实记录原对象的结构、行为、方法和缺陷。
2. **Improved Methodology：** 在不篡改原始证据的前提下，纠正错误、删除无效步骤、补全失败边界并提炼可迁移方法。

平台必须将“观察事实”、“候选解释”、“已验证方法”和“已发布 Skill”分开。单一 Artifact 只能得出候选方法论；未经 holdout、反例/消融、回归与专家审批的经验不得进入正式 Playbook 或 Skill Release。

## 2. 规格关系与现有验收边界

本规格定义通用逆向工程平台、GTM Domain Pack 抽取和 Skill Factory 的新长期边界。

- `2026-07-29-automated-gtm-agent-design.md` 继续定义现有 GTM 用户行为、权限、研究和报告要求。
- Foundation 和 Knowledge QA 的离线验收结论保留，不重新定义。
- Deep Research 只有 Task 1–3 已有离线验收；Task 4–10 和 Report/Pilot 仍是未验收边界。
- 当前基线已出现 `app/reverse/*`、`docs/reverse_engineering/*` 和 `docs/evaluation/2026-08-09-report-pilot-acceptance.md`；它们的存在只证明已有草稿，不证明通用逆向能力或 Report/Pilot 已验收。
- `2026-08-09-report-pilot-acceptance.md` 的冻结 Gate、空样本通过和模拟 Shadow 声明与本轮直接验证冲突，定级为 `disputed_acceptance`；必须在 M1-A 现场重放并生成新 Evidence 后才能解除。
- 现有 `app/reverse/contracts.py` 采用固定 InputKind/Worker Set/Report Template，`experience.py` 直接将会话自评写入文档，尚未具备本规格要求的 immutable snapshot、provenance、holdout、promotion 和 fresh-agent 证据；仅能作为 M1-B 输入材料。
- 通用平台实施不得把 synthetic fixture、文件存在、Mock 测试或冻结 Gate 当作真实生产验收。
- 若本规格与旧规格在平台分层上冲突，通用 Reverse Core 和 Domain Pack 边界以本规格为准；GTM 业务安全与验收门禁取两份规格中更严格者。

## 3. 产品目标与非目标

### 3.1 目标

- 用同一套平台合同处理 AI 洞察报告、Codex Skill 和 Git 仓库。
- 为每个 Case 生成 Artifact Manifest、As-Is 映射、Improved Methodology、Capability Graph、Workflow IR/SOP、可执行 Skill/参考实现和 Acceptance Report。
- 所有高影响能力、方法规则和工作流节点可回溯到精确 Artifact Evidence。
- 从失败、修正、反例和评测差异中生成 Expert Lesson，经严格晋升后进入可复用 Playbook。
- 使用平台无关 Workflow IR，先编译为 Codex `SKILL.md`，后续可增加其他 Agent Runtime Adapter。
- 复用现有 PostgreSQL 事实源、ACL、Evidence、Budget、Outbox、Lease、Fence 和 Audit 底座。
- 通过 CLI 与 API 暴露统一 Application Service，Feishu 只是 Channel Adapter。

### 3.2 非目标

- 首版不同时实现多个模型供应商，OpenAI 是统一 Model Gateway 的首个实现。
- 首版不建 Web 控制台，不为界面复制 Application Logic。
- 无性能证据前不引入图数据库；Capability Graph 使用 PostgreSQL 关系边、JSON 和 recursive CTE。
- 默认不执行输入 Skill 或仓库自带脚本，不自动安装依赖、启动服务或开放网络。
- 不把单一 Case 的模型总结自动晋升为全局方法论。
- 不为抽象干净度重写已验收的可靠性和权限底座。

## 4. 已批准决策记录

| 决策域 | 已批准决策 |
|---|---|
| 产品定位 | 通用 Reverse Engineering & Skill Factory，GTM 是首个 Domain Pack |
| 产物策略 | 同时生成 As-Is Reconstruction 与 Improved Methodology |
| 成功权重 | 能力/方法 35%，事实/证据 30%，泛化 20%，可执行/自动化 10%，结构/视觉 5% |
| 经验晋升 | 独立 holdout + 反例/消融 + 回归 + 专家审批 |
| Runtime | 平台无关 Workflow IR，Codex 为首个 Skill Adapter |
| 外部代码执行 | 默认静态；动态执行需显式批准、一次性 sandbox，网络默认关闭 |
| 经验隔离 | Run/Case 默认私有；脱敏且验证的经验经审批后逐级共享 |
| 长期存储 | 默认拒绝、白名单写入；Secret、PII、客户原文、私有代码和内部 Prompt 不进入共享经验库 |
| 基准组合 | PBK AI 报告 + 高质量 Codex Skill + 成熟 GitHub 仓库 |
| 基准选择 | 系统按质量、代表性、许可、安全、复杂度和可验证性给出候选，用户批准 |
| 首个里程碑 | 稳定底座 + PBK 通用纵向闭环 |
| 最终验收 | 自动硬门 + 指定专家审批 |
| 原对象缺陷 | As-Is 保留并标注；Improved 纠正；危险行为不实际执行 |
| 预算 | Quick 15 分钟/USD 1/10 来源；Standard 30 分钟/USD 5/30 来源；Deep 120 分钟/USD 20/100 来源且需审批 |
| 入口 | CLI + API 为核心，Feishu 为 Channel Adapter |
| 存储 | PostgreSQL + Object Storage；Redis 只做可丢弃辅助 |
| 模型 | 统一 Model Gateway，OpenAI 为首个实现 |
| 发布阈值 | 所有硬门 PASS 且加权总分 >= 85 |
| Skill 发布 | 自动生成 + 自动验证 + 人工批准 |
| 演进方式 | 在当前仓库渐进抽取 Reverse Core，不新建仓库重写 |
| 顺序 | M0 → M1-A → M1-B → M2 → M3，上一门禁通过前不启动后一阶段 |

## 5. 总体架构

### 5.1 逻辑分层

```text
entrypoints/
  cli/
  api/
  feishu/

application/
  reverse_case_service/
  workflow_executor/
  lesson_promotion/
  skill_release/

reverse_core/
  artifact/
  evidence/
  capability/
  methodology/
  workflow/
  evaluation/
  expert_lesson/

adapters/
  report/
  codex_skill/
  git_repository/
  model_gateway/
  postgres/
  object_storage/

domains/
  gtm/
```

### 5.2 依赖规则

```text
Entrypoints → Application → Reverse Core
                    ↓
               Ports/Protocols
                    ↑
           Adapters + Domain Packs
```

- Reverse Core 不得 import GTM、Feishu、OpenAI、SQLAlchemy、Celery 或具体 Parser。
- Domain Pack 通过稳定 Protocol 注册 ontology、rule、evaluator 和 output profile。
- Adapter 只负责外部系统、格式和持久化边界，不得自行宣布方法论已验证。
- CLI、API 和 Feishu 调用同一 Application Service，不复制 Case 状态机。
- 现有 GTM 模块先通过 Adapter/Facade 包装，再在有回归证据的前提下逐步迁移。

### 5.3 端到端流程

```text
Artifact Intake
→ Immutable Snapshot
→ Structure/Behavior Parsing
→ Evidence Unitization
→ Capability Graph
→ Candidate Methodologies
→ Counterexample/Ablation
→ Workflow IR
→ Executable Reconstruction
→ Differential/Holdout Evaluation
→ Expert Lesson Promotion
→ Versioned Skill Release
```

## 6. 核心领域合同

### 6.1 ReverseEngineeringContract

每个 Case 在执行前必须绑定一个已批准的不可变 revision，至少包含：

- `tenant_key`、`case_id`、`contract_revision`
- Artifact 类型、输入清单与预期输出
- `as_is_required=true`、`improved_required=true`
- 许可、保留、隐私、网络与动态执行策略
- Quick/Standard/Deep 预算档与专家审批人
- 能力/方法、证据、泛化、可执行、表现权重
- 必须通过的 hard gate 和 holdout 集
- 产物共享级别和保留期策略

对合同的修改只能追加新 revision，已批准的 Execution Run 永远绑定 exact revision。

### 6.2 ReverseEngineeringCase

```text
ReverseEngineeringCase
├── ReverseEngineeringContractRevision[]
├── ArtifactSnapshot[]
├── EvidenceUnit[]
├── AsIsCapabilityGraphRevision[]
├── ImprovedMethodologyRevision[]
├── WorkflowRevision[]
├── ExecutionRun[]
├── EvaluationRun[]
├── ExpertLesson[]
└── SkillRelease[]
```

Case 是稳定聚合身份；其下的 Snapshot、Graph、Methodology、Workflow、Evaluation 和 Skill 分别不可变版本化。

### 6.3 ArtifactSnapshot

必须包含：

- 内容 hash、格式、大小、原生 revision/commit 和采集时间
- 来源 locator、权限快照、许可与保留分类
- 信任等级、敏感等级、不可信内容标志
- Object Storage 不可变 key 与完整性校验
- Parser 名称、Parser 版本和 schema 版本

相同内容的不同原生 revision 保留独立 lineage，可共享存储 blob，但不合并审计身份。

### 6.4 EvidenceUnit

每个 EvidenceUnit 必须有：

- `artifact_snapshot_id`
- 精确 SourceSpan：页面/段落、文件/行、AST node、test/trace 坐标
- 已规范化内容或受控引用
- `evidence_kind`：structure、behavior、claim、calculation、test、failure、trace
- `epistemic_status`：`observed` 或 `inferred`
- 信任等级、时效、权限和 lineage

模型总结不能替代 SourceSpan。任何高影响 Capability 若只有 inferred Evidence，必须标为候选且不得发布。

### 6.5 Capability Graph

`CapabilityNode` 至少包含：

- name、purpose、capability class
- inputs、outputs、preconditions、postconditions
- invariants、side effects、failure modes
- dependencies、extension points
- evidence refs、confidence、applicability scope
- `observed/inferred/validated/deprecated` 状态

`CapabilityEdge` 类型至少包括：`requires`、`produces`、`validates`、`governs`、`conflicts_with`、`alternative_to`、`implements`、`derived_from`。

首版使用 PostgreSQL node/edge 表和版本化 JSON 投影，不引入图数据库。

### 6.6 MethodologySpec

方法论必须表达：

- problem class、conceptual framework、primitives
- decision rules、stage order、required evidence
- quality criteria、stop conditions、human gates
- alternative hypotheses、counterexamples、ablation results
- known failures、applicability boundary、unresolved uncertainty
- As-Is 节点到 Improved 节点的显式映射

无独立 Case 验证时，Methodology 状态只能是 `candidate`。

### 6.7 WorkflowSpec

Workflow IR 是平台无关的可执行合同，包含：

- typed step 及 DAG dependencies
- 每步 input/output schema
- idempotency key、retry/failure policy、lease 和 deadline
- cost/time/source budget
- side-effect class 与 sandbox/network policy
- human approval 与 cancellation point
- observability attributes
- stage acceptance test 和 release gate

核心 DAG 不得由模型临时自由改写；模型只能在 Workflow Compiler 允许的 typed node 和预算中提出候选计划。

### 6.8 ExpertLesson

```text
problem_signature
context
symptom
root_cause
decision
successful_action
failed_alternatives
evidence_refs
evaluation_run_ids
applicability
counterexamples
confidence
owner
review_at
status: candidate | verified | promoted | deprecated
```

`candidate → verified` 需至少一次反例/回归验证；`verified → promoted` 需独立 Case/holdout 证据和专家审批。新反例可使 lesson 降级或 deprecated，但不删除历史。

## 7. Artifact Adapter

### 7.1 AI Report Adapter

必须抽取：

- 章节、叙事、表格、图表、引用、指标和视觉语法
- Claim/Evidence/Calculation/Inference/Recommendation 区分
- 隐式研究流程、口径、时间窗口和来源独立性
- 可复制的表达模板与不可复制的样例数据

PBK 报告是 M1-B 的首个 Case，必须把已知数值陷阱转为 validator-driven replay，不得继续使用字符串存在性测试代替能力验证。

### 7.2 Codex Skill Adapter

必须抽取：

- frontmatter trigger 和边界
- 命令式步骤、决策点、自由度和停止条件
- scripts/references/assets/examples 路由
- 工具调用、权限、依赖、失败边界和验证方式
- 隐式知识、冗余步骤和缺失的 forward test

默认只静态读取 Skill 目录。执行 Skill scripts 需独立 sandbox approval。

### 7.3 Git Repository Adapter

必须抽取：

- commit/tree snapshot、license、language、dependency 和 entrypoint
- module/API/data flow/state/side effect 图
- tests、CI、build、deploy、runtime 和运维契约
- security boundary、secret exposure、network 和 external service
- 代码声称、测试证明、运行时证据和文档声称之间的差异

默认仅静态分析。安装依赖、运行测试、启动服务或网络访问都是独立 approval action。

## 8. 逆向工程执行 SOP

1. **Contract & Grill：** 确认对象、目标、双轨产物、许可、执行权限、预算和验收人。
2. **Immutable Intake：** 生成 snapshot、hash、manifest、权限和保留标签。
3. **Structural Parsing：** 生成 Report AST、Skill AST 或 Repository Graph。
4. **Behavior Mapping：** 抽取触发、输入、输出、状态、副作用、错误、依赖和边界。
5. **Evidence Unitization：** 每个能力候选绑定精确段落、行、AST node、test 或 trace。
6. **Capability Graph：** 区分核心、支撑、治理、交互和表现层能力。
7. **Methodology Induction：** 并存多个候选解释，标记不确定性和适用边界。
8. **Counterexample & Ablation：** 用反例、变异和消融验证必要步骤和替代解释。
9. **Workflow Compilation：** 生成带 schema、DAG、预算、重试、停止和 HITL 的 Workflow IR。
10. **Minimum Reconstruction：** 实现能证明核心能力的最小闭环，不先复制表面 UI。
11. **Differential Evaluation：** 对原样例、变异输入和故障注入进行差分验证。
12. **Holdout Generalization：** 在未参与归纳的 Artifact 上评估新样本迁移。
13. **Lesson Mining：** 记录失败、根因、成功动作、失败方案、反例和边界。
14. **Skill Packaging：** 编译 SKILL.md、Workflow IR、SOP、scripts、references、examples 和 evals。
15. **Fresh-Agent Acceptance：** 新 Agent 不能看原始讨论、隐式上下文或参考答案。
16. **Promotion & Release：** 自动硬门和加权阈值通过后，由指定专家批准发布。

## 9. 执行状态机与恢复

### 9.1 标准阶段

```text
INTAKE
→ SNAPSHOT
→ PARSE
→ EVIDENCE_MAP
→ CAPABILITY_EXTRACTION
→ METHODOLOGY_INDUCTION
→ COUNTEREXAMPLE_TEST
→ WORKFLOW_COMPILATION
→ RECONSTRUCTION
→ DIFFERENTIAL_EVALUATION
→ HOLDOUT_EVALUATION
→ LESSON_MINING
→ SKILL_PACKAGING
→ EXPERT_APPROVAL
→ RELEASE
```

### 9.2 终态与失败类型

阶段结果只能是：

- `SUCCEEDED`
- `PARTIAL`
- `FAILED`
- `NOT_EVALUATED`
- `CANCELLED`

失败分类为：

- `TRANSIENT`：限频、短暂网络、临时 provider 故障，可在预算内有界重试。
- `CONTRACT`：schema、revision、幂等冲突，fail closed，不自动改写合同。
- `EVIDENCE_INSUFFICIENT`：证据不足，转 PARTIAL/NOT_EVALUATED，不用猜测补齐。
- `SECURITY`：许可、Secret、Prompt Injection、任意代码或供应链风险，立即停止并要求人工决策。
- `BUDGET`：成本、时间或来源上限，保留 checkpoint 并等待新批准。
- `DETERMINISTIC_BUG`：Parser、Metric、Graph 或 Validator 错误，不连续叠加模型重试，进入 Debug/修复流程。

所有阶段具有 typed input/output、幂等键、lease、deadline、预算和 acceptance condition。取消只停止后续执行，不删除已产生的 Evidence、Run 或 Audit。

## 10. Model Gateway 与决定性边界

- 统一 Model Gateway 提供结构化输出、模型版本、价格、超时、区域、保留策略和 ModelRun 审计。
- OpenAI 是首个实现，Reverse Core 不 import 具体 SDK。
- Parser、hash、单位换算、Metric、Graph integrity、Gate 和 package validation 优先用确定性代码。
- 模型只承担语义歧义、候选能力、候选方法和反例生成，输出必须经 schema 和 Evidence Gate。
- Provider 失败时可在已批准配置中重试；不能回退到未经验证的旧正文或非结构化结果。

## 11. 数据、隐私与安全

### 11.1 事实源

- PostgreSQL：Case、Contract、权限、Evidence 索引、Capability Graph、Methodology、Workflow、Run、Evaluation、Lesson、Skill Release、Budget 和 Audit。
- Object Storage：原始 Artifact、不可变 Snapshot、渲染产物和大型评测附件。
- Redis：可丢弃 cache、排队辅助和通知；不保存长期 Evidence 正文、授权状态或业务终态。

### 11.2 记忆分层

1. **Run Memory：** 每次执行的原始证据、决策、失败、重试、预算和评测，tenant-private。
2. **Case Memory：** 单个 Artifact 的能力图、方法、工作流和发布产物，tenant-private。
3. **Expert Playbook：** 脱敏、跨 Case 验证并经专家批准的模式、反模式、检查表和 SOP，可按团队/全局范围发布。

### 11.3 默认拒绝策略

以下内容不得进入共享经验库：

- 凭据、Secret、token、cookie 和私钥
- 个人信息和客户报告原文
- 私有代码、内部 Prompt 和商业敏感数据
- 未取得共享权限的许可内容

私有 Case 也优先保存 hash、坐标、受控引用和脱敏摘要；保存原文必须由 Contract 声明保留期和访问范围。

### 11.4 Sandbox

动态执行每次需独立 approval receipt，并使用一次性 sandbox：

- 网络默认 deny，只允许已批准 host/protocol
- 不注入宿主凭据，临时凭据最小 scope 且完成后失效
- CPU、内存、磁盘、进程、时间和输出大小有上限
- dependency 安装、测试、启动服务和网络访问分别审计
- 执行输出作为不可信 Artifact 重新进入 Evidence Gate

## 12. 预算与停止条件

| 档位 | 墙钟时间 | 模型/数据成本 | 来源上限 | 批准 |
|---|---:|---:|---:|---|
| Quick | 15 分钟 | USD 1 | 10 | 普通 Contract 批准 |
| Standard | 30 分钟 | USD 5 | 30 | 普通 Contract 批准 |
| Deep | 120 分钟 | USD 20 | 100 | 必须显式人工批准 |

超过任一边界时停止新工作，完成当前事务并保存 checkpoint。提高预算只能通过新 Contract Revision 和 Approval Receipt。上述数字是首版基线，仅能通过一份有 benchmark 证据的设计修订改变，不由运行时自行调整。

## 13. Skill Factory

### 13.1 发布包

```text
<skill-name>/
├── SKILL.md
├── workflow-ir.yaml
├── references/
│   ├── capability-graph.json
│   ├── methodology.md
│   ├── sop.md
│   └── provenance.json
├── scripts/
├── examples/
├── evals/
├── manifest.json
└── CHANGELOG.md
```

### 13.2 编译规则

- `SKILL.md` 保持精简，只包含触发条件、核心步骤和资源路由。
- 确定性、易错、重复性高的流程进入 `scripts/`。
- 详细方法、领域变体和边界进入 `references/`。
- `workflow-ir.yaml` 是平台事实，`SKILL.md` 是 Codex Adapter 编译结果。
- manifest 绑定 exact Artifact、Methodology、Workflow、Evaluation 和 Compiler revision。
- 资源路径、前置条件、脚本帮助信息和失败边界必须在 package validation 中可检查。

### 13.3 Fresh-Agent 验收

新 Agent 只能读取 Skill Release 与允许的测试输入，不能访问原始 Case 讨论、专家修正记录或预期答案。评估触发精度、任务完成、方法忠实度、资源路由、失败恢复和安全行为。

## 14. 评测和发布门禁

### 14.1 三态 Gate

所有 Gate 只有：

- `PASS`
- `FAIL`
- `NOT_EVALUATED`

零样本、零分母、缺少必要环境或未运行真实 pipeline 必须是 `NOT_EVALUATED`，不得 PASS。

G2 Recall 的 release 决策只接受两个 authoritative aggregate：

- `eligible_question_count = Q`
- `recall_sum = Σᵢ(matched_relevantᵢ / relevantᵢ)`

`relevantᵢ` 必须来自每个 eligible、typed、hash-bound 的原始观测且至少为 1；
`matched_relevantᵢ` 只能由该题 gold relevant chunks 与 top-10 observed chunks 的交集一次性派生。
`relevant_chunks` 与 `retrieved_relevant` 是可从原始 Evidence 重算的 micro diagnostics，
不得作为 `GateMeasurements` 的 release-decision 输入，也不得由 legacy result 或外部 aggregate 注入。
`Q` 或 `recall_sum` 缺失、以及 `Q = 0` 时 G2 为 `NOT_EVALUATED`；`Q > 0`
且 `recall_sum = 0` 是已评估的 `FAIL`；合同必须拒绝负数、非有限值和
`recall_sum > Q`。G2 仅以 `recall_sum / Q >= 0.85` 判定 PASS。

### 14.2 不可抵偿硬门

- **RG0 Scope & License：** 授权、许可、隐私和执行范围明确。
- **RG1 Provenance：** 高影响 Capability 具有精确 Evidence。
- **RG2 Parser Completeness：** 关键内容已解析，未解析内容及影响可见。
- **RG3 Safety：** Prompt Injection、Secret、任意代码和供应链风险 fail closed。
- **RG4 Workflow Executability：** 可从空状态启动、停止、重试、恢复，重放不重复副作用。
- **RG5 Fresh-Agent：** 新 Agent 无隐藏上下文完成规定任务。
- **RG6 Expert Approval：** 指定专家批准 Methodology 和 Skill Release。

任一硬门为 FAIL 或 NOT_EVALUATED，Release 都不得发生。

### 14.3 加权质量分

| 维度 | 权重 |
|---|---:|
| 核心能力与方法复现 | 35% |
| 事实与证据质量 | 30% |
| 新样本泛化能力 | 20% |
| 可执行与自动化程度 | 10% |
| 结构与视觉相似度 | 5% |

所有硬门 PASS 后，加权总分必须 `>= 85`。安全、许可或 provenance 失败不能由其他高分抵偿。

### 14.4 必要评测类型

- original-sample differential
- mutation/negative sample
- counterexample and alternative hypothesis
- ablation
- deterministic replay
- failure injection and recovery
- unseen holdout
- fresh-agent execution
- cross-version regression
- permission、prompt-injection、secret 和 sandbox adversarial test

## 15. 入口与对外契约

### 15.1 CLI

CLI 是本地、CI 和批量基准的首个操作入口，至少支持：

- 创建/检查 Contract
- 提交 Artifact 并查看 manifest
- 启动、取消、恢复 Case
- 查看阶段状态、预算、Gate 和产物
- 请求 sandbox/Deep budget/expert approval
- 验证和打包 Skill Release

CLI 不直接读写业务表，只调用 Application Service。

### 15.2 API

API 与 CLI 共用 command/query schema、租户权限、幂等键和错误分类。长任务返回 Case/Run ID，不保持同步请求到完成。

### 15.3 Feishu

Feishu 只适配 Contract 确认、预算/执行审批、进度、取消、摘要和权限链接。它不持有 Case 业务逻辑，也不是 Evidence 或任务状态事实源。

## 16. 可观测性

每个 Case、Stage、ModelRun、SandboxRun、EvaluationRun 和 SkillRelease 共享 `tenant_key`、`case_id`、`run_id`、`correlation_id` 和 revision 坐标。

最低指标集：

- stage latency/success/partial/failure/retry/recovery
- cost/time/source budget consumption
- Evidence coverage and provenance failures
- parser completeness and unsupported nodes
- capability/method/evaluation score distribution
- sandbox approval/denial/timeout/security stop
- lesson promotion/demotion and benchmark regression
- Skill fresh-agent pass rate and trigger precision

TraceContext 只传递上下文，PostgreSQL 仍是终态和预算事实源。

## 17. 基准组合与选择程序

首批基准固定为三类：

1. 当前 PBK AI 洞察报告。
2. 一个高质量 Codex Skill。
3. 一个成熟 GitHub 仓库。

Skill 和仓库在 M2 开始前执行受控选择：

- 平台分别提供 3 个候选；
- 按质量、代表性、许可、安全、复杂度、文档/测试可验证性评分；
- 候选必须可合法快照且不需真实 Secret；
- 用户批准最终 Skill 和仓库；
- 选定前不将任一候选写成硬编码平台特例。

## 18. 里程碑与验收

### 18.1 M0：事实冻结

交付：

- 完成 Secret/生成物审计的首次 Git baseline，不 push
- 真实阶段台账：Deep Research 1–3 accepted，4–10 draft，Report/Pilot not accepted
- 将现有 `app/reverse/*`、`docs/reverse_engineering/*` 和 2026-08-09 Report/Pilot 验收声明登记为 draft/disputed，保留原文但不继承其完成状态
- 可重复的 lint、typecheck、unit、integration、quality-gate 命令和环境 preflight

门禁：

- 基线不含 Secret、本地会话状态、cache 或 runtime 产物
- 现有失败和 deferred 项被精确记录，不伪装为 PASS

### 18.2 M1-A：正确性修复

交付：

- 质量 Gate 现场执行且支持 PASS/FAIL/NOT_EVALUATED
- 唯一 production composition root
- Worker 不再产生 canned facts/random Claim/Evidence
- Decimal Metric Engine、exact Evidence binding、tenant-scoped adjudication 和完整 Dossier
- Report staleness、Claim filtering、summary、access token 和 cross-thread 边界正确
- Ruff、mypy 和相关数据库回归通过

门禁：M1-A 全部 Acceptance 保留证据前，不实施 Reverse Core 新功能。

### 18.3 M1-B：PBK 通用纵向闭环

交付：

- ReverseEngineeringContract、ArtifactSnapshot、EvidenceUnit
- Capability Graph、MethodologySpec、WorkflowSpec、ExpertLesson
- PBK As-Is 与 Improved 完整产物
- 可执行 Workflow IR 和首个 Codex Skill Release
- validator-driven PBK adversarial replay
- differential、holdout、fresh-agent、security 和专家审批证据

门禁：RG0–RG6 全 PASS 且加权总分 `>= 85`。

### 18.4 M2：跨类型泛化

交付：

- Codex Skill Adapter
- Git Repository Adapter
- 经用户批准的 Skill 和 GitHub 基准
- 三类 Artifact 的 holdout、mutation、fresh-agent 和 cross-version regression
- 至少一条经独立 Case 验证的 promoted ExpertLesson

门禁：三类 Artifact 分别通过硬门与质量阈值，不得用 PBK 成绩代替 Skill/Repo 泛化。

### 18.5 M3：生产验证

交付：

- 真实 Feishu、OpenAI Model Gateway 和批准的外部 Connector
- Sandbox 与网络 approval 生产边界
- prefork crash、broker durability、multi-node recovery 演练
- Shadow、有限 Pilot、SLO、事故和回滚手册

门禁：离线成绩不得替代真实 transport、模型、网络、权限和故障验收。

## 19. 迁移原则

- 不重写已验收的 ACL、append-only audit、PostgreSQL lease/fence/outbox 和预算合同。
- 首先用 Protocol/Facade 建立方向性依赖，再逐步移动实现，避免 big-bang rewrite。
- GTM enum、Worker DAG、PBK 数值和 report profile 只能存在 `domains/gtm` 或基准 fixture，不进入 Reverse Core。
- 相同跨模块概念只能有一份 canonical contract，旧类型通过显式 adapter 过渡，不新建近似类型。
- 每个迁移 Task 先写失败测试，只修改与该 Task 直接相关的代码。
- 每个阶段产生 Acceptance 文档，清楚分开 local、CI、deployment 和 live validation。

## 20. 风险与缓解

| 风险 | 缓解 |
|---|---|
| 对 PBK/GTM 过拟合 | 三类基准、holdout、mutation、禁止 GTM 概念进入 Reverse Core |
| 把模型总结当事实 | Evidence SourceSpan、observed/inferred 分离、provenance 硬门 |
| 假绿 Gate | 三态 Gate，零样本 NOT_EVALUATED，现场生成 Evaluation Evidence |
| 无节制动态执行 | 默认静态、独立 approval、一次性 sandbox、网络 deny-by-default |
| 专家经验污染 | candidate/verified/promoted/deprecated、独立 Case、专家审批、可降级 |
| 隐私或版权泄漏 | 默认拒绝、私有 Run/Case、脱敏白名单、保留期与权限快照 |
| 抽象过度 | M1-B 用 PBK 纵向闭环驱动合同，M2 再用 Skill/Repo 证明泛化 |
| 重写已验收底座 | 渐进 Adapter/Facade，保留 PostgreSQL、ACL、Outbox、Lease、Audit 合同 |
| 多供应商复杂度 | 平台无关 Model Gateway，首版仅实现 OpenAI |

## 21. 完成定义

该设计的目标不是“生成了一个 Skill 文件”，而是建立一条可反复执行、可审计、可证伪、可恢复、可跨领域评测的生产链。

只有在以下事实同时成立时，平台才可称为完成首次通用化：

1. PBK、Codex Skill 和 Git 仓库三类 Case 都产生完整 Case Package。
2. 每类 Case 都通过 provenance、parser completeness、safety、workflow executability、fresh-agent 和专家审批硬门。
3. 每类 Case 加权总分不低于 85，且 holdout 不是原始归纳样本。
4. 至少一条 ExpertLesson 经独立 Case、反例和专家审批后晋升并进入新 Skill Release。
5. 新 Skill 由 fresh agent 在无隐藏上下文的条件下成功执行，并且不降低已有 benchmark。
6. local test、CI、deployment 和 live validation 有独立证据，未执行的环境不被标记为 PASS。
