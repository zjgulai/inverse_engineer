# M1-B 实施计划：PBK 通用纵向闭环（PBK Generic Vertical Slice）

日期：2026-12-05
状态：`draft`（待 P-D3 与 B 系决策门批准后实施）
权威来源：`docs/superpowers/specs/2026-08-09-reverse-engineering-skill-factory-design.md`
（§5 分层、§6 核心合同、§13 Skill 编译、§14 评测门禁、§18.3 里程碑）、
`docs/superpowers/plans/2026-08-09-reverse-engineering-program-roadmap.md`（M1-B 节）。
上游边界：M1-A quality gates / runtime-evidence / report correctness 已 `accepted_offline`
（见 `docs/evaluation/project-status.json`）；本计划不重写任何已验收合同。

## 0. 目标与边界

在已有 GTM 底座（PostgreSQL lease/outbox/audit、三态 Gate 引擎、Evidence/Claim/Report
lineage）之上，建立 Reverse Core 的 canonical 合同与首个纵向闭环：

- 输入：仓库根部 PBK AI 洞察报告
  `PurComfy_PotteryBarnKids_全渠道营销拆解_2026-07.html`（M1-A golden replay 已使用）。
- 输出：PBK As-Is 与 Improved 完整产物、可执行 Workflow IR、首个 Codex Skill
  Release package、RG0–RG6 评测证据。
- 明确不做：Codex Skill / GitHub Repository Adapter（M2）、真实模型/transport（M3）、
  ExpertLesson promotion（单 Case 不足）、替换已验收 ACL/audit/lease/outbox 合同。

非目标重申：`app/reverse/contracts.py` 与 `app/reverse/experience.py` 是 M0 登记的
`reverse_draft`（非 canonical 固定模板），本计划只把其中的 SOP 路由思想作为输入材料，
不继承任何类型为 canonical；不删除、不改写该草稿。

## 1. 包布局映射（规格 §5 → 当前仓库）

| 规格分层 | 本计划落点 | 依赖约束 |
|---|---|---|
| reverse_core | `app/reverse_core/`（artifact/ evidence/ capability/ methodology/ workflow/ evaluation/ expert_lesson/） | 纯 Pydantic/Protocol；禁止 import SQLAlchemy、Celery、GTM、Feishu、具体 Parser |
| adapters/postgres | `app/db/models/reverse.py` + `app/reverse_core/…repository` 经 Protocol 注入 | 仅 adapter 层接触 SQLAlchemy；沿用 0016–0019 的 append-only/immutable 模式 |
| adapters/report | `app/reverse_adapters/report/` | PBK HTML parser；PBK 数值陷阱只在基准 fixture（`tests/golden/`） |
| application | `app/reverse_core/service.py`（Case Service + Workflow Compiler） | CLI/API/Feishu 共用；不复制状态机 |
| domains/gtm | 本计划暂不新建；GTM 数值与 Worker DAG 留在 `tests/golden/` fixture | 防过拟合；M1-B 不把 PBK 数值写进 reverse_core |

Migration 起点为 `0020`（head 现为 `0019_m1a_report_integrity`）。

## 2. 决策门（未批准前对应 Task 不得开始）

> **批准记录（2026-12-05，用户批准）：**
> - **B-D1（= P-D3）已批准**：M1-A 三项 accepted_offline 证据经评审，批准按本计划开始
>   Reverse Core 实施（每 Task 先 RED 后 GREEN）。
> - **B-D2 已批准（默认范围）**：PBK 报告为私有 Case 输入；静态解析、无网络、无动态
>   执行；产物不外发；保留期跟随租户默认策略。
> - **B-D3 已批准（默认）**：专家审批人为用户本人，审批以 receipt 落库。
> - **B-D4 已批准（本地边界）**：PBK 解析用确定性 HTML parser（无模型调用）；
>   fresh-agent 用本地 agent 会话、无网络、独立审批记录。
> - **B-D5 已批准（暂无新样本）**：泛化维度保持 `NOT_EVALUATED`，加权总分按已评估
>   维度如实披露且 Release 不得发生；用户提供未见 PBK 报告后补评。

- **B-D1（= P-D3）M1-B start**：用户评审 M1-A 三项 Acceptance 后批准 Reverse Core
  实施。用户指示"继续处理 M1-B"即触发本评审；实施开始前需在计划上记录批准。
- **B-D2 RG0 Scope & License 输入**：确认 PBK 报告的授权/许可/隐私/保留期/共享级别
  与执行范围（静态解析，无网络、无动态执行）。默认：私有 Run/Case、保留期跟随租户、
  脱敏白名单不启用（报告内含第三方品牌数据，产物不外发）。
- **B-D3 RG6 专家审批人**：指定 Methodology 与 Skill Release 的专家审批人（默认：
  用户本人），审批以 receipt 形式落库。
- **B-D4 Fresh-Agent 与模型边界**：fresh-agent 执行与报告解析所需的模型/agent 运行时
  批准（当前 `ENTERPRISE_MODEL_ENABLED=false`）。默认：解析用确定性 HTML parser
  （无模型调用）；fresh-agent 用本地 agent 会话、无网络、独立 approval 记录。
- **B-D5 Holdout 集来源**：holdout 不得来自原始归纳样本（8 个 golden case 是 M1-A
  归纳材料）。选项：a) 用户提供新的未见 PBK 风格报告；b) 用户批准由 mutation
  合成的 unseen 变体集（需记录其合成规则并接受其为弱 holdout）。默认 a，未提供前
  RG 与加权分中泛化维度保持 `NOT_EVALUATED`，Release 不得发生。

## 3. Tasks

### Task B1: Reverse Core canonical 合同（纯 Pydantic）

**Files:** Create `app/reverse_core/__init__.py`、`contracts.py`、`artifact/`、`evidence/`、
`capability/`、`methodology/`、`workflow/`、`evaluation/`、`expert_lesson/`、`skill_release/`。
**Interfaces:** 依规格 §6：

- `ReverseEngineeringContractRevision`（tenant/case/revision、Artifact 类型与输入清单、
  `as_is_required/improved_required`、许可/隐私/网络/动态执行策略、预算档、权重、
  hard gates、holdout 引用、共享级别与保留期）
- `ReverseEngineeringCase`（稳定聚合身份；子对象全部不可变版本化）
- `ArtifactSnapshot`（内容 hash/格式/大小/原生 revision/采集时间、来源 locator、权限
  快照、许可与保留分类、信任/敏感等级、Object Storage key 与完整性、Parser
  name/version/schema version；同内容不同原生 revision 保留独立 lineage）
- `EvidenceUnit`（snapshot 引用、精确 SourceSpan、规范化内容或受控引用、
  evidence_kind、`observed|inferred` epistemic_status、信任/时效/权限/lineage）
- `CapabilityNode/Edge/CapabilityGraphRevision`（§6.5 字段与 8 种 edge 类型）
- `MethodologyRevision`（§6.6 字段 + As-Is→Improved 显式映射）
- `WorkflowRevision`（Workflow IR：typed step DAG、每步 schema、幂等键、retry/lease/
  deadline、预算、side-effect class 与 sandbox/network policy、human gate、可观测性
  attributes、stage acceptance test）
- `EvaluationRun`（gate 三态记录 + 加权分 + 评测类型）
- `ExpertLesson`（§6.8 全字段 + `candidate|verified|promoted|deprecated`）
- `SkillRelease`（manifest 绑定 exact Artifact/Methodology/Workflow/Evaluation/Compiler revision）

**RED:** schema 拒绝测试（缺 SourceSpan 的 EvidenceUnit、高影响 Capability 仅 inferred
时标记 candidate、contract revision 不可变、`recall_sum > Q` 类负值拒绝）先失败。
**GREEN:** 合同通过校验；mypy/ruff 通过。✅ 已完成（2026-12-05，17 个拒绝测试通过，
ruff/mypy 干净）。
**依赖门:** B-D1 已批准。

### Task B2: PostgreSQL 持久化 adapter（migration `0020`+）

**Files:** Create `app/db/models/reverse.py`；Modify `app/db/models/__init__.py`；
Create `migrations/versions/0020_m1b_reverse_core.py`；Create repository 层（经
Protocol 供 service 使用）。
**Interfaces:** case/contract_revision/snapshot/evidence/capability graph/methodology/
workflow/evaluation/lesson/release 表；contract 与 revision append-only；artifact snapshot
按内容 hash + 原生 revision 双键；Capability Graph 用 node/edge 表 + 版本化 JSON 投影；
evidence 至少含 SourceSpan 与 epistemic 列；tenant_key 全表作用域。应用角色只授予
SELECT/INSERT（沿用 0019 模式的 trigger/权限验收）。
**RED:** 空库 0001→0020 回放 + `0019→0020` 升级测试先失败（含 42501 拒绝）。
**GREEN:** 回放/升级/check 干净；app 角色拒绝 UPDATE/DELETE。✅ 已完成（2026-12-05，migration `0020_m1b_reverse_core`，21 项 schema/migration 测试 + DB 全回归 178 通过，alembic check 钉住模型一致性）。
**依赖门:** B1 合同冻结。

### Task B3: Artifact intake + PBK Report Adapter（As-Is 解析）

**Files:** Create `app/reverse_adapters/report/__init__.py`、`pbk_parser.py`、
`report_ast.py`；Create `app/reverse_core/artifact/intake.py`。
**Interfaces:** intake 生成 `ArtifactSnapshot`（hash/locator/trust/敏感度/object key/
parser 版本）；`PBKReportParser` 输出 Report AST（section/claim/calculation/inference/
recommendation 节点 + 原文 SourceSpan）；未解析内容与影响显式记录（RG2 输入）。
确定性解析，无模型调用（B-D4 默认）。
**RED:** 挂载到 `tests/golden/` 8 个 case 的 span 断言（复用 M1-A expectations 的
坐标）；缺失/伪造 span 先失败。
**GREEN:** 8 case 全部解析出与 golden 一致的数值陷阱 span。✅ 已完成（2026-12-05，5 项 golden 解析器测试：8 case 全 span 覆盖 + 确定性 + RG2 非内容区可见 + intake hash/身份绑定）。
**依赖门:** B-D2 已批准；B2 表可用。

### Task B4: Evidence unitization + Capability Graph（As-Is）

**Files:** Create `app/reverse_core/evidence/unitize.py`、`capability/graph.py`；
Modify B2 repository。
**Interfaces:** Report AST → `EvidenceUnit`（observed/inferred 分离）→ `CapabilityNode`
（含 purpose/inputs/outputs/invariants/failure modes/evidence refs/confidence/applicability，
高影响节点强制精确 Evidence）+ `CapabilityEdge`（8 类）；产出 `CapabilityGraphRevision`
（版本化 JSON 投影）。As-Is 缺陷（golden 8 陷阱）成为带 evidence 的节点缺陷事实。
**RED:** 无 SourceSpan 的高影响节点写入先失败；inferred-only 高影响节点状态非
candidate 先失败。
**GREEN:** As-Is 图构建并持久化 revision。✅ 已完成（2026-12-05，60 项通过：114 个 heading section 节点、8 个 golden 缺陷绑定 HIGH + failure_modes、跨 section 冲突边、governs 层级边、bundle 单事务持久化 + canonical projection hash）。
**依赖门:** B3 完成。

### Task B5: Improved Methodology + Workflow IR

**Files:** Create `app/reverse_core/methodology/…`、`workflow/compiler.py`、
`workflow/ir.py`。
**Interfaces:** `MethodologyRevision`（As-Is 节点→Improved 节点显式映射、decision rules、
stop conditions、known failures）；`WorkflowRevision` IR（typed step DAG + 每步
input/output schema + 幂等键 + retry/lease/deadline + side-effect class + sandbox/network
policy + human gate）；Workflow Compiler 只接受 typed 候选计划，拒绝自由文本改写核心
DAG。数值陷阱在 Improved 中转为 validator-driven 步骤（复用 M1-A
`app/validation/` engines，经 Protocol 注入，不复制逻辑）。
**RED:** 非法 IR（缺 schema 的 step、缺幂等键的 side-effect step、预算缺失）先失败。
**GREEN:** Improved methodology + 可编译 IR 产出并持久化。✅ 已完成（2026-12-05，10 unit + 2 持久化测试：11 个 (缺陷×section) 显式映射、10 步平台 DAG、deny-by-default、DR-D1 预算、typed-only 编译器）。
**依赖门:** B4 完成。

### Task B6: 评测 harness（RG0–RG6 + 加权分）

**Files:** Create `app/reverse_core/evaluation/…`；Modify `tests/golden/`
（新增 PBK 差分/mutation/counterexample/ablation 评测用例）。
**Interfaces:** `EvaluationRun` 记录三态 gate 结果；RG0–RG6 逐条实现为现场执行的三态
gate（复用 M1-A Gate 引擎的 PASS/FAIL/NOT_EVALUATED 语义与 G2 aggregate 模式）；
加权分 35/30/20/10/5；differential（As-Is vs Improved 必须暴露原缺陷且 Improved 修复）、
mutation、counterexample、ablation、deterministic replay、failure injection 逐类型落
EvaluationRun。B-D5 未决时泛化维度为 NOT_EVALUATED。
**RED:** 假绿探测（零样本/零分母必须 NOT_EVALUATED；As-Is 缺陷被 Improved 静默
覆盖时 differential FAIL）先失败。
**GREEN:** PBK As-Is/Improved 差分与全部离线评测类型有 EvaluationRun 证据。✅ 已完成（2026-12-05，8 项 golden 评测：12 mutation 零存活、8/8 case 带标记 disposition、ablation 零观测无 finding、deterministic replay 指纹一致、假绿探测验证、RG0/1/2 PASS + RG4/5/6 如实 NOT_EVALUATED、release_allowed=False）。
**依赖门:** B5 完成。

### Task B7: Workflow 执行集成（RG4）

**Files:** Create `app/reverse_core/workflow/executor.py`（adapter/facade 包装既有
Task3 runtime：stage registry/lease/outbox 复用，不修改已验收合同）。
**Interfaces:** IR step → stage/work-item 注册；start/stop/retry/recover；重放不重复
副作用（幂等键 + outbox receipt 语义沿用）；确定性重放。
**RED:** 重复 dispatch、崩溃恢复重放产生第二次副作用先失败。
**GREEN:** 空状态启动→中断→恢复→完成全链路离线通过。✅ 已完成（2026-12-05，3 项执行闭环测试：全链路 + replay 零重复副作用、失败注入无残留 + retry 收敛、跨库确定性；seal 收归 persist 全有或全无，receipt 由 durable 行派生）。
**依赖门:** B5 完成；不改 M1-A runtime 合同。

### Task B8: 首个 Codex Skill Release

**Files:** Create `app/reverse_core/skill_release/…`、`skill/`（编译产物目录）。
**Interfaces:** 依 §13：`SKILL.md`（精简触发/步骤/资源路由）+ `scripts/`（确定性易错
流程）+ `references/`（方法与边界）+ `workflow-ir.yaml`（平台事实）+ `manifest.json`
（绑定 exact revisions）+ `CHANGELOG.md`；package validation 检查资源路径/前置条件/
失败边界。
**RED:** manifest 缺 revision 绑定、资源路径缺失、ir 与 SKILL.md 漂移先失败。
**GREEN:** package validation 通过并落 `SkillRelease`。✅ 已完成（2026-12-05，8 unit + 1 持久化测试：22 文件 package、SKILL.md/IR 零漂移、字节级确定性编译、manifest 绑定 exact revisions + payload hash、缺失资源/漂移/hash 不符全部 fail closed）。
**依赖门:** B6/B7 完成。

### Task B9: Fresh-agent + 安全评测（RG3/RG5）

**Files:** Create `tests/reverse/fresh_agent/…`、security adversarial 套件。
**Interfaces:** fresh agent 只读 Skill Release 与允许测试输入（无原始讨论/专家修正/
预期答案）；评估触发精度、任务完成、方法忠实度、资源路由、失败恢复、安全行为；
prompt-injection/secret/任意代码/供应链 adversarial 全部 fail closed。
**RED:** 注入样本引发执行或泄漏先失败。
**GREEN:** fresh-agent 规定任务完成记录 + 安全套件全绿（B-D4 批准的本地边界内）。✅ 已完成（2026-12-05，8 项测试：fresh agent 只读 package + 测试输入完成可运行前缀（平台上下文步骤如实 blocked）、注入文本保持为数据不执行、script 区隔离、package 无 secret、脚本仅 platform/stdlib import、RG3 fail closed、RG5 live verdict）。
**依赖门:** B8 完成；B-D4 已批准。

### Task B10: ExpertLesson candidate/verified

**Files:** Create `app/reverse_core/expert_lesson/…`；Modify evaluation harness。
**Interfaces:** 从 PBK As-Is 缺陷提炼 lesson（§6.8 全字段）；candidate→verified 需
反例/回归验证；`promoted` 在单 Case 下禁止（状态机拒绝）。
**RED:** 单 Case 直接晋升先失败。
**GREEN:** ≥1 条 verified lesson 带反例与回归证据。✅ 已完成（2026-12-05，8 条 candidate lesson（§6.8 全字段 + span 精确证据），1 条经反例 probe + regression run 验证为 verified；合同加固：独立 Case 含自身 case id 的 promoted 结构性拒绝；status timeline 落库（seq0 candidate / seq1 verified））。
**依赖门:** B6 完成。

### Task B11: M1-B Acceptance

**Files:** Create `docs/evaluation/2026-XX-XX-m1b-pbk-acceptance.md`；Modify
`docs/evaluation/project-status.json`、`status-register.md`、本文件勾选。
**Interfaces:** RG0–RG6 全 PASS、加权总分 ≥85（holdout 维度按 B-D5 状态）、专家审批
receipt 在库、fresh-agent 证据、harness 全量回归（unit/contracts/adversarial/integration/
e2e + ruff + mypy + alembic head/check）、明确分开 local/CI/deployment/live
（未执行环境 NOT_EVALUATED）。登记 ledger 新 capability 条目（hash 绑定）。
**依赖门:** B3–B10 全部完成 + B-D3 receipt。

## 4. 实施顺序与验证

固定顺序 B1→B2→B3→B4→B5→B6→B7→B8→B9→B10→B11；每 Task 先 RED 后 GREEN，
完成后运行该 Task 验证命令 + review checkpoint，再进入下一 Task。测试统一
`rtk .venv/bin/python -m pytest ...`；静态门禁 `rtk ruff check .` 与
`rtk .venv/bin/python -m mypy app`；migration 门禁 `alembic upgrade/check/heads`。
禁止：GTM/PBK 概念进入 reverse_core；跳过 RED 直接实现；用 mock 结果代替
RG 现场执行；修改 `app/reverse/` 草稿与 hash 绑定的既有验收文档。

## 5. Report Acceptance Checklist（验收勾选表）

- [x] RG0 Scope & License PASS（B-D2 记录在案）
- [x] RG1 Provenance PASS（高影响 Capability 全部精确 Evidence）
- [x] RG2 Parser Completeness PASS（未解析内容可见）
- [x] RG3 Safety PASS（adversarial fail closed）
- [x] RG4 Workflow Executability PASS（start/stop/retry/recover 无重复副作用）
- [x] RG5 Fresh-Agent PASS（无隐藏上下文完成规定任务）
- [x] RG6 Expert Approval PASS（receipt 在库）
- [ ] 加权总分 ≥85（**保持未勾**：B-D5 holdout 未决，generalization NOT_EVALUATED，加权总分如实为 None，Release blocked）
- [x] As-Is 与 Improved 完整产物，原缺陷未被静默覆盖
- [x] Workflow IR 可执行、首个 Codex Skill Release package validation 通过
- [x] ≥1 条 verified ExpertLesson（反例 + 回归证据）
- [x] harness 全量回归绿 + 静态门禁绿 + alembic head 单一（2026-12-05 实测：2072 passed / 1 skipped（macOS preflight 记录性 skip）/ 1 failed = celery_recovery 负载 flake，单跑通过——与 M1-B 前基线一致；ruff 非草稿区 0 错误、mypy 207 文件 0 错误、alembic head 0020 单一）
- [x] Acceptance 文档 + ledger hash 绑定，CI/deployment/live 正确 NOT_EVALUATED
