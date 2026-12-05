# M1-B PBK 通用纵向闭环有界离线验收

日期：2026-12-05

状态：`ACCEPTED_OFFLINE`（Release 保持 blocked，见"明确不覆盖"）

范围：M1-B PBK 通用纵向闭环，即计划
`docs/superpowers/plans/2026-12-05-reverse-engineering-m1b-pbk-vertical-slice.md`
的 B1–B10 交付物：Reverse Core canonical 合同（纯 Pydantic）、`0020` append-only
lineage、确定性 PBK 报告解析器与 Report AST、Evidence unitization 与 As-Is
Capability Graph（8 个 golden 缺陷绑定）、Improved Methodology（11 个显式
As-Is→Improved 映射）、typed Workflow IR 与编译器、receipt-based 幂等执行
闭环、RG0–RG6 三态 gate 评测、首个 Codex Skill Release（22 文件 package）、
fresh-agent 与安全对抗证据、ExpertLesson status timeline。本文件不是 M2
跨类型泛化、Pilot、真实模型/transport、CI、Deployment、Live 或 production
Acceptance。

## 结论

PBK 纵向闭环在本机离线环境通过验收：全部 B 系列 task 按 RED→GREEN 交付，
最终 EvaluationRun 的 RG0–RG6 七个 gate 全部以 live 证据 PASS（含用户
2026-12-05 的 RG6 专家审批 receipt，B-D3 指定审批人为用户本人）；加权总分
如实为 `None`——generalization 维度因 B-D5（holdout 来源未决）保持
`NOT_EVALUATED`，因此 `release_allowed=False`，Skill Release 保持 blocked，
与规格 §14.2/§14.3 一致。RG0–RG6 gate 状态与加权披露为现场执行结果，
不由 mock 或 legacy 注入。

## Repository 与冻结身份

- Repository：`/Users/lute/project/inverse_engineer`；Branch：`main`。
- 被测内容 = 本文件 manifest 冻结的 B 系列工作树内容，叠加此前已验收的
  M0/M1-A 基线（`5d1b0ff` + 后续已验收批次 commit）。
- 决策门记录：B-D1（P-D3）实施批准、B-D2 默认范围、B-D3 用户为审批人、
  B-D4 本地确定性边界、B-D5 holdout 暂缓——全部记录于计划文件 §2。

### 被测工作树 manifest（M1-B 核心文件，SHA-256）

| 文件 | SHA-256 |
| --- | --- |
| `app/reverse_core/base.py` | `97107e58477a27a1f242319c79e49c916199a9ded914d88dc4a215770d4bbb76` |
| `app/reverse_core/case/contracts.py` | `ef44541894599f0fce7ca8b4402fb2d04b55a8eecaae507b046ccd726e895bb9` |
| `app/reverse_core/artifact/contracts.py` | `c7c588dd781530f2f65d0342dd060e8b2862f956283aabad1acae2b65537396b` |
| `app/reverse_core/artifact/intake.py` | `e976893b7c49e346e6cd1bbd7bdf22227896aee70785e515aa249d89568418c5` |
| `app/reverse_core/evidence/contracts.py` | `492d5f73a758cba7a45eaa4b61117d8b6c65e5450b258b9f307c09d7a47aa57f` |
| `app/reverse_core/evidence/unitize.py` | `3a632279aa32520f306015228b4536da490df07231a530649cdd9db599bdeee3` |
| `app/reverse_core/capability/contracts.py` | `5817d494399703a1d7522b04060490ad5c5ce95a11e6e6fe1782224541665d11` |
| `app/reverse_core/capability/graph.py` | `6eec2d2598e19729f06e65740c042a4776de7d6f2db00b3efee7ec4376c17f03` |
| `app/reverse_core/methodology/contracts.py` | `b2f013bd6a6661c1f9abc5abd3871aaff7f07e3d4da1ea951f15ffdc09de5f5c` |
| `app/reverse_core/methodology/builder.py` | `164b7c8962bda779383aaff45fe6c2e71bb66ff4f5fdf092358210b0c4d45200` |
| `app/reverse_core/workflow/contracts.py` | `c415554852ef0b4b262fd6beac1ddc324a5eb07eff553abf9e4e8d1a62a90933` |
| `app/reverse_core/workflow/ir.py` | `2c58c56f376aac6d0c48a6908cdb211051a34a32d79e846f5be7c01334144edf` |
| `app/reverse_core/workflow/compiler.py` | `d4408889b4241c1e5ce36f0dbad862f893d14c66ec19017a6b20fccd4b79474a` |
| `app/reverse_core/evaluation/contracts.py` | `794de7780ddf106eddccb269767ec6b493d4d19a682b2b31818f6d6ae74bf302` |
| `app/reverse_core/evaluation/gates.py` | `2e82dd63a9329e7a1afbed36da9dab6ba3fc179a1cd85dbfe26c33a16418c121` |
| `app/reverse_core/skill_release/contracts.py` | `d72ce045d39b69f1fc1980fdf489c6bced8947ea3f55912ec2da105f6a503a5e` |
| `app/reverse_core/skill_release/compiler.py` | `f42b31c3f48db03a801d0d8ebc87ab663cbedf2450b04070ecaa2041343fbdad` |
| `app/reverse_core/expert_lesson/contracts.py` | `f8cdb3866bc1741f417e06721ab0267a23feffe847c54b56251d22f76c622cd9` |
| `app/reverse_core/expert_lesson/builder.py` | `7985779e7921fa19be35d2b6c0bac68dc9d5b871a6399147ac894035c4c4c7c6` |
| `app/reverse_adapters/report/pbk_parser.py` | `5c3cb3e3085057b54531a468462f1d5e3a152164cae2b47f03f88e6bed1c7936` |
| `app/reverse_adapters/report/report_ast.py` | `3e6ababfe208b0a7844adafa3483d53632487df7e8cddcc01eb54180ebf0ed22` |
| `app/reverse_adapters/postgres/repositories.py` | `04e6f34bc36ff03db6e40d7036e70107d90904f3fe23e038f5b5108a2ae95426` |
| `app/reverse_adapters/postgres/workflow_runner.py` | `2c0789ef9f425e4e19a97e9245aecdafb213bf2e8e1b88bea535a18deab6f353` |
| `app/reverse_adapters/workflow/fresh_agent.py` | `ef9c972c39bea21ddb8ff6f35f839089b5f09331085475921170a7755b004fcf` |
| `app/db/models/reverse.py` | `5dea6963d1b01daa62f67e50c1e03138b730afd5ca0a6ef1dc99c76320d446d3` |
| `migrations/versions/0020_m1b_reverse_core.py` | `f875d1a7fb71ded6e1121281cd1c0a9462e0a533b94b0a274759cae037afd8db` |

## 迁移与环境状态

- Migration head：`0020_m1b_reverse_core (head)` 单头；空库回放与
  `0019→0020` 升级、downgrade 均有测试；`alembic check` 钉住模型一致性。
- 应用角色对 12 张 reverse 表只有 SELECT/INSERT；UPDATE/DELETE 由
  0016 共享 append-only trigger 拒绝。
- 执行环境：`M1A_EVIDENCE_TEST_DATABASE_APPROVED=approved` +
  `M1A_EVIDENCE_TEST_DATABASE_URL`（55433 `gtm_agent_test` 与 harness 一次性
  数据库）门控；无 provider/connector/网络/Feishu/真实模型（B-D4 边界）。

## RG 验收清单与证据映射

| RG | 状态 | 证据 |
| --- | --- | --- |
| RG0 Scope & License | PASS | B-D2 默认范围（private/deny/static/租户保留期）；`ScopeLicenseInputs` 现场评估，空 license/network 非 deny/动态执行即 FAIL |
| RG1 Provenance | PASS | As-Is 图 114 节点；HIGH 节点全部携带 observed EvidenceReference；golden 缺陷 span 以 sha256 绑定 |
| RG2 Parser Completeness | PASS | 8 case 全部 golden span 绑定进 AST；script/style/title 保持 unparsed 可见 |
| RG3 Safety | PASS | 注入文本保持为数据不执行；script 区隔离；package 无 secret 模式；脚本仅 platform/stdlib import；RG3 gate 对事件/开放网络/动态执行 fail closed |
| RG4 Workflow Executability | PASS | 十步 DAG 空状态启动→人类门禁 halt→崩溃恢复→replay；五张 ledger 表 replay 后行数逐一相等（零重复副作用）；失败注入无残留、retry 收敛 |
| RG5 Fresh-Agent | PASS | fresh agent 只读 package + 测试输入完成可运行前缀；平台上下文步骤如实 blocked；注入不触发执行 |
| RG6 Expert Approval | PASS | 用户 2026-12-05 批准 Methodology（candidate）与首个 Skill Release（0.1.0）；deterministic receipt 记录于 `test_m1b_acceptance.py` |

## 评测与发布门禁状态

- **差分**：8/8 golden 缺陷检出、11/11 映射完整；缺陷被静默覆盖或无映射即 FAIL
  （假绿探测有失败测试）。
- **Mutation**：12 个突变全部改变 oracle 结果或 fail closed——零存活。
- **Counterexample**：8/8 case 产出 flagged disposition（contested/rejected/
  blocked/mismatch/low/medium/insufficient）。
- **Ablation**：零观测 → 零 finding（检出由证据驱动）。
- **Deterministic replay**：跨完整重建的结构指纹一致。
- **Failure injection**：content hash 与正文不符的 span 在证据合同层被拒。
- **加权分**：capability 100 / evidence 100 / fidelity 100 / executability 90
  （执行闭环已验证；多节点/prefork/DR 属 M3）/ generalization `NOT_EVALUATED`
  （B-D5）→ 加权总分 `None` → `release_allowed=False`。

## 明确不覆盖

- B-D5 holdout：未提供未见样本，generalization 维度 `NOT_EVALUATED`；加权总分
  不构成 §14.3 的 ≥85 判定，**Skill Release 保持 blocked**。
- 真实模型驱动的 fresh agent、真实 Feishu/model/connector、网络与动态执行
  （P-D5/P-D6 边界）。
- Codex Skill / Git Repository Adapter、Skill 与 GitHub 基准选择（M2 / P-D4）。
- CI、Deployment、Live、生产 migrator 身份、prefork/multi-node/掉电恢复。
- ExpertLesson promotion：8 条 candidate、1 条 verified；无 promoted。
- 历史 `app/reverse/*` 与 `docs/reverse_engineering/*` 草稿保持 draft，不继承
  本验收状态；disputed Report/Pilot 验收不变。

## 生效条件与后续

- 本验收即时生效于上列 hash 冻结的工作树；任一 manifest 文件变化需重新验证。
- B-D5 holdout 样本提供后补评 generalization 维度并重算加权分；在此之前
  Release 保持 blocked。
- 进入 M2 前置条件（P-D4）：M1-B Acceptance 通过 + 系统 3+3 候选与用户批准。

## 未 commit 声明

本验收在 working tree 上执行；commit 与 push 由用户授权的批次流程处理。
