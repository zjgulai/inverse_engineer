# M2 基准候选短名单（P-D4 输入）

日期：2026-12-05
状态：`draft`（待用户按 P-D4 批准最终 Skill 与 GitHub 仓库）
权威来源：`docs/superpowers/specs/2026-08-09-reverse-engineering-skill-factory-design.md`
§7.2（Codex Skill Adapter）、§7.3（Git Repository Adapter）、§17（选择程序）、
`docs/superpowers/plans/2026-08-09-reverse-engineering-program-roadmap.md`（M2 节）。

前置确认：M1-B Acceptance 已通过（`docs/evaluation/2026-12-05-m1b-pbk-vertical-slice-acceptance.md`），
P-D4 的进入条件满足。候选信息为本会话对公开仓库页面的实时核查，非训练记忆。

## 选择程序（§17）

- 平台分别提供 3 个候选；按质量、代表性、许可、安全、复杂度、文档/测试可验证性评分（每项 0–5）。
- 候选必须可合法快照且不需真实 Secret——全部候选已核查许可与内容形态。
- 用户批准最终 Skill 与仓库；**选定前不将任一候选写成硬编码平台特例**（M2 实施开始前的硬约束）。

## Codex Skill 候选（来源仓库：`anthropics/skills`，Agent Skills 规范：YAML frontmatter（name/description）+ 指令 + 可选 scripts/references）

| # | 候选 | 质量 | 代表性 | 许可 | 安全 | 复杂度 | 文档/测试可验证性 | 总分 | 理由 |
|---|---|---|---|---|---|---|---|---|---|
| S1 | **`skills/pdf`** | 5 | 5 | 5 | 4 | 3 | 4 | **26** | 文档技能族核心；携带**真实确定性 Python 脚本**（提取/处理流程），与 M2「确定性易错流程进 scripts/」的适配器逆向目标最契合；forward test 可实测（对样本 PDF 运行提取并比对输出）。脚本会执行代码，沙箱边界需按 P-D5 单独批准 |
| S2 | **`skills/mcp-builder`** | 5 | 4 | 5 | 4 | 4 | 4 | **26** | 多资源路由最丰富的开发技能（references + 模板 + 脚本），能充分考验 frontmatter/资源路由/失败边界的逆向 |
| S3 | **`skills/skill-creator`** | 4 | 5 | 5 | 4 | 3 | 5 | **26** | 元技能（创建新技能）；forward test 最自然——其产物可用 Agent Skills 规范（`spec/`）机械验证 |

同仓库其余技能（文档族 pptx/xlsx/docx、创意类）与上述三类覆盖面重叠或可验证性较弱。
**推荐：S1 `skills/pdf`**（确定性脚本密度最高，逆向产物最可实测）。

## GitHub 仓库候选（成熟 Python 库）

| # | 候选 | 质量 | 代表性 | 许可 | 安全 | 复杂度 | 文档/测试可验证性 | 总分 | 理由 |
|---|---|---|---|---|---|---|---|---|---|
| R1 | **`encode/httpx`** | 5 | 5 | 5 | 5 | 4 | 5 | **29** | BSD-3-Clause；分层 client/transport 架构 + sync/async 双面，与我们自身 adapter 分层同构；README 明示 **100% test coverage**；mkdocs API 文档齐全；GitHub Actions CI |
| R2 | **`pallets/click`** | 5 | 5 | 5 | 5 | 3 | 5 | **28** | BSD-3-Clause；可组合命令架构（decorator/params/group）；文档与测试成熟；规模较小、逆向闭环最快 |
| R3 | **`psf/requests`** | 5 | 5 | 5 | 5 | 3 | 4 | **27** | Apache-2.0；最广泛使用的 Python HTTP 库；但内部风格较旧、无 100% 覆盖声明，数据流/状态逆向的可验证性弱于 R1 |

**推荐：R1 `encode/httpx`**（分层架构对 Git Repository Adapter 的 module/API/data/state/side
effect graph 最有训练价值，且 100% 覆盖声明使 holdout/cross-version regression 有硬基准）。

## 快照合法性与安全核查

- S1–S3：Apache-2.0（repo 明示，含文档族），纯文档/代码内容，无需任何 Secret。
- R1：BSD-3-Clause；R2：BSD-3-Clause；R3：Apache-2.0——均允许复制与再分发（保留许可声明），
  快照为公开源码，无凭据/私有数据。
- 全部候选的 M2 逆向默认**静态**：任何 install/test/start/network 均需 P-D5 独立批准。

## P-D4 决策记录（2026-12-05，用户批准）

- [x] 批准 Skill：**S2 `anthropics/skills·mcp-builder`**（Apache-2.0；多资源路由最丰富的
      开发技能，能充分考验 frontmatter/资源路由/失败边界的逆向）
- [x] 批准 GitHub 仓库：**R1 `encode/httpx`**（BSD-3-Clause；分层 client/transport 架构 +
      sync/async 双面 + 100% coverage 声明，holdout/cross-version regression 有硬基准）
- [x] 确认未被批准的候选（S1 `skills/pdf`、S3 `skills/skill-creator`、R2 `pallets/click`、
      R3 `psf/requests`）不得硬编码进平台（§17 硬约束）；它们仅在 M2 内作为受控对照
      短名单保留于本文件。

M2 细化实施计划按路线图规则（前置 Acceptance 通过后成文）另立文件：
`docs/superpowers/plans/2026-12-05-reverse-engineering-m2-cross-type-generalization.md`（B-S/B-R
系列 task，前置：P-D4 本记录 + P-D5 动态执行逐项批准）。
