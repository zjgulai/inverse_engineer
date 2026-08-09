---
name: sop-b-skill-reverse-engineering
description: SOP-B Skill/Prompt 工作流逆向工程。给定任意 SKILL.md、prompt 文件或工作流描述，AI 按五个阶段逆向出：意图模型、决策树、依赖图谱、核心框架，并产出可直接使用的新 SKILL.md。触发场景：「逆向这个 skill」「理解这个 prompt 是怎么工作的」「帮我改造这个工作流」「从这个 skill 萃取核心框架」。
---

# SOP-B：Skill / Prompt 工作流逆向工程

**适用 InputKind**：`skill_file`  
**产出类型**：`skill_md`（默认）或 `framework_doc`  
**Worker 集合**：`skill_reverse`（待实现）  
**报告模板**：`skill_reverse`（七节）

---

## 执行前检查清单

- [ ] 已获取完整的 SKILL.md 文本（或完整 prompt 文本）
- [ ] 已确认 skill 的触发场景描述（`description` 字段）
- [ ] 已了解 skill 所处的生态（opencode / Claude Code / 其他 AI 平台）
- [ ] 已确认期望产出类型：新 SKILL.md / 框架文档 / 两者都要

---

## Phase 1：意图与触发条件提取（Intent Extraction）

**目标**：精确理解这个 Skill 解决什么问题，何时触发，为谁服务。

**执行步骤**：

1. **核心意图**（一句话）：这个 Skill 的存在解决了什么核心痛点？
2. **触发条件**：
   - 显式触发词（`description` 中的关键词）
   - 隐式触发条件（场景特征，不是关键词匹配）
   - 反触发条件（什么情况下**不**应该使用）
3. **用户画像**：使用这个 Skill 的人是谁？期望得到什么输出？
4. **成功标准**：Skill 执行完成的标志是什么？

**输出格式**：

```yaml
core_intent: "[一句话核心意图]"
trigger_keywords: ["词1", "词2"]
trigger_scenarios:
  - "[场景描述1]"
  - "[场景描述2]"
anti_triggers:
  - "[不应触发的场景1]"
user_profile: "[用户描述]"
success_criteria: "[完成标准]"
```

---

## Phase 2：决策树映射（Decision Tree Mapping）

**目标**：把 Skill 内部隐式的「如果…则…」逻辑显式化为可执行的决策树。

**执行步骤**：

1. **主干流程**：识别 Skill 的顶层执行路径（线性还是分支）
2. **分支识别**：找出所有条件分支（`if/else`、`case`、`switch` 等逻辑）
3. **默认值**：每个分支的默认选择是什么？
4. **终止条件**：什么情况下停止执行？
5. **错误路径**：Skill 如何处理异常或不满足条件的情况？

**输出格式**（Mermaid flowchart）：

```
flowchart LR
    START["输入"] --> C1{"条件1"}
    C1 -->|是| PATH_A["路径A"]
    C1 -->|否| PATH_B["路径B"]
    PATH_A --> C2{"条件2"}
    ...
```

**特别注意**：
- 找出所有「隐式假设」——Skill 假设用户已具备什么上下文？
- 找出所有「未处理的分支」——什么情况下 Skill 会沉默或产出质量下降？

---

## Phase 3：依赖图谱分析（Dependency Analysis）

**目标**：识别 Skill 依赖的所有外部能力和资源。

**依赖分类**：

| 类型 | 描述 | 示例 |
|------|------|------|
| 工具依赖 | 需要哪些 MCP 工具/函数 | `bash`, `read`, `search_graph` |
| 知识依赖 | 需要哪些领域知识才能正确执行 | 「理解 MECE 框架」 |
| 上下文依赖 | 需要什么前置信息 | 「需要 PR URL」「需要 git log」 |
| 平台依赖 | 只在哪些平台上有效 | 「仅限 opencode」 |
| 时间依赖 | 结果是否受时间影响 | 「依赖最新文档」 |

**输出格式**：

```json
{
  "tool_dependencies": ["工具名 → 用途"],
  "knowledge_dependencies": ["领域知识点"],
  "context_dependencies": ["前置上下文"],
  "platform_constraints": ["平台限制"],
  "temporal_sensitivity": "low|medium|high"
}
```

---

## Phase 4：可迁移性评估（Transferability Assessment）

**目标**：判断哪些部分可以直接复用，哪些是高度领域特定的。

**评估维度**：

1. **通用性比率**：核心逻辑有多少比例是领域无关的？（目标：≥ 60% 通用）
2. **领域锁定点**：哪些步骤只对特定领域有效？（如「GTM 渠道分析」）
3. **可参数化部分**：哪些硬编码值可以变成参数？
4. **可提炼的设计模式**：这个 Skill 体现了什么更通用的设计模式？

**常见可迁移的设计模式**：

- `Phase → Checklist → Output` 模式（任何多步骤工作流）
- `Scan → Flag → Classify → Report` 模式（任何审计类 Skill）
- `Extract → Validate → Transform → Persist` 模式（任何数据处理 Skill）
- `Hypothesis → Evidence → Verdict` 模式（任何裁决类 Skill）

**输出格式**：

```yaml
transferability_ratio: 0.72  # 72% 通用
domain_locked_steps:
  - "步骤N: [为什么领域特定]"
parameterizable:
  - "硬编码值X → 参数P"
design_patterns:
  - "模式名: [描述]"
```

---

## Phase 5：新 SKILL.md 生成（New Skill Synthesis）

**目标**：基于以上分析，生成一个更清晰、更可迁移的 SKILL.md。

**必须包含的 SKILL.md 结构**：

```markdown
---
name: [kebab-case，最长64字符]
description: [第三人称，WHAT+WHEN，最长1024字符]
---

# [Skill 名称]

## 核心意图
[从 Phase 1 提取]

## 触发条件
[明确的触发词和场景]

## 执行流程
[每个 Phase 的简明描述，带检查清单]

## 已知限制
[Phase 3/4 识别的限制和陷阱]

## 与其他 Skill 的关系
[依赖/被依赖关系]
```

**质量标准**：

- [ ] `description` 中有明确的触发场景（WHEN）
- [ ] 每个 Phase 有明确的输出格式
- [ ] 至少识别了 3 个「已知陷阱」
- [ ] 通用设计模式已提炼并命名
- [ ] 反触发条件已明确（避免错误触发）

---

## 检查清单：本 SOP 完成标准

- [ ] Phase 1：意图和触发条件 YAML 输出完整
- [ ] Phase 2：决策树 Mermaid 图完整，未处理分支已标注
- [ ] Phase 3：依赖图谱 JSON 输出完整
- [ ] Phase 4：可迁移性比率已计算，设计模式已命名
- [ ] Phase 5：新 SKILL.md 已生成，质量标准全部通过
- [ ] 产出物写入 `docs/reverse_engineering/experience_log/YYYY-MM-DD-<skill名>.md`
- [ ] 触发经验萃取器记录本次逆向的学习

---

## 已知陷阱

1. **不要把 Skill 的执行顺序当作逻辑顺序**：很多 Skill 的步骤顺序是约定俗成的，不是唯一正确顺序
2. **隐式假设比显式假设危险**：Skill 作者假设用户知道的事情，通常是最容易出错的地方
3. **`description` 经常过于简略**：真实触发条件往往比 description 描述的更广或更窄
4. **工具依赖可能是历史遗留**：某些工具依赖可能是「当时唯一可用」而非「最优选择」
5. **不要把「能执行」等同于「设计良好」**：Skill 能工作不等于它的设计值得复用
