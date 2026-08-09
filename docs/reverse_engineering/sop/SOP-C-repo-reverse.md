---
name: sop-c-github-repo-reverse-engineering
description: SOP-C GitHub 仓库 / 代码库逆向工程。给定任意 GitHub URL 或本地代码库，AI 按六个阶段逆向出：架构概览、核心数据流、关键抽象、扩展点、反模式，并产出可复用组件清单和架构摘要。触发场景：「分析这个仓库」「逆向这个项目」「理解这个代码库的核心设计」「从这个 repo 学习什么可以用」「这个仓库有什么值得借鉴的」。
---

# SOP-C：GitHub Repo / 代码库逆向工程

**适用 InputKind**：`github_repo`、`codebase_snap`  
**产出类型**：`architecture_summary`（默认）或 `sop_and_system_design`  
**Worker 集合**：`repo_reverse`（待实现）  
**报告模板**：`repo_reverse`（七节）

---

## 执行前检查清单

- [ ] 已获取仓库访问权限（URL 或本地路径）
- [ ] 已确认仓库语言和主要技术栈
- [ ] 已确认逆向目的（「学习架构」/「复用组件」/「理解设计决策」/「全部」）
- [ ] 已运行 `codegraph_status` 确认代码图谱是否已建立（如未建立，先建立）
- [ ] 已获取 README 和主要文档

---

## Phase 1：架构概览（Architecture Scan）

**目标**：在读任何代码之前，先建立项目的**整体心智模型**。

**执行步骤**（优先使用 codegraph，不要先 grep）：

1. **目录结构分析**：`codegraph_files(format="tree")` → 识别模块边界
2. **顶层入口点**：找到 `main.py` / `index.ts` / `main.go` 等入口
3. **模块依赖图**：`codegraph_explore("architecture modules dependencies")` → 识别哪些模块依赖哪些
4. **技术栈识别**：`pyproject.toml` / `package.json` / `Cargo.toml` → 框架和关键依赖
5. **规模估算**：文件数、代码行数、测试覆盖率（`wc -l` + `ls` 快速扫描）

**关键问题**（必须回答）：

- 这个项目的**核心价值**是什么（一句话）？
- 它解决了什么**之前没有好解决方案**的问题？
- 项目的**主要边界**在哪里（什么是内部的，什么是外部的）？

**输出格式**：

```yaml
project_purpose: "[一句话核心价值]"
key_problem_solved: "[之前没有好解决方案的问题]"
module_count: N
total_loc: N
primary_language: "[语言]"
framework: "[主要框架]"
external_dependencies: ["依赖1 → 用途", "依赖2 → 用途"]
boundary: 
  internal: ["内部的"]
  external: ["外部依赖/用户/系统"]
```

---

## Phase 2：核心数据流追踪（Data Flow Tracing）

**目标**：找出项目的**主干执行路径**——从输入到输出最重要的那条线。

**执行步骤**：

1. **找入口**：用户/外部系统如何触发这个项目（HTTP 请求 / 命令行 / 消息队列）
2. **追数据流**：`codegraph_explore("input processing output flow")` 追主干路径
3. **识别转换点**：数据在哪里被解析、验证、转换、持久化、返回
4. **识别 side effects**：在主干路径上，什么会产生外部副作用（写 DB / 发消息 / 写文件）

**方法论**：

```
外部输入
  ↓ [解析/验证层]
内部 DTO/Model
  ↓ [业务逻辑层]  ← 核心，重点分析
持久化状态
  ↓ [序列化层]
外部输出
```

**输出格式**（数据流 Mermaid）：

```
flowchart LR
    INPUT["外部输入"] --> PARSE["解析/验证"]
    PARSE --> CORE["核心业务逻辑"]
    CORE --> PERSIST["持久化"]
    CORE --> OUTPUT["输出"]
```

---

## Phase 3：关键抽象识别（Key Abstraction Identification）

**目标**：找出项目中最重要的**Protocol / Interface / Contract**——这些是项目设计者认为最稳定的边界。

**执行步骤**：

1. **找 Protocol/Interface**：`codegraph_search("Protocol|Interface", kind="interface")`
2. **找核心 Model**：`codegraph_search("ContractModel|BaseModel|Schema")`
3. **评估稳定性**：哪些抽象有最多实现？哪些被最多地方导入？（`codegraph_callers`）
4. **评估设计意图**：注释/docstring 中说明了什么设计原则？

**关键发现点**：

- **最重要的 Protocol**：整个系统中，如果这个接口改变，影响最广
- **最稳定的 Contract**：从不/很少修改的数据结构（往往是跨模块边界的 DTO）
- **隐式约定**：代码中有但没有显式 Protocol 定义的接口约定

**输出格式**：

```yaml
key_protocols:
  - name: "[Protocol 名]"
    location: "[文件:行号]"
    implementors: N
    callers: N
    stability: "high|medium|low"
    design_intent: "[注释摘要]"
stable_contracts:
  - "[Contract 名] → [描述]"
implicit_conventions:
  - "[隐式约定描述]"
```

---

## Phase 4：扩展点定位（Extension Point Locator）

**目标**：找出设计者**预留的扩展钩子**——这些地方是「添加新功能而不修改旧代码」的正确入口。

**执行步骤**：

1. **注册表模式**：找 `Registry` / `register()` / `Plugin` / `Factory` 模式
2. **配置注入点**：找通过配置切换行为的地方（`settings.xxx_enabled`）
3. **抽象基类**：找 `ABC` / `Protocol` 有多个实现的地方
4. **事件/钩子系统**：找 `emit` / `subscribe` / `hook` / `middleware` 模式
5. **策略模式**：找同一接口有多个可替换实现的地方

**输出格式**：

```yaml
extension_points:
  - type: "registry|config|abstract|event|strategy"
    location: "[文件:行号]"
    how_to_extend: "[具体扩展方法]"
    example: "[已有实现的例子]"
    effort: "low|medium|high"
```

---

## Phase 5：反模式与被迫决策（Anti-Pattern Detection）

**目标**：识别项目中哪些设计是**被迫的**（非最优），而不是「照抄这个」的陷阱。

**被迫决策的信号**：

- 注释中有 `# TODO: refactor`、`# FIXME`、`# workaround`
- 过长的函数（> 100 行）没有明显的分解理由
- 过多的 `isinstance` 检查（类型分派没有用多态）
- 过深的嵌套（> 3 层）
- 魔法数字没有命名常量
- 重复代码（同样逻辑出现 3+ 次）
- 过重的 runtime 层（在本项目中：runtime 代码量 ~30%，相对业务逻辑偏厚）

**关键区分**：

- **设计决策**：「我们选择 X 而不是 Y，因为 Z」→ 值得理解，可以借鉴
- **被迫决策**：「我们用了 X 因为当时没有更好的选项」→ 注意，可能是技术债
- **错误决策**：「这个决策现在看是错的，但改动代价太高」→ 避免复制

**输出格式**：

```yaml
anti_patterns:
  - location: "[文件:行号]"
    type: "[反模式类型]"
    severity: "critical|major|minor"
    root_cause: "被迫|技术债|错误决策"
    recommendation: "[如果重来应该怎么做]"
forced_decisions:
  - "[决策描述] → [为什么被迫] → [更好的替代方案]"
```

---

## Phase 6：可复用组件清单（Reusable Component Inventory）

**目标**：产出一份「可以直接 copy/adapt 到其他项目的组件清单」。

**评估标准**：

| 标准 | 说明 |
|------|------|
| 自包含性 | 组件的依赖是否最小化，可以独立提取？ |
| 通用性 | 去掉领域特定逻辑后，是否仍然有价值？ |
| 质量 | 有测试？有文档？错误处理完整？ |
| 稳定性 | 接口是否稳定，不随业务逻辑频繁变化？ |

**评分**：每个候选组件 1–5 分，≥ 4 分才列入清单。

**输出格式**：

```markdown
## 可复用组件清单

### [组件名] (评分: N/5)
- **位置**：`app/xxx/yyy.py:L1-L100`
- **功能**：[一句话描述]
- **如何提取**：[提取步骤，需要修改哪些依赖]
- **适用场景**：[什么情况下可以复用]
- **注意事项**：[使用时的限制和已知问题]
```

---

## 检查清单：本 SOP 完成标准

- [ ] Phase 1：架构概览 YAML 完整，核心价值一句话已确定
- [ ] Phase 2：数据流 Mermaid 图完整，side effects 已标注
- [ ] Phase 3：关键抽象 YAML 完整，稳定性评估完成
- [ ] Phase 4：扩展点清单完整，每个扩展点有具体扩展方法
- [ ] Phase 5：反模式已识别并区分「被迫/技术债/错误」
- [ ] Phase 6：可复用组件清单完整，每个组件有提取步骤
- [ ] 产出物写入 `docs/reverse_engineering/experience_log/YYYY-MM-DD-<repo名>.md`
- [ ] 触发经验萃取器记录本次逆向的学习

---

## 已知陷阱

1. **先读 README 可能误导方向**：README 描述的是「应该是什么」，代码是「实际是什么」，两者常有偏差
2. **测试比文档更可信**：测试展示了代码的实际使用方式，往往比注释更准确
3. **不要把代码量等同于复杂度**：很多大型 runtime 层的存在是为了稳定性，不是业务复杂性
4. **扩展点可能已经「锈死」**：注册表存在不等于可以轻松扩展，检查实际扩展的难度
5. **架构图可能过时**：文档中的架构图比代码滞后，以代码为准
6. **被迫决策最有学习价值**：为什么被迫比怎么实现更值得学习
