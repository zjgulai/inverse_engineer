# 文档生命周期与权威性规则

## 目的

本规则防止把“文件存在”“计划 checkbox”“本地工具输出”或“模拟结果”误写成已验收能力，并确保目录迁移不会破坏 Evidence lineage。

## 权威性顺序

发生冲突时按以下顺序判断：

1. 用户当前明确批准的范围与 `AGENTS.md` 不可变规则。
2. 已批准的 canonical 设计规格和领域合同。
3. `docs/evaluation/project-status.json` 的 machine-readable 状态及其 hash-bound Evidence。
4. 对应 Acceptance 正文明确覆盖的范围。
5. Active plan、操作指南与实现代码。
6. Generated view、本地能力图谱、草稿和历史材料。

低权威文档不能覆盖高权威边界。代码存在、测试 fixture 绿色或计划完成均不能单独升级 `verification`。

## 生命周期状态

### `canonical`

已批准且当前生效的合同、规格或机器事实源。修改必须说明兼容性、影响范围和验证方式。若被其他文件 hash 绑定，修改后必须同步所有引用者。

### `accepted_offline`

Acceptance Evidence 明确证明的离线范围。必须同时保留 exclusions 和 limitations；禁止省略 `synthetic`、`fake boundary`、`single-process` 等限制。

### `generated`

由 canonical 输入确定性生成的只读投影。文件头必须指向生成器和输入；漂移时重生成，不手工修补结果。

### `draft`

未完成 Acceptance 的设计、计划、实现说明或候选合同。可用于评审与实现，不可用于对外声明能力已存在。

### `disputed`

历史结论与直接证据冲突。正文和原 hash 保留，文件头与目录必须醒目标识；只有新 Evidence 和新的 Acceptance 能解除，不能原地改写历史制造绿色。

### `archive`

不再 active，但仍需追溯的计划、规格或证据。归档不是删除，也不改变其原始验收范围。

### `local-derived`

本地分析工具生成、可再生、未写入 PostgreSQL 事实账本且未形成 Acceptance 的产物，例如 `.ua/knowledge-graph.json`。只能辅助导航、差异分析和文档发现。

## 建议文档头

新增长期文档应在标题后表达以下事实；历史 Evidence 不为统一格式而改写：

```yaml
status: draft | canonical | generated | disputed | archive | local-derived
canonical_owner: <spec path | ledger path | team/role>
authority_required: <none | user approval | owner approval>
last_verified_against: <commit, schema head, or evidence id>
supersedes: <path or none>
```

## 路径、hash 与生成视图

- `project-status.json` 是状态事实源；`status-register.md` 是只读生成视图。
- 移动任何 `evidence_refs[].path` 前，必须在同一批次更新 path、重新计算 SHA-256、重生成 register，并运行状态测试。
- 迁移前后内容相同不等于 Evidence 身份自然延续；必须留下 old path → new path 映射和迁移批次记录。
- Acceptance 正文只归档，不为适配新目录而重写历史结论。
- `.ua` 图谱、cache、HTML 报告等本地产物不能被 status ledger 引用，除非另行定义不可变生成流程并通过 Acceptance。

## 删除规则

### 可直接删除

仅限明确可再生且无业务语义的 ignored cache：`.DS_Store`、`__pycache__`、`*.pyc`、`.pytest_cache`、`.ruff_cache`、`.mypy_cache`。删除前后记录精确数量；不得跨入 `.venv`。

### 只允许迁移或归档

- 已完成计划。
- 旧规格。
- disputed Acceptance。
- 生成视图。
- 被代码、测试、计划或 Evidence 引用的资产。

### 禁止作为垃圾删除

- `docs/evaluation/*-acceptance.md`。
- `docs/evaluation/project-status.json` 与生成器。
- `docs/reverse_engineering/*`，直至 M1-B 新能力通过 Acceptance 并另行批准处置。
- `.superpowers/`、`artifacts/`、PBK fixture、根目录架构图。
- `.venv` 与任何仍用于验证的 runtime。

## 变更门禁

每批文档变更必须满足：

1. 写入前确认 branch、dirty ownership 和受保护文件。
2. 只修改该批声明的路径。
3. 检查 Markdown 链接和旧路径引用。
4. 校验 `project-status.json` schema、Evidence hash 与 generated view 无漂移。
5. 执行 `git diff --check`。
6. 明确区分未执行的测试、CI、Deployment 与 Live。

执行清单见 `docs/assurance/document-migration-checklist.md`。
