# 文档目录重构方案

## 目标

把当前以写作工具和历史阶段为主的目录，渐进迁移为“治理、架构、路线、保障、运维、能力”六类稳定信息架构，同时保持所有 Acceptance、hash、状态与代码引用可追溯。

## 当前问题

1. `docs/superpowers/` 混放长期规格、program roadmap、完成计划和 active plan，目录名反映工具来源而非项目语义。
2. `docs/evaluation/` 混放 machine-readable 事实、generated view、accepted evidence 与 disputed 历史。
3. `docs/reverse_engineering/` 外观像 active Skill，实际是 M1-B 前必须保留的未验收草稿。
4. Operations 文档对 `NOT_EVALUATED`、authority 和 last verified 标识不一致。
5. 缺少总导航与统一 lifecycle，checkbox 容易与 Acceptance 混淆。

## 目标目录

```text
docs/
├── README.md
├── governance/
│   ├── project-invariants.md
│   ├── document-lifecycle.md
│   ├── external-capability-integration.md
│   └── decisions/
├── architecture/
│   ├── system-overview.md
│   ├── layers/
│   │   ├── collection.md
│   │   ├── data.md
│   │   ├── application.md
│   │   └── production.md
│   ├── platform/
│   └── domains/
├── roadmap/
│   ├── program-roadmap.md
│   ├── active/
│   └── archive/
├── assurance/
│   ├── status/
│   │   ├── project-status.json
│   │   └── generated/status-register.md
│   ├── acceptance/
│   │   ├── accepted-offline/
│   │   └── historical-disputed/
│   └── verification/
├── operations/
│   ├── deployment/
│   └── runbooks/
└── capabilities/
    └── reverse-engineering/drafts/
```

目标树是迁移方向，不表示这些路径已经 canonical。

## 不变量

- 本轮不移动现有文件。
- 不删除或改写 Acceptance、disputed Evidence、Reverse 草稿、PBK fixture、架构图、`.superpowers/` 或 `artifacts/`。
- `project-status.json` 继续是状态事实源；生成视图不能反向编辑。
- 任何 Evidence 移动都必须在同一批更新 path/hash/register/tests/links。
- 任何迁移都不能升级 implementation/verification 状态。
- M0 → M1-A → M1-B → M2 → M3 顺序不变。

## 分阶段执行

### Phase 0：建立治理入口（本轮）

新增：

- `docs/README.md`
- `docs/governance/document-lifecycle.md`
- `docs/governance/external-capability-integration.md`
- `docs/architecture/system-overview.md`
- `docs/architecture/layers/*`
- 本计划与 migration checklist

仅在 `AGENTS.md` 增加这些入口的阅读要求。Acceptance：链接、格式、状态 hash 和 dirty boundary 均自洽。

### Phase 1：Operations 低耦合迁移

前置：M1-A 当前工作批形成可恢复 checkpoint，用户批准迁移批次。

建议映射：

| 旧路径族 | 新路径族 |
|---|---|
| `docs/operations/development-verification.md` | `docs/assurance/verification/development-verification.md` |
| deployment SOP | `docs/operations/deployment/` |
| shadow/pilot、incident/rollback | `docs/operations/runbooks/` |

为非历史文档统一增加 `status`、`canonical_owner`、`authority_required`、`last_verified_against`。不因移动而修改运行结论。

### Phase 2：Assurance 分类

前置：M1-A Acceptance 完成，status ledger 能原子更新并通过 tests。

- machine status → `assurance/status/`。
- generated register → `assurance/status/generated/`。
- 当前有效 Acceptance → `assurance/acceptance/accepted-offline/`。
- disputed Report/Pilot → `assurance/acceptance/historical-disputed/`。
- 保留 old→new manifest，不删除历史正文。

这是高风险批次：涉及 Evidence path/hash、测试硬编码和 AGENTS 阅读路径，必须独立 review。

### Phase 3：Specs 与 Plans 语义迁移

前置：Phase 2 稳定且无旧路径消费者。

- 跨阶段长期规格 → `architecture/platform/` 或 `architecture/domains/`。
- Program roadmap → `roadmap/program-roadmap.md`。
- active M1-A plan → `roadmap/active/m1-a/`。
- 已完成计划 → `roadmap/archive/<milestone>/`，但若仍被 Evidence hash 绑定则延迟迁移。
- 重复 global constraints 抽取到 `governance/project-invariants.md`，plan 保留目标、依赖、任务与验收命令。

### Phase 4：Reverse 草稿隔离

前置：M1-B 新 canonical Reverse Core/Skill 通过 Acceptance，并取得用户对 legacy 的处置批准。

- 旧 `docs/reverse_engineering/*` 迁至 `capabilities/reverse-engineering/drafts/legacy/`。
- 同步 `app/reverse/experience.py` 等硬编码输出路径。
- 新 Skill release 不覆盖旧草稿；以 versioned release 和 supersedes 关系连接。

## 每批原子操作

```text
冻结 batch manifest
→ 记录旧 path/hash/referrers
→ 移动文件
→ 更新 canonical refs 与 relative links
→ 重算 Evidence hash
→ 重生成 status register
→ 更新 hard-coded tests
→ link/status/hash/diff validation
→ review checkpoint
```

任一步失败即停止；使用 batch manifest 将该批路径恢复到旧位置，不继续下一批。

## 明确不处理的内容

- 不在文档重构中修复 M1-A runtime/report/schema 代码。
- 不安装或 vendor Product Teardown/reverse-skill。
- 不发布 `.ua` 图谱。
- 不启动真实服务、迁移生产数据库或访问 Feishu/OpenAI。
- 不 commit/push/deploy。

## 完成标准

- 新读者能从 `docs/README.md` 判断权威来源、当前状态和四层边界。
- 每个文档具有清楚的 lifecycle；generated/draft/disputed 不会伪装 canonical。
- 所有旧→新路径可追溯，Evidence hash 与 ledger 一致。
- 仓库内不存在除迁移 manifest 明确记录外的陈旧旧路径引用。
- Local/CI/Deployment/Live 状态没有因目录变化而升级。
