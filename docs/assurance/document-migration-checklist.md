# 文档迁移验收清单

本清单用于未来每一批目录移动。本轮 Phase 0 只新增治理文档，不执行路径迁移。

## A. 批次声明

- [ ] 写明本批目标、旧路径、新路径与非目标。
- [ ] 记录 `main` commit、branch 和 dirty status。
- [ ] 确认所有非本批变更的 owner，列为 protected paths。
- [ ] 确认不需要 commit、push、deploy、live connector 或生产 migration。
- [ ] 若涉及 schema、数据删除、数据搬移或权限，先取得额外批准。

## B. 引用与 Evidence 盘点

- [ ] 列出每个待移动文件的 SHA-256。
- [ ] 搜索代码、测试、文档、配置中的所有精确路径引用。
- [ ] 搜索 `project-status.json` 的 `evidence_refs`。
- [ ] 区分 canonical、generated、accepted、draft、disputed、archive。
- [ ] 为每条 Evidence 定义旧→新 path 和预期新 hash。
- [ ] 确认历史 Acceptance 正文不被改写。

## C. 原子迁移

- [ ] 只移动 manifest 内路径。
- [ ] 更新相对链接和 AGENTS 阅读入口。
- [ ] 更新代码/测试硬编码路径。
- [ ] 更新 `project-status.json` path/hash。
- [ ] 从 canonical JSON 重生成 `status-register.md`，不手改生成视图。
- [ ] 保留 migration manifest 与 supersedes 关系。

## D. 自动验证

- [ ] 所有 Markdown 相对链接目标存在。
- [ ] `project-status.json` 可解析且 schema 测试通过。
- [ ] 每个 `evidence_refs[].sha256` 与目标文件一致。
- [ ] generated status register 与生成器输出一致。
- [ ] 仓库内没有未解释的旧路径引用。
- [ ] 相关 unit/contract tests 通过。
- [ ] `git diff --check` 通过。

## E. 语义审计

- [ ] `implementation` 与 `verification` 未因移动被升级。
- [ ] accepted_offline 的 exclusions/limitations 仍完整。
- [ ] disputed 文档仍醒目标识且可追溯。
- [ ] plan checkbox 没有被描述成 Acceptance。
- [ ] `.ua`、cache、Mock、fixture 或文件存在没有成为生产证明。
- [ ] Local、Integration、CI、Deployment、Live 仍独立表达。

## F. 回滚与交接

- [ ] 有明确回滚命令或反向 path manifest。
- [ ] 回滚后 hash/status/register/tests 可恢复一致。
- [ ] 记录实际验证命令、结果和未执行项。
- [ ] 经 review checkpoint 后才进入下一批。

## Phase 0 当前验收

- [x] 新增导航、lifecycle、四层架构、外部融合与迁移方案文件存在。
- [x] `AGENTS.md` 只增加最小阅读入口，不改写既有项目约束。
- [x] 未移动任何现有 Evidence、plan、spec 或 operations 文件。
- [x] 未触碰受保护的 M1-A 代码、migration、测试和状态内容。
- [x] 清理仅覆盖明确授权的低风险 ignored cache，并记录前后数量。
- [x] Understand-Anything 图谱通过 bundled validation，且保持 `local-derived`。

### Phase 0 Evidence snapshot（2026-08-27）

- 清理前（排除 `.venv`）：`.DS_Store=10`、`*.pyc=357`、`__pycache__=70`；`.pytest_cache=288K`、`.ruff_cache=332K`、`.mypy_cache=26M`。
- 清理后：上述文件、目录与三个根 cache 均为 `0`；未删除 `.venv`、`.superpowers`、`artifacts`、fixture、Acceptance 或 Reverse 草稿。
- Understand-Anything：362 个物理文件、3421 nodes、7314 edges、8 layers、12 tour steps；最终 deterministic validation 为 `issues=[]`，41 个 warning 均为真实孤立配置/文档/package marker/fixture，而非 dangling reference。
- Fingerprint baseline：362 个文件，绑定 `main@5d1b0ff7c5f20508eabb0ecfe8d4f0d95039cfd0`。
- 文档相对链接检查：10/10 新增文档通过；project-status governance tests：26/26 通过。
