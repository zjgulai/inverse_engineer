# M1-A Runtime/Evidence harness 三路径拆分 — todolist

Playbook: figure-it-out（定制）。权威处方: docs/evaluation/2026-08-28-m1a-root-a-fixture-remediation.md:64-79

## Playbook phases

- [x] Phase A Frame: 完成定义/范围/rigor 已陈述（见对话）
- [x] Phase B Design: 三路径 harness 设计 + 分类盘点
- [x] Phase C Run: 逐单元执行（每单元带验证）
- [x] Phase D Audit trail: .audit/m1a-harness-split.tsv 全程记录
- [x] Phase E Verify: 谓词逐条核验 + 独立 review（SHIP）

## Concrete steps

- [x] 1. Docker Desktop 启动 + compose 测试 PG (55433) 拉起（用户手动打开 Docker 解锁）
- [x] 2. Integration 环境确认：五项检查项逐项 ready（docker/postgres/migration_head/redis/object_storage）；preflight CLI 包装器 internal error 记为独立 finding
- [x] 3. 基线捕获：静态基线 + Cluster D 真实基线 + 最终全矩阵 388 passed / 0 failed
- [x] 4. 分类盘点：103 个测试函数 → P2 先例 4 / P3 80 / 非DB 18 / RED-1=49 cases / RED-2=8 cases
- [x] 5. 共享 harness：`_prepare_ledger_fixture` 补全 plain-worker v2 链；0018 原生工厂复用
- [x] 6. 按文件修复 RED（每文件子集验证后再前进）：
  - [x] 6a. test_research_adjudication.py（25 fn 翻转 0018 + 1258 raw-SQL v1 seed + fixture v2 链）
  - [x] 6b. test_dossier_builder.py（RED-2 x8 → 生产修复后全绿）
  - [x] 6c. Cluster D（15 dossier 转升级形态 + 2 翻转 0018）全绿
- [x] 7. 全矩阵绿：388 passed / 0 failed（15 文件，241.13s）
- [x] 7b. 生产 amendment（用户批准）：drafts+projector+identity+ledger，TDD 先行（13 RED → 全绿）
- [x] 7c. Flake 根因修复：LedgerWriteResult canonical 序统一（5/5 独立验证）
- [x] 8. 静态门禁全绿（ruff / mypy strict / git diff --check / py_compile）
- [x] 9. 独立 review：SHIP，七问全 PASS，零代码修复
- [x] 10. docs/evaluation/2026-11-07-m1a-harness-three-path-split.md + plan checkpoint（2026-11-07）
- [ ] 11. 清理：compose 服务保留运行中（T8 验收需要 DB）；用户可随时关闭
- [ ] 12. T8 Runtime/Evidence Acceptance（显式下一步，需 preflight READY 证据与状态账本更新）

## 轨迹

- 决策日志：`.audit/m1a-harness-split.tsv`（含用户批准行、每次单元验证行）
- 证据文档：`docs/evaluation/2026-11-07-m1a-harness-three-path-split.md`
- 未 commit / push / deploy（项目规则）
