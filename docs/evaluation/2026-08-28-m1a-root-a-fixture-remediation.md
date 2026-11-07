# M1-A Root A Dependency/Finalizer Fixture 修复

```yaml
status: draft
canonical_owner: docs/superpowers/plans/2026-08-09-reverse-engineering-m1a-runtime-evidence.md
authority_required: Runtime/Evidence Acceptance
last_verified_against: main@5d1b0ff and current dirty M1-A working tree
supersedes: none
```

日期：2026-08-28

状态：`PARTIAL_LOCAL_VERIFICATION`（不是 Acceptance）

## 结论

- Root A production authority 未修改。Delivery 与 Ledger finalizer 继续独立重载
  persisted dependency edges，并要求 Red Team 只依赖同一 subquestion 的 exact
  Opportunity succeeded attempt、verified v2 membership 与一致的
  WorkItem/WorkerRun/commit output hash。
- 首个 `LEDGER_BINDING_INVALID` 来自旧 Red Team fixture：它把 domain `fact`
  Claim 当作 high-impact target，且没有 Opportunity predecessor edge。Fixture 已
  迁为四域 → Opportunity → Red Team canonical DAG，并新增缺边时原子拒绝的负例。
- Root B/C 的旧 fixture 也已迁移：成功 ModelRun 绑定 exact reservation、typed
  output/use、settlement 与 execution spec；same-session 和 standalone projection
  使用同一 canonical output。
- v2 adjudication counterreview fixture 已复用同一 canonical DAG；atomic 与四类
  corruption replay 用例绿色。
- 完整扩展矩阵现在收集 `241` 项（新增一个缺边负例），但仍不能接受。剩余失败
  是系统性测试 harness 漂移：若干用例让当前 0018 ORM/Ledger 直接运行在 0016/
  0017 schema，因而在业务断言前访问不存在的 `model_runs.work_item_id`。

## 本轮 tests-only 变更

- `tests/integration/workers/test_red_team_ledger_binding.py`
- `tests/integration/workers/test_worker_output_projection_matrix.py`
- `tests/integration/workers/test_worker_runtime_atomic_finalize.py`
- `tests/integration/research/test_orchestrator_execution_specs.py`
- `tests/integration/validation/test_research_adjudication.py`

没有修改 `app/`、migration、status ledger 或 Acceptance 文档。

## Fresh 验证

| 验证 | 结果 | 边界 |
| --- | --- | --- |
| Root A/B/C contracts + workers + orchestrator | `126 passed` | disposable PostgreSQL；无 provider/connector |
| v2 counterreview atomic/corruption | `5 passed, 67 deselected` | canonical Opportunity → Red Team chain |
| 完整扩展矩阵 collection | `241 collected` | collection only |
| Legacy-schema mixed harness | RED | current 0018 ORM queried 0016/0017 schema |
| Ruff | 通过 | 五个 tests-only 变更文件 |
| `git diff --check` | 通过 | 当前 tracked diff |

明确保留的 RED：

1. `test_research_adjudication.py` 的普通 legacy 0017 Ledger 用例在
   `select(ModelRun)` 时访问 0018-only column。
2. `test_dossier_builder.py::test_postgresql_calculation_requires_complete_exact_replay`
   的 8 个 mutation case 同样在 0017 上调用 current Ledger。

这些 RED 不能通过 production schema detection、条件 ORM 列、v1 新写或放宽
execution-spec/projector/budget/dependency 门禁解决。

## Fixture 架构下一门禁

后续必须拆成三条明确路径：

1. `legacy seed`：在 0016/0017 仅用 revision-native raw SQL 写历史事实，不调用
   current ORM/Ledger。
2. `upgrade compatibility`：同库升级到 0018，证明 v1 identity、manifest 与
   membership 未被改写或 backfill。
3. `current runtime`：只有升级完成后才运行 head reader/Ledger/Dossier；所有新
   Worker 使用 canonical v2 execution spec、budget、typed output 与 dependency。

完成该 harness split、重跑全部 `241` 项并通过独立 review 前：

- Runtime/Evidence subsystem 仍是 `PARTIAL_LOCAL_VERIFICATION`。
- 0018 仍未部署，canonical accepted migration boundary 仍是 0015。
- `project-status.json` 与 Runtime/Evidence Acceptance 不更新。

## Source identity

| 文件 | SHA-256 |
| --- | --- |
| `tests/integration/workers/test_red_team_ledger_binding.py` | `354f1f7f5b5471ec74ae01e7a4a1d5c3dd49938cca84884e18f7739073027e22` |
| `tests/integration/workers/test_worker_output_projection_matrix.py` | `ca2bf4b0f33be386b6dbc63da2988ec6617498ed84b636fc2e54e34248fe1985` |
| `tests/integration/workers/test_worker_runtime_atomic_finalize.py` | `d40fc5fedc2e3522136abab93ad3f4cd26f492239009d805925009a21db8f118` |
| `tests/integration/research/test_orchestrator_execution_specs.py` | `2bbb1b05dda9037e7e3af6d049c68ccbf993b65c66abfcbf569da751cb164bb3` |
| `tests/integration/validation/test_research_adjudication.py` | `2a435bb6e7e5c0aa586f2a27c548617965981b09c5575570dc8b6df1c75b025e` |

这些 hashes 绑定当前 dirty checkout 中本轮实际验证文件，不能用 baseline commit
`5d1b0ff` 单独替代。未 commit、push 或 deploy。
