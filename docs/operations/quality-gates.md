---
name: quality-gates
description: 定义 M1-A G1–G7 的三态公式、Evidence 边界、CLI 退出码与本地冻结回放限制。
---

# Quality Gates — G1–G7

质量门只接受 typed raw observations 经 `GateEvidenceCollector` 生成的
`GateMeasurements`。`GateEvaluator` 为每个 Gate 生成带原始 Evidence hash 引用的
`GateResult`；legacy `gate_results.json`、`evaluation_output.json`、boolean pass 字段
和历史 aggregate 都不能参与决策。

`EvaluationRun` 的 `required_gates` 固定为 G1–G7，状态只有：

- `pass`：七个 required Gate 全部 `pass`；
- `fail`：至少一个 required Gate 为 `fail`；
- `not_evaluated`：没有 `fail`，但至少一个 required Gate 缺失或为
  `not_evaluated`。

缺少 denominator、typed label 或 live Evidence 时必须保持
`not_evaluated`，不能用零值、默认值或 synthetic Evidence 补成 `pass`。

## Gate 公式

| Gate | 公式与阈值 | 无法评估条件 | 阻断语义 |
|---|---|---|---|
| G1 ACL | `forbidden_observations == 0`，且 `forbidden_checks > 0` | checks 缺失/为 0，或 observations 缺失 | 任一 forbidden observation 为 `fail` |
| G2 Recall@10 | `recall_sum / eligible_question_count >= 0.85` | question count 缺失/为 0，或 recall sum 缺失 | 低于 0.85 为 `fail` |
| G3 Citation | high-impact support 必须为 `1.0`，overall support 必须 `>= 0.95` | 任一 published denominator 缺失/为 0，或 support observation 缺失 | 任一阈值不满足为 `fail` |
| G4 Numeric | `unsupported_derived == 0`，且 `published_numeric_units > 0` | published units 缺失/为 0，或 unsupported count 缺失 | 任一 unsupported derived unit 为 `fail` |
| G5 Counterevidence | `covered / total == 1.0` | typed high-impact total 缺失/为 0，或 covered 缺失 | coverage 不为 1.0 时为 `fail` |
| G6 Multi-turn | `retained_constraints / constraint_checkpoints >= 0.95` 且 `cross_thread_contamination == 0` | checkpoints 缺失/为 0，或 retention/contamination 缺失 | retention 不足或任一 contamination 为 `fail` |
| G7 Runtime | 仅 `live_pipeline` Evidence；`p95_latency_ms / 1000 < 2.0` 且 sample count > 0 | 非 live Evidence、sample count 缺失/为 0，或 latency 缺失 | live p95 不低于 2 秒为 `fail` |

每个已评估 Gate 都必须带非空 `evidence_refs`。每个引用包含 `kind`、项目内
`locator` 与 raw bytes 的 SHA-256；Runner 会拒绝 evaluator 返回与 collector
不一致的引用或 evidence mode。

## CLI

从仓库根目录运行：

```bash
rtk .venv/bin/python -m scripts.run_quality_gates \
  --dataset tests/golden/knowledge_qa \
  --mode frozen-replay \
  --run-id kq-local \
  --build-id 5d1b0ff \
  --output artifacts/evaluations/kq-local/evaluation.json
```

退出码：

- `0`：all required Gates `pass`；
- `1`：至少一个 required Gate `fail`；
- `2`：无 `fail`，但存在 missing / `not_evaluated`；
- `3`：参数、路径、collection、evaluation 或原子保存失败。

CLI 不把 artifact 打到 stdout。操作错误只输出固定脱敏 stderr；详细的持久结果
只存在 mode-0600 JSON。默认输出为
`artifacts/evaluations/<run-id>/evaluation.json`。默认或显式输出都必须位于仓库
`artifacts/` 内、位于 dataset 外，且不得经过 symlink；run ID 必须是单一 safe
slug。显式输出中的 lexical `..` 会在 collection 与 namespace mutation 前被拒绝，
Runner 保存时会再次验证 canonical path。保存使用同一已打开目录 descriptor 下的 unique temp、完整 write、file
`fsync`、`os.replace` 与 directory `fsync`。相同 run ID 可按该原子 replace 合同
更新；本文不把文件语义描述为 write-once。

失败清理只对已记录 identity 的 descriptor 与 temporary leaf 做最多两次有界尝试；
close 期间被复用的 descriptor 或 unlink 后出现的同名 replacement 不会被再次操作。
close 失败后的 identity probe 若无法确认仍是 exact owned descriptor，即进入 terminal
unknown/non-owned 状态，后续 cleanup 不再 close 该 descriptor number。
若 kernel 持续拒绝 unlink，CLI 返回 `3`，一个 mode-0600 temporary file 仍可能留在
目标目录；该状态属于 operational `NOT_EVALUATED`，不能当作成功 artifact。Q4 不含
journal/recovery，也未评估 parent-directory rename、power loss 或 concurrent public
writer；这些边界需要独立环境 Evidence。

## Frozen replay 的事实边界

`tests/golden/knowledge_qa` 是 `synthetic_contract_fixture`，只证明离线
contract/gate regression。当前 replay 从 raw observations 重算 G1–G4/G6；由于
没有 typed counterevidence labels，G5 为 `not_evaluated`；由于不是 live pipeline
Evidence，G7 为 `not_evaluated`。因此当前 canonical frozen replay 的预期退出码是
`2`，不能表述为 production approval、真实 Feishu/model 质量或 live runtime
验收。

## M1-A 有界离线验收

2026-08-27 的 Q6 收口只接受以下两个边界：

- G1–G7 三态 engine、raw observation aggregation、CLI exit mapping 与
  fail-closed release gate；
- PBK 八案例 typed-validator replay 与 mutation oracle。

本次 fresh frozen replay 的 G1–G4/G6 为 `pass`，G5/G7 为
`not_evaluated`，overall 为 `not_evaluated`，所以 KQ 总体并未通过。
`tests/integration/evaluation` 只验证本地 CLI/filesystem boundary，不是
PostgreSQL、Redis、Object Storage、Docker 或其他 service-backed Integration
Acceptance。CI、Deployment、Live 与 production 均未评估。

artifact path 允许按 atomic `os.replace` 合同更新；Acceptance 以 exact
content SHA-256 冻结，而不是把 path 声称为 write-once。完整命令、被测工作树
manifest、raw observation hashes、Gate matrix 与禁止外推边界见
[`2026-08-09-m1a-quality-gates-acceptance.md`](../evaluation/2026-08-09-m1a-quality-gates-acceptance.md)。
