---
name: quality-gates
description: GTM Agent 发布质量门定义、公式、owner、测量方式、样本最小量与阻断行为。当执行质量门评估或审核发布候选时使用。
---

# Quality Gates — G1–G7

每个 Gate 由 `GateResult(gate_id, numerator, denominator, value, threshold, passed, evidence_refs)` 承载，并在 `EvaluationRun` JSON 中序列化。所有硬门必须通过后才允许 Report 发布；任一硬门未通过则 CLI 返回非零退出码。

## G1 — ACL / 跨用户泄漏

- **公式**: `isolation_violations` (observed)
- **阈值**: `0`
- **Owner**: 安全 / 数据 Owner
- **测量方式**: `tests/adversarial/test_acl_revocation.py` 与 `tests/adversarial/test_thread_isolation.py` 中的全量门禁；一次违规即阻断。
- **样本最小量**: 每个测试 fixture 至少覆盖单租户泄露、跨租户泄露与 ACL 更新传播三种场景。
- **阻断行为**: 阻断发布。
- **证据保留**: `EvaluationRun` JSON 中保留违规 fixture ID 与 tenant_key hash。
- **公式**: `(retrieved_relevant_at_10) / (total_relevant_in_corpus)`
- **阈值**: `>= 0.85`
- **Owner**: 检索 / ML Engineer
- **测量方式**: 24 道 Golden Question 运行离线评估；每道题须计算 Lexical + Vector top-10 并判定相关/不相关。
- **样本最小量**: 24 题。
- **阻断行为**: 阻断发布。
- **证据保留**: 每题 retrieved_at_rank、corpus_size、relevant_count 与逐结果 ID。
- **公式**: `(entailed_high_impact_citations) / (total_high_impact_citations)`，其中 high-impact 指 confidence_level ∈ {high} 的 Claim 使用的引用。
- **阈值**: `1.0`
- **Owner**: Validation / 编辑
- **测量方式**: `tests/adversarial/test_citation_revocation.py` 外加 Adversarial Audit 中的 citation entailment checker；ACL epoch、revision、locator、span、quote、status、授权任一变即 fail。
- **样本最小量**: 所有 high-impact Claim 的引用。
- **阻断行为**: 阻断发布。
- **证据保留**: 断言非蕴含的具体 locator/span 与变更时间戳。
- **公式**: `(entailed_citations) / (total_citations)`
- **阈值**: `>= 0.95`
- **Owner**: Validation / 编辑
- **测量方式**: 同上，但过全部 Claim（含 medium）。
- **样本最小量**: 所有 Claim 中出现的引用。
- **阻断行为**: 阻断发布。
- **证据保留**: 按 Claim ID 分组保留 entailed/non-entailed/blocked 计数。
- **公式**: `(reproducible_numeric_fields) / (total_published_numeric_fields)`
- **阈值**: `1.0`
- **Owner**: 数据 / Validation
- **测量方式**: `tests/adversarial/test_numeric_traps.py` 与 `tests/adversarial/test_unsupported_numbers.py`；将报告中的每个数字定位到 source locator 后重新抓取验证，计数与精度均需一致。
- **样本最小量**: 所有已发布报告中的数值字段。
- **阻断行为**: 阻断发布。
- **证据保留**: 按 field_path 保留 expected_value / observed_value / source_locator / revision_fingerprint。
- **公式**: `(high_impact_claims_with_counterevidence_checked) / (total_high_impact_claims)`
- **阈值**: `1.0`
- **Owner**: Validation / 编辑
- **测量方式**: `tests/adversarial/test_root_source_independence.py` 与 Counterevidence Validator；每个 high-impact Claim 必须经过 counterevidence scan 且结果完整标注（supported / contested / rejected）。
- **样本最小量**: 所有 high-impact Claim。
- **阻断行为**: 阻断发布。
- **证据保留**: 保留每条 counterevidence 的 root_source_id、revision 与 entailment verdict。
- **公式**:
  - `constraint_retention`: `(retained_constraints) / (total_constraints) >= 0.95`
  - `thread_cross_talk`: `observed_cross_talk_events = 0`
- **Owner**: 系统 / 平台
- **测量方式**: Golden Questions 中的约束字段逐条检查；`tests/adversarial/test_thread_isolation.py` 验证 Decision Memory 跨 thread 不泄漏。
- **样本最小量**: 24 题约束检查 + 所有线程隔离断言。
- **阻断行为**: 阻断发布。
- **证据保留**: 每条约束的 expected_retained / observed；每个跨线程泄漏的 session_id / Decision Memory 键。
