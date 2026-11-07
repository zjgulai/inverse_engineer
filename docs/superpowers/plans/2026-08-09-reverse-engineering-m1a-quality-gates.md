# Reverse Engineering M1-A Quality Gates Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 消除冻结结果、硬编码 PASS、零样本通过和字符串 Golden Test 造成的假绿，让每个质量门从 typed raw observations 现场重算，并以 `PASS / FAIL / NOT_EVALUATED` 和不可变 Evidence 决定 release。

**Architecture:** `GateResult` 表达三态和 Evidence refs；Collector 只收集并验证原始观测，Evaluator 只执行决定性公式，Runner 聚合并生成 EvaluationRun，CLI 负责原子写 Evidence 与退出码。KQ frozen replay 明确是 synthetic regression；PBK fixture adapter 只存在于 golden test，生产 validators 保持通用。

**Tech Stack:** Python 3.12、Pydantic v2、标准库 JSON/hash/statistics、现有 validation modules、pytest；不新增依赖、不调用真实模型或外部网络。

## Global Constraints

- 本计划在 M0 Acceptance 后开始。Task Q1–Q4 在 runtime/report 修复前执行；Task Q5–Q6 必须等待 M1-A Runtime T4–T6 和 Report R1–R4 完成。
- 所有 shell 命令以 `rtk` 开头；测试使用 `rtk .venv/bin/python -m pytest`。
- 开始每个 Task 前检查 `rtk git status --short --branch`；只在 `main`，不使用 worktree。
- 不读取 `gate_results.json` 或 `evaluation_output.json` 作为 Gate 决策输入；它们只能被登记为 legacy result artifacts。
- 零样本、零分母、缺必要标签、缺 live runtime、Collector 未运行或 Evidence hash 不匹配一律 `NOT_EVALUATED`。
- `NOT_EVALUATED` 与 `FAIL` 都阻止 release；只有 required gates 全部 PASS 才允许发布。
- Frozen KQ 的 provider/runtime 模式必须保留 `synthetic_contract_fixture` / `frozen_replay` 标签，不得改名为 live。
- 生成 EvaluationRun 默认写入 ignored `artifacts/evaluations/<run-id>/`，不得覆写 tracked dataset。
- PBK 专有数字、DOM selector 和文案只能位于 `tests/golden` fixture/adapter；生产 Metric/Validator 不得出现 `381/245/261` 或其他样例特例。
- 计划中的 commit 仅在用户再次明确授权后执行，不 push。

## Target File Map

```text
app/evaluation/
  contracts.py
  gates.py
  knowledge_qa.py
  knowledge_qa_replay.py
  runner.py
app/validation/
  counterevidence.py
  temporality.py
scripts/
  run_quality_gates.py
tests/unit/evaluation/
  test_gates.py
  test_knowledge_qa_replay.py
  test_runner.py
tests/unit/validation/
  test_temporality.py
  test_counterevidence.py
tests/integration/evaluation/
  test_quality_gate_cli.py
tests/adversarial/
  test_release_gates.py
tests/golden/
  pbk_fixture_adapter.py
  test_knowledge_qa_gates.py
  test_pbk_adversarial_audit.py
  fixtures/pbk_audit_expectations.json
  knowledge_qa/dataset_manifest.json
docs/operations/quality-gates.md
docs/evaluation/2026-08-09-m1a-quality-gates-acceptance.md
```

## Canonical Interfaces

```python
class GateStatus(StrEnum):
    PASS = "pass"
    FAIL = "fail"
    NOT_EVALUATED = "not_evaluated"

class EvidenceMode(StrEnum):
    FROZEN_REPLAY = "frozen_replay"
    LIVE_PIPELINE = "live_pipeline"

class GateEvidenceRef(ContractModel):
    kind: NonEmptyStr
    locator: NonEmptyStr
    sha256: SHA256Hex

class GateResult(ContractModel):
    gate: Gate
    status: GateStatus
    numerator: float | None
    denominator: float | None
    value: float | None
    threshold: float
    evidence_refs: tuple[GateEvidenceRef, ...]
    reason: NonEmptyStr

class EvaluationRun(ContractModel):
    run_id: NonEmptyStr
    dataset_version: NonEmptyStr
    build_id: NonEmptyStr
    config_hash: SHA256Hex
    evidence_mode: EvidenceMode
    started_at: AwareUTCDateTime
    completed_at: AwareUTCDateTime
    required_gates: tuple[Gate, ...]
    gate_results: tuple[GateResult, ...]
    overall_status: GateStatus

def aggregate_gate_status(
    results: tuple[GateResult, ...], required: tuple[Gate, ...]
) -> GateStatus: ...
```

Validation rules:

- PASS/FAIL require `denominator > 0`, non-null value, non-empty evidence refs and a reason.
- NOT_EVALUATED requires non-empty reason and `value is None`; denominator may be 0 or null.
- Duplicate/missing required Gate is NOT_EVALUATED; any FAIL dominates; all exact required Gates PASS is the only PASS outcome.
- `passed` and `overall_pass` are not stored authoritative fields. If a compatibility property remains, it is derived and cannot be supplied by JSON.

```python
class GateMeasurements(ContractModel):
    evidence_mode: EvidenceMode
    forbidden_checks: int | None = None
    forbidden_observations: int | None = None
    eligible_question_count: int | None = None
    recall_sum: float | None = None
    high_published: int | None = None
    high_supported: int | None = None
    overall_published: int | None = None
    overall_supported: int | None = None
    published_numeric_units: int | None = None
    unsupported_derived: int | None = None
    high_impact_counterevidence_covered: int | None = None
    high_impact_counterevidence_total: int | None = None
    retained_constraints: int | None = None
    constraint_checkpoints: int | None = None
    cross_thread_contamination: int | None = None
    runtime_sample_count: int | None = None
    p95_latency_ms: int | None = None
```

---

## Task Q1: Replace Boolean Gates with a Canonical Three-State Contract

**Files:**

- Modify: `app/evaluation/contracts.py`
- Modify: `tests/unit/evaluation/test_gates.py`
- Modify: all direct GateResult constructors found by `rtk rg -n "GateResult\(|overall_pass|\.passed" app tests scripts`

**Interfaces:** Implement the exact `GateStatus`, `EvidenceMode`, `GateEvidenceRef`, `GateResult`, `EvaluationRun`, and `aggregate_gate_status()` contracts above. Keep existing G1–G7 enum values stable.

- [x] Inventory every constructor/property use and freeze the migration list:

```bash
rtk rg -n "GateResult\(|EvaluationRun\(|overall_pass|\.passed" app tests scripts
```

- [x] Rewrite contract tests first. Add the full aggregation matrix: one FAIL dominates; otherwise one NOT_EVALUATED dominates; missing required Gate is NOT_EVALUATED; duplicate Gate is rejected; only seven exact PASS results aggregate PASS.

- [x] Add validation tests proving zero denominator can be represented only as NOT_EVALUATED and that PASS/FAIL without Evidence refs is rejected.

- [x] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/unit/evaluation/test_gates.py -q
```

Expected: failures because current contract requires `passed: bool`, rejects denominator zero, and lacks GateStatus/Evidence refs.

- [x] Implement the minimum contract and update all constructor call sites in one atomic schema change. Do not leave a mix of boolean and status semantics.

- [x] Run GREEN and compile all references:

```bash
rtk .venv/bin/python -m pytest tests/unit/evaluation/test_gates.py -q
rtk .venv/bin/python -m compileall -q app/evaluation tests/unit/evaluation
rtk .venv/bin/python -m ruff check app/evaluation/contracts.py tests/unit/evaluation/test_gates.py
rtk .venv/bin/python -m mypy app/evaluation/contracts.py
```

- [x] Review checkpoint: serialize and reload PASS, FAIL and NOT_EVALUATED; confirm no input JSON can force `overall_status=PASS` when a required Gate is absent/non-PASS.

- [ ] If explicitly authorized, commit only the schema migration call sites:

```bash
rtk git add app/evaluation/contracts.py app/evaluation/gates.py app/evaluation/runner.py scripts/run_quality_gates.py tests/unit/evaluation/test_gates.py tests/adversarial/test_release_gates.py tests/golden/test_knowledge_qa_gates.py
rtk git commit -m "refactor: make quality gates three-state"
```

## Task Q2: Make Every G1–G7 Formula Fail Closed on Missing Evidence

**2026-08-10 architecture amendment:** Q2 stopped after the third validation
still found incompatible macro/micro recall aggregates. The user approved the
minimal authoritative-input design: `GateMeasurements` and G2 release logic
retain only `eligible_question_count` plus `recall_sum`; micro chunk counts stay
re-computable from Q3's typed raw Evidence and cannot be injected into the
decision contract. This supersedes earlier endpoint-invariant fixes.

**Files:**

- Modify: `app/evaluation/contracts.py`
- Modify: `app/evaluation/gates.py`
- Modify: `tests/unit/evaluation/test_gates.py`
- Modify: `tests/adversarial/test_release_gates.py`

**Architecture-amendment implementation steps:**

1. In `tests/unit/evaluation/test_gates.py`, first add mutation-sensitive
   contract tests that reject `relevant_chunks` and `retrieved_relevant` as
   extra inputs, plus G2 cases for missing `Q`/`S`, `Q=0`, `Q>0/S=0`, the
   exact `S/Q=0.85` boundary, and invalid negative/non-finite/`S>Q` inputs.
2. In `tests/adversarial/test_release_gates.py`, remove micro-count fixture
   injection and prove that no evaluator branch can require or report those
   diagnostics.
3. Run the focused suite and preserve the recognizable RED showing that the
   current typed contract still accepts the two micro-count fields and G2 still
   consumes them.
4. In `app/evaluation/contracts.py`, remove the two micro-count fields and only
   their now-obsolete consistency validation. Preserve all unrelated Q1/Q2
   relationship guards.
5. In `app/evaluation/gates.py`, make G2 eligibility depend only on `Q` and
   `S`; keep `S=0,Q>0` as evaluated FAIL and make the reason describe only the
   authoritative macro inputs.
6. Run the focused, Ruff, mypy, compile/import, scoped diff, and explicit
   mutation checks below. Append the architecture-amendment evidence to the
   existing Q2 report; do not enter Q3 or change Runner/CLI.

**Interfaces:** `OfflineGateEvaluator.evaluate_all(measurements: GateMeasurements, evidence_refs: tuple[GateEvidenceRef, ...]) -> tuple[GateResult, ...]`. Construction with silent default zeros is removed.

Minimum eligibility rules:

| Gate | NOT_EVALUATED when |
|---|---|
| G1 ACL | checks missing or `0` |
| G2 Recall | eligible questions missing/`0`, or recall sum missing |
| G3 Citation | high-impact or overall published denominator missing or `0` |
| G4 Numeric | published numeric units missing or `0` |
| G5 Counterevidence | high-impact labeled cases missing or `0` |
| G6 Multi-turn | constraint checkpoints missing or `0` |
| G7 Runtime | sample count missing/`0`, or mode is not `LIVE_PIPELINE` |

- [x] Flip the false-green tests first: rename `test_g5_counterevidence_pass_zero_cases` to require NOT_EVALUATED; add zero-sample tests for every Gate and frozen G7.

- [x] Add explicit complete nonzero measurements for the all-PASS fixture; tests may no longer rely on constructor defaults.

- [x] Keep only `eligible_question_count` and `recall_sum` as authoritative G2
      inputs. Reject `recall_sum > eligible_question_count`, negative/non-finite
      recall, and any attempt to inject `relevant_chunks` or
      `retrieved_relevant` into `GateMeasurements`. A present zero recall sum
      with a positive eligible denominator is an evaluated FAIL, not
      NOT_EVALUATED.

- [x] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/unit/evaluation/test_gates.py tests/adversarial/test_release_gates.py -q
```

Expected: current G1/G3/G4/G5/G6/G7 zero/default cases wrongly pass.

- [x] Implement one helper that emits a NOT_EVALUATED GateResult with reason/evidence; implement each formula without `max(denominator, 1)` or implicit `1.0` fallback.

```python
def not_evaluated(gate: Gate, *, threshold: float, reason: str,
                  evidence_refs: tuple[GateEvidenceRef, ...]) -> GateResult:
    return GateResult(
        gate=gate,
        status=GateStatus.NOT_EVALUATED,
        numerator=None,
        denominator=None,
        value=None,
        threshold=threshold,
        evidence_refs=evidence_refs,
        reason=reason,
    )
```

- [x] Remove `_evaluate()` in `tests/adversarial/test_release_gates.py` or replace its call to the nonexistent `evaluate_all_sync()` with the canonical async path.

- [x] Run GREEN:

```bash
rtk .venv/bin/python -m pytest tests/unit/evaluation/test_gates.py tests/adversarial/test_release_gates.py -q
rtk .venv/bin/python -m ruff check app/evaluation/gates.py tests/unit/evaluation/test_gates.py tests/adversarial/test_release_gates.py
rtk .venv/bin/python -m mypy app/evaluation/gates.py
```

- [x] Review checkpoint: mutation test each denominator to zero and verify no Gate becomes PASS; G7 frozen replay must never PASS even when its recorded latency is low.

- [ ] If authorized, commit:

```bash
rtk git add app/evaluation/gates.py tests/unit/evaluation/test_gates.py tests/adversarial/test_release_gates.py
rtk git commit -m "fix: fail closed on unevaluated quality gates"
```

## Task Q3: Move KQ Metric Computation from Tests into a Typed Raw-Observation Collector

**Files:**

- Create: `app/evaluation/knowledge_qa_replay.py`
- Create: `tests/unit/evaluation/test_knowledge_qa_replay.py`
- Modify: `app/evaluation/knowledge_qa.py`
- Modify: `tests/golden/test_knowledge_qa_gates.py`
- Modify: `tests/golden/knowledge_qa/dataset_manifest.json`

**Interfaces:**

```python
class CollectedGateEvidence(ContractModel):
    dataset_version: NonEmptyStr
    evidence_mode: EvidenceMode
    config_hash: SHA256Hex
    measurements: GateMeasurements
    evidence_refs: tuple[GateEvidenceRef, ...]
    limitations: tuple[NonEmptyStr, ...]

class GateEvidenceCollector(Protocol):
    async def collect(
        self, *, dataset_dir: Path, run_id: str
    ) -> CollectedGateEvidence: ...

class KnowledgeQAFrozenReplayCollector:
    async def collect(...) -> CollectedGateEvidence: ...
```

- [x] Move `_json`, `_jsonl`, typed validation, hash, percentile, citation matching and `_computed_metrics()` semantics out of `tests/golden/test_knowledge_qa_gates.py` into the Collector. Tests assert behavior; application code owns formulas/input validation.

- [x] Derive G2 `eligible_question_count` and `recall_sum` exactly once from
      typed, hash-bound per-question `RelevanceObservation` rows. Keep
      `relevant_chunks` and `retrieved_relevant` only as re-computable
      diagnostics in the raw Evidence; do not add them to `GateMeasurements`
      or accept a legacy/precomputed aggregate as a decision input.

- [x] Change dataset manifest sections to `observation_files`, `evaluator_files`, and `legacy_result_files`. Place `gate_results.json`/`evaluation_output.json` only in legacy; they cannot contribute decision hashes.

- [x] Write RED tests proving:

  - changing `gate_results.json` cannot change collected measurements;
  - changing raw JSONL without updating manifest hash fails closed;
  - missing G5 labels yields `high_impact_counterevidence_total=None`;
  - frozen runtime yields `EvidenceMode.FROZEN_REPLAY` and therefore G7 NOT_EVALUATED;
  - every evidence ref binds the raw file bytes used.

- [x] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/unit/evaluation/test_knowledge_qa_replay.py tests/golden/test_knowledge_qa_gates.py -q
```

- [x] Implement Collector with deterministic ordering and no writes to dataset. Reuse the existing typed observation contracts rather than deserializing untyped dicts downstream.

- [x] Run GREEN:

```bash
rtk .venv/bin/python -m pytest tests/unit/evaluation/test_knowledge_qa_replay.py tests/golden/test_knowledge_qa_gates.py -q
rtk .venv/bin/python -m ruff check app/evaluation/knowledge_qa.py app/evaluation/knowledge_qa_replay.py tests/unit/evaluation/test_knowledge_qa_replay.py tests/golden/test_knowledge_qa_gates.py
rtk .venv/bin/python -m mypy app/evaluation/knowledge_qa.py app/evaluation/knowledge_qa_replay.py
```

- [x] Review checkpoint: delete/corrupt each raw observation class one at a time and verify Collector errors or produces NOT_EVALUATED; never silently rehydrate from legacy result JSON.

- [ ] If authorized, commit:

```bash
rtk git add app/evaluation/knowledge_qa.py app/evaluation/knowledge_qa_replay.py tests/unit/evaluation/test_knowledge_qa_replay.py tests/golden/test_knowledge_qa_gates.py tests/golden/knowledge_qa/dataset_manifest.json
rtk git commit -m "feat: recompute gates from raw observations"
```

## Task Q4: Rebuild Runner and CLI Around Collector Evidence

**Files:**

- Modify: `app/evaluation/runner.py`
- Modify: `scripts/run_quality_gates.py`
- Create: `tests/unit/evaluation/test_runner.py`
- Create: `tests/integration/evaluation/test_quality_gate_cli.py`
- Modify: `docs/operations/quality-gates.md`

**Interfaces:**

```python
class QualityGateRunner:
    def __init__(self, collector: GateEvidenceCollector,
                 evaluator: GateEvaluator) -> None: ...

    async def run(
        self, *, dataset_dir: Path, run_id: str, build_id: str
    ) -> EvaluationRun: ...

    def save(self, *, output_path: Path, run: EvaluationRun) -> None: ...
```

CLI command and exits:

```bash
rtk .venv/bin/python -m scripts.run_quality_gates --dataset tests/golden/knowledge_qa --mode frozen-replay --run-id kq-local --build-id <git-sha> --output artifacts/evaluations/kq-local/evaluation.json
```

- exit 0: required Gates all PASS;
- exit 1: at least one FAIL;
- exit 2: no FAIL but at least one required Gate NOT_EVALUATED/missing;
- exit 3: dataset/config/collector/internal error.

- [x] Write RED unit/integration tests for exit codes, default output under artifacts, atomic replace, no tracked dataset mutation, build/config/evidence hashes, and rejection of `--output` inside the dataset.

- [x] Assert current KQ frozen replay exits `2`: missing G5 label coverage and non-live G7 must keep release blocked even if G1–G4/G6 pass.

- [x] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/unit/evaluation/test_runner.py tests/integration/evaluation/test_quality_gate_cli.py -q
```

- [x] Remove `QualityGateRunner.from_json_snapshot()` from the release path. If retained for historical inspection, name it `load_legacy_result_for_display()` and return a non-releasable legacy DTO, not EvaluationRun.

- [x] Implement atomic output and an injectable CLI `main(argv: Sequence[str] | None = None) -> int`; use module invocation so repo imports are stable.

- [x] Run GREEN and prove no fixture write:

```bash
rtk .venv/bin/python -m pytest tests/unit/evaluation/test_runner.py tests/integration/evaluation/test_quality_gate_cli.py -q
rtk .venv/bin/python -m scripts.run_quality_gates --dataset tests/golden/knowledge_qa --mode frozen-replay --run-id kq-local --build-id 5d1b0ff --output artifacts/evaluations/kq-local/evaluation.json
rtk git diff --exit-code -- tests/golden/knowledge_qa
```

Expected: pytest passes; CLI exits `2`; dataset diff is empty.

- [x] Run static checks:

```bash
rtk .venv/bin/python -m ruff check app/evaluation scripts/run_quality_gates.py tests/unit/evaluation tests/integration/evaluation
rtk .venv/bin/python -m mypy app/evaluation scripts/run_quality_gates.py
```

- [x] Review checkpoint: open generated JSON and trace each non-null score to raw Evidence refs; confirm no stored boolean can override aggregation.

- [ ] If authorized, commit:

```bash
rtk git add app/evaluation/runner.py scripts/run_quality_gates.py tests/unit/evaluation/test_runner.py tests/integration/evaluation/test_quality_gate_cli.py docs/operations/quality-gates.md
rtk git commit -m "fix: execute quality gates from collected evidence"
```

## Task Q5: Convert PBK into an Eight-Case Validator-Driven Replay

**Dependency gate:** Do not start until Runtime plan Tasks T4 (Decimal Metric Engine), T5 (tenant-scoped independence/adjudication), T6 (complete Dossier), and Report plan R1 (publication policy) pass. Q5 tests those canonical validators; it must not create parallel validators to bypass them.

**Files:**

- Modify: `app/validation/counterevidence.py`
- Create: `app/validation/temporality.py`
- Create: `tests/unit/validation/test_counterevidence.py`
- Create: `tests/unit/validation/test_temporality.py`
- Create: `tests/golden/pbk_fixture_adapter.py`
- Modify: `tests/golden/fixtures/pbk_audit_expectations.json`
- Rewrite: `tests/golden/test_pbk_adversarial_audit.py`
- Read-only: `PurComfy_PotteryBarnKids_全渠道营销拆解_2026-07.html`

**Interfaces:**

```python
class TemporalityObservation(ContractModel):
    claim_id: UUID
    claim_window_start: AwareUTCDateTime
    claim_window_end: AwareUTCDateTime
    evidence_window_start: AwareUTCDateTime
    evidence_window_end: AwareUTCDateTime

class TemporalityFinding(ContractModel):
    claim_id: UUID
    status: Literal["aligned", "mismatch", "not_evaluated"]
    reason_code: NonEmptyStr

class CounterevidenceValidator(Protocol):
    def validate(
        self, *, target_claim: ClaimRecord,
        observations: tuple[CounterevidenceRecord, ...]
    ) -> tuple[TypedFinding, ...]: ...
```

The golden adapter extracts only exact, manifest-declared HTML sections into canonical Metric/Independence/Temporality/Counterevidence inputs. It is test code and cannot contain disposition logic.

Eight required cases, exactly once each:

1. `381` total versus `245` stated window and `261` summed window;
2. `364` comments versus `193` classified coverage;
3. `22.79m` follower sum is not deduplicated reach;
4. parent-company spend does not prove sub-brand spend;
5. 2018–2023 Trends does not prove 2026 brand health;
6. page/keyword presence does not prove conversion;
7. public job/org pages do not prove complete organization;
8. conversion/CAC/incremental revenue/LTV outcomes are missing Evidence Gaps.

- [x] Expand expectation JSON to eight typed cases with exact source spans, validator input, expected reason code, disposition, and epistemic limitation. Remove index-based test lookup; address by case ID.

- [x] Write generic validator unit tests first, then table-driven PBK test. The golden test must fail if a number, window, denominator, root-source binding, temporal bound, or counterevidence input is removed—even when polished prose remains.

- [x] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/unit/validation/test_counterevidence.py tests/unit/validation/test_temporality.py tests/golden/test_pbk_adversarial_audit.py -q
```

Expected: missing temporality/counterevidence behavior and only five string-based cases.

- [x] Implement generic validators and the minimum fixture adapter. Do not add PBK constants to `app/validation/metrics.py`, `independence.py`, `temporality.py`, or `counterevidence.py`.

- [x] Require resulting publication decisions:

  - numeric window conflict is `contested`;
  - follower/reach conflation is `rejected`;
  - unsupported causal/strategy conclusions are low/insufficient and excluded from substantive report sections;
  - missing outcomes become persisted Evidence Gaps, not zeros.

- [x] Run GREEN and production-special-case scan:

```bash
rtk .venv/bin/python -m pytest tests/unit/validation/test_counterevidence.py tests/unit/validation/test_temporality.py tests/golden/test_pbk_adversarial_audit.py -q
rtk rg -n "381|245|261|364|193|22\.79" app --glob '!app/reverse/**'
```

Expected: tests pass; `rtk rg` finds no PBK sample constants in canonical
production app code. `app/reverse/**` is excluded because project guidance
classifies it as a protected, not-yet-canonical draft until M1-A/M1-B revalidation.

- [x] Review checkpoint: mutate each case’s source span and validator field independently; each expectation ID must disappear/fail rather than passing on prose presence.

Execution evidence (2026-08-27): the Q5 focused suite passed `46` tests; the
existing worker/projector compatibility suite passed `75` tests; scoped Ruff,
mypy, and `git diff --check` passed. The eight cases are keyed by `case_id`, bind
unique HTML spans by SHA-256, and mutation-test numeric values, denominator,
distinct-key semantics, root-source binding, temporal bounds, and typed
counterevidence fields. The user approved excluding the protected,
not-yet-canonical `app/reverse/**` draft from the production scan; the scoped
scan then returned no matches. Q5 production validators contain no PBK constants.
No protected draft, migration, external connection, deployment, commit, or
status Acceptance was changed.

- [ ] If authorized, commit:

```bash
rtk git add app/validation/counterevidence.py app/validation/temporality.py tests/unit/validation/test_counterevidence.py tests/unit/validation/test_temporality.py tests/golden/pbk_fixture_adapter.py tests/golden/fixtures/pbk_audit_expectations.json tests/golden/test_pbk_adversarial_audit.py
rtk git commit -m "test: make pbk audit validator driven"
```

## Task Q6: Record a Quality-Gate Subsystem Acceptance

**Files:**

- Create: `docs/evaluation/2026-08-09-m1a-quality-gates-acceptance.md`
- Modify: `docs/operations/quality-gates.md`
- Modify after M0 creates: `docs/evaluation/project-status.json`
- Regenerate: `docs/evaluation/status-register.md`

**Interfaces:** Acceptance rows bind command, commit SHA, config hash, raw observation hashes, EvaluationRun hash, exit code, environment class and limitation. This is a subsystem Acceptance; it cannot accept all M1-A or Report/Pilot.

- [x] Run the focused suite:

```bash
rtk .venv/bin/python -m pytest tests/unit/evaluation tests/unit/validation/test_counterevidence.py tests/unit/validation/test_temporality.py tests/integration/evaluation tests/adversarial/test_release_gates.py tests/golden/test_knowledge_qa_gates.py tests/golden/test_pbk_adversarial_audit.py -q
```

- [x] Run static checks:

```bash
rtk .venv/bin/python -m ruff check app/evaluation app/validation/counterevidence.py app/validation/temporality.py scripts/run_quality_gates.py tests/unit/evaluation tests/unit/validation/test_counterevidence.py tests/unit/validation/test_temporality.py tests/integration/evaluation tests/adversarial/test_release_gates.py tests/golden
rtk .venv/bin/python -m mypy app/evaluation app/validation/counterevidence.py app/validation/temporality.py scripts/run_quality_gates.py
```

- [x] Generate a fresh KQ frozen EvaluationRun and record the expected release-blocked status:

```bash
rtk .venv/bin/python -m scripts.run_quality_gates --dataset tests/golden/knowledge_qa --mode frozen-replay --run-id m1a-kq-frozen --build-id 5d1b0ff --output artifacts/evaluations/m1a-kq-frozen/evaluation.json
```

Expected: exit 2 unless a later, independently approved fixture adds real G5 labels and live G7 evidence. Do not manufacture those inputs to obtain exit 0.

- [x] Document separately:

  - three-state engine correctness: eligible for `ACCEPTED_OFFLINE` if tests pass;
  - KQ frozen replay: regression evidence with overall NOT_EVALUATED;
  - PBK validator replay: offline validator evidence, not AI Report parser acceptance;
  - CI/deployment/live: NOT_EVALUATED unless actually run.

- [x] Update status register only after hashing the new Acceptance; regenerate view and run:

```bash
rtk .venv/bin/python -m scripts.render_project_status --register docs/evaluation/project-status.json --output docs/evaluation/status-register.md
rtk git diff --check
```

Execution evidence (2026-08-27): the exact focused suite passed `274` tests;
Ruff passed and mypy reported no issues in `9` source files. The fresh
`m1a-kq-frozen` run returned the contractually expected exit `2`: G1–G4/G6
passed, G5/G7 and overall remained `not_evaluated`. The mode-0600 artifact,
config, raw observations and dirty-worktree source/test manifest are bound by
SHA-256 in the Acceptance. Status verification and deterministic rendering
passed `26` governance tests. No database, network, CI, deployment, Live,
production, commit or push action occurred.

- [ ] If authorized, commit:

```bash
rtk git add docs/evaluation/2026-08-09-m1a-quality-gates-acceptance.md docs/operations/quality-gates.md docs/evaluation/project-status.json docs/evaluation/status-register.md
rtk git commit -m "docs: record m1a quality gate evidence"
```

## Quality-Gate Acceptance Checklist

- [x] Boolean pass flags are no longer authoritative.
- [x] Zero/missing samples are NOT_EVALUATED across G1–G7.
- [x] Required non-PASS Gate blocks release and returns a nonzero CLI exit.
- [x] Runner computes from raw typed observations and never consumes a result snapshot.
- [x] Generated output is content-hash frozen under artifacts and does not edit the dataset;
  the path itself remains replaceable under the documented atomic write contract.
- [x] Frozen KQ is explicitly synthetic and cannot produce live G7 PASS.
- [x] PBK has exactly eight validator-driven cases; string presence alone cannot satisfy them.
- [x] PBK sample constants do not exist in canonical production validators.
- [x] Acceptance separates engine correctness, fixture regression, CI, deployment and live.
