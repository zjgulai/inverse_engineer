# Reverse Engineering M1-A Runtime and Evidence Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 修复现有 GTM Deep Research draft 的事实链：Worker 必须消费 exact Evidence，Ledger 原子持久化全部输出，Metric 使用 Decimal 可复算，Adjudication 全程 tenant/task-scoped，Dossier 由完整 PostgreSQL facts 组装；删除 canned facts、随机 Evidence/Claim target 和假数值成功。

**Architecture:** Worker 只通过 `WorkerEvidenceReader`/`PriorClaimReader`/`ModelGateway` ports 读取材料和生成结构化候选；`BaseWorker` 返回 deterministic `WorkerOutput`，不直接持久化；runtime 在 `WorkItemRepository.succeed()` 的同一事务内调用 prepared `PostgresEvidenceLedger` writer，按 facts/manifest/commit → WorkItem succeeded → WorkerRun succeeded 的顺序完成原子终态；决定性 Metric/Independence/Adjudication 再形成 immutable Dossier version。Migration `0016_m1a_evidence_integrity` 是 additive、tenant-scoped；事实 payload append-once，MetricRequest 只有显式的单次 terminal transition。

**Tech Stack:** Python 3.12、Pydantic v2、SQLAlchemy 2/Alembic、PostgreSQL 16、Decimal、现有 ModelGateway、pytest；不新增依赖、不连接真实 Model/Connector。

## Global Constraints

- 本计划在 M0 和 Quality Gate Tasks Q1–Q4 通过后开始；Report 计划 R3 依赖本计划 T6。
- 所有 shell 命令以 `rtk` 开头；数据库测试只在 M0 preflight integration READY 后运行。
- Migration T2 涉及 schema、权限、append-once 与 terminal-state trigger；执行前必须单独向用户说明风险、回滚和验证并取得批准。
- 不 backfill、删除或“修正”既有不可信 Worker rows；migration preflight 发现无法证明的 lineage 时 abort，保留 0015 stamp/data供人工处置。
- PostgreSQL 是 Worker output、Metric、Claim、Evidence、Gap、Contradiction、Adjudication 和 Dossier 唯一事实源。
- Worker/Model 不能创建 Source、Chunk、root source 或 ACL facts；只能引用已批准 Evidence Bundle 中的 exact IDs。
- 所有 Numeric 使用 `Decimal` 和数据库 `NUMERIC(38,12)`；禁止 float、`eval`、自由 SQL、fallback `0`。
- same worker run + same payload 必须返回原 IDs；same worker run + different payload 必须 conflict；不能修改 ModelRun 充当 Ledger marker。
- 模型输出只是 draft；unknown chunk、source、claim、unit/window/grain/timezone 或 schema 一律 fail closed。
- Provider failure/empty evidence 产生 typed gap/partial/retry，不产生 generic Claim。
- GTM DAG 仍是 Domain draft；本计划不实现 Reverse Core 或动态 Workflow IR。
- 只在 `main`，不使用 worktree，不 push；commit 必须再次获得用户明确授权。

## Target File Map

```text
app/workers/
  contracts.py
  dependencies.py
  base.py
  channel_radar.py
  voc_jtbd.py
  competitor_research.py
  content_analysis.py
  opportunity_scoring.py
  red_team.py
app/evidence/contracts.py
app/evidence/ledger.py
app/tasks/work_items.py
app/validation/
  metrics.py
  independence.py
  adjudicator.py
  counterevidence.py
app/research/
  contracts.py
  dossier.py
app/db/models/
  evidence.py
  research.py
  __init__.py
migrations/versions/0016_m1a_evidence_integrity.py
migrations/versions/0017_m1a_dossier_integrity.py
migrations/versions/0018_m1a_worker_execution_integrity.py
tests/contracts/test_worker_evidence_contracts.py
tests/unit/workers/*
tests/unit/validation/test_metric_engine.py
tests/integration/db/test_m1a_evidence_integrity_schema.py
tests/integration/db/test_m1a_dossier_integrity_schema.py
tests/integration/validation/test_research_adjudication.py
tests/integration/research/test_dossier_builder.py
tests/integration/workers/test_worker_evidence_pipeline.py
tests/integration/workers/test_worker_runtime_atomic_finalize.py
tests/adversarial/test_ledger_atomicity.py
tests/adversarial/test_numeric_traps.py
tests/adversarial/test_root_source_independence.py
tests/adversarial/test_cross_tenant_adjudication.py
docs/evaluation/2026-08-09-m1a-runtime-evidence-acceptance.md
```

## Canonical Execution Contracts

```python
class WorkerEvidenceMaterial(ContractModel):
    source_id: UUID
    root_source_id: UUID
    source_revision_id: UUID
    chunk_id: UUID
    resource_id: UUID | None
    source_locator: NonEmptyStr
    content_text: NonEmptyStr
    event_time: AwareUTCDateTime | None
    captured_at: AwareUTCDateTime

class ProposedEvidenceRef(ContractModel):
    chunk_id: UUID
    relation: EvidenceRelation

class WorkerEvidenceReader(Protocol):
    async def load(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        evidence_bundle_version: int,
        allowed_source_ids: frozenset[UUID],
    ) -> tuple[WorkerEvidenceMaterial, ...]: ...

class VerifiedMembershipClaimReader(Protocol):
    async def load_verified_membership(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        approved_subquestion_id: UUID,
        evidence_bundle_version: int,
        claim_ids: tuple[UUID, ...],
    ) -> tuple[ClaimRecord, ...]: ...
```

`WorkerRunContext` adds `tenant_key`; `ProposedClaim` replaces source-only binding with `evidence_refs: tuple[ProposedEvidenceRef, ...]`. Canonical `Observation` adds exact `source_id` and `chunk_id`. `EvidenceGap` and `Contradiction` move to `app/evidence/contracts.py`; `WorkerOutput` imports those canonical types. A derived `source_ids` may be produced only after exact chunks are loaded; it is never caller authority.

```python
class MetricOperandRole(StrEnum):
    VALUE = "value"
    NUMERATOR = "numerator"
    DENOMINATOR = "denominator"
    BASELINE = "baseline"
    CURRENT = "current"

class MetricOperand(ContractModel):
    operand_id: UUID
    value: Decimal
    distinct_key: NonEmptyStr | None
    role: MetricOperandRole
    entity_id: UUID | None
    source_id: UUID
    chunk_id: UUID
    unit: NonEmptyStr
    grain: NonEmptyStr
    window: NonEmptyStr
    timezone: NonEmptyStr

class MetricRequest(ContractModel):
    metric_request_id: UUID
    metric_definition_id: UUID
    task_id: UUID
    subquestion_id: UUID
    operation: MetricOperation
    operands: tuple[MetricOperand, ...]
    result_unit: NonEmptyStr
    result_grain: NonEmptyStr
    result_window: NonEmptyStr
    timezone: NonEmptyStr
    top_k: int | None
    claim_id: UUID | None
```

Operation role/cardinality is explicit: ratio/share require numerator+denominator; percent change requires baseline+current; top-k share requires positive `top_k`; other operations use VALUE operands.

---

## Task T1: Freeze Exact Worker Evidence and Metric Contracts

**Files:**

- Modify: `app/workers/contracts.py`
- Modify: `app/evidence/contracts.py`
- Create: `app/workers/dependencies.py`
- Create: `tests/contracts/test_worker_evidence_contracts.py`
- Modify: `tests/unit/workers/test_channel_and_voc.py`
- Modify: `tests/unit/workers/test_competitor_and_content.py`
- Modify: `tests/unit/workers/test_opportunity_and_red_team.py`

**Interfaces:** Add the exact contracts above; retain top-level `WorkerInput`, `WorkerOutput`, `AgentWorker.execute(input, context)` names. `WorkerOutput` remains the single canonical batch contract. Move `EvidenceGap`/`Contradiction` to `app/evidence/contracts.py`, extend canonical `Observation` with source/chunk IDs, and import them into Worker contracts without duplicate class definitions. `MetricRequest` stays canonical in `app/workers/contracts.py` during M1-A; do not add a near-duplicate validation DTO.

- [x] Add contract tests for missing tenant, unknown/duplicate chunk ref, source-only ProposedClaim, non-exact Decimal, invalid operand roles/cardinality, mismatched result scope, and HIGH Claim without sufficient exact Evidence refs.

- [x] Add a serialization fixture proving the same logical material and request produce byte-identical canonical JSON/hash independent of tuple input ordering where order is semantically irrelevant.

- [x] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/contracts/test_worker_evidence_contracts.py tests/unit/workers -q
```

Expected: missing WorkerEvidenceMaterial/ProposedEvidenceRef/MetricOperand and old source-only contracts fail.

- [x] Implement model validators:

  - every non-insufficient Claim has one or more exact evidence refs;
  - every operand has finite Decimal representable at scale 12;
  - operand source/chunk pairs are unique unless operation semantics explicitly allow repeated VALUEs with distinct operand IDs;
  - result scope matches operand unit/grain/window/timezone or declares a supported conversion rule;
  - calculation Claim references one MetricRequest from the same WorkerOutput.

- [x] Update old worker unit fixtures to construct contract-valid data only; do not preserve canned outputs just to keep assertions green.

- [x] Run GREEN and contract checks:

```bash
rtk .venv/bin/python -m pytest tests/contracts/test_worker_evidence_contracts.py -q
rtk .venv/bin/python -m ruff check app/workers/contracts.py app/workers/dependencies.py tests/contracts/test_worker_evidence_contracts.py
rtk .venv/bin/python -m mypy app/workers/contracts.py app/workers/dependencies.py
```

- [x] Review checkpoint: no top-level duplicate WorkerInput/WorkerOutput/MetricRequest exists; wire fields are tenant/task/evidence exact; rejected inputs fail before any DB/model call.

- [ ] If authorized, commit:

```bash
rtk git add app/evidence/contracts.py app/workers/contracts.py app/workers/dependencies.py tests/contracts/test_worker_evidence_contracts.py tests/unit/workers/test_channel_and_voc.py tests/unit/workers/test_competitor_and_content.py tests/unit/workers/test_opportunity_and_red_team.py
rtk git commit -m "refactor: bind worker output to exact evidence"
```

## Task T2: Add `0016_m1a_evidence_integrity` Additive Schema

**Decision gate:** Before executing migration commands, present the resolved target database, backup/drain requirement, preflight queries, forward-fix rollback rule and test database plan. Proceed only after user approval.

**Files:**

- Create: `migrations/versions/0016_m1a_evidence_integrity.py`
- Modify: `app/db/models/research.py`
- Modify: `app/db/models/evidence.py`
- Modify: `app/db/models/__init__.py`
- Create: `tests/integration/db/test_m1a_evidence_integrity_schema.py`

**Schema additions:**

```text
research_evidence_bundle_versions
  tenant_key, task_id, evidence_bundle_version, bundle_hash,
  acl_snapshot_id, index_generation, created_at

worker_output_commits
  tenant_key, task_id, worker_run_id, output_hash,
  model_run_id, evidence_bundle_version, committed_at

metric_requests
  tenant_key, task_id, metric_request_id, worker_run_id,
  metric_definition_id, subquestion_id, claim_id, operation, result_unit, result_grain,
  result_window, timezone, top_k, input_hash, status, block_reason, created_at

metric_request_operands
  tenant_key, task_id, metric_request_id, operand_id, ordinal,
  role, value NUMERIC(38,12), distinct_key, entity_id,
  source_id, chunk_id, unit, grain, window, timezone

evidence_gaps
  tenant_key, task_id, gap_id, worker_run_id, subquestion_id,
  description, caused_by, impact, created_at

claim_contradictions
  tenant_key, task_id, contradiction_id, worker_run_id,
  subquestion_id, claim_id_a, claim_id_b, dimension, detail, created_at
```

Extend existing `metric_computations` with exact non-null `metric_request_id`, `formula_version`, and `rounding_policy`, without defaults or backfill; each request has at most one computation, and a success computation references one succeeded request through tenant/task/request composite identity. Extend `research_dossier_versions` with deterministic `dossier_id` if absent. Do not create parallel computation/dossier/counterevidence/status tables.

Extend existing `observations` with exact `source_id`, `chunk_id`, and an explicit lineage status. Existing unbound rows remain `legacy_unbound` and are excluded from M1-A publication; no HTML/locator guess may backfill them. New application writes must be lineage-bound and satisfy tenant/task/chunk/source revision constraints.

Database invariants:

- all FKs include `tenant_key` and, where available, `task_id`;
- worker run has exactly one output hash; same hash replay reads it, different hash cannot insert;
- metric operand `(source_id, chunk_id)` must resolve to the same source through Chunk → SourceRevision → Source;
- ClaimEvidence `root_source_id` must equal the cited Chunk’s Source root (or Source ID when root is null) at insert time;
- evidence bundle, output commit, metric request payload/operands, gaps and contradictions are append-once for application role; `EvidenceGap.impact` remains nullable, while `Contradiction.detail` is non-null but may be empty and only `dimension` must be non-empty;
- application `metric_requests` INSERT accepts only `status='pending'` with null `block_reason`; payload and DELETE remain immutable, and terminal rows cannot be rewritten;
- `metric_requests.subquestion_id` persists the canonical request scope; nullable `claim_id` has a deferrable tenant/task/Claim FK and nullable uniqueness. A non-null link must resolve at transaction end to exactly one calculation Claim with the same metric definition and the same WorkerRun/ModelRun pair sealed by `worker_output_commits`. The output-commit guard requires each calculation Claim in that newly committed ModelRun to have exactly one request; legacy or otherwise unlinked Claims without a new output commit are not globally constrained;
- a request may terminalize exactly once from `pending` to either `succeeded` with null `block_reason` and exactly one `metric_computations` row in the same transaction, or `blocked` with a non-empty reason and no computation; pending requests cannot bind a computation;
- data-reading trigger functions remain `SECURITY INVOKER`, use schema-qualified `public.*` relations and a fixed safe `search_path`, and revoke default `PUBLIC EXECUTE` in the creating transaction;
- application role receives exact SELECT/INSERT, `metric_requests` UPDATE on `(status, block_reason)` only, and required Claim adjudication UPDATE grants, not broad table ownership or broad UPDATE.

- [x] Write integration RED tests against a database at head 0015: table absence, cross-tenant FK rejection, mismatched chunk/source/root rejection, append-once payload/DELETE rejection, canonical MetricRequest/Claim round-trip and exact output binding, one-way atomic metric terminalization, duplicate output conflict, secure-trigger metadata and `pg_temp` shadow resistance, exact grants, and `NUMERIC(38,12)` precision.

- [x] Run RED only when preflight integration is READY:

```bash
rtk .venv/bin/python -m pytest tests/integration/db/test_m1a_evidence_integrity_schema.py -q
```

- [x] Write migration preflight queries that count existing ClaimEvidence root mismatch and unprovable metric provenance. Any nonzero result raises before schema stamp/data mutation; no silent backfill.

- [x] Implement additive tables/columns, schema-qualified constraint triggers, append-only triggers, the guarded metric request terminal transition and Claim link, and exact column grants. Downgrade may drop new objects only when they contain no rows; otherwise raise and require forward fix.

- [x] Verify empty-db and 0015 upgrade paths:

```bash
rtk .venv/bin/python -m alembic upgrade head
rtk .venv/bin/python -m alembic check
rtk .venv/bin/python -m pytest tests/integration/db/test_m1a_evidence_integrity_schema.py tests/integration/tasks/test_task3_migration_replay.py -q
rtk .venv/bin/python -m alembic heads
```

Expected head after T2: `0016_m1a_evidence_integrity`.

- [x] Review checkpoint: run as `gtm_agent_app` and prove payload UPDATE/DELETE fail on new append-once facts, only `(status, block_reason)` is updateable, and request terminalization is one-way and computation-atomic; prove migration failure preserves original 0015 stamp and business rows.

- [ ] If authorized, commit:

```bash
rtk git add migrations/versions/0016_m1a_evidence_integrity.py app/db/models/research.py app/db/models/evidence.py app/db/models/__init__.py tests/integration/db/test_m1a_evidence_integrity_schema.py
rtk git commit -m "feat: persist exact worker evidence lineage"
```

## Task T3: Make the Evidence Ledger Atomic, Exact and Replayable

**Files:**

- Rewrite: `app/evidence/ledger.py`
- Modify: `app/workers/contracts.py`
- Modify: `tests/contracts/test_worker_evidence_contracts.py`
- Modify: `tests/integration/validation/test_research_adjudication.py`
- Create: `tests/adversarial/test_ledger_atomicity.py`

**Interfaces:**

```python
class WorkerOutputLedgerEntry(ContractModel):
    tenant_key: NonEmptyStr
    task_id: UUID
    worker_run_id: UUID
    evidence_bundle_version: int
    output: WorkerOutput
    allowed_source_ids: frozenset[UUID]

class EvidenceLedger(Protocol):
    async def write_worker_output(
        self, entry: WorkerOutputLedgerEntry
    ) -> LedgerWriteResult: ...
```

Caller-supplied `model_run_id` is removed. Ledger resolves an existing succeeded ModelRun by `(tenant_key, task_id, request_id=worker_run_id)`, validates its input/source/output facts, and never creates or updates it.

- [x] Write RED scenarios:

  - one Output contains observation, metric request+operands, Claim+two exact edges, gap and contradiction; all six classes commit;
  - same hash replay returns exactly the first IDs and row counts stay constant;
  - different hash for same worker run returns `LEDGER_OUTPUT_CONFLICT`;
  - one bad chunk/revision/root/allowlist/model run causes zero new rows;
  - ModelRun row bytes before/after Ledger are identical;
  - cross-tenant/task references fail closed.
  - two calculation ProposedClaims cannot share one MetricRequest; the Ledger rejects caller `claim_id` unless it is null or equals the deterministic Claim ID derived for that request in the same WorkerOutput.

- [x] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/integration/validation/test_research_adjudication.py::test_worker_output_is_atomic_and_exactly_replayable tests/adversarial/test_ledger_atomicity.py -q
```

- [x] Implement validation-before-write under one transaction. Serialize each
  `(tenant_key, task_id, worker_run_id)` with a transaction advisory lock and
  lock the mutable WorkerRun row. Read and revalidate the immutable,
  append-only EvidenceBundle version in that same transaction; do not request
  a row lock that would require expanding the application role beyond its
  exact `SELECT, INSERT` bundle privileges. Reuse the repository's exact
  chunk/revision/source lineage shape rather than a source-only check.

- [x] Derive deterministic IDs with UUIDv5 from `worker_run_id + output class + ordinal + logical hash`; never use UUIDv4 for ClaimEvidence, gap, contradiction or idempotency.

- [x] Insert `worker_output_commits` last in the same transaction. On conflict, load and return persisted IDs only if output hash matches.

- [x] Derive Claim IDs before request persistence. Insert every `metric_requests` row as `pending` with null `block_reason`, preserve its canonical `subquestion_id`, and persist nullable `claim_id` only from the exact same-output calculation Claim mapping. T3 persists request payload and operands but does not terminalize or create `metric_computations`.

- [x] Run GREEN and regress existing Evidence repository:

```bash
rtk .venv/bin/python -m pytest tests/integration/validation/test_research_adjudication.py tests/adversarial/test_ledger_atomicity.py tests/integration/evidence -q
rtk .venv/bin/python -m ruff check app/evidence/ledger.py tests/adversarial/test_ledger_atomicity.py
rtk .venv/bin/python -m mypy app/evidence/ledger.py
```

- [x] Review checkpoint: inject a DB exception at each insert group and verify full rollback; retry after each injection yields one logical commit.

- [ ] If authorized, commit:

```bash
rtk git add app/evidence/ledger.py app/workers/contracts.py tests/contracts/test_worker_evidence_contracts.py tests/integration/validation/test_research_adjudication.py tests/adversarial/test_ledger_atomicity.py
rtk git commit -m "fix: make worker ledger exact and atomic"
```

## Task T4: Replace the Zero Stub with a Decimal Metric Engine

**Files:**

- Rewrite: `app/validation/metrics.py`
- Create: `tests/unit/validation/test_metric_engine.py`
- Rewrite: `tests/adversarial/test_numeric_traps.py`
- Modify: `tests/integration/validation/test_research_adjudication.py`

**Interfaces:**

```python
class MetricResultStatus(StrEnum):
    SUCCESS = "success"
    BLOCKED = "blocked"

class MetricResult(ContractModel):
    metric_request_id: UUID
    status: MetricResultStatus
    value: Decimal | None
    unit: NonEmptyStr
    input_hash: SHA256Hex
    output_hash: SHA256Hex | None
    formula_version: NonEmptyStr
    rounding_policy: NonEmptyStr
    block_reason: NonEmptyStr | None

class MetricDispatcher(Protocol):
    async def dispatch(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        requests: tuple[MetricRequest, ...],
    ) -> tuple[MetricResult, ...]: ...
```

Supported pure Decimal operations: count, count_distinct, sum, mean, median, ratio, percent_change, share, top_k_share. Define one versioned rounding policy, for example `ROUND_HALF_EVEN` to 12 database decimals; presentational rounding remains outside the engine.

T4 keeps the T3/0016 replay boundary: `metric_requests.input_hash` is the
canonical immutable request hash, including the persisted derived `claim_id`,
but not the formula version. `metric_computations.output_hash` binds that input
hash to the exact Decimal result, result unit, `formula_version`, and
`rounding_policy`. Blocked requests have no computation row, so Phase 1 fixes
their evaluator provenance to `m1a-metric-v1` and
`ROUND_HALF_EVEN:scale=12`; changing either requires a forward schema decision
before dispatching new or replaying terminal requests.

T4 also preserves the approved T1 same-scope contract: every operand unit,
grain, window, and timezone must equal the result scope. Operation-driven
dimension conversion (for example count inputs to ratio outputs or currency
inputs to percent outputs) is deferred to a separately approved T1 contract
revision; T4 does not silently reinterpret units.

- [x] Write table-driven RED tests for every operation, exact `1/3`, negative/zero values where semantically allowed, denominator zero, duplicate sources, unit/grain/window/timezone/currency mismatch, missing roles, bad top_k, changed replay payload, and values not exactly representable as NUMERIC(38,12).

- [x] Assert no successful result is `0` merely because the implementation lacks operands; missing/invalid inputs are BLOCKED.

- [x] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/unit/validation/test_metric_engine.py tests/adversarial/test_numeric_traps.py -q
```

Expected: current engine returns float `0.0`, denominator-zero detector is inert, and PBK-specific window constants drive behavior.

- [x] Implement deterministic functions over canonical operands; no dynamic dispatch by eval/string code. Reuse the persisted T3 canonical request hash as `input_hash`; hash that input plus the canonical Decimal result, result unit, formula version, and rounding policy as `output_hash`.

- [x] Terminalize each persisted request exactly once: `pending → succeeded` with null `block_reason` and the unique existing `metric_computations` row in the same transaction, or `pending → blocked` with a non-empty reason and no computation. Same input hash returns the existing terminal result; same request ID with changed payload conflicts, and terminal replay/reversal fails closed.

- [x] Remove `_BLOCKED_WINDOW_PAIRS`, `_has_concurrent_window`, and PBK numeric constants from production code. Window mismatch is derived from operand/request scope.

- [x] Run GREEN and scan:

```bash
rtk .venv/bin/python -m pytest tests/unit/validation/test_metric_engine.py tests/adversarial/test_numeric_traps.py tests/integration/validation/test_research_adjudication.py -q
rtk rg -n "381|245|261|value=0\.0|float\(" app/validation/metrics.py
rtk .venv/bin/python -m ruff check app/validation/metrics.py tests/unit/validation/test_metric_engine.py tests/adversarial/test_numeric_traps.py
rtk .venv/bin/python -m mypy app/validation/metrics.py
```

Expected scan: no sample constants, fallback zero or float conversion.

- [x] Review checkpoint: re-run successful computation from persisted request/operands and reproduce exact input/output hashes; mutate one scope field and require conflict/block.

- [ ] If authorized, commit:

```bash
rtk git add app/validation/metrics.py tests/unit/validation/test_metric_engine.py tests/adversarial/test_numeric_traps.py tests/integration/validation/test_research_adjudication.py
rtk git commit -m "fix: compute metrics with replayable decimals"
```

## Task T5: Scope Independence and Adjudication to Exact Tenant/Task Evidence

**Files:**

- Modify: `app/validation/independence.py`
- Rewrite: `app/validation/adjudicator.py`
- Modify: `app/validation/metrics.py` (session-bound persisted replay verifier only)
- Read only: `app/validation/counterevidence.py` (parallel Q5 scope)
- Modify: `tests/adversarial/test_root_source_independence.py`
- Create: `tests/adversarial/test_cross_tenant_adjudication.py`
- Modify: `tests/integration/validation/test_research_adjudication.py`

**Interfaces:**

```python
class IndependenceCheck(Protocol):
    async def check_independence(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        claim_id: UUID,
        evidence_ids: frozenset[UUID],
    ) -> IndependenceResult: ...

class ClaimAdjudicator(Protocol):
    async def adjudicate(
        self, *, tenant_key: str, task_id: UUID, claim_id: UUID
    ) -> AdjudicationResult: ...
```

- [x] Write RED tests for same UUID in two tenants/tasks, evidence subset enforcement, ten reposts sharing one root, unknown/null root, GDELT event root, invalid/stale/unterminated evidence, calculation with only `metric_definition_id`, failed/changed computation hash, and supported+contradicting evidence.

- [x] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/integration/validation/test_research_adjudication.py tests/adversarial/test_root_source_independence.py tests/adversarial/test_cross_tenant_adjudication.py -q
```

- [x] Add tenant/task/claim/evidence filters to every query before any LIMIT/aggregation. Count only requested exact Evidence IDs that are valid, current, entailment-verified and belong to the Claim.

- [x] Root semantics: Source with null root roots to itself only when connector/source type is eligible; mirrors/reposts/quoted filings collapse to canonical root; GDELT/unknown cannot create independence.

- [x] Calculation HIGH requires an exact succeeded MetricRequest/MetricComputation link, matching replay hashes, `numeric_reproduced=true` for its published Evidence, and no unresolved contradiction. Presence of `metric_definition_id` alone is insufficient.

- [x] Make one service the canonical writer for Claim validation state/confidence and Audit event in one transaction. Independence checker remains read-only.

- [x] Run GREEN and static checks:

```bash
rtk .venv/bin/python -m pytest tests/integration/validation/test_research_adjudication.py tests/adversarial/test_root_source_independence.py tests/adversarial/test_cross_tenant_adjudication.py -q
rtk .venv/bin/python -m ruff check app/validation/independence.py app/validation/adjudicator.py app/validation/metrics.py tests/adversarial/test_root_source_independence.py tests/adversarial/test_cross_tenant_adjudication.py
rtk .venv/bin/python -m mypy app/validation/independence.py app/validation/adjudicator.py app/validation/metrics.py
```

- [x] Review checkpoint: run each query under tenant A with tenant B UUIDs and prove no existence/timing/content leakage; one shared root never becomes two independent sources.

- [ ] If authorized, commit:

```bash
rtk git add app/validation/independence.py app/validation/adjudicator.py app/validation/metrics.py tests/integration/validation/test_research_adjudication.py tests/adversarial/test_root_source_independence.py tests/adversarial/test_cross_tenant_adjudication.py
rtk git commit -m "fix: tenant scope research adjudication"
```

## Task T6: Build an Immutable Complete Dossier from PostgreSQL Facts

**Files:**

- Create: `migrations/versions/0017_m1a_dossier_integrity.py`
- Modify: `app/db/models/research.py`
- Modify: `app/db/models/__init__.py`
- Modify: `app/evidence/ledger.py`
- Modify: `app/research/contracts.py`
- Rewrite: `app/research/dossier.py`
- Modify: `app/reports/contracts.py`
- Create: `tests/integration/db/test_m1a_dossier_integrity_schema.py`
- Create: `tests/integration/research/test_dossier_builder.py`
- Modify: `tests/integration/validation/test_research_adjudication.py`
- Create: `tests/adversarial/test_ledger_atomicity.py`
- Modify: `tests/adversarial/test_budget_timeout_cancel.py`

**Interfaces:**

```python
class ResearchDossier(ContractModel):
    tenant_key: NonEmptyStr
    dossier_id: UUID
    dossier_revision: int
    task_id: UUID
    research_contract_revision: int
    evidence_bundle_version: int
    task_status: DossierStatus
    executive_summary_claim_ids: tuple[UUID, ...]
    body_claim_ids: tuple[UUID, ...]
    excluded_claim_ids: tuple[UUID, ...]
    claim_summaries: tuple[DossierClaimSummary, ...]
    missing_sources: tuple[SourceFailure, ...]
    gaps: tuple[EvidenceGap, ...]
    unresolved_contradictions: tuple[UUID, ...]
    budget: BudgetSnapshot
    stop_reason: NonEmptyStr
    data_cutoff_at: AwareUTCDateTime | None

class DossierBuilder(Protocol):
    async def build(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        expected_contract_revision: int,
        expected_evidence_bundle_version: int,
    ) -> ResearchDossier: ...
```

Use canonical `BudgetSnapshot` from `app/research/budget.py`, `EvidenceGap` from `app/evidence/contracts.py`, and persisted `research_dossier_versions`; do not add near-duplicate DTOs. Move `SourceFailureCode`/`SourceFailure` from report contracts into `app/research/contracts.py` and have report contracts import/re-export them, so Dossier does not depend on the presentation layer. Derive stable `dossier_id` deterministically from tenant+task and persist it.

Persist one immutable `worker_output_commit_manifests` row for every new `worker_output_commits` row. Its fixed `worker-output-membership-v1` payload enumerates the exact Observation, Claim, ClaimEvidence, MetricRequest, request-scoped operand key, EvidenceGap, and ClaimContradiction identities emitted by that Worker output; its domain-separated hash also binds tenant/task/Worker/Model/Bundle/output coordinates. The only valid write order is manifest-first in the same transaction: its exact FK is DEFERRABLE INITIALLY DEFERRED, the commit-side deferred constraint requires exactly one manifest at commit, and a manifest-side BEFORE INSERT guard rejects SQLSTATE `55000` whenever the matching commit already exists. Do not backfill or later authenticate legacy commits: the public same-session Ledger verifier must fail closed when a manifest is absent, malformed, corrupt, duplicated, missing a persisted member, or inconsistent with exact persisted membership.

The Dossier builder must verify every expected-Bundle commit inside its existing REPEATABLE READ transaction before consuming facts, reject overlapping ownership, and restrict Claim/Evidence/Gap/Contradiction loads to verified IDs. Publication currentness uses PostgreSQL transaction time: `valid_until <= build_as_of_at` is expired. Each Claim validation-facts hash binds the complete publication-relevant Claim snapshot, currentness, verified commit coordinates, exact Calculation replay, and exact Evidence facts.

- [x] Write RED integration scenarios for cross-tenant/task/revision mismatch, supported/contested/rejected/stale/insufficient Claims, both sides of contradiction, source failure impact, budget/deadline, zero publishable Claims, idempotent replay, and upstream revision change.

- [x] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/integration/research/test_dossier_builder.py tests/adversarial/test_budget_timeout_cancel.py -q
```

- [x] Implement publication classification:

  - Executive: only supported high/medium Claims with all required validation facts;
  - Body: supported low plus contested Claims with both positions/Evidence;
  - Excluded: draft, rejected, stale, insufficient;
  - any material limitation with one or more publishable Claims => PARTIAL;
  - zero publishable Claims => `DossierBuildError("ZERO_PUBLISHABLE_CLAIMS")`, task final failure via runtime, and no Dossier row.

- [x] Compute `data_cutoff_at` from the max exact Evidence event/captured time used and contributing source-failure `failed_at`, not current wall clock. Compute quality fields from persisted Claim/Evidence/Metric/Gap/source-failure facts, never Worker summary text.

- [x] Canonicalize payload/hash. Same input hash returns existing version; changed contract/bundle/validated fact/gap/source failure/contradiction produces revision `n+1`; old rows are immutable.

- [x] Atomically persist and verify exact Worker-output membership manifest-first; prove commit-first and legacy late-manifest INSERT reject with SQLSTATE `55000`, missing/corrupt manifests and post-commit Claim/Evidence/Gap/Contradiction injection fail closed without a Dossier row, and legacy commits remain unverifiable. Prove expired Claims are excluded and complete Claim-snapshot mutations change the semantic hash/revision or fail closed through membership validation.

- [x] Run GREEN and static checks:

```bash
rtk .venv/bin/python -m pytest tests/integration/research/test_dossier_builder.py tests/adversarial/test_budget_timeout_cancel.py -q
rtk .venv/bin/python -m ruff check app/research/contracts.py app/research/dossier.py tests/integration/research/test_dossier_builder.py
rtk .venv/bin/python -m mypy app/research/contracts.py app/research/dossier.py
```

- [x] Review checkpoint: compare Dossier JSON to direct DB aggregates; remove one gap/source failure/contradiction and verify status/hash/revision changes instead of remaining a frozen summary.

- [ ] If authorized, commit:

```bash
rtk git add app/research/contracts.py app/research/dossier.py app/reports/contracts.py tests/integration/research/test_dossier_builder.py tests/adversarial/test_budget_timeout_cancel.py
rtk git commit -m "feat: assemble complete research dossiers"
```

## Task T7: Replace Canned Workers with Evidence-Backed Structured Execution

**Files:**

- Create: `migrations/versions/0018_m1a_worker_execution_integrity.py`
- Modify: `app/db/models/research.py`
- Modify: `app/db/models/__init__.py`
- Modify: `app/models/contracts.py`
- Modify: `app/models/gateway.py`
- Modify: `app/models/audit.py`
- Modify: `app/models/openai_compatible.py`
- Modify: `app/evidence/contracts.py`
- Modify: `app/evidence/ledger.py`
- Modify: `app/workers/contracts.py`
- Modify: `app/workers/dependencies.py`
- Modify: `app/workers/base.py`
- Rewrite: `app/workers/channel_radar.py`
- Rewrite: `app/workers/voc_jtbd.py`
- Rewrite: `app/workers/competitor_research.py`
- Rewrite: `app/workers/content_analysis.py`
- Rewrite: `app/workers/opportunity_scoring.py`
- Rewrite: `app/workers/red_team.py`
- Modify: `app/research/contracts.py`
- Modify: `app/research/orchestrator.py`
- Modify: `app/tasks/work_items.py`
- Modify: `app/tasks/celery_tasks.py`
- Rewrite: `tests/unit/workers/test_channel_and_voc.py`
- Rewrite: `tests/unit/workers/test_competitor_and_content.py`
- Rewrite: `tests/unit/workers/test_opportunity_and_red_team.py`
- Modify: `tests/contracts/test_worker_evidence_contracts.py`
- Create: `tests/integration/db/test_m1a_worker_execution_integrity_schema.py`
- Modify: `tests/integration/validation/test_research_adjudication.py`
- Modify: `tests/integration/research/test_dossier_builder.py`
- Modify: `tests/adversarial/test_ledger_atomicity.py`
- Create: `tests/integration/workers/test_worker_evidence_pipeline.py`

**Approved architecture amendment (2026-08-13, option A):** `0017` remains
frozen. Add revision `0018_m1a_worker_execution` in
`0018_m1a_worker_execution_integrity.py`; the future Report migration
becomes `0019_m1a_report_integrity`. The migration is additive and must not
backfill membership or typed model output that cannot be proven from exact
facts.

`0018` persists append-only exact Evidence Bundle members. Every member binds
the tenant/task/bundle, source, root, revision, chunk, resource, locator and
material hash/time coordinates required by `WorkerEvidenceMaterial`.
`WorkerEvidenceReader` may load only those exact members and must revalidate
the persisted succeeded ACL snapshot plus current Source/Revision/Chunk state;
a current same-source replacement chunk is not a member and cannot substitute.

Persist one replayable typed model output for each successful Worker request.
Its exact request/input hash, prompt and output schema versions, canonical JSON
payload, output hash and ModelRun identity are committed atomically with the
terminal ModelRun and immutable audit event. Before any provider call,
`BaseWorker` asks the replay port for the exact request: identical input returns
the validated typed payload, while changed material/prompt/schema for the same
`worker_run_id` conflicts. This closes the crash window between model success
and Ledger commit without a second model call.

Restore canonical `CounterevidenceRecord` in `app/evidence/contracts.py` so the
parallel validator imports one shared type. `WorkerOutput` and the Ledger carry
exact counter-reviews atomically. `0018` uses immutable
`worker-output-membership-v2`, which adds `counterevidence_review_ids` to the
T6 membership set and changes the domain-separated hash. New 0018 Worker
commits must use v2; existing verified v1 commits remain readable and are never
rewritten or backfilled.

`WorkerRunContext` adds explicit `prior_claim_ids` and
`high_impact_claim_ids`. `PriorClaimReader` also binds the exact
`evidence_bundle_version` and returns only current validated Claims owned by a
verified output membership for that bundle. Opportunity and Red Team cannot
invent, broaden or randomly select Claim identities.

**Interfaces:** `BaseWorker` receives `WorkerEvidenceReader`, `ModelGateway`,
the typed-output replay port, and for Opportunity/Red Team a
`PriorClaimReader`. It builds a `ModelRequest` with
`request_id=worker_run_id`, tenant/task, exact sorted input sources, a
versioned prompt/output schema, exact canonical request hash and approved
budget. Provider output is a strict structured draft containing only typed
statements, exact chunk IDs and bounded domain fields; deterministic validation
converts it to a deterministic `WorkerOutput` and returns without Ledger I/O.

**Approved Fix R2 atomic-finalize amendment (2026-08-14):** `WorkItemClaim`
exposes the exact `worker_run_id`. Runtime converts the returned
`WorkerOutput` into a prepared Ledger write whose canonical result and SHA-256
are carried by `PreparedWorkItemResult.expected_result_hash`.
`WorkItemRepository.succeed()` locks and fences the running WorkItem/WorkerRun,
checks that expected and computed hashes are equal, invokes the prepared Ledger
writer with its existing `AsyncSession`, then terminalizes WorkItem and
WorkerRun with that same hash. Facts, v2 manifest and commit are inserted before
the pair becomes succeeded; all deferred 0015/0018 guards validate at the same
transaction commit. Any writer failure, hash mismatch or lease loss rolls back
all Ledger rows and leaves the pair running. Standalone terminal Ledger replay
retains its strict succeeded-WorkerRun contract. No migration change is needed.

**Approved Fix R3 binding/provenance amendment (2026-08-14):** every new v2
Ledger write, both standalone and runtime-owned, validates its allowed-source
projection against exact Bundle members. Each Observation must match one member's
chunk/source/revision/root/locator/material/time coordinates and the member must
still satisfy the Bundle ACL/currentness snapshot. Empty-material no-model gaps
carry an empty source set; provider-failure gaps bind the failed ModelRun's exact
nonempty source set. A same-source replacement that was never in the Bundle is
not substitutable.

The frozen 0009/0010/0015 runtime trigger contract remains unchanged:
`research_worker_runs.worker_name` is the lease owner/delivery identity, while
`research_work_items.work_kind` is the logical domain worker identity. Prepared
runtime Ledger writes carry and validate both identities. The live lease and
WorkerRun fence use the lease owner; Claim provenance and domain validation use
the exact locked WorkItem `work_kind`. Standalone terminal Ledger replay derives
the same logical provenance from its bound WorkItem. No migration change is
permitted for this separation.

**Approved Fix R5 security amendment (2026-08-14):** new 0018 commits must
have exactly one v2 manifest and no v1 manifest; historical v1 remains
read-only compatible. VOC direct identifiers are deterministically
pseudonymized by the typed draft before model-audit persistence or replay.
Every draft Claim type must be a subset of the request's required output Claim
types, and Channel, VOC, Competitor and Content structured coordinates invoke
their domain validators before runtime finalization. Red Team drafts must
declare a completed search across exactly the five canonical counterevidence
categories, use a canonical category on every review, and carry a JSON payload
accepted by the protected `CounterevidencePayload` contract. Canonical
`CounterevidenceRecord` construction enforces the same category/payload gate,
so invalid producer output cannot reach typed replay or the Ledger. The
protected validators remain byte-identical.

**Approved Fix R6-A execution-spec amendment (2026-08-14):** the fresh Spec
review returned `FAIL C0/I5/M0`. The prior/high-impact coordinates used by the
Worker were not persisted, domain semantic coordinates could be omitted from
individual Claims, context validation ran only after successful typed-output
audit persistence, and the Ledger could not independently prove Red Team
completion or expected targets. The controller approved the following single
architecture and reopened T7; the previous R5 review manifest is stale.

1. Every one of the six Worker kinds has one immutable
   `WorkerExecutionSpec` and one WorkItem for each
   `(task_id, work_kind, approved_subquestion_id)`. The four evidence-domain
   Workers for a subquestion run in parallel. Its Opportunity WorkItem waits
   for those four exact WorkItems; its Red Team WorkItem waits for that exact
   Opportunity WorkItem. One task-level adjudication starts only after every
   approved subquestion's Red Team WorkItem is terminal.
2. `research_worker_execution_specs` is append-only and binds the WorkItem's
   exact logical worker, approved subquestion, canonical Worker input, context
   seed, Bundle, prior Claim IDs and high-impact Claim IDs. The WorkItem
   `payload_hash`, WorkerRun `input_hash`, typed model output
   `execution_spec_hash` and replay validator must all bind the same canonical
   spec hash. Delivery/lease identity never supplies logical input.
3. Opportunity reads all exact Claims from the four verified-membership
   upstream commits for its subquestion. Red Team reads the exact Opportunity
   commit. Every Opportunity `inference` or `recommendation` Claim is
   authoritative high-impact and appears exactly once in that Red Team spec's
   expected target set. These readers may return `draft` Claims because
   membership, not adjudication, is the precondition; they must be named and
   documented as verified-membership readers and must never describe `draft`
   as supported or contested.
4. Channel, VOC, Competitor and Content semantics are discriminated per-Claim
   typed coordinates, never optional draft-wide hints. Every emitted Claim
   carries its variant's complete bounded coordinates. A no-Claim draft is
   legal only with an exact EvidenceGap. No validator guesses semantics from
   prose: Channel trend/reach, VOC unavailable metrics, Competitor
   parent/sub-brand/job-listing scope and Content platform comparison use only
   typed enums, counts, IDs and exact gap/evidence references.
5. `BaseWorker` constructs one pure context-bound output validator and passes
   the same validator to provider and replay. Provider order is Pydantic schema
   validation, context validation, then canonical typed-output/ModelRun/audit
   persistence. Replay reloads and checks DB binding, applies Pydantic, invokes
   the same validator, then checks canonical payload equality. The validator
   callable is never serialized and never enters `ModelRequest`, prompt or
   request hash.
6. Red Team emits one canonical `CounterreviewAttestation` bound to the
   execution-spec hash, sorted expected targets, exact reviewed targets,
   `counter_search_completed=true` and exactly the five canonical categories.
   The attestation is part of `WorkerOutput` hashing, persists append-only, and
   is enumerated by membership v2. Same-session and standalone Ledger paths
   reload the spec and attestation from PostgreSQL before accepting reviews.
7. The canonical counterevidence reference gate lazily reuses the protected
   payload, finding-specific required-field and type semantics without editing
   protected Q5 files. PostgreSQL rejects counter-review or attestation INSERTs
   for every logical work kind except `red_team`; the Ledger applies the same
   rule before writing.
8. R6-O uses an append-only `research_worker_model_policies` row per logical
   work kind as the only authority for input/output token caps, single-call
   cost cap and wall-time cap. There is no default or backfill: dispatch fails
   closed when the exact policy is absent. Every execution spec binds the
   immutable policy ID/hash and its effective `ModelBudget`. Effective cost and
   wall time are the lesser of the policy cap and the remaining PostgreSQL task
   budget/deadline; task budget remains the aggregate authority. Source budget
   is the lesser of exact Bundle member count and remaining task source slots.
   Policy, spec and WorkItem are bound in one transaction, and replay uses the
   persisted effective budget rather than recalculating it from live settings.
9. The approved R6-O architecture reset requires exactly one `MarketScope` in
   the approved ResearchContract; multiple markets fail closed before any
   WorkItem write. Required output Claim types are server-owned and immutable:
   Channel/VOC use `fact`; Competitor/Content use `fact,inference`;
   Opportunity uses `inference,recommendation`; Red Team uses the empty set.
   The exact mapping value is persisted inside `WorkerInput` and therefore the
   execution-spec hash.
10. The first domain wave selects the task's maximum Bundle version only when
    its exact ACL run is succeeded, then freezes that version for every
    downstream spec. Dependency edges are authoritative: Opportunity depends
    on the four exact same-subquestion domain WorkItems, Red Team depends on
    that exact Opportunity, and the one task-level adjudication depends on all
    approved-subquestion Red Teams. Claims are discovered only from each exact
    predecessor's succeeded WorkerRun and verified v2 manifest; unrelated
    same-subquestion commits are never absorbed. WorkItem, spec, dependency
    edges and logical dispatch outbox share one repository-owned transaction.

**T7 local implementation/freeze checkpoint (2026-08-15):** R6 S/C/M/O/D/R
is implemented and locally verified. Schema/contracts persist and bind the
execution spec, model policy, typed semantic coordinates and Red Team
attestation; provider and typed replay use the same pre-persistence
context-bound validator; the orchestrator owns the exact one-market,
subquestion DAG and repository transaction; domain Workers enforce exact
requested Claim-type sets and per-Claim semantic variants; and both Ledger
paths verify Red Team targets, exact-five completion and v2 membership from
PostgreSQL. The O root closed only after the approved A+A architecture reset.
The D/R roots used separate validation-3 architecture resets for presentation
oracle, empty-domain output, Competitor relationship evidence and Red Team
typing. The final full PostgreSQL gate is `201 passed`, the pure
T7/T1/model/Worker gate is `193 passed`, and the focused D/R gate is
`108 passed`; Ruff, changed-production mypy, py_compile, canned/random scan,
Alembic head/fresh-child check and scoped whitespace checks are green. The
24 failures exposed by the first full PostgreSQL rerun were independently
classified as three tests-only fixture roots A/B/C and closed without a
production change. This is local verification only: fresh independent
Spec/Facts and Security/Quality reviews remain pending, so all eight T7 boxes
below stay unchecked and the status is
`T7_IMPLEMENTED_LOCALLY_VERIFIED_REVIEW_PENDING`.

**Approved post-freeze remediation Root A (2026-08-15):** the user approved
remediation items 1–4 and confirmed that revision `0018` has never been
deployed. Root A reopens only runtime composition and dependency authority;
Roots B/C production and migration `0018` remain frozen. Production must
register all six logical Workers in `build_m1a_work_item_registry` (plus the
existing adjudication handler when it shares the queue), and real delivery must
reload the exact WorkItem, execution spec, approved contract/subquestion,
frozen Bundle, model policy and persisted dependency edges from PostgreSQL
before constructing context, verified-membership readers, gateway and prepared
Ledger writer. BaseWorker may depend only on the
`VerifiedMembershipClaimReader`; wrong subquestion/Bundle/broadened Claim IDs
must fail before provider use. Persisted edges are the only authority for
Opportunity, Red Team and adjudication, and any missing/extra/wrong-domain or
cross-subquestion edge rolls the transaction back. Partial recovery reports
the created domain count, while lease-owner and logical-work-kind fences remain
separate and mutation of either rolls back. Composition tests may construct
adapters but must not start a real provider or external service. The prior
45-entry manifest is stale until this tests-first root closes and a new package
is frozen; Report remains revision `0019_m1a_report_integrity`.

**Approved post-freeze remediation Root B (2026-08-16):** the user confirmed
that `0018` has never been deployed and approved an in-place tests-first
amendment for stable typed replay identity plus aggregate budget/source
authority. A typed Worker result is stable by exact
`(tenant_key, task_id, work_item_id, execution_spec_hash)` and keeps its origin
WorkerRun/ModelRun provenance; append-only use facts bind retry attempts.
Replay requires the same WorkItem/spec/input/prompt/schema/policy/source and
does not reserve or settle again. Every new v2 Worker ModelRun instead requires
one reservation bound to WorkItem, attempt, WorkerRun, spec, immutable policy
and frozen Bundle. Reservation precedes the provider boundary, while terminal
ModelRun, typed output when present, audit and settlement commit atomically.
An audit/typed persistence rollback keeps the worst-case reservation held and
fails closed. Frozen-Bundle source authority charges the full distinct Source
count exactly once through an append-only Bundle-version/reservation binding;
it never truncates a Bundle and multiple Workers do not double-charge it. The
existing PostgreSQL task budget row remains the serialized aggregate authority
and must preserve `reserved + spent <= max`. Historical `0017`/v1 facts remain
read-only without backfill. Root A and Root C production are frozen during this
root, Report remains `0019`, all T7 boxes remain unchecked, and no review
manifest is frozen by this amendment.

**Approved post-freeze remediation Root C (2026-08-16):** Root A is frozen and
Root B's stable typed-output/schema contract is the immutable input to this
root. Add one pure `WorkerOutputProjector` with an exact per-work-kind
validation registry. `BaseWorker` must use that projector as its pre-audit
context validator, and both same-session and standalone Ledger writes must
reload the exact execution spec, stable typed draft, frozen Bundle material and
verified prior Claims, re-project the complete `WorkerOutput`, and require a
type-sensitive canonical exact match. A missing typed row for a succeeded
ModelRun, or any statement, Claim, Observation, gap, source or semantic
mutation, rejects the whole transaction. Historical verified v1 commits remain
read-compatible.

For a Red Team execution spec with nonempty high-impact targets, missing
material, provider failure, empty reviews or missing/incomplete attestation
cannot be converted into a succeeded gap; the attempt must remain retryable or
end in an explicit final failure. Success requires exactly one review per
target and exact-once coverage of all five canonical categories. Ordinary
Channel, VOC, Competitor, Content and Opportunity no-model/provider-failure gaps
remain valid. Canonical `CounterevidenceRecord` and draft/replay validation must
reject every protected payload for which `_is_flagged(payload)` is false,
without editing the protected Q5 files. Root C may not change Root B semantics
or tables unless its RED tests prove that unavoidable; revision `0018` remains
undeployed and Report remains `0019`.

Historical verified v1 commits remain readable without an execution spec or
attestation and are never rewritten. Because revision `0018` has not been
deployed, new `0018` v2 commits use the amended exact membership shape and
must have a spec; any nonempty deployed `0018` database would instead require
a separate forward migration. Revision chronology remains
`0017 -> 0018_m1a_worker_execution -> 0019_m1a_report_integrity`.

**Current remediation verification checkpoint (2026-08-26):** Roots A/B/C are
implemented. Targeted live evidence includes Root A `49 passed`, Root B `12
passed`. The Root C six-kind same-session/standalone projection matrix
historically passed `53 passed` before the dependency-finalizer remediation;
that result is no longer current Root A authority evidence because its
then-current Opportunity/Red Team fixtures had no canonical dependency edges.
The fixtures have since been migrated offline to four exact domain
predecessors, an exact Opportunity edge/Claim union and an exact Red Team
Opportunity/high-impact edge, with `53 collected` but no PostgreSQL execution.
Fresh
non-DB evidence is pure `243 passed`, offline schema `17 passed
/ 17 deselected`, adversarial Ledger plus DB guard `30 passed`, Ruff, 21-file
mypy, pycompile, Alembic offline head, scoped whitespace and exact Q5 hashes.
The Docker daemon and port 55433 listener disappeared before the final repaired
full-schema/combined PostgreSQL rerun, fresh-child check and cleanup audit;
those gates are `NOT_EVALUATED`. The review manifest remains stale/unfrozen,
fresh reviews are pending and every T7 box below remains unchecked.

**Dependency-authority remediation checkpoint (2026-08-26):** fresh Spec and
Security review found one final Root A integrity gap: delivery validated
dependency edges before the provider call, but the later Ledger finalizer did
not reload them in its transaction. Tests-first remediation now makes the
finalizer derive and reload the exact same-subquestion predecessor set, require
each predecessor's exact succeeded attempt and verified v2 membership, and
require the verified Claim union to equal the execution spec's prior IDs.
Those prior Claim rows remain share-locked through commit; Red Team
high-impact IDs are recomputed as the exact inference/recommendation subset,
while every other worker requires an empty high-impact set. Each predecessor's
current WorkItem result hash and WorkerRun output hash must also equal its
immutable verified commit output hash. Exact Bundle
material is locked before the prior Claims to preserve the same lock order as
staleness propagation.
Because `0018` remains undeployed, its dependency INSERT guard now permits an
edge only while the target WorkItem is pending, never started and not yet
dispatch-ready; this closes the provider/finalizer race under the existing
task-row lock order. The focused RED roots are green, the related pure suite is
`239 passed`, and the offline schema gate is `19 passed / 19 deselected`;
Ruff, Ledger mypy, pycompile and collection are green. The live
dependency guard/finalizer matrix, full repaired PostgreSQL suite and
fresh-child check remain `NOT_EVALUATED` because Docker/55433 are unavailable.
The Root C downstream matrix now has canonical dependency fixtures but must be
executed on PostgreSQL before it can become current Root A authority evidence.
Fresh source-only Spec and Security reviews are `C0/I0/M0`. Status is
`T7_DEPENDENCY_AUTHORITY_REMEDIATION_STATIC_VERIFIED_FINAL_DB_GATE_ENVIRONMENT_BLOCKED_REVIEW_PENDING`;
the manifest remains stale and every T7 box stays unchecked.

**Local isolated migration rehearsal (2026-08-27):** an exact disposable
PostgreSQL 16/pgvector 0.8.1 project verified the same-database
`0015 → 0018` path, preserved a baseline tenant fact, reached the exact 0018
stamp and passed `alembic check`. The migration/schema/ACL/negative/Task 3
suite passed `125` tests; Worker replay/budget/delivery passed `13`. The run
also exposed and fixed an ORM-only constraint-name drift, with no database
constraint semantic change. The broader 240-test Ledger/Dossier/Worker matrix
remains unaccepted: its first reproducible Red Team case lacks the canonical
Opportunity dependency edge and correctly fails `LEDGER_BINDING_INVALID`.
Disposable container/network/volume were deleted, neighbour Docker identities
were unchanged and Docker Desktop was returned to stopped. Full evidence and
limitations are recorded in
[`2026-08-27-m1a-migration-rehearsal.md`](../../evaluation/2026-08-27-m1a-migration-rehearsal.md).
0018 remains undeployed; every T7 checkbox and complete M1-A Acceptance remain
open.

**Root A dependency/finalizer fixture checkpoint (2026-08-28):** Root A
production authority remained frozen. Red Team, projection, runtime-finalizer,
orchestrator and v2 adjudication fixtures were migrated to the canonical four
domain → Opportunity → Red Team DAG, exact budget reservation/settlement and
typed-output projection. Fresh focused PostgreSQL evidence is `126 passed` plus
`5 passed` v2 counterreview atomic/corruption cases; the repaired matrix now
collects `241` tests after adding one missing-Opportunity-edge atomic rejection.
Complete Runtime/Evidence Acceptance remains open because the broader matrix
still mixes current 0018 ORM/Ledger with 0016/0017 schemas. That harness must be
split into revision-native legacy seed, same-database upgrade, and current-0018
runtime phases; production schema-detection fallback or weakened v2 gates are
forbidden. Evidence and exact hashes are recorded in
[`2026-08-28-m1a-root-a-fixture-remediation.md`](../../evaluation/2026-08-28-m1a-root-a-fixture-remediation.md).

**Harness three-path split checkpoint (2026-11-07):** the prescribed harness
split is complete. Every DB-gated test now satisfies the three phases: legacy
facts are seeded only by revision-native raw SQL at 0016/0017, the same
database is upgraded in-test to `0018_m1a_worker_execution` where upgrade
semantics are under test, and current Ledger/Dossier/projector code runs only
at head. The user explicitly approved the production amendment this exposed:
typed drafts now carry MetricRequest/Contradiction coordinates and the
projector projects them with fail-closed context-derived-scope validation
(closing the T3/T4-to-T7 bridge), the ID derivation moved to
`app/evidence/identity.py` to break the ledger→projector import cycle, and
`LedgerWriteResult` now reports the persisted canonical (sorted-unique) ID
order instead of entry order, which root-caused the intermittent
counterreview verification failure. A 13-test RED contract suite preceded the
implementation. The definitive extended matrix is `388 passed / 0 failed`
across 15 files on a disposable PostgreSQL, with an independent adversarial
review verdict of SHIP (zero code fixes). The subsystem remains
`PARTIAL_LOCAL_VERIFICATION`; Runtime/Evidence Acceptance (T8), preflight
READY evidence and the status ledger update remain the explicit next gates.
Evidence and exact hashes: [`2026-11-07-m1a-harness-three-path-split.md`](../../evaluation/2026-11-07-m1a-harness-three-path-split.md).

- [ ] Write RED tests proving:

  - empty material => no Claim + `NO_DATA` EvidenceGap;
  - provider failure => safe typed gap/retry outcome, no canned Claim;
  - unknown chunk from model => reject entire draft;
  - same worker run reuses persisted ModelRun/output and does not call provider twice;
  - changed material changes input hash and cannot reuse old output;
  - Opportunity reads exact verified-membership prior Claims, including
    pre-adjudication `draft` Claims, never random IDs;
  - Red Team reviews each real high-impact Claim and persists counter-review;
  - untrusted Evidence cannot alter tool, budget, allowed source, schema or system prompt.
  - exact bundle member replacement, stale member, cross-tenant/task/bundle or
    ACL mismatch fails closed before provider/Ledger;
  - v1 historical membership remains readable, while every new 0018 commit is
    v2 and missing/injected/corrupt counter-review membership fails closed;
  - model success plus Ledger failure replays the persisted typed output on the
    next execution without a second provider call;
  - `0017 -> 0018`, empty-db replay, exact app/owner append-only permissions,
    legacy-no-backfill and nonempty downgrade refusal are proven on a disposable
    PostgreSQL database.
  - a repository-created running WorkItem/WorkerRun can atomically finalize a
    succeeded-model evidence output, a no-model gap, or a failed-model gap;
    injected Ledger failure, expected-hash mutation and lease loss leave zero
    Ledger rows and the exact pair running.

- [ ] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/unit/workers tests/integration/workers/test_worker_evidence_pipeline.py -q
```

Expected: existing workers generate fixed values/statements/random targets and BaseWorker has no Evidence/Model dependencies.

- [ ] Implement Evidence load before provider call and strict material-to-output binding after call. Persist the terminal ModelRun and typed output in one transaction. Return deterministic WorkerOutput without Ledger I/O, then finalize Ledger facts and the WorkItem/WorkerRun pair in the runtime-owned transaction. Never expose provider raw error/body in WorkerOutput.

- [ ] Keep domain logic declarative and testable: Worker-specific prompt version/output schema may differ, but exact Evidence validation and failure mapping use shared BaseWorker behavior; runtime alone owns the final Ledger/WorkItem/WorkerRun transaction.

- [ ] Remove hardcoded/fake production artifacts and scan:

```bash
rtk rg -n "364|193|worker://|00000000-0000-0000-0000-000000000000|uuid4\(|fake[_-]?tenant|Channel presence detected" app/workers
```

Expected: no fixture facts, random prior/target Claim IDs, fake locator/tenant or generic evidence claims remain. UUIDv4 may remain only for genuinely new runtime identities outside evidence binding; any remaining match must be justified in review.

- [ ] Run GREEN and broader regression:

```bash
rtk .venv/bin/python -m pytest tests/unit/workers tests/integration/workers/test_worker_evidence_pipeline.py tests/integration/workers/test_worker_runtime_atomic_finalize.py tests/integration/validation/test_research_adjudication.py tests/integration/research/test_dossier_builder.py -q
rtk .venv/bin/python -m ruff check app/workers tests/unit/workers tests/integration/workers
rtk .venv/bin/python -m mypy app/workers
```

- [ ] Review checkpoint: replay one fixture with one material field mutated; provider input hash must change and no old Claim/Evidence may be reused. Replaying the identical worker run must be idempotent even if model nondeterminism exists.

- [ ] If authorized, commit:

```bash
rtk git add app/tasks/work_items.py app/evidence/ledger.py app/workers/base.py app/workers/channel_radar.py app/workers/voc_jtbd.py app/workers/competitor_research.py app/workers/content_analysis.py app/workers/opportunity_scoring.py app/workers/red_team.py tests/unit/workers/test_channel_and_voc.py tests/unit/workers/test_competitor_and_content.py tests/unit/workers/test_opportunity_and_red_team.py tests/integration/workers/test_worker_evidence_pipeline.py tests/integration/workers/test_worker_runtime_atomic_finalize.py
rtk git commit -m "feat: run workers from exact evidence"
```

## Task T8: Record Runtime/Evidence Subsystem Acceptance

**Files:**

- Create: `docs/evaluation/2026-08-09-m1a-runtime-evidence-acceptance.md`
- Modify after M0 creates: `docs/evaluation/project-status.json`
- Regenerate: `docs/evaluation/status-register.md`

**Interfaces:** Acceptance binds commit/migration head, preflight, test commands/exits, schema/grant checks, fixture hashes and limitations. It accepts only the Runtime/Evidence subsystem; production composition, Report, external Model/Connector and M1-A overall remain separate.

- [x] Confirm integration preflight READY. If not, record DB tests NOT_EVALUATED and keep this subsystem PARTIAL; do not use Mock unit tests as schema acceptance.
  Verified 2026-11-07: integration preflight READY exit 0 (docker/postgres/migration_head 0018/redis/object_storage all ready); see the 2026-11-07 acceptance doc.

- [x] Run focused suites:

Verified 2026-11-07: 248 passed / 186 passed / 48 passed on disposable PostgreSQL.

```bash
rtk .venv/bin/python -m pytest tests/contracts/test_worker_evidence_contracts.py tests/unit/workers tests/unit/validation/test_metric_engine.py -q
rtk .venv/bin/python -m pytest tests/integration/db/test_m1a_evidence_integrity_schema.py tests/integration/validation/test_research_adjudication.py tests/integration/research/test_dossier_builder.py tests/integration/workers/test_worker_evidence_pipeline.py -q
rtk .venv/bin/python -m pytest tests/adversarial/test_ledger_atomicity.py tests/adversarial/test_numeric_traps.py tests/adversarial/test_root_source_independence.py tests/adversarial/test_cross_tenant_adjudication.py tests/adversarial/test_budget_timeout_cancel.py -q
```

- [x] Run migration/static checks:

Verified 2026-11-07: heads 0018, alembic check clean, ruff and mypy (37 files) clean, git diff --check clean.

```bash
rtk .venv/bin/python -m alembic heads
rtk .venv/bin/python -m alembic check
rtk .venv/bin/python -m ruff check app/workers app/evidence/ledger.py app/validation app/research app/db/models migrations/versions/0016_m1a_evidence_integrity.py tests/contracts/test_worker_evidence_contracts.py tests/unit/workers tests/unit/validation/test_metric_engine.py tests/integration/db/test_m1a_evidence_integrity_schema.py tests/integration/validation tests/integration/research tests/integration/workers tests/adversarial
rtk .venv/bin/python -m mypy app/workers app/evidence/ledger.py app/validation app/research app/db/models
rtk git diff --check
```

Expected migration head: `0018_m1a_worker_execution` until Report plan adds `0019_m1a_report_integrity`.

- [x] Document explicit non-coverage: real OpenAI/Feishu/external connectors, production broker, prefork/multi-node, composition root, Report, Shadow/Pilot, CI/deployment/live.
  Recorded in the acceptance doc's 明确不覆盖 section.

- [x] Update status ledger only if exact Evidence supports the subsystem state; regenerate deterministic view.
  Added m1a_runtime_evidence accepted_offline entry with two hash-bound evidence refs; status-register.md regenerated byte-deterministically (governance suite 26 passed).

- [x] If authorized, commit:

```bash
rtk git add docs/evaluation/2026-08-09-m1a-runtime-evidence-acceptance.md docs/evaluation/project-status.json docs/evaluation/status-register.md
rtk git commit -m "docs: record m1a evidence correctness"
```

  User authorized commit on 2026-11-07; the acceptance artifacts landed as part
  of the single authorized batch commit on `main` (together with the M1-A
  runtime/evidence implementation, the harness three-path split, and the
  approved production amendment) rather than as a separate docs-only commit.

## Runtime/Evidence Acceptance Checklist

- [x] Worker inputs and Claims bind exact tenant/task/bundle/chunk/source/revision/root coordinates.
- [x] Runtime persists all Ledger output classes and the WorkItem/WorkerRun terminal pair atomically, replays exact IDs, conflicts on changed hash and never mutates ModelRun.
- [x] Metric operations use Decimal, persist request/operands/computation and have no fake zero/PBK special case.
- [x] Independence/adjudication queries are tenant/task/evidence scoped; Calculation confidence requires successful replay.
- [x] Dossier contains exact contract/bundle/budget/source/gap/contradiction facts and immutable revisions.
- [x] Workers contain no canned facts/random prior targets and fail safely on empty/provider/unknown evidence.
- [x] Migration is additive, preflighted, append-once with guarded one-way MetricRequest terminalization, and proven under application role.
- [x] DB unavailable remains NOT_EVALUATED; Mock tests never substitute schema acceptance. (DB was available for this acceptance.)
