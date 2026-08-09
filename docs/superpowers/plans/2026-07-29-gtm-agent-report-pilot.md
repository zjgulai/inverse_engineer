# GTM Agent Report and Pilot Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 交付受权限保护、证据可追溯的 HTML 洞察报告，完成飞书进度与追问闭环，并用当前 PBK 报告、24 个黄金问题、Shadow 和 5–20 人试点证明 G4、G5、G7 及完整发布门可达。

**Architecture:** 报告层只消费已裁决的 Evidence/Claim Ledger，不重新推理。`ReportService` 生成不可变版本与 manifest，Jinja2 负责确定性渲染，`ReportAccessService` 在每次读取时重新校验 tenant、user、ACL 与短期令牌。飞书卡片只展示 Task Store 中的事实状态。评测层以机器可判定的 Gate 结果阻断发布，Shadow 与 Pilot 不改变只读产品边界。

**Tech Stack:** Python 3.12+、FastAPI、Pydantic v2、SQLAlchemy 2、PostgreSQL 16+、Jinja2、S3-compatible object storage、OpenTelemetry、pytest、飞书官方 `lark-channel-sdk>=1.2,<2`。

## Global Constraints

- 开始条件：Foundation、Knowledge QA、Deep Research 三份计划的验收命令全部通过；其数据库 migration 已应用到干净测试库。
- 当前目录不是 Git repository。执行本计划时不得初始化 Git、创建 worktree、commit 或 push；每个任务以测试证据和人工 review checkpoint 代替 commit。
- 所有 shell 命令必须以 `rtk` 开头；写文件使用 `apply_patch`。
- 报告不得从 Worker 自然语言直接拼接；只渲染 `supported`、`contested` 或明确降级后的 Claim。
- `insufficient` Claim 不得进入 Executive Summary；高影响 `contested` Claim 必须同时展示支持和反对证据。
- 报告 URL 不是授权机制。每次访问都校验 tenant、user、report ACL、版本状态与短期令牌。
- 飞书进度不得泄露 chain-of-thought，只呈现持久化阶段、来源数、Claim 数、缺口、预算与错误分类。
- 当前 PBK HTML 仅作为对抗性黄金样例；不得把其中陈述直接转成系统事实。
- 不新增外部写工具；试点仍保持 Wiki、Docx、Bitable、Sheets、外部 Web 全部只读。

## User Decision Gates

- **RP-D1，Task 3 接真实报告域名前暂停：** 请用户确认报告域名/反向代理、飞书用户认证桥、短期令牌 TTL、对象存储保留期和品牌视觉；URL 隐匿不能替代授权。
- **RP-D2，Task 8 启动 Shadow 前暂停：** 请用户确认 Shadow 用户/问题样本、人工评审人、预算、日志留存和“禁止向终端用户返回 Shadow 输出”。
- **RP-D3，Task 9 启动 Pilot 前暂停：** 向用户提交 G1–G7、PBK 对抗报告、事故桌演和 Shadow 差异；只有用户与安全/数据/运营 Owner 明确 go 后才开放 5–20 人 allowlist。

---

## Dependency Interfaces

前三份计划交付 `ReportAccessService`、`ClaimRecord`、`ResearchContract`、`ResearchDossier`、Evidence/Validation DTO；本计划不得另建平行类型，并在此基础上新增 `ReportRenderer`：

```python
class ReportRenderer(Protocol):
    def render(self, bundle: ReportBundle) -> RenderedReport: ...

class ReportAccessService(Protocol):
    async def issue(
        self,
        *,
        access: AccessContext,
        report_id: UUID,
        report_version: int,
        scope: Literal["metadata", "content"],
        ttl_seconds: int,
    ) -> str: ...

    async def authorize(
        self,
        *,
        token: str,
        access: AccessContext,
        report_id: UUID,
        report_version: int,
        scope: Literal["metadata", "content"],
    ) -> ReportAccessGrant: ...

class ClaimRecord(BaseModel):
    claim_id: UUID
    task_id: UUID
    claim_type: Literal["fact", "calculation", "inference", "forecast", "recommendation"]
    statement: str
    subject_entity_ids: list[UUID]
    metric_definition_id: UUID | None
    event_time_start: datetime | None
    event_time_end: datetime | None
    valid_until: datetime | None
    confidence_level: Literal["high", "medium", "low", "insufficient"]
    validation_state: Literal["draft", "supported", "contested", "rejected", "stale"]
    created_by_worker: str
    model_run_id: UUID
```

`ReportBundle` 在本计划中成为唯一渲染输入：

```python
class ReportBundle(BaseModel):
    tenant_key: str
    task_id: UUID
    report_id: UUID
    report_version: int
    audit_id: UUID
    research_contract: ResearchContract
    generated_at: datetime
    data_cutoff_at: datetime | None
    executive_claim_ids: list[UUID]
    claims: list[ReportClaim]
    recommendations: list[ReportRecommendation]
    evidence_map: list[ReportEvidence]
    missing_sources: list[SourceFailure]
    validation_summary: ValidationSummary

class RenderedReport(BaseModel):
    html: str
    content_sha256: str
    manifest: dict[str, object]
```

## Target File Map

```text
app/
  api/report_routes.py
  channel/cards/progress.py
  channel/cards/completion.py
  evaluation/contracts.py
  evaluation/gates.py
  evaluation/runner.py
  observability/metrics.py
  reports/contracts.py
  reports/renderer.py
  reports/service.py
  reports/templates/report.html.j2
  reports/templates/claim_card.html.j2
  reports/static/report.css
  sessions/followups.py
  validation/staleness.py
scripts/
  run_quality_gates.py
tests/
  unit/reports/test_renderer.py
  unit/reports/test_claim_card.py
  unit/reports/test_report_service.py
  unit/channel/test_progress_card.py
  unit/channel/test_completion_card.py
  unit/sessions/test_followups.py
  unit/validation/test_staleness.py
  unit/evaluation/test_gates.py
  integration/api/test_report_access.py
  integration/reports/test_report_versioning.py
  integration/test_feishu_report_flow.py
  golden/fixtures/golden_questions.json
  golden/fixtures/pbk_audit_expectations.json
  golden/test_pbk_adversarial_audit.py
  adversarial/test_release_gates.py
  e2e/test_shadow_journey.py
docs/operations/
  quality-gates.md
  shadow-and-pilot-runbook.md
  incident-and-rollback-runbook.md
```

## Task 1: Freeze the report contract and deterministic renderer

**Files:**

- Create: `app/reports/contracts.py`
- Create: `app/reports/renderer.py`
- Create: `app/reports/templates/report.html.j2`
- Create: `app/reports/static/report.css`
- Test: `tests/unit/reports/test_renderer.py`

**Consumes:** `ResearchContract`, `ResearchDossier`, `ClaimRecord`, `ClaimEvidenceRecord`, `SourceFailure`, `ValidationSummary` from the earlier plans.

**Produces:** `ReportBundle`, `ReportClaim`, `ReportRecommendation`, `ReportEvidence`, `RenderedReport`, `ReportRenderer`.

- [ ] Write `test_renderer_rejects_unvalidated_executive_claims`: include one `draft`, one `insufficient`, and one `supported` Claim in the executive list; require a typed `UnpublishableReportError` naming the two invalid Claim IDs.
- [ ] Run `rtk .venv/bin/pytest tests/unit/reports/test_renderer.py::test_renderer_rejects_unvalidated_executive_claims -q`; expect failure because report contracts and renderer do not exist.
- [ ] Implement the Pydantic contracts and the pre-render validation that permits only `supported` or `contested` Claims and excludes `insufficient` from Executive Summary.
- [ ] Write `test_renderer_is_deterministic`: render the same frozen bundle twice and require identical HTML, manifest, and SHA-256 after excluding no fields.
- [ ] Implement a Jinja2 environment with autoescape, strict undefined variables, versioned template metadata, stable sorting by section/order/Claim ID, and inline CSS loaded from the packaged static file.
- [ ] Run `rtk .venv/bin/pytest tests/unit/reports/test_renderer.py -q`; expect all renderer tests to pass.
- [ ] Review checkpoint: inspect a saved test artifact and verify it displays `generated_at`, `data_cutoff_at`, report version, task ID, audit ID, research scope, exclusions, and missing sources without invoking a model.

## Task 2: Render complete Claim Cards and the fixed report outline

**Files:**

- Create: `app/reports/templates/claim_card.html.j2`
- Modify: `app/reports/templates/report.html.j2`
- Modify: `app/reports/renderer.py`
- Test: `tests/unit/reports/test_claim_card.py`

**Produces:** ten fixed report sections and accessible Claim Cards with evidence, counterevidence, metric semantics, confidence, validity, and validation state.

- [ ] Write a failing snapshot test requiring the exact ten top-level sections: research contract, Executive Summary, evidence map, channel analysis, VOC/JTBD, reasoning chain, adversarial audit, transferability, action/validation plan, and methods appendix.
- [ ] Write a failing Claim Card test for a `contested` inference; require both supporting and contradicting locators, `event_time` window, metric definition, `root_source_id` independence badge, confidence, `valid_until`, citation result, and numeric verification result.
- [ ] Run `rtk .venv/bin/pytest tests/unit/reports/test_claim_card.py -q`; expect missing template/fields.
- [ ] Implement `claim_card.html.j2`, semantic heading order, table captions, keyboard-focus styles, print styles, escaped source text, and a visible warning when evidence is stale or a channel is unavailable.
- [ ] Add Recommendation Cards with hypothesis, owner, input conditions, leading/lagging KPI, experiment method, stop condition, and risk boundary; reject cards missing any required field.
- [ ] Run `rtk .venv/bin/pytest tests/unit/reports/test_claim_card.py tests/unit/reports/test_renderer.py -q`; expect pass and no snapshot drift.
- [ ] Review checkpoint: manually compare the output structure with the approved design and confirm the renderer contains no data-fetching, LLM, ACL, or Task-state logic.

## Task 3: Persist immutable report versions and enforce report access

**Files:**

- Create: `app/reports/service.py`
- Modify: `app/api/report_routes.py`
- Test: `tests/unit/reports/test_report_service.py`
- Test: `tests/integration/reports/test_report_versioning.py`
- Test: `tests/integration/api/test_report_access.py`

**Consumes:** Foundation `Report`, `ReportVersion`, `ReportGrant`, `ArtifactStore`, `ReportAccessService`, ACL service and audit writer.

**Produces:**

```python
class ReportService(Protocol):
    async def publish(self, bundle: ReportBundle) -> PublishedReport: ...
    async def get_version(self, report_id: UUID, version: int) -> ReportVersionView: ...
    async def mark_stale(self, report_id: UUID, reason: str) -> None: ...
```

- [ ] Write a failing integration test that publishes version 1 twice with the same `task_id + bundle_hash`; require one object-store write and one database row, then publish changed evidence and require immutable version 2.
- [ ] Run `rtk .venv/bin/pytest tests/integration/reports/test_report_versioning.py -q`; expect missing service behavior.
- [ ] Implement a transaction that reserves the version, renders once, stores HTML/manifest by content hash, appends an audit event, and returns the existing version on the same idempotency key.
- [ ] Write failing route tests for valid user-bound token, wrong user, wrong tenant, expired token, revoked ACL, stale-but-readable historical version, and missing report.
- [ ] Implement `GET /reports/{report_id}/versions/{version}` so authorization is checked at request time; return 401 only when the authenticated Feishu/user session itself is absent or invalid, otherwise return a uniform 404 for bad/expired token, revoked grant, ACL denial, cross-tenant access or absent report, with `Cache-Control: private, no-store`.
- [ ] Append access-granted and access-denied audit records without logging the token or report body.
- [ ] Run `rtk .venv/bin/pytest tests/unit/reports/test_report_service.py tests/integration/reports/test_report_versioning.py tests/integration/api/test_report_access.py -q`; expect pass.
- [ ] Review checkpoint: revoke a fixture user's source ACL and verify the already issued URL stops working immediately.

## Task 4: Publish factual Feishu progress and completion cards

**Files:**

- Create: `app/channel/cards/progress.py`
- Create: `app/channel/cards/completion.py`
- Modify: `app/channel/handlers.py`
- Test: `tests/unit/channel/test_progress_card.py`
- Test: `tests/unit/channel/test_completion_card.py`
- Test: `tests/integration/test_feishu_report_flow.py`

**Produces:** `build_progress_card(TaskProgressView)` and `build_completion_card(CompletionView)`; handlers update a stable card message ID idempotently.

- [ ] Write a failing progress-card test that requires persisted stage, completed/failed source counts, supported/contested/insufficient Claim counts, evidence gaps, elapsed time, budget consumption, and a cancel button only for cancellable states.
- [ ] Write a failing completion-card test requiring Executive Summary, high-risk inference count, missing channels, citation coverage, numeric verification status, report version, user-bound report link, “追问本报告” and “重新验证” actions.
- [ ] Run `rtk .venv/bin/pytest tests/unit/channel/test_progress_card.py tests/unit/channel/test_completion_card.py -q`; expect missing builders.
- [ ] Implement pure card builders and adapters that read `TaskProgressView`; do not expose prompts, hidden reasoning, raw restricted text, provider errors, or credentials.
- [ ] Implement card update idempotency with `task_id + card_kind + card_revision`; retry outbound failures without changing authoritative Task state.
- [ ] Add an integration test simulating duplicate completion events and require exactly one report link and one completion card revision.
- [ ] Run `rtk .venv/bin/pytest tests/unit/channel/test_progress_card.py tests/unit/channel/test_completion_card.py tests/integration/test_feishu_report_flow.py -q`; expect pass.
- [ ] Review checkpoint: inspect card JSON for `PARTIAL`, `CANCELLED`, and `COMPLETED`; verify each state has accurate actions and plain-language limitations.

## Task 5: Implement follow-up reuse, revision, superseded, and stale propagation

**Files:**

- Create: `app/sessions/followups.py`
- Create: `app/validation/staleness.py`
- Modify: `app/reports/service.py`
- Test: `tests/unit/sessions/test_followups.py`
- Test: `tests/unit/validation/test_staleness.py`

**Produces:**

```python
class FollowUpDecision(BaseModel):
    mode: Literal["reuse", "revise"]
    report_id: UUID
    base_version: int
    reason_code: Literal["explain", "reformat", "new_source", "new_window", "new_metric"]

class StalenessService(Protocol):
    async def propagate_from_source(self, source_id: UUID, new_hash: str | None) -> StalenessResult: ...
```

- [ ] Write table-driven failing tests: explanation/reformat reuses the Evidence Bundle; new source/time window/metric creates a new Task and report revision; another thread never reuses Working Context.
- [ ] Run `rtk .venv/bin/pytest tests/unit/sessions/test_followups.py -q`; expect missing classifier and policy.
- [ ] Implement a deterministic policy based on structured intent fields; if the classifier is uncertain, select `revise` rather than silently reuse outdated evidence.
- [ ] Write failing staleness tests for resource revision, deletion, ACL revocation, and unchanged source hash; require affected Chunk, Claim, answer cache and report states to update in one lineage traversal.
- [ ] Implement `StalenessService` with an outbox event, bounded batch processing, idempotent transitions, and an audit record; old versions remain immutable and display `stale` or `superseded`.
- [ ] Run `rtk .venv/bin/pytest tests/unit/sessions/test_followups.py tests/unit/validation/test_staleness.py -q`; expect pass.
- [ ] Review checkpoint: verify a report revision never mutates version 1 and a new thread cannot inherit another thread's Decision Memory.

## Task 6: Turn the PBK HTML into an adversarial golden fixture

**Files:**

- Create: `tests/golden/fixtures/pbk_audit_expectations.json`
- Create: `tests/golden/test_pbk_adversarial_audit.py`
- Read-only fixture: `PurComfy_PotteryBarnKids_全渠道营销拆解_2026-07.html`

**Produces:** deterministic evidence/Claim test cases for the known failure modes; no production assertion may depend on absolute filesystem paths.

- [ ] Create the expectations JSON with explicit IDs and expected dispositions for: `381` total versus `245` stated window and `261` summed window; `364` comments versus `193` classified; `22.79m` follower sum not equal to deduplicated reach; parent spend not proving sub-brand spend; 2018–2023 Trends not proving 2026 brand health; page/keyword presence not proving conversion; public job/org pages not proving complete organization; missing conversion/CAC/incremental revenue/LTV outcomes.
- [ ] Write a failing test that locates the root HTML from repository root, extracts only the cited sections/values, feeds normalized observations to the numeric, independence, temporality, and counterevidence validators, and compares result codes to the JSON manifest.
- [ ] Run `rtk .venv/bin/pytest tests/golden/test_pbk_adversarial_audit.py -q`; expect failures until every validator emits a typed finding.
- [ ] Add only the minimum fixture adapter needed to turn the HTML evidence into existing validator inputs; do not add a special PBK-only production rule.
- [ ] Require the rendered golden report to mark the numeric conflict `contested`, follower-reach Claim `rejected`, causal/strategy Claims `low` or `insufficient`, and missing outcomes as Evidence Gaps.
- [ ] Run `rtk .venv/bin/pytest tests/golden/test_pbk_adversarial_audit.py -q`; expect all expectation IDs observed exactly once.
- [ ] Review checkpoint: confirm the golden test would still fail if the polished narrative stayed the same but citations, time windows, denominator, or source independence were removed.

## Task 7: Implement machine-blocking quality gates

**Files:**

- Create: `app/evaluation/contracts.py`
- Create: `app/evaluation/gates.py`
- Create: `app/evaluation/runner.py`
- Create: `scripts/run_quality_gates.py`
- Finalize: `tests/golden/fixtures/golden_questions.json`
- Test: `tests/unit/evaluation/test_gates.py`
- Test: `tests/adversarial/test_release_gates.py`

**Produces:** a versioned JSON `EvaluationRun` and non-zero CLI exit code when any hard gate fails.

- [ ] Define `GateResult(gate_id, numerator, denominator, value, threshold, passed, evidence_refs)` and `EvaluationRun(dataset_version, build_id, model_config_hash, started_at, completed_at, gate_results)`.
- [ ] Write failing unit tests for exact threshold behavior and zero-denominator handling for G1–G7.
- [ ] Implement gates: ACL/cross-user leak `0`; Recall@10 `>= 0.85`; high-impact citation entailment `1.0`; overall citation entailment `>= 0.95`; published numeric reproducibility `1.0`; high-impact counterevidence coverage `1.0`; confirmed constraint retention `>= 0.95`; thread cross-talk `0`; Feishu ACK P95 `< 2.0s`; duplicate task/report `0`.
- [ ] Finalize exactly 24 golden questions: six exact, six multi-hop, six synthesis, six adversarial; each record must contain expected answer points, required sources, forbidden sources/reasoning, tolerance, error cost, refusal rule, and business owner.
- [ ] Write a failing release test that injects one ACL leak, one unsupported high-impact Claim, one non-reproducible number, and one duplicate callback; require four named failed gates and CLI exit code 1.
- [ ] Implement the runner, JSON output, reproducible seed/config hash, evidence refs, and `scripts/run_quality_gates.py`; never average away a hard-gate failure.
- [ ] Run `rtk .venv/bin/python scripts/run_quality_gates.py --dataset tests/golden/fixtures/golden_questions.json --mode offline`; expect exit 0 only when all hard gates pass.
- [ ] Review checkpoint: open the emitted JSON and verify every published score has denominator, fixture IDs, build/model config hash, and supporting test artifacts.

## Task 8: Add observability and Shadow/Pilot operating controls

**Files:**

- Create: `app/observability/metrics.py`
- Create: `docs/operations/quality-gates.md`
- Create: `docs/operations/shadow-and-pilot-runbook.md`
- Create: `docs/operations/incident-and-rollback-runbook.md`
- Test: `tests/e2e/test_shadow_journey.py`

**Produces:** metric names with bounded labels, a Shadow comparison record, a pilot launch checklist, and an emergency disable procedure.

- [ ] Write a failing E2E test that sends a synthetic Feishu question through ACK, routing, retrieval/research, validation, report publish and completion-card paths; assert one root trace and correlated spans without source body, token, secret, prompt body, or L3/L4 text in logs.
- [ ] Implement counters/histograms for QA P50/P95, Deep Research plan/completion/cancel latency, success/PARTIAL/failure/retry/recovery, per-task cost, retrieval empty/limit/stale rates, citation/numeric blocks, human edit/reject, and recommendation adoption; labels may use IDs/status buckets but not user text.
- [ ] Write `quality-gates.md` with the exact G1–G7 formula, owner, measurement query, sample minimum, release-blocking behavior, and evidence retention.
- [ ] Write the Shadow runbook: approved users, real ACL validation, human comparison rubric, sampling method, source-access failure review, model/config freeze, daily triage, and explicit prohibition on returning Shadow output to end users.
- [ ] Write the Pilot runbook: 5–20 named-role seats, 30-day window, Deep Research sample review, budget/SLO dashboard, feedback taxonomy, exit criteria, and expansion decision record.
- [ ] Write the incident/rollback runbook: disable Deep Research, stop new Celery dispatch, allow atomic stages to settle, revoke report grants, rotate leaked credentials, preserve audit, recover from Postgres, and communicate PARTIAL/STALE without deleting evidence.
- [ ] Run `rtk .venv/bin/pytest tests/e2e/test_shadow_journey.py -q`; expect pass with telemetry exporter replaced by an in-memory collector.
- [ ] Review checkpoint: perform a tabletop test for ACL leak, model outage, social-source outage, runaway budget, duplicate Feishu event, and stale report; record the expected operator action for each.

## Task 9: Run the release drill and produce the pilot decision packet

**Files:**

- Modify only if evidence reveals a defect: files introduced in Tasks 1–8
- Evidence output: `artifacts/evaluations/<run_id>/evaluation.json`
- Evidence output: `artifacts/evaluations/<run_id>/pbk-audit.html`
- Evidence output: `artifacts/evaluations/<run_id>/shadow-summary.json`

- [ ] Provision an isolated test stack using the project's deployment fixture; apply all Alembic migrations to an empty database and seed two tenants, three users, mixed ACL resources, duplicate events, stale revisions, and the 24 golden questions.
- [ ] Run `rtk .venv/bin/pytest tests/unit tests/contracts tests/integration tests/golden tests/adversarial tests/e2e -q`; expect zero failures.
- [ ] Run `rtk .venv/bin/python scripts/run_quality_gates.py --dataset tests/golden/fixtures/golden_questions.json --mode offline --output artifacts/evaluations/latest/evaluation.json`; expect all G1–G7 gates pass.
- [ ] Execute the PBK golden flow and save the report; require all eight expected audit findings, visible limitations, no unsupported high-confidence conclusion, and numeric reproduction links.
- [ ] Run a 24-hour bounded Shadow rehearsal with outbound user replies disabled; compare sampled results against human answers and classify every disagreement.
- [ ] Review actual ACK P95, duplicate counts, ACL-denial audit, task recovery, cost caps, report-token revocation, object-store hashes, and log redaction; do not launch if any hard gate or high-severity finding remains open.
- [ ] Produce a pilot decision packet containing evaluation run ID, build/config hashes, known source gaps, operator roster, budget, incident owner, rollback command, 30-day review date, and explicit launch/no-launch decision.
- [ ] Final review checkpoint: the product owner, security owner, data owner, and pilot operator each sign the decision packet before enabling the 5–20-user allowlist.

## Plan Acceptance

本计划完成的唯一判定是以下条件同时成立：

- `rtk .venv/bin/pytest tests/unit tests/contracts tests/integration tests/golden tests/adversarial tests/e2e -q` 通过。
- G1–G7 机器门全部通过，且输出可追溯到 fixture、build 与 model config。
- PBK 黄金报告稳定暴露全部已知口径、因果、独立性和结果变量缺口。
- 报告访问可在 ACL 撤回后立即失效；重复事件不产生重复报告或卡片。
- Shadow 输出没有发给用户，Pilot 有预算、人工复核、事故响应和退出条件。
- 没有启用任何外部写能力，也没有通过 URL 隐匿代替授权。
