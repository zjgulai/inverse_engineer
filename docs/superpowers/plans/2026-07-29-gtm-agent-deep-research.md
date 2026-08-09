# GTM Agent Deep Research Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 交付经飞书计划确认后运行的外部 Deep Research：受预算约束地采集官网、官方披露、新闻、开放 Web 与合规可用的公开社媒，编排六类专业 Worker，并以来源独立性、数字复算、引用蕴含和反证裁决生成可审计的 `COMPLETED` 或 `PARTIAL` Research Dossier。

**Architecture:** `ResearchPlanner` 生成版本化研究合同，飞书卡片回调只完成 actor/revision/token 校验与持久化状态转换。`ResearchOrchestrator` 以 PostgreSQL work item DAG、source lease、预算预留和 outbox 编排 Celery；不使用 Celery result backend 或 chord 作为业务汇合点。Connector 只读并先执行 capability preflight。Worker 只产出结构化 observation、metric request、proposed claim、gap 与 contradiction；Ledger 原子入账后由确定性验证器和 Red-team 裁决，最终形成与 HTML 无关的 `ResearchDossier`。

**Tech Stack:** Foundation/Knowledge QA 已交付的 Python 3.12+、FastAPI、`lark-channel-sdk>=1.2,<2`、Pydantic v2、SQLAlchemy 2/Alembic、PostgreSQL 16+、Redis/Celery 5.6+、HTTPX、OpenTelemetry、pytest。

## Global Constraints

- 开始条件：Foundation 与 Knowledge QA 离线 Acceptance 已通过，用户已在 KQ-D3 选择 A；`0001`–`0006` migrations 可在空库重放。真实 Feishu 与企业模型仍停在 KQ-D1/KQ-D2，不作为 Deep Research 离线实现的前置条件。
- 本地 Git 已由用户明确授权初始化为无 commit 的 `main`。不得创建 worktree、commit 或 push；以测试证据和 review checkpoint 结束每个 Task。
- 所有 shell 命令必须以 `rtk` 开头；写文件使用 `apply_patch`。
- `DEEP_RESEARCH_MAX_COST_USD` 或 `DEEP_RESEARCH_MAX_WALL_MINUTES` 缺失时，Deep Research 必须 disabled；研究合同不得突破管理员上限。
- 每个合同最多 8 个子问题、最多 2 轮扩展；每次外部调用前在 PostgreSQL 预留 worst-case cost 和 source slot。
- Celery 消息只传 `stage_run_id` 或 `work_item_id`，不传正文、凭据或大型 DTO；PostgreSQL 状态永远优先于 Celery 状态。
- 不使用 Celery chord 做业务 join；不使用 `terminate=True` 取消任务；用户取消通过数据库标记和阶段/分页边界协作停止。
- 外部连接器仅使用官方 API、企业批准渠道或无需绕过访问控制的公开页面；不得使用个人 session cookie、验证码绕过、付费墙规避或反爬规避。
- 平台能力不足返回结构化 `SOURCE_UNAVAILABLE`，进入计划限制和 PARTIAL Dossier；不得把不可访问指标填成 0。
- 外部正文全部标记为 `UNTRUSTED`，不能修改工具 allowlist、预算、系统指令或输出 Schema。
- `sum(followers)` 永远不命名为 reach；新闻转载、AMP、镜像与引用同一披露的页面按同一 `root_source_id` 计算。
- M3 只生成 renderer-neutral `ResearchDossier` JSON；固定 HTML 报告由 Report & Pilot 计划实现。

## User Decision Gates

- **DR-D1（2026-07-30 已确认 A）：** 默认单任务成本 `USD 5.00`、墙钟 `30 分钟`、来源数 `30`，最多 8 个子问题、2 轮扩展；采用保守 Pilot 计划卡措辞，且不得替用户扩大管理员上限。
- **DR-D2，Task 5 接真实社媒前暂停：** 请用户确认 YouTube/Instagram/TikTok/Pinterest/Reddit 的企业 API 凭据、账号授权与 commercial-use 资格；未获批准的平台保留 `SOURCE_UNAVAILABLE`，不启用替代抓取。
- **DR-D3，Deep Research Acceptance 后暂停：** 向用户展示至少一个 COMPLETED 和一个 PARTIAL Dossier、预算/取消恢复、root-source 与反证门证据；确认后才开始 HTML/Shadow。

---

## Dependency Interfaces

必须直接复用：

- `app/tasks/contracts.py::TaskState, TaskStageView`
- `app/tasks/repository.py::TaskRepository`
- `app/tasks/stages.py` 的幂等阶段包装器
- `app/evidence/contracts.py::ClaimRecord, ClaimEvidenceRecord, Observation, MetricDefinition`
- `app/connectors/contracts.py::SourceConnector, DiscoveryRequest, SourceRef, AccessContext, RawArtifact`
- `app/models/gateway.py::ModelGateway`
- `app/audit/service.py::AuditService`

Deep Research 新增的 canonical worker interface：

```python
class WorkerInput(BaseModel):
    task_id: UUID
    subquestion_id: UUID
    objective: str
    allowed_source_ids: list[UUID]
    source_budget: int
    model_budget: ModelBudget
    required_output_claim_types: list[str]

class WorkerOutput(BaseModel):
    observations: list[Observation]
    metric_requests: list[MetricRequest]
    proposed_claims: list[ProposedClaim]
    missing_evidence: list[EvidenceGap]
    contradictions: list[Contradiction]
    stop_reason: str

class AgentWorker(Protocol):
    name: WorkerName
    async def run(self, request: WorkerInput) -> WorkerOutput: ...
```

运行时另以 `WorkerRunContext` 传递 `worker_run_id`、market/time scope、allowed connectors、evidence bundle version 与 deadline；不得改变批准规格中的 `WorkerInput`/`WorkerOutput` wire contract。

## Target File Map

```text
migrations/versions/0007_deep_research_runtime.py
migrations/versions/0008_deep_research_approval_actions.py
app/
  config.py
  tasks/
    celery_app.py
    celery_tasks.py
    recovery.py
    outbox.py
    work_items.py
  research/
    contracts.py
    planner.py
    cards.py
    approval.py
    budget.py
    orchestrator.py
    dossier.py
  connectors/
    contracts.py
    registry.py
    http_policy.py
    web.py
    filings/sec.py
    news/gdelt.py
    social/base.py
    social/youtube.py
    social/instagram.py
    social/tiktok.py
    social/pinterest.py
    social/reddit.py
  workers/
    contracts.py
    base.py
    channel_radar.py
    voc_jtbd.py
    competitor_research.py
    content_analysis.py
    opportunity_scoring.py
    red_team.py
  evidence/
    ledger.py
    lineage.py
  validation/
    independence.py
    counterevidence.py
    metrics.py
    adjudicator.py
tests/
  unit/research/test_contracts.py
  integration/channel/test_research_approval.py
  integration/tasks/test_recoverable_stage_machine.py
  contracts/connectors/test_external_connectors.py
  contracts/connectors/test_public_social_connectors.py
  unit/research/test_orchestrator.py
  unit/workers/test_channel_and_voc.py
  unit/workers/test_competitor_and_content.py
  unit/workers/test_opportunity_and_red_team.py
  integration/validation/test_research_adjudication.py
  adversarial/test_root_source_independence.py
  adversarial/test_numeric_traps.py
  adversarial/test_budget_timeout_cancel.py
```

## Core Research Contracts

```python
class ResearchContract(BaseModel):
    contract_id: UUID
    task_id: UUID
    revision: PositiveInt
    objective: str
    decision_context: str
    markets: list[MarketScope]
    time_range: TimeRange
    subquestions: Annotated[list[PlannedSubquestion], Field(min_length=1, max_length=8)]
    included_sources: set[ConnectorKind]
    excluded_sources: set[ConnectorKind]
    estimated_minutes_low: PositiveInt
    estimated_minutes_high: PositiveInt
    max_cost_usd: Decimal
    max_wall_minutes: PositiveInt
    source_budget: PositiveInt
    max_expansion_rounds: Literal[1, 2]
    stop_conditions: set[StopCondition]
    access_limitations: list[AccessLimitation]
    approver_user_ids: set[UUID]
    approval_expires_at: datetime
    contract_hash: str

class BudgetStore(Protocol):
    async def reserve(
        self,
        task_id: UUID,
        operation_key: str,
        estimated_cost_usd: Decimal,
        source_slots: int = 0,
    ) -> BudgetReservation | BudgetDenied: ...
    async def settle(
        self, reservation_id: UUID, actual_cost_usd: Decimal
    ) -> BudgetSnapshot: ...
    async def snapshot(self, task_id: UUID) -> BudgetSnapshot: ...

class ResearchOrchestrator(Protocol):
    async def dispatch(self, task_id: UUID) -> DispatchSummary: ...
    async def reconcile(self, task_id: UUID) -> OrchestrationDecision: ...
```

`MetricRequest` 只允许确定性操作：`count`、`count_distinct`、`sum`、`mean`、`median`、`ratio`、`percent_change`、`share`、`top_k_share`；禁止自由 Python、SQL、`eval` 或任意 AST。

M3 的唯一报告前置产物：

```python
class ResearchDossier(BaseModel):
    task_id: UUID
    task_status: Literal[TaskState.COMPLETED, TaskState.PARTIAL]
    contract_revision: int
    evidence_bundle_version: int
    executive_summary_claim_ids: list[UUID]
    body_claim_ids: list[UUID]
    excluded_claim_ids: list[UUID]
    missing_sources: list[SourceFailure]
    evidence_gaps: list[EvidenceGap]
    unresolved_contradictions: list[Contradiction]
    budget: BudgetSnapshot
    quality: QualitySummary
    stop_reason: str
    data_cutoff_at: datetime
```

## Task 1: Persist versioned research contracts and budget limits

**Files:**

- Create: `app/research/contracts.py`
- Create: `app/research/planner.py`
- Create: `app/research/budget.py`
- Modify: `app/config.py`
- Create: `migrations/versions/0007_deep_research_runtime.py`
- Test: `tests/unit/research/test_contracts.py`

**Produces:** `ResearchContract`, `ResearchContractRevision`, `BudgetStore`, and tables for contracts, approvals, reservations, work items, source leases, worker runs, dossier versions and source lineage.

- [x] Write failing tests for missing admin cost/wall settings, zero/negative limits, ninth subquestion, third expansion round, user cap above admin cap, mismatched include/exclude sources, naive time range, mutated approved revision, and unstable contract hash.
- [x] Run `rtk .venv/bin/python -m pytest tests/unit/research/test_contracts.py -q`; expect missing contracts.
- [x] Implement strict Pydantic contracts, canonical JSON hashing, positive Decimal budgets, max-eight subquestions, max-two expansions, explicit markets/windows/exclusions/stop conditions and typed access limitations.
- [x] Extend Settings so planner startup fails closed when Deep Research is enabled without both mandatory caps; per-contract values can only narrow administrator limits.
- [x] Implement `0007` tables/constraints for immutable contract revisions, one approval per token, budget reserve/settle, work-item DAG, unique source fingerprint lease, worker run, source lineage, counterevidence review, metric computation, and dossier version.
- [x] Write concurrency tests for two budget reserves racing at the remaining cap; require at most one succeeds and no negative remaining budget.
- [x] Run `rtk .venv/bin/python -m alembic upgrade head` and `rtk .venv/bin/python -m pytest tests/unit/research/test_contracts.py -q`; expect pass.
- [x] Review checkpoint: inspect the migration and confirm every idempotency/uniqueness constraint includes tenant or task scope.

## Task 2: Implement Feishu plan card approval, modification, and cancellation

**Files:**

- Create: `app/research/cards.py`
- Create: `app/research/approval.py`
- Create: `migrations/versions/0008_deep_research_approval_actions.py`
- Modify: `app/config.py`
- Modify: `app/channel/contracts.py`
- Modify: `app/channel/feishu.py`
- Modify: `app/channel/handlers.py`
- Modify: `app/tasks/repository.py`
- Test: `tests/integration/channel/test_research_approval.py`
- Test: `tests/contracts/test_feishu_event_normalization.py`

**Produces:** `ResearchPlanCard`, `ResearchCardAction`, `ApprovalService`; only current, authorized, unexpired contract revision can enter `QUEUED`.

- [x] Write a failing card test requiring objective, decision context, market/time range, up to eight subquestions, included/excluded sources, estimated time, cost cap, source limitations and stop conditions; card action `value` must serialize as a JSON object.
- [x] Write failing callback tests for authorized approve, duplicate approve, wrong actor, expired one-time action token, old revision, modify, cancel, and approve/cancel optimistic-lock race.
- [x] Run `rtk .venv/bin/python -m pytest tests/integration/channel/test_research_approval.py -q`; expect missing service and duplicate dispatch.
- [x] Implement one-time action tokens stored only as hashes, default expiry no longer than 14 days, actor/revision/contract-hash validation and transactional outbox.
- [x] `MODIFY` creates immutable revision `n+1` and stays `AWAITING_APPROVAL`; `APPROVE` transitions once to `QUEUED`; `CANCEL` transitions once to `CANCELLED`.
- [x] Make the callback return immediately after persistence/outbox; no connector, model or worker call is allowed in the callback.
- [x] Run the integration test; expect one outbox dispatch for duplicate approvals and exactly one winner in approve/cancel races.
- [x] Review checkpoint: verify only the current Feishu actor with current contract revision can spend the task budget.

Task 2 离线验收证据见 `docs/evaluation/2026-07-30-deep-research-task2-acceptance.md`。Task 2 完成时曾停在 Task 3 之前；Task 3 后续离线验收已完成。真实私有化 Feishu transport 仍保持 disabled。

## Task 3: Extend Celery into a recoverable work-item runtime

**Files:**

- Create: `app/tasks/work_items.py`
- Create: `app/tasks/celery_tasks.py`
- Create: `app/tasks/recovery.py`
- Create: `app/tasks/outbox.py`
- Modify: `app/tasks/celery_app.py`
- Test: `tests/integration/tasks/test_recoverable_stage_machine.py`

**Produces:** PostgreSQL work-item claim/heartbeat/finish/reconcile and reliable outbox dispatch.

- [x] Write failing tests for duplicate `stage_run_id`, duplicate `work_item_id`, worker crash after durable output, heartbeat expiry, outbox replay, retry exhaustion, cancel requested, Redis loss and disagreement between Celery result state and Postgres.
- [x] Run `rtk .venv/bin/python -m pytest tests/integration/tasks/test_recoverable_stage_machine.py -q`; expect duplicate output or missing recovery.
- [x] Configure `acks_late=True`, `worker_prefetch_multiplier=1`, bounded retry backoff+jitter, track started and connector/model timeouts; integration test uses a real test worker and Redis, not eager mode.
- [x] Implement claim-by-row-lock, heartbeat lease, idempotent finish and one logical outbox key per next stage; completed work returns existing result without repeating side effects.
- [x] Implement stale-lease sweeper and retry policy. If verified evidence exists after max attempts, route toward `PARTIAL`; with no publishable evidence, route to `FAILED_FINAL`.
- [x] On cancellation, mark queued items `SKIPPED_CANCELLED`, let an atomic running operation settle, and prevent new dispatch; never use programmatic hard termination.
- [x] Run the integration test; expect Postgres to recover the correct task state after Redis data is cleared.
- [x] Review checkpoint: prove every Celery message contains only IDs and no credential/source/prompt body.

Task 3 离线验收证据见 `docs/evaluation/2026-08-03-deep-research-task3-acceptance.md`。最终纠偏将 migration head 推进到 `0015_runtime_integrity_replay`，并关闭 work/worker split attempt、outbox 与 stage/work retry due 的 DB-clock、runtime header 最小化、SQL-before-`LIMIT` replay 与 exact app-role ACL 门禁。本批次停在 Task 4 之前；真实 Feishu、外部 connector、企业模型、prefork `SIGKILL`、生产 broker durability 和多节点故障演练均未由本验收覆盖。

## Task 4: Add safe Web, SEC filing, and news discovery connectors

**Files:**

- Create: `app/connectors/http_policy.py`
- Create: `app/connectors/web.py`
- Create: `app/connectors/filings/sec.py`
- Create: `app/connectors/news/gdelt.py`
- Modify: `app/connectors/contracts.py`
- Modify: `app/connectors/registry.py`
- Test: `tests/contracts/connectors/test_external_connectors.py`

**Produces:** connector capability, structured source failures, canonical/root source metadata, ETag-aware read-only fetch.

- [ ] Write failing HTTP policy tests for robots deny, DNS/IPv4/IPv6 private or loopback target, redirect-to-private target, redirect loop, unsupported scheme, over-size body, timeout, 429 `Retry-After`, ETag 304 and content-type mismatch.
- [ ] Run `rtk .venv/bin/python -m pytest tests/contracts/connectors/test_external_connectors.py -q`; expect unsafe redirect or untyped failures.
- [ ] Implement a shared policy: HTTPS/HTTP allowlist, DNS resolution and SSRF check on every redirect, robots.txt, bounded response, explicit connect/read timeout, rate limit, conditional request and sanitized metadata.
- [ ] Implement Web discovery from approved seeds, sitemap and bounded same-domain link frontier; record canonical URL, publisher, event/capture time, source hash and root candidate.
- [ ] Implement SEC `submissions`, `companyfacts` and filing fetch with declared enterprise User-Agent, global rate limiter at or below 10 requests/second, accession-based root key, and no API-key assumption.
- [ ] Implement GDELT as discovery only; a GDELT record cannot support a Claim until the publisher page is fetched and normalized.
- [ ] Run the connector contract tests; expect pass including replayable fixtures and no live network dependency.
- [ ] Review checkpoint: trace a redirect chain and verify every hop was revalidated and no discovery record was mistaken for evidence.

## Task 5: Add public social capability preflight and compliant adapters

**Files:**

- Create: `app/connectors/social/base.py`
- Create: `app/connectors/social/youtube.py`
- Create: `app/connectors/social/instagram.py`
- Create: `app/connectors/social/tiktok.py`
- Create: `app/connectors/social/pinterest.py`
- Create: `app/connectors/social/reddit.py`
- Modify: `app/connectors/registry.py`
- Test: `tests/contracts/connectors/test_public_social_connectors.py`

**Produces:** `ConnectorCapability`, `SourceFailure(code='SOURCE_UNAVAILABLE')`, normalized public post/account metrics with `observed_at` and platform semantics.

- [ ] Write failing preflight tests for missing credentials, unauthorized competitor scope, expired OAuth, quota exhaustion, commercial-use restriction and policy-disabled platform; each must return a typed limitation, never an empty-success list.
- [ ] Write adapter tests: YouTube public search with quota accounting; Instagram Professional/Business Discovery boundaries; TikTok authorized capabilities only; Pinterest authorized-account scope; Reddit only with approved commercial access.
- [ ] Run `rtk .venv/bin/python -m pytest tests/contracts/connectors/test_public_social_connectors.py -q`; expect at least one adapter to fall back incorrectly or lose metric timing.
- [ ] Implement adapters behind `SourceConnector`; all platform metrics carry definition, unit, platform, account/content ID, window if applicable and `observed_at`.
- [ ] Explicitly forbid browser session cookies, HTML login bypass, Research API use by ineligible commercial users, and filling inaccessible metrics with zero.
- [ ] Feed capability results into `ResearchContract.access_limitations`; unavailable planned channels cause a PARTIAL path with impact text.
- [ ] Run the social contract tests; expect pass with network mocked at the HTTP boundary.
- [ ] Review checkpoint: capability-preflight the deployment configuration and verify each requested social channel has either an authorized path or a visible limitation.

## Task 6: Implement the bounded DAG orchestrator, source leases, and budgets

**Files:**

- Create: `app/research/orchestrator.py`
- Modify: `app/research/budget.py`
- Modify: `app/tasks/work_items.py`
- Test: `tests/unit/research/test_orchestrator.py`

**Produces:** `ResearchOrchestrator.dispatch/reconcile`, `SourceRequestFingerprint`, `SourceLeaseStore`, deterministic Worker DAG.

- [ ] Write failing tests requiring the first four analytical Workers to fan out, Opportunity Scoring to wait for their terminal states, Red-team to wait for Opportunity, and adjudication to wait for all required reviews.
- [ ] Write a race test where two Workers request the same normalized query/source; require one connector work item and a shared source lease/result.
- [ ] Write budget tests requiring source/model reservations never exceed contract totals, no new work after wall deadline/cancel/budget exhaustion, and settled actual cost releases unused reserve.
- [ ] Run `rtk .venv/bin/python -m pytest tests/unit/research/test_orchestrator.py -q`; expect duplicate source collection or early downstream dispatch.
- [ ] Implement Postgres-backed DAG/work-item reconciliation without chord/result join; each decision is derived from work-item terminal states and contract stop conditions.
- [ ] Implement fingerprint from connector kind, canonical target/query, market, time window and access scope; unknown or different access scope cannot share a lease.
- [ ] Run the orchestrator tests; expect pass with at most 8 subquestions and 2 expansion rounds.
- [ ] Review checkpoint: inspect a budget-exhausted trace and verify collection stopped but existing evidence still advanced to validation.

## Task 7: Implement Worker contracts, Channel Radar, and VOC/JTBD

**Files:**

- Create: `app/workers/contracts.py`
- Create: `app/workers/base.py`
- Create: `app/workers/channel_radar.py`
- Create: `app/workers/voc_jtbd.py`
- Test: `tests/unit/workers/test_channel_and_voc.py`

**Produces:** canonical `WorkerInput/WorkerOutput`, quality-checked observations and metric requests; Worker never writes directly to the ledger.

- [ ] Write contract tests rejecting unknown Claim types, source IDs outside allowlist, negative source/model budget, unbounded text, missing stop reason and raw personal identifiers in VOC output.
- [ ] Write failing Channel Radar tests: two periods cannot establish a trend; every comparison locks window/grain/timezone; `sum(followers)` is potential audience sum, never reach; mean without median/top-k share cannot support performance trend.
- [ ] Write failing VOC tests using 364 unique comments and 193 classified: coverage must equal `193/364`; multi-label totals may exceed sample count but never become the denominator; one anecdote cannot produce above-low confidence.
- [ ] Run `rtk .venv/bin/python -m pytest tests/unit/workers/test_channel_and_voc.py -q`; expect semantic metric failures.
- [ ] Implement both Workers with ModelGateway structured output followed by deterministic pre-ledger checks; pseudonymize platform users and preserve only source locators needed for audit.
- [ ] Run the Worker tests; expect pass and stable structured JSON.
- [ ] Review checkpoint: confirm no Worker imports model vendor, connector implementation, ORM model or report template.

## Task 8: Implement Competitor Research and Content Analysis

**Files:**

- Create: `app/workers/competitor_research.py`
- Create: `app/workers/content_analysis.py`
- Test: `tests/unit/workers/test_competitor_and_content.py`

- [ ] Write failing competitor tests: parent-company revenue/ad spend without explicit relationship cannot support sub-brand Claim; job listing is an organization signal, not complete org or strategy fact; Campaign/partnership requires direct brand, market and time attribution.
- [ ] Write failing content tests: category coverage is reproducible; mean is paired with median/top-k share; platform-native metrics are not directly compared across platforms; unavailable metric creates an Evidence Gap rather than zero.
- [ ] Run `rtk .venv/bin/python -m pytest tests/unit/workers/test_competitor_and_content.py -q`; expect over-attribution or cross-window comparison.
- [ ] Implement typed `CompetitorActionObservation`, `OrganizationSignal`, `CreativeCodingObservation` and distribution metric requests with entity, market, window, grain and platform semantics.
- [ ] Add deterministic gates that downgrade or reject proposed Claims violating attribution or comparable-metric rules before ledger ingestion.
- [ ] Run the tests; expect pass.
- [ ] Review checkpoint: ensure “战略意图” cannot be emitted as fact from hiring pages, page presence or low engagement alone.

## Task 9: Implement Opportunity Scoring and Red-team review

**Files:**

- Create: `app/workers/opportunity_scoring.py`
- Create: `app/workers/red_team.py`
- Create: `app/validation/counterevidence.py`
- Test: `tests/unit/workers/test_opportunity_and_red_team.py`

- [ ] Write failing scorer tests: Decimal weights must sum exactly to 1; required dimensions are demand, whitespace, feasibility, evidence quality and risk; missing dimension produces no total; every dimension cites a prior Claim; score Claim type is inference/recommendation, never fact.
- [ ] Write failing Red-team tests: every high-impact inference gets a completed counter-search or structured `SOURCE_UNAVAILABLE`; common root, alternative explanation, causal leap, time/metric mismatch and regulatory risk are typed findings.
- [ ] Run `rtk .venv/bin/python -m pytest tests/unit/workers/test_opportunity_and_red_team.py -q`; expect unsupported score or incomplete review coverage.
- [ ] Implement deterministic Decimal score calculation; ModelGateway only explains inputs/result, and evidence quality caps final confidence.
- [ ] Implement Red-team as a producer of review records, never final adjudicator; it cannot mark its own Claim supported.
- [ ] Run the tests; require high-impact counterevidence coverage 100%.
- [ ] Review checkpoint: verify a persuasive recommendation with weak evidence remains low/insufficient regardless of opportunity score.

## Task 10: Build the ledger, root-source independence, numeric engine, adjudication, and PARTIAL dossier

**Files:**

- Create: `app/evidence/ledger.py`
- Create: `app/evidence/lineage.py`
- Create: `app/validation/independence.py`
- Create: `app/validation/metrics.py`
- Create: `app/validation/adjudicator.py`
- Create: `app/research/dossier.py`
- Test: `tests/integration/validation/test_research_adjudication.py`
- Test: `tests/adversarial/test_root_source_independence.py`
- Test: `tests/adversarial/test_numeric_traps.py`
- Test: `tests/adversarial/test_budget_timeout_cancel.py`

**Produces:** atomic WorkerOutput ingestion, `COUNT(DISTINCT root_source_id)` independence, safe numeric results, Claim disposition, immutable `ResearchDossier`.

- [ ] Write a failing ledger test requiring all-or-nothing WorkerOutput write, idempotency by worker run/output hash, allowed-source enforcement and no duplicate Claim/evidence edges.
- [ ] Write lineage tests for canonical, redirect, cite, syndicate, mirror and derived relations; SEC root is accession, social root is platform/account/content ID, GDELT never roots evidence, unknown root does not count as independent.
- [ ] Write adversarial independence tests proving ten reposts count as one root and a filing plus articles quoting it are not independent.
- [ ] Write numeric tests for Decimal count/distinct/sum/mean/median/ratio/percent/share/top-k-share and blockers for follower-sum-as-reach, 381/245/261 window conflict, denominator, duplicate, currency, unit, timezone and noncomparable grain errors.
- [ ] Run the three validation/adversarial test groups; expect inflated confidence or unsafe calculation before implementation.
- [ ] Implement metric operations via an allowlisted dispatcher; persist inputs, formula/operation version, output, unit, window, source IDs and replay hash. Do not execute arbitrary code, SQL or expressions.
- [ ] Implement adjudication: High requires reproducible calculation or at least two independent T0–T2 roots with no material conflict; Medium/Low/Insufficient follow the approved design; `contested` preserves both stances; rejected/insufficient excluded from Executive Summary.
- [ ] Implement `ResearchDossier` with task status, contract/evidence bundle versions, executive/body/excluded Claim IDs, missing sources, gaps, unresolved contradictions, budget, quality, stop reason and data cutoff.
- [ ] Budget/deadline/source failure with publishable validated evidence yields exactly one `PARTIAL` dossier; zero publishable Claim yields `FAILED_FINAL`; duplicate reconciliation returns the existing dossier.
- [ ] Run `rtk .venv/bin/python -m pytest tests/integration/validation/test_research_adjudication.py tests/adversarial/test_root_source_independence.py tests/adversarial/test_numeric_traps.py tests/adversarial/test_budget_timeout_cancel.py -q`; expect pass.
- [ ] Review checkpoint: inspect a PARTIAL dossier and verify every missing channel includes reason and impact, while its Executive Summary contains no `insufficient` Claim.

## Deep Research Acceptance

- [ ] `rtk .venv/bin/python -m ruff check app tests` passes.
- [ ] `rtk .venv/bin/python -m mypy app` passes.
- [ ] `rtk .venv/bin/python -m pytest tests/unit tests/contracts -q` passes.
- [ ] `rtk .venv/bin/python -m pytest tests/integration tests/adversarial -q` passes with a real Celery test worker for recovery tests.
- [ ] Missing budget settings disable Deep Research; concurrent reserves never exceed cap.
- [ ] Duplicate approval, stage delivery, source request, Worker output and reconcile produce one durable result each.
- [ ] User cancellation stops new dispatch without hard-killing atomic work; cancellation latency is bounded by connector read timeout plus one boundary check.
- [ ] High-impact citation entailment, published numeric reproducibility and counterevidence coverage each reach 100% on the M3 fixture set.
- [ ] Ten syndicated sources count as one root; unknown lineage never increases confidence.
- [ ] Unavailable social access yields visible `SOURCE_UNAVAILABLE` and PARTIAL behavior, never unauthorized scraping or zero-filled metrics.

## Primary References Used for This Plan

- [Feishu card callbacks](https://open.feishu.cn/document/uAjLw4CM/ukzMukzMukzM/feishu-cards/handle-card-callbacks?lang=zh-CN)
- [Official Feishu Python SDK](https://github.com/larksuite/oapi-sdk-python)
- [Celery tasks and idempotent retries](https://docs.celeryq.dev/en/stable/userguide/tasks.html)
- [Celery worker revoke semantics](https://docs.celeryq.dev/en/stable/userguide/workers.html)
- [Celery testing](https://docs.celeryq.dev/en/stable/userguide/testing.html)
- [SEC EDGAR APIs](https://www.sec.gov/search-filings/edgar-application-programming-interfaces)
- [YouTube Data API search](https://developers.google.com/youtube/v3/docs/search/list)
- [TikTok Research API eligibility](https://developers.tiktok.com/products/research-api/)
- [Reddit Data API terms](https://redditinc.com/policies/data-api-terms)
- [Robots Exclusion Protocol RFC 9309](https://www.ietf.org/rfc/rfc9309.html)
- [OWASP SSRF prevention](https://cheatsheetseries.owasp.org/cheatsheets/Server_Side_Request_Forgery_Prevention_Cheat_Sheet.html)
