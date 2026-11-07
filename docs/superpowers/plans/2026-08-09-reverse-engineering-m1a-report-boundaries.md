# Reverse Engineering M1-A Report Boundaries Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 让 Report、Access、Staleness、Cards 和 Follow-up 只发布/展示 PostgreSQL 中 exact、validated、tenant-scoped 的事实，并消除 bundle hash 摘要、裸 URL、假安全动作、跨线程复用和错误 schema 查询。

**Architecture:** `ReportBundleBuilder` 从 immutable Dossier 与 exact Claim/Evidence/Metric facts 组装 bundle；Renderer 只做确定性 publication policy；ReportService 以 content-addressed Artifact + append-only lineage 发布版本；Staleness 追加 state event；ReportReadService 在单一授权边界内完成 token/grant/ACL/lineage/Artifact 校验；Cards 和 Follow-up 只消费这些 application services。

**Tech Stack:** Python 3.12、Pydantic v2、Jinja2、SQLAlchemy 2/Alembic、PostgreSQL 16、Object Storage port、FastAPI、pytest；不新增依赖、不启用真实报告域名或 Feishu auth bridge。

## Global Constraints

- 本计划 R1 可在 Runtime T1 后开始；R2 需 Runtime migration T2 完成；R3 需 Runtime T5–T6 Acceptance；R4–R8 严格按顺序执行。
- Migration `0019_m1a_report_integrity` 是 additive；执行前必须重新取得用户对目标 DB、backup/drain、preflight、rollback 和验证的明确批准。
- `2026-08-09-report-pilot-acceptance.md` 保持 disputed；本计划不改写其历史结果来继承完成状态。
- `ReportVersion`、Manifest、published Claim/Evidence binding 和 state events 均不可变；Stale/Superseded 以 event 表达，不修改历史 HTML/版本事实。
- Renderer 不访问 DB、ACL、Model 或网络；Builder/Service 不接受调用方自由文本作为已验证事实。
- 所有 DB 查询包含 tenant + aggregate/revision coordinates；跨 tenant/user/thread 统一 fail closed。
- ACL revoke 与 content staleness 分开：内容变旧可显示明显 stale；权限撤回必须立即拒绝任何历史内容。
- 没有 approved ReportLinkIssuer/Auth bridge 时不显示可点击报告链接；不得暂用裸 URL。
- Cards 不显示 prompt、chain-of-thought、受限正文、provider 原始错误或 token。
- 只在 `main`，不使用 worktree，不 push；commit 必须再次明确授权。

## Target File Map

```text
app/reports/
  contracts.py
  publication.py
  builder.py
  renderer.py
  service.py
  storage.py
  access.py
  templates/report.html.j2
  templates/claim_card.html.j2
app/db/models/reports.py
app/validation/staleness.py
app/identity/report_tokens.py
app/api/report_routes.py
app/channel/cards/progress.py
app/channel/cards/completion.py
app/channel/handlers.py
app/tasks/runtime.py
app/sessions/followups.py
app/sessions/service.py
migrations/versions/0019_m1a_report_integrity.py
tests/unit/reports/*
tests/unit/identity/test_report_tokens.py
tests/unit/channel/test_progress_card.py
tests/unit/channel/test_completion_card.py
tests/unit/sessions/test_followups.py
tests/unit/validation/test_staleness.py
tests/integration/db/test_report_integrity_schema.py
tests/integration/db/test_report_integrity_migration.py
tests/integration/reports/test_bundle_binding.py
tests/integration/reports/test_report_versioning.py
tests/integration/validation/test_report_staleness.py
tests/integration/api/test_report_access.py
tests/integration/test_feishu_report_flow.py
tests/integration/sessions/test_report_followups.py
tests/adversarial/test_duplicate_report_publish.py
tests/adversarial/test_report_access_revocation.py
tests/adversarial/test_stale_source.py
tests/adversarial/test_thread_isolation.py
docs/evaluation/2026-08-09-m1a-report-correctness-acceptance.md
```

---

## Task R1: Enforce One Publication Policy Across the Entire Report

**Files:**

- Modify: `app/reports/contracts.py`
- Create: `app/reports/publication.py`
- Modify: `app/reports/renderer.py`
- Modify: `app/reports/templates/report.html.j2`
- Modify: `app/reports/templates/claim_card.html.j2`
- Create: `tests/unit/reports/test_publication_policy.py`
- Modify: `tests/unit/reports/test_renderer.py`
- Modify: `tests/unit/reports/test_claim_card.py`

**Interfaces:**

```python
def validate_report_bundle(bundle: ReportBundle) -> None: ...

class ReportRenderer(Protocol):
    def render(self, bundle: ReportBundle) -> RenderedReport: ...
```

Contract changes:

- `ReportEvidence` adds required `claim_evidence_id` and `root_source_id`.
- `ReportRecommendation` adds required `claim_id`, which must reference a same-task recommendation Claim in the bundle.
- `ValidationSummary` must equal exact counts derived from bundle, not merely pass an upper-bound check.
- Claim/Evidence/Recommendation IDs and `(claim_id, chunk_id, relation)` are unique and non-dangling.
- every `ReportClaim.claim.task_id == bundle.task_id`; every exact Evidence belongs to that Claim.

Publication matrix:

| validation state | Executive | ordinary substantive section | audit/methods limitation |
|---|---:|---:|---:|
| supported high/medium | yes | yes | yes |
| supported low | no | yes with confidence label | yes |
| contested | only with explicit contested label and both sides | yes with both sides | yes |
| draft | no | no | no |
| insufficient/rejected/stale | no | no | yes, explicitly non-conclusive |

- [x] Write RED tests for draft in body, rejected/stale/insufficient in substantive section, contested without both sides, Recommendation without valid Claim, cross-task Claim, duplicate/dangling Evidence, summary count mismatch, malicious `<script>`/locator/text, and limitation styling.

- [x] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/unit/reports/test_publication_policy.py tests/unit/reports/test_renderer.py tests/unit/reports/test_claim_card.py -q
```

Expected: current renderer checks only Executive and allows invalid body material.

- [x] Implement one deterministic validator called before any template rendering. Templates render only policy-approved view models; Jinja autoescape remains enabled and unsafe locator schemes are rendered as text, not links.

- [x] Derive manifest Claim/Evidence IDs from the validated bundle and sort by stable section/order/ID. Two renders of the same bundle must have identical HTML, manifest and SHA-256.

- [x] Run GREEN and static checks:

```bash
rtk .venv/bin/python -m pytest tests/unit/reports/test_publication_policy.py tests/unit/reports/test_renderer.py tests/unit/reports/test_claim_card.py -q
rtk .venv/bin/python -m ruff check app/reports/contracts.py app/reports/publication.py app/reports/renderer.py tests/unit/reports
rtk .venv/bin/python -m mypy app/reports/contracts.py app/reports/publication.py app/reports/renderer.py
```

- [x] Review checkpoint: move each invalid Claim from Executive to body and prove it still cannot bypass policy; verify Recommendation is Ledger-bound, not free text.

Execution evidence (2026-08-27): the required RED first failed because
`app.reports.publication` did not exist. The completed R1 suite passed with stable
permuted Claim ordering, body-bypass mutations, exact root-source mutation, and
HTML injection cases. Ruff, mypy, and scoped `git diff --check` also passed. This
is local task evidence only; no commit, subsystem Acceptance, migration, external
connection, or deployment was performed.

- [ ] If authorized, commit:

```bash
rtk git add app/reports/contracts.py app/reports/publication.py app/reports/renderer.py app/reports/templates/report.html.j2 app/reports/templates/claim_card.html.j2 tests/unit/reports/test_publication_policy.py tests/unit/reports/test_renderer.py tests/unit/reports/test_claim_card.py
rtk git commit -m "fix: validate every published report claim"
```

## Task R2: Add `0019_m1a_report_integrity` Lineage and State Events

**Decision gate:** Re-run M0 integration preflight and present migration risks/rollback before applying. `0019_m1a_report_integrity` depends exactly on revision `0018_m1a_worker_execution` in `0018_m1a_worker_execution_integrity.py`; do not modify the frozen `0017` or create a competing `0018` revision.

**Files:**

- Create: `migrations/versions/0019_m1a_report_integrity.py`
- Modify: `app/db/models/reports.py`
- Modify: `app/db/models/__init__.py`
- Create: `tests/integration/db/test_report_integrity_schema.py`
- Create: `tests/integration/db/test_report_integrity_migration.py`

**Schema:**

```text
report_version_manifests
  tenant_key, report_id, report_version, bundle_hash,
  rendered_manifest_hash, executive_summary,
  dossier_id, dossier_revision, contract_revision, generated_at

report_version_claims
  tenant_key, report_id, report_version, claim_id,
  section, claim_order, is_executive

report_version_evidence
  tenant_key, report_id, report_version, claim_evidence_id,
  claim_id, chunk_id, source_id, source_revision_id,
  resource_id, root_source_id

report_version_state_events
  tenant_key, state_event_id, report_id, report_version,
  state, reason_code, source_id, source_revision_id,
  superseding_report_id, superseding_report_version,
  idempotency_key, correlation_id, occurred_at
```

Rules:

- first three tables and state events are SELECT/INSERT only for application role and have append-only triggers;
- every FK includes tenant; Evidence must bind exact Claim/Chunk/SourceRevision/Source and published Report Claim;
- one Manifest per version, ordered Claim uniqueness, exact Evidence uniqueness, idempotent state event uniqueness;
- `ReportVersion.summary` is legacy display data only after migration; new versions store real executive summary in manifest and bundle hash separately;
- old ReportVersion without new manifest/lineage is `LEGACY_NOT_REVALIDATED` at service boundary; no inference/backfill from HTML.

- [ ] Write RED schema/migration tests for cross-tenant FK, duplicate manifest/order, dangling evidence, UPDATE/DELETE denial, exact app grants, 0018→0019 upgrade, empty-db replay and legacy version fail-closed classification.

- [ ] Run RED when integration READY:

```bash
rtk .venv/bin/python -m pytest tests/integration/db/test_report_integrity_schema.py tests/integration/db/test_report_integrity_migration.py -q
```

- [ ] Add a preflight query for any existing row that would be silently presented as revalidated. Migration must not fabricate lineage. Implement additive tables/triggers/grants; downgrade only when new tables are empty, otherwise require forward fix.

- [ ] Run GREEN:

```bash
rtk .venv/bin/python -m alembic upgrade head
rtk .venv/bin/python -m alembic check
rtk .venv/bin/python -m pytest tests/integration/db/test_report_integrity_schema.py tests/integration/db/test_report_integrity_migration.py tests/integration/tasks/test_task3_migration_replay.py -q
rtk .venv/bin/python -m alembic heads
```

Expected head: `0019_m1a_report_integrity`.

- [ ] Review checkpoint: under app role, prove ReportVersion lineage and StateEvent cannot UPDATE/DELETE; migration failure preserves 0018 stamp/data.

- [ ] If authorized, commit:

```bash
rtk git add migrations/versions/0019_m1a_report_integrity.py app/db/models/reports.py app/db/models/__init__.py tests/integration/db/test_report_integrity_schema.py tests/integration/db/test_report_integrity_migration.py
rtk git commit -m "feat: persist immutable report lineage"
```

## Task R3: Build ReportBundle Only from Exact PostgreSQL Dossier Facts

**Dependency gate:** Runtime Tasks T3–T6 pass, including tenant-scoped adjudication and immutable complete Dossier.

**Files:**

- Create: `app/reports/builder.py`
- Modify: `app/reports/contracts.py`
- Create: `tests/unit/reports/test_bundle_builder.py`
- Create: `tests/integration/reports/test_bundle_binding.py`

**Interfaces:** Consume the canonical `app.research.dossier.ResearchDossier`; do not define another Dossier type. Consume `SourceFailure` from `app.research.contracts` through the report-contract compatibility import established in Runtime T6.

```python
class ReportBundleBuilder(Protocol):
    async def build(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        report_id: UUID,
        dossier_id: UUID,
        dossier_revision: int,
    ) -> ReportBundle: ...
```

Builder reloads exact Contract revision, Dossier version, Claim, ClaimEvidence, Chunk, SourceRevision, Source, Metric/Citation validation and publication decision.

- [ ] Write RED unit/integration tests for tenant/task/dossier mismatch, Claim outside exact Dossier, stale/non-current Chunk or revision, invalid citation/numeric facts, contested Claim missing one side, Recommendation without Claim, changed ACL/index generation, duplicate Evidence and caller-injected text.

- [ ] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/unit/reports/test_bundle_builder.py tests/integration/reports/test_bundle_binding.py -q
```

- [ ] Implement tenant-scoped joins with no unfiltered post-LIMIT lookup. Build statements/quotes/locators from database rows, not caller DTO text. Require Dossier/Contract/Bundle revision agreement.

- [ ] Bind `ReportEvidence.claim_evidence_id` to exact Claim/Chunk/Source/Revision/Root; reload current material immediately before returning bundle.

- [ ] Run GREEN and static checks:

```bash
rtk .venv/bin/python -m pytest tests/unit/reports/test_bundle_builder.py tests/integration/reports/test_bundle_binding.py -q
rtk .venv/bin/python -m ruff check app/reports/builder.py app/reports/contracts.py tests/unit/reports/test_bundle_builder.py tests/integration/reports/test_bundle_binding.py
rtk .venv/bin/python -m mypy app/reports/builder.py app/reports/contracts.py
```

- [ ] Review checkpoint: mutate caller-supplied Claim text/summary and prove output still comes from DB or rejects; revoke/change one Evidence fact and prove bundle build fails.

- [ ] If authorized, commit:

```bash
rtk git add app/reports/builder.py app/reports/contracts.py tests/unit/reports/test_bundle_builder.py tests/integration/reports/test_bundle_binding.py
rtk git commit -m "feat: build reports from exact dossier facts"
```

## Task R4: Make Report Publish Immutable, Idempotent and Concurrency-Safe

**Files:**

- Rewrite: `app/reports/service.py`
- Modify: `app/reports/storage.py`
- Modify: `tests/unit/reports/test_report_service.py`
- Modify: `tests/integration/reports/test_report_versioning.py`
- Create: `tests/adversarial/test_duplicate_report_publish.py`

**Interfaces:**

```python
class ReportService(Protocol):
    async def publish(
        self,
        *,
        bundle: ReportBundle,
        expected_report_row_version: int,
        idempotency_key: NonEmptyStr,
    ) -> PublishedReport: ...

    async def get_version(
        self,
        *,
        tenant_key: str,
        report_id: UUID,
        report_version: int,
    ) -> ReportVersionView: ...
```

Remove `ReportService.mark_stale()`; R5 owns staleness.

- [ ] Write RED tests for concurrent double publish, different tenant same UUID, same bundle retry, changed Evidence → v2, Artifact failure, DB commit failure after put, wrong row version, wrong dossier revision and legacy version read.

- [ ] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/unit/reports/test_report_service.py tests/integration/reports/test_report_versioning.py tests/adversarial/test_duplicate_report_publish.py -q
```

- [ ] Implement publish transaction order:

  1. tenant-scoped lock Report and verify task/row version;
  2. canonical bundle hash excluding runtime coordinates such as generated_at/audit/report version;
  3. return existing exact `(tenant, report, bundle_hash)` version;
  4. allocate version and deterministic render;
  5. `ArtifactStore.put_once(content_hash, html)`;
  6. insert ReportVersion, Manifest, Claim/Evidence bindings, Audit and one completion-card Outbox intent;
  7. CAS Report aggregate current version/status/row version;
  8. commit.

Content-addressed orphan after DB failure is invisible and safe to reuse; GC may delete only objects with no DB reference. `summary`/manifest executive summary is real display text, never bundle hash.

- [ ] Run GREEN and static checks:

```bash
rtk .venv/bin/python -m pytest tests/unit/reports/test_report_service.py tests/integration/reports/test_report_versioning.py tests/adversarial/test_duplicate_report_publish.py -q
rtk .venv/bin/python -m ruff check app/reports/service.py app/reports/storage.py tests/unit/reports/test_report_service.py tests/integration/reports/test_report_versioning.py tests/adversarial/test_duplicate_report_publish.py
rtk .venv/bin/python -m mypy app/reports/service.py app/reports/storage.py
```

- [ ] Review checkpoint: race two publishers repeatedly; prove one logical version/manifest/artifact/completion intent. Verify a DB failure cannot expose unreferenced content.

- [ ] If authorized, commit:

```bash
rtk git add app/reports/service.py app/reports/storage.py tests/unit/reports/test_report_service.py tests/integration/reports/test_report_versioning.py tests/adversarial/test_duplicate_report_publish.py
rtk git commit -m "fix: publish immutable report versions"
```

## Task R5: Propagate Staleness Through Real Lineage and Outbox Facts

**Files:**

- Rewrite: `app/validation/staleness.py`
- Modify: `app/tasks/runtime.py`
- Modify: `tests/unit/validation/test_staleness.py`
- Create: `tests/integration/validation/test_report_staleness.py`
- Modify: `tests/adversarial/test_stale_source.py`

**Interfaces:**

```python
class StalenessCause(StrEnum):
    CONTENT_CHANGED = "content_changed"
    REVISION_ONLY = "revision_only"
    LOCATOR_CHANGED = "locator_changed"
    SOURCE_DELETED = "source_deleted"
    SOURCE_FORBIDDEN = "source_forbidden"
    ACL_CHANGED = "acl_changed"

class StalenessRequest(ContractModel):
    tenant_key: NonEmptyStr
    source_id: UUID
    cause: StalenessCause
    outbox_event_id: UUID
    correlation_id: UUID
    idempotency_key: NonEmptyStr

class StalenessService(Protocol):
    async def propagate_from_source(
        self, request: StalenessRequest
    ) -> StalenessResult: ...
```

- [ ] Replace Mock-SQL-only acceptance with PostgreSQL RED tests for content change, native-revision-only change, locator change, delete, forbidden, ACL revoke, cross tenant, unchanged input and Outbox replay.

- [ ] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/integration/validation/test_report_staleness.py tests/adversarial/test_stale_source.py -q
```

Expected: current SQL references nonexistent `report_bundle_claims`, `reports.deleted_at`, and `report_status`.

- [ ] Implement consumer that reloads Source event facts by tenant/outbox ID and rejects mismatched payload. Locate exact versions via `report_version_evidence`, not nonexistent tables.

- [ ] In one transaction: invalidate exact ClaimEvidence as required, transition Claim/Report aggregate, append StateEvent, stale affected Session, append Audit and downstream invalidation Outbox. Never update ReportVersion.

- [ ] Make `gtm.invalidate_knowledge` a registered exact consumer; remove no-op branch. Duplicate Outbox replay produces one state event.

- [ ] Apply semantics:

  - content/revision/locator changes append stale state; old content may remain readable only if current ACL still allows and UI labels stale;
  - source forbidden/deleted/ACL revoke makes content access fail immediately;
  - superseded only after a later validated Report version publishes and references the old version.

- [ ] Run GREEN and focused regression:

```bash
rtk .venv/bin/python -m pytest tests/unit/validation/test_staleness.py tests/integration/validation/test_report_staleness.py tests/adversarial/test_stale_source.py tests/integration/tasks -q
rtk .venv/bin/python -m ruff check app/validation/staleness.py app/tasks/runtime.py tests/unit/validation/test_staleness.py tests/integration/validation/test_report_staleness.py tests/adversarial/test_stale_source.py
rtk .venv/bin/python -m mypy app/validation/staleness.py app/tasks/runtime.py
```

- [ ] Review checkpoint: verify no old table/column string remains; replay same event and race two consumers; prove one logical transition.

- [ ] If authorized, commit:

```bash
rtk git add app/validation/staleness.py app/tasks/runtime.py tests/unit/validation/test_staleness.py tests/integration/validation/test_report_staleness.py tests/adversarial/test_stale_source.py
rtk git commit -m "fix: propagate report staleness from lineage"
```

## Task R6: Make Report Authorization and Artifact Read One Linearizable Use Case

**Files:**

- Modify: `app/identity/report_tokens.py`
- Create: `app/reports/access.py`
- Rewrite: `app/api/report_routes.py`
- Modify: `tests/unit/identity/test_report_tokens.py`
- Modify: `tests/integration/api/test_report_access.py`
- Create: `tests/adversarial/test_report_access_revocation.py`

**Interfaces:**

```python
class AuthorizedReportView(ContractModel):
    tenant_key: NonEmptyStr
    user_id: UUID
    report_id: UUID
    report_version: int
    scope: ReportScope
    effective_state: Literal["ready", "partial", "stale", "superseded"]
    content_hash: SHA256Hex
    media_type: NonEmptyStr
    html: str | None
    expires_at: AwareUTCDateTime

class ReportReadService(Protocol):
    async def read(
        self,
        *,
        token: SecretStr,
        access: AccessContext,
        report_id: UUID,
        report_version: int,
        scope: ReportScope,
    ) -> AuthorizedReportView: ...
```

- [ ] Write RED tests for wrong tenant/user/version/scope/grant, expired/revoked token, changed ACL epoch, revoked underlying resource, stale content, Artifact hash mismatch, missing manifest, authorization/revoke race, and response security headers.

- [ ] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/unit/identity/test_report_tokens.py tests/integration/api/test_report_access.py tests/adversarial/test_report_access_revocation.py -q
```

- [ ] Keep `ReportAccessService.issue()` raw token one-time; DB stores only domain-separated HMAC digest. Add `authorize_in_session()` used by ReportReadService in one transaction.

- [ ] Lock/check Principal ACL epoch, token, grant, Report manifest/lineage and every internal resource permission. External sources must still satisfy grant/retention/tenant policy. Verify Artifact bytes against content hash before return and append access Audit in same application use case.

- [ ] HTTP semantics: unauthenticated session 401; authenticated but any report coordinate mismatch 404. Use `ReportScope`, never plain str. When no auth bridge is configured, integration composition does not mount content router.

- [ ] Add headers:

```text
Cache-Control: private, no-store
Content-Security-Policy: default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'
Referrer-Policy: no-referrer
X-Content-Type-Options: nosniff
Cross-Origin-Resource-Policy: same-origin
```

- [ ] Run GREEN and static checks:

```bash
rtk .venv/bin/python -m pytest tests/unit/identity/test_report_tokens.py tests/integration/api/test_report_access.py tests/adversarial/test_report_access_revocation.py -q
rtk .venv/bin/python -m ruff check app/identity/report_tokens.py app/reports/access.py app/api/report_routes.py tests/unit/identity/test_report_tokens.py tests/integration/api/test_report_access.py tests/adversarial/test_report_access_revocation.py
rtk .venv/bin/python -m mypy app/identity/report_tokens.py app/reports/access.py app/api/report_routes.py
```

- [ ] Review checkpoint: race read/revoke. A read linearized before revoke may return 200; no read linearized after revoke commits may return content.

- [ ] If authorized, commit:

```bash
rtk git add app/identity/report_tokens.py app/reports/access.py app/api/report_routes.py tests/unit/identity/test_report_tokens.py tests/integration/api/test_report_access.py tests/adversarial/test_report_access_revocation.py
rtk git commit -m "fix: make report reads authorization atomic"
```

## Task R7: Render Cards from Version-Bound Facts and Signed Actions

**Decision gate RP-D1:** A real clickable URL requires user approval of report domain/reverse proxy, Feishu-to-Web auth bridge, token transport/TTL and Object Storage retention. Before that decision, link remains disabled.

**Files:**

- Modify: `app/channel/cards/progress.py`
- Modify: `app/channel/cards/completion.py`
- Modify: `app/tasks/runtime.py`
- Modify: `app/channel/handlers.py`
- Modify: `tests/unit/channel/test_progress_card.py`
- Modify: `tests/unit/channel/test_completion_card.py`
- Modify: `tests/integration/test_feishu_report_flow.py`

**Interfaces:**

```python
class SignedCardAction(ContractModel):
    action: Literal["cancel", "follow_up", "revalidate"]
    action_token: SecretStr

class AuthorizedReportLink(ContractModel):
    url: AnyHttpUrl
    expires_at: AwareUTCDateTime
```

Completion view contains optional AuthorizedReportLink and signed actions; absence means button is absent with a safe disabled message.

- [ ] Write RED tests for bundle hash displayed as summary, naked `/reports/...` URL, `https://example.com/cancel`, static metrics, duplicate completion side effect, missing channel derivation and View/Card publisher DTO mismatch.

- [ ] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/unit/channel/test_progress_card.py tests/unit/channel/test_completion_card.py tests/integration/test_feishu_report_flow.py -q
```

- [ ] Make publisher accept rendered `TaskProgressCard`/`CompletionCard`, not View DTOs. Extract tenant-scoped card projection repository/service so DB session remains alive for all queries.

- [ ] Completion facts:

  - executive summary from `report_version_manifests.executive_summary`;
  - citation/numeric denominator from exact published ReportVersion Claims;
  - missing channels from exact Dossier source failures/gaps;
  - cost/duration/stage state from PostgreSQL task/budget/stage facts.

- [ ] Remove fake action URLs. Issue signed action only through approved service; issue report link only through approved ReportLinkIssuer. Persist external publication receipt/idempotency so duplicate event cannot produce two external effects.

- [ ] Run GREEN and static checks:

```bash
rtk .venv/bin/python -m pytest tests/unit/channel/test_progress_card.py tests/unit/channel/test_completion_card.py tests/integration/test_feishu_report_flow.py -q
rtk .venv/bin/python -m ruff check app/channel/cards app/channel/handlers.py app/tasks/runtime.py tests/unit/channel tests/integration/test_feishu_report_flow.py
rtk .venv/bin/python -m mypy app/channel/cards app/channel/handlers.py app/tasks/runtime.py
```

- [ ] Review checkpoint: inspect card JSON for token/body/prompt/provider leakage; replay same completion event and prove one persisted publication receipt.

- [ ] If authorized, commit:

```bash
rtk git add app/channel/cards/progress.py app/channel/cards/completion.py app/channel/handlers.py app/tasks/runtime.py tests/unit/channel/test_progress_card.py tests/unit/channel/test_completion_card.py tests/integration/test_feishu_report_flow.py
rtk git commit -m "fix: render report cards from version facts"
```

## Task R8: Enforce Follow-up Revision and Five-Part Thread Isolation

**Files:**

- Rewrite: `app/sessions/followups.py`
- Modify: `app/sessions/service.py`
- Modify: `app/channel/handlers.py`
- Modify: `tests/unit/sessions/test_followups.py`
- Modify: `tests/adversarial/test_thread_isolation.py`
- Create: `tests/integration/sessions/test_report_followups.py`

**Interfaces:**

```python
class FollowUpDecision(ContractModel):
    mode: Literal["reuse", "revise", "reject"]
    reason_code: Literal[
        "explain", "reformat", "new_source", "new_window", "new_metric",
        "stale", "cross_thread", "uncertain",
    ]
    report_id: UUID
    base_version: int
    requires_new_task: bool

class ReportFollowUpService(Protocol):
    async def handle(self, request: FollowUpRequest) -> FollowUpResult: ...
```

- [ ] Flip the current wrong cross-thread assertion first:

```bash
rtk .venv/bin/python -m pytest tests/unit/sessions/test_followups.py::test_cross_thread_followup_never_reuses_bundle -q
```

Expected: FAIL because current behavior/tests allow REUSE_BUNDLE.

- [ ] Add RED tests for five-part key `(tenant, chat, thread/root message, user, agent profile)`, caller-forged original_session_id, cross-thread explicit/implicit report reference, same-thread stale/ACL-changed evidence, new source/window/metric, uncertain classifier and contradicts-prior flow.

- [ ] Implement rules:

  - cross-thread implicit reference never reuses;
  - explicit report/version in a new thread may retain IDs only, then reauthorize/revalidate exact Evidence; no old Working Context/body;
  - same-thread explain/reformat reuses only when version non-stale, ACL epoch current and all Evidence valid;
  - new source/window/metric, stale or uncertain => revise and create new Task/Contract revision;
  - prior version becomes superseded only after new validated Report publication;
  - PostgreSQL resolves SessionKey/ID; caller identifiers are hints, not authority.

- [ ] Run GREEN and static checks:

```bash
rtk .venv/bin/python -m pytest tests/unit/sessions/test_followups.py tests/integration/sessions/test_report_followups.py tests/adversarial/test_thread_isolation.py -q
rtk .venv/bin/python -m ruff check app/sessions/followups.py app/sessions/service.py app/channel/handlers.py tests/unit/sessions/test_followups.py tests/integration/sessions/test_report_followups.py tests/adversarial/test_thread_isolation.py
rtk .venv/bin/python -m mypy app/sessions/followups.py app/sessions/service.py app/channel/handlers.py
```

- [ ] Review checkpoint: search persisted Working Context and confirm only IDs/revisions exist; no report/Evidence body crosses thread.

- [ ] If authorized, commit:

```bash
rtk git add app/sessions/followups.py app/sessions/service.py app/channel/handlers.py tests/unit/sessions/test_followups.py tests/integration/sessions/test_report_followups.py tests/adversarial/test_thread_isolation.py
rtk git commit -m "fix: isolate report follow ups by thread"
```

## Task R9: Record Report Subsystem Acceptance

**Files:**

- Create: `docs/evaluation/2026-08-09-m1a-report-correctness-acceptance.md`
- Modify: `docs/operations/incident-and-rollback-runbook.md`
- Modify: `docs/operations/deployment-sop.md`
- Modify after M0 creates: `docs/evaluation/project-status.json`
- Regenerate: `docs/evaluation/status-register.md`

- [ ] Run unit suite:

```bash
rtk .venv/bin/python -m pytest tests/unit/reports tests/unit/identity/test_report_tokens.py tests/unit/channel/test_progress_card.py tests/unit/channel/test_completion_card.py tests/unit/sessions/test_followups.py tests/unit/validation/test_staleness.py -q
```

- [ ] Run PostgreSQL integration only when preflight READY:

```bash
rtk .venv/bin/python -m pytest tests/integration/db/test_report_integrity_schema.py tests/integration/db/test_report_integrity_migration.py tests/integration/reports/test_bundle_binding.py tests/integration/reports/test_report_versioning.py tests/integration/validation/test_report_staleness.py tests/integration/api/test_report_access.py tests/integration/test_feishu_report_flow.py tests/integration/sessions/test_report_followups.py -q
```

- [ ] Run adversarial/static/migration checks:

```bash
rtk .venv/bin/python -m pytest tests/adversarial/test_duplicate_report_publish.py tests/adversarial/test_report_access_revocation.py tests/adversarial/test_stale_source.py tests/adversarial/test_thread_isolation.py -q
rtk .venv/bin/python -m ruff check app/reports app/api/report_routes.py app/identity/report_tokens.py app/channel/cards app/sessions app/validation/staleness.py app/tasks/runtime.py tests/unit/reports tests/integration/reports tests/integration/api/test_report_access.py tests/integration/validation/test_report_staleness.py
rtk .venv/bin/python -m mypy app/reports app/api/report_routes.py app/identity/report_tokens.py app/channel/cards app/sessions app/validation/staleness.py app/tasks/runtime.py
rtk .venv/bin/python -m alembic heads
rtk .venv/bin/python -m alembic check
rtk git diff --check
```

Expected head: `0019_m1a_report_integrity`.

- [ ] Acceptance explicitly records old Report/Pilot document as disputed and separates local unit, PostgreSQL integration, CI, deployment, Feishu/auth-link live and Pilot. Any unexecuted class is NOT_EVALUATED.

- [ ] Update runbooks with real commands/rollback boundaries only; remove nonexistent flag/no-op command. Update status register only after fresh Evidence hash is available.

- [ ] If authorized, commit:

```bash
rtk git add docs/evaluation/2026-08-09-m1a-report-correctness-acceptance.md docs/operations/incident-and-rollback-runbook.md docs/operations/deployment-sop.md docs/evaluation/project-status.json docs/evaluation/status-register.md
rtk git commit -m "docs: record m1a report correctness"
```

## Report Acceptance Checklist

- [ ] Publication policy covers every section and binds Recommendation/Evidence to exact Claims.
- [ ] ReportVersion lineage and StateEvent are immutable, tenant-scoped and migration-tested.
- [ ] Bundle can only be built from exact Dossier/Claim/Evidence/Metric facts.
- [ ] Publish retries/races create one logical version/artifact/completion intent.
- [ ] Content stale is visible; ACL revoke immediately denies content; history is not mutated.
- [ ] Token/grant/ACL/lineage/Artifact read is one linearizable application use case.
- [ ] Cards show real summary/version facts and contain no naked URL/fake action/static metric.
- [ ] Cross thread/user/agent profile cannot reuse Working Context or Evidence body.
- [ ] Superseded is caused only by a later validated publication.
- [ ] CI/deployment/live Feishu/auth bridge/Pilot remain NOT_EVALUATED unless actually executed.
