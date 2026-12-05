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

- [x] If authorized, commit:

```bash
rtk git add app/reports/contracts.py app/reports/publication.py app/reports/renderer.py app/reports/templates/report.html.j2 app/reports/templates/claim_card.html.j2 tests/unit/reports/test_publication_policy.py tests/unit/reports/test_renderer.py tests/unit/reports/test_claim_card.py
rtk git commit -m "fix: validate every published report claim"
```

  Included in the user-authorized batch commit `ae41975` on `main` (2026-11-07)
  rather than a separate R1-only commit.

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

- [x] Write RED schema/migration tests for cross-tenant FK, duplicate manifest/order, dangling evidence, UPDATE/DELETE denial, exact app grants, 0018→0019 upgrade, empty-db replay and legacy version fail-closed classification.

- [x] Run RED when integration READY:

```bash
rtk .venv/bin/python -m pytest tests/integration/db/test_report_integrity_schema.py tests/integration/db/test_report_integrity_migration.py -q
```

- [x] Add a preflight query for any existing row that would be silently presented as revalidated. Migration must not fabricate lineage. Implement additive tables/triggers/grants; downgrade only when new tables are empty, otherwise require forward fix.

- [x] Run GREEN:

```bash
rtk .venv/bin/python -m alembic upgrade head
rtk .venv/bin/python -m alembic check
rtk .venv/bin/python -m pytest tests/integration/db/test_report_integrity_schema.py tests/integration/db/test_report_integrity_migration.py tests/integration/tasks/test_task3_migration_replay.py -q
rtk .venv/bin/python -m alembic heads
```

Expected head: `0019_m1a_report_integrity`.

- [x] Review checkpoint: under app role, prove ReportVersion lineage and StateEvent cannot UPDATE/DELETE; migration failure preserves 0018 stamp/data.

Execution evidence (2026-11-07): the required RED first failed with 23 failures —
offline contract assertions on unregistered lineage tables and
`Can't locate revision identified by '0019_m1a_report_integrity'`. The completed
suites passed (23 new tests) together with `test_task3_migration_replay` and the
three M1-A schema files (148 passed total). Ruff and mypy passed. Dev DB 55432 was
backed up logically to `.audit/dev-pre-0019.sql` (pg_dump unavailable), upgraded
`0018_m1a_worker_execution` → `0019_m1a_report_integrity`, and `alembic check` is
clean; as `gtm_agent_app`, UPDATE/DELETE on the new tables was denied (42501) and
only SELECT/INSERT is granted. Because head moved, the `0015→head` stamp literal in
`test_m1a_worker_execution_integrity_schema.py` was changed to the actual
`ScriptDirectory` head; no frozen migration or existing table was modified. This is
local task evidence only; no commit, subsystem Acceptance, external connection, or
deployment was performed.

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

- [x] Write RED unit/integration tests for tenant/task/dossier mismatch, Claim outside exact Dossier, stale/non-current Chunk or revision, invalid citation/numeric facts, contested Claim missing one side, Recommendation without Claim, changed ACL/index generation, duplicate Evidence and caller-injected text.

- [x] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/unit/reports/test_bundle_builder.py tests/integration/reports/test_bundle_binding.py -q
```

- [x] Implement tenant-scoped joins with no unfiltered post-LIMIT lookup. Build statements/quotes/locators from database rows, not caller DTO text. Require Dossier/Contract/Bundle revision agreement.

- [x] Bind `ReportEvidence.claim_evidence_id` to exact Claim/Chunk/Source/Revision/Root; reload current material immediately before returning bundle.

- [x] Run GREEN and static checks:

```bash
rtk .venv/bin/python -m pytest tests/unit/reports/test_bundle_builder.py tests/integration/reports/test_bundle_binding.py -q
rtk .venv/bin/python -m ruff check app/reports/builder.py app/reports/contracts.py tests/unit/reports/test_bundle_builder.py tests/integration/reports/test_bundle_binding.py
rtk .venv/bin/python -m mypy app/reports/builder.py app/reports/contracts.py
```

- [x] Review checkpoint: mutate caller-supplied Claim text/summary and prove output still comes from DB or rejects; revoke/change one Evidence fact and prove bundle build fails.

Execution evidence (2026-11-07): the required RED first failed with 2 collection
errors — `ModuleNotFoundError: No module named 'app.reports.builder'` in both new
test files. The completed suites passed 33 tests (21 unit, 12 PostgreSQL
integration) under `M1A_EVIDENCE_TEST_DATABASE_APPROVED=approved` against
`gtm_agent_test` at migration head `0019_m1a_report_integrity`; ruff and strict
mypy passed. `app/reports/contracts.py` needed no changes. The builder consumes
the canonical `ResearchDossier` payload/hash replay, the exact approved contract
revision, the dossier's evidence bundle ACL snapshot plus retrieval index
generation, and reloads Claim/ClaimEvidence/Chunk/SourceRevision/Source/
SourceSyncState and calculation replays inside one REPEATABLE READ transaction;
the deterministic publication policy validates the bundle before return, and
recommendations are never fabricated (no recommendation facts exist in M1-A
schema). Review checkpoint evidence: `build()` rejects any text kwarg
(structural caller-injection guard), claim-text drift after dossier build fails
closed with `CLAIM_DOSSIER_MISMATCH`, a locator UPDATE flows from the source row
into the rebuilt bundle, DELETE/invalidation of one evidence fact fails with
`EVIDENCE_SUPPORT_MISSING`/`EVIDENCE_NOT_CURRENT`/`EVIDENCE_SIDE_MISSING`, and a
duplicate `claim_evidence` row is blocked by the table's unique constraint.
`tests/integration/reports/test_report_versioning.py` fails on this baseline
independently of R3 (its own `alembic upgrade head` replay hits
`DROP TRIGGER worker_output_commit_manifest_required`); it is the draft file R4
rewrites. This is local task evidence only; no commit, subsystem Acceptance,
external connection, or deployment was performed.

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

- [x] Write RED tests for concurrent double publish, different tenant same UUID, same bundle retry, changed Evidence → v2, Artifact failure, DB commit failure after put, wrong row version, wrong dossier revision and legacy version read.

- [x] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/unit/reports/test_report_service.py tests/integration/reports/test_report_versioning.py tests/adversarial/test_duplicate_report_publish.py -q
```

- [x] Implement publish transaction order:

  1. tenant-scoped lock Report and verify task/row version;
  2. canonical bundle hash excluding runtime coordinates such as generated_at/audit/report version;
  3. return existing exact `(tenant, report, bundle_hash)` version;
  4. allocate version and deterministic render;
  5. `ArtifactStore.put_once(content_hash, html)`;
  6. insert ReportVersion, Manifest, Claim/Evidence bindings, Audit and one completion-card Outbox intent;
  7. CAS Report aggregate current version/status/row version;
  8. commit.

Content-addressed orphan after DB failure is invisible and safe to reuse; GC may delete only objects with no DB reference. `summary`/manifest executive summary is real display text, never bundle hash.

- [x] Run GREEN and static checks:

```bash
rtk .venv/bin/python -m pytest tests/unit/reports/test_report_service.py tests/integration/reports/test_report_versioning.py tests/adversarial/test_duplicate_report_publish.py -q
rtk .venv/bin/python -m ruff check app/reports/service.py app/reports/storage.py tests/unit/reports/test_report_service.py tests/integration/reports/test_report_versioning.py tests/adversarial/test_duplicate_report_publish.py
rtk .venv/bin/python -m mypy app/reports/service.py app/reports/storage.py
```

- [x] Review checkpoint: race two publishers repeatedly; prove one logical version/manifest/artifact/completion intent. Verify a DB failure cannot expose unreferenced content.

Execution evidence (2026-11-07): the required RED first failed with 4 unit
failures (`AttributeError` on missing `bundle_content_hash`/
`executive_summary_text`/`rendered_manifest_hash`) and 2 collection errors in
the integration and adversarial files (`ImportError: cannot import name
'ReportPublishRejected'`); the completed suites then passed 16 tests (5 unit,
7 integration, 4 adversarial) under `M1A_EVIDENCE_TEST_DATABASE_APPROVED=approved`
against disposable databases replayed 0001→`0019_m1a_report_integrity`, with the
service running under `SET ROLE gtm_agent_app`, so the SELECT/INSERT-only
lineage grants and the pre-existing `reports` UPDATE grant are exercised as-is
(a fresh replay probe confirmed `report_version_manifests` grants are
SELECT, INSERT only and `reports` retains UPDATE; no privilege gap). Ruff and
strict mypy passed. `tests/integration/reports/test_report_versioning.py`
provisioning was fixed by replaying a disposable database instead of upgrading
whatever the shared 55433 database points at (it sits stamped at 0017 with a
missing 0017-era trigger, so `upgrade head` fails there independently of R4;
`tests/adversarial/test_acl_revocation.py` and `test_stale_source.py` still
carry that pre-existing provisioning failure and none of them import
`app/reports`). Publish implements the locked order: tenant-scoped
`FOR UPDATE` on Report plus task match; canonical bundle hash excluding
`report_version`/`audit_id`/`generated_at`; dedupe return by
`(tenant, report, bundle_hash)` via `report_version_manifests` (legacy rows
without a manifest can never dedupe); current-dossier verification against the
persisted `research_dossier_versions` payload (payload replay, hash rebind,
classification/summary/contract/cutoff agreement → `DOSSIER_REVISION_MISMATCH`
fail-closed); version allocation `max(version)+1` and one deterministic render;
`put_once`; INSERTs of ReportVersion, Manifest, Claim/Evidence bindings,
hash-chain Audit and one `report.publish.completed` Outbox intent keyed
`report.publish.completed:{tenant}:{report}:{version}` with
`on_conflict_do_nothing`; CAS `UPDATE reports … WHERE row_version = expected`
with `REPORT_ROW_VERSION_CONFLICT` on 0 rows; commit. `summary` and manifest
`executive_summary` are the joined executive claim statements, never a hash.
`mark_stale()` is deleted and no `app/` caller remains. Review checkpoint
evidence: five rounds of two racing publishers each produced exactly one
version row, one manifest, one completion intent, one audit event and one
artifact put, both racers returning version 1 with identical content hash; a
simulated commit failure after `put_once` left zero lineage rows with one
stored object invisible through `get_version`, and the retry converged to
version 1 reusing that single object (2 puts, 1 stored object). Known R6
lag: `app/api/report_routes.py:139` still calls the old positional
`get_version(str, int)`; R6 owns that adaptation. This is local task evidence
only; no commit, subsystem Acceptance, external connection, or deployment was
performed.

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

- [x] Replace Mock-SQL-only acceptance with PostgreSQL RED tests for content change, native-revision-only change, locator change, delete, forbidden, ACL revoke, cross tenant, unchanged input and Outbox replay.

- [x] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/integration/validation/test_report_staleness.py tests/adversarial/test_stale_source.py -q
```

Expected: current SQL references nonexistent `report_bundle_claims`, `reports.deleted_at`, and `report_status`.

Execution evidence (2026-11-07): RED first failed with `ImportError: cannot
import name 'DatabaseStalenessService' from 'app.validation.staleness'`
(collection interrupt), and the untouched `tests/adversarial/test_stale_source.py`
failed both tests on its own `command.upgrade(..., "head")` against the shared
55433 database (drifted 0017 stamp, missing 0017-era trigger
`worker_output_commit_manifest_required`). A disposable-database probe confirmed
the legacy targets are absent at 0019: `to_regclass('report_bundle_claims')` is
NULL and `reports.deleted_at` / `report_versions.report_status` have zero
columns.

- [x] Implement consumer that reloads Source event facts by tenant/outbox ID and rejects mismatched payload. Locate exact versions via `report_version_evidence`, not nonexistent tables.

- [x] In one transaction: invalidate exact ClaimEvidence as required, transition Claim/Report aggregate, append StateEvent, append Audit and downstream invalidation Outbox. Never update ReportVersion.

- [x] Make `gtm.invalidate_knowledge` a registered exact consumer; remove no-op branch. Duplicate Outbox replay produces one state event.

- [x] Apply semantics:

  - content/revision/locator changes append stale state; old content may remain readable only if current ACL still allows and UI labels stale;
  - source forbidden/deleted/ACL revoke makes content access fail immediately;
  - superseded only after a later validated Report version publishes and references the old version.

- [x] Run GREEN and focused regression:

```bash
rtk .venv/bin/python -m pytest tests/unit/validation/test_staleness.py tests/integration/validation/test_report_staleness.py tests/adversarial/test_stale_source.py tests/integration/tasks -q
rtk .venv/bin/python -m ruff check app/validation/staleness.py app/tasks/runtime.py tests/unit/validation/test_staleness.py tests/integration/validation/test_report_staleness.py tests/adversarial/test_stale_source.py
rtk .venv/bin/python -m mypy app/validation/staleness.py app/tasks/runtime.py
```

- [x] Review checkpoint: verify no old table/column string remains; replay same event and race two consumers; prove one logical transition.

Execution evidence (2026-11-07): GREEN passed 14 tests (12 integration in
`tests/integration/validation/test_report_staleness.py` covering content,
revision-only, locator, deleted, forbidden, ACL revoke, cross tenant, unknown
source, unchanged input, duplicate replay, concurrent race, superseded-after-v2
plus one `gtm.invalidate_knowledge` consumer-wiring test through the registered
Celery task, and 2 adversarial in `tests/adversarial/test_stale_source.py`,
which now provisions disposable databases replayed to
`0019_m1a_report_integrity` instead of upgrading the shared drifted database).
`tests/unit/validation/test_staleness.py` passed 18 pure decision tests. Focused
regression: `tests/unit/validation tests/integration/validation
tests/adversarial/test_stale_source.py tests/integration/tasks` = 198 passed,
3 failed, 47 errors; every failure and error is the pre-existing shared-database
provisioning drift in `tests/integration/tasks` (`upgrade head` hits the drifted
0017 stamp missing trigger `worker_output_commit_manifest_required` inside
module-scoped autouse fixtures); rerunning `tests/integration/tasks/
test_task_repository.py` with the two R5 app files stashed reproduced the
identical failures, proving they pre-date R5. `tests/adversarial/
test_acl_revocation.py` still fails with the same 4 shared-database failures
(out of R5 scope, untouched). Ruff passed on all five files; strict mypy
reports zero errors in `app/validation/staleness.py` and `app/tasks/runtime.py`
(eight pre-existing `runtime.py` errors were also fixed so the gate is clean;
the remaining 7 followed-import errors in `app/db/session.py` and
`app/tasks/outbox.py` are byte-identical to baseline). Review checkpoint: grep
for `report_bundle_claims` / `deleted_at` / `report_status` over the two
rewritten app files returns zero hits; duplicate replay produced exactly one
state event, one aggregate bump and one downstream fact (test
`test_duplicate_replay_produces_single_state_event`); two concurrent consumers
on the same event converged to one state event, `row_version` 2→3 exactly once
and one downstream fact (test `test_concurrent_races_produce_one_transition`,
serialized by the `FOR UPDATE` outbox row lock plus idempotency-key
conflict-do-nothing inserts). Propagation runs in one PostgreSQL transaction:
lock outbox event row, verify payload/cause/correlation agreement, lock Source,
locate versions via `report_version_evidence`, insert state events (stale, or
superseded only when a later manifest-backed version exists, with
`(source_id, source_revision_id)` pair when all evidence shares one revision),
invalidate ClaimEvidence (published-lineage scope for content/revision/locator
causes; entire source for deleted/forbidden/ACL causes), transition claims and
the Report aggregate (never `report_versions`), stale sessions via
`statement_timestamp()`, append the hash-chain audit event and one
`report.staleness.propagated` downstream outbox fact keyed by the consumed
event. This is local task evidence only; no commit, subsystem Acceptance,
external connection, or deployment was performed.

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

- [x] Write RED tests for wrong tenant/user/version/scope/grant, expired/revoked token, changed ACL epoch, revoked underlying resource, stale content, Artifact hash mismatch, missing manifest, authorization/revoke race, and response security headers.

- [x] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/unit/identity/test_report_tokens.py tests/integration/api/test_report_access.py tests/adversarial/test_report_access_revocation.py -q
```

Execution evidence (2026-11-07): RED first failed exactly on the missing
surface — `tests/integration/api/test_report_access.py` and
`tests/adversarial/test_report_access_revocation.py` both interrupted
collection with `ModuleNotFoundError: No module named 'app.reports.access'`,
and `tests/unit/identity/test_report_tokens.py::
test_authorize_in_session_authorizes_inside_caller_transaction` failed with
`AttributeError: 'DatabaseReportAccessService' object has no attribute
'authorize_in_session'` while the pre-existing token test still passed
(1 failed, 1 passed).

- [x] Keep `ReportAccessService.issue()` raw token one-time; DB stores only domain-separated HMAC digest. Add `authorize_in_session()` used by ReportReadService in one transaction.

- [x] Lock/check Principal ACL epoch, token, grant, Report manifest/lineage and every internal resource permission. External sources must still satisfy grant/retention/tenant policy. Verify Artifact bytes against content hash before return and append access Audit in same application use case.

Execution evidence (2026-11-07): `app/identity/report_tokens.py` gains
`ReportAuthorization` and `authorize_in_session()`; `authorize()` now
delegates to it, so there is one rule set (stale report/version rows are no
longer denied outright — the state events plus report row decide the
effective state, per R5). `authorize_in_session` locks, in order, the
`principal_acl_epochs` row `FOR UPDATE` (serialization point for every
permission change), then the `report_access_tokens` row, the
`report_grants` row, and the `reports` row; `report_versions` and the four
0019 lineage tables are checked SELECT-only because the app role holds
SELECT/INSERT only there. `issue()`/`revoke()` keep the raw-token one-time
issue path with only the HMAC-SHA256 digest (domain-separated via the
report-token pepper keyring) at rest; a grep of the persistence paths shows
the raw token only in memory. `app/reports/access.py` adds
`DatabaseReportReadService.read`: one transaction runs `authorize_in_session`,
requires the manifest for content scope (`LEGACY_NOT_REVALIDATED` fail
closed; metadata scope stays servable for legacy rows, matching the pinned
route-foundation contract), derives `effective_state` from the latest
`report_version_state_events` row (occurred_at/state_event_id desc) with the
report row as the base (ready/partial; stale row → stale; anything else
denies), checks every internal `report_version_evidence.resource_id` for an
active resource plus a non-revoked read ACL for the effective principals
(user/chat/group expansion mirrored from `app.identity.service` for
in-session use; external sources rely on the grant/retention/tenant checks
in the same transaction), fetches the artifact inside the transaction and
verifies SHA-256 bytes against `content_hash` before returning
(`REPORT_ARTIFACT_MISMATCH` otherwise), and appends the allow audit in the
same transaction.

- [x] HTTP semantics: unauthenticated session 401; authenticated but any report coordinate mismatch 404. Use `ReportScope`, never plain str. When no auth bridge is configured, integration composition does not mount content router.

- [x] Add headers:

```text
Cache-Control: private, no-store
Content-Security-Policy: default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'
Referrer-Policy: no-referrer
X-Content-Type-Options: nosniff
Cross-Origin-Resource-Policy: same-origin
```

Execution evidence (2026-11-07): `app/api/report_routes.py` rewritten to
consume `ReportReadService`; `create_report_router(read_service,
audit_service, auth_bridge)` mounts the content route only when an auth
bridge is configured (asserted by route-path inspection plus 404), the
metadata route stays mounted and 404s without a bridge; bridge present but
`authenticate() -> None` yields 401; every other denial is 404 with body
`{"detail": "Not found."}` and a deny audit with safe code `NOT_FOUND`.
`ReportScope` types the route scope end to end; no plain str. The five
headers above are byte-exact on 200, 401 and 404 (asserted in the API
scenarios).

- [x] Run GREEN and static checks:

```bash
rtk .venv/bin/python -m pytest tests/unit/identity/test_report_tokens.py tests/integration/api/test_report_access.py tests/adversarial/test_report_access_revocation.py -q
rtk .venv/bin/python -m ruff check app/identity/report_tokens.py app/reports/access.py app/api/report_routes.py tests/unit/identity/test_report_tokens.py tests/integration/api/test_report_access.py tests/adversarial/test_report_access_revocation.py
rtk .venv/bin/python -m mypy app/identity/report_tokens.py app/reports/access.py app/api/report_routes.py
```

Execution evidence (2026-11-07): GREEN passed 15 tests (2 unit, 9 API
integration scenarios, 4 adversarial) under
`M1A_EVIDENCE_TEST_DATABASE_APPROVED=approved` against disposable databases
replayed to `0019_m1a_report_integrity`. Ruff passed on the six R6 files
plus the adapted route-foundation file; strict mypy reports zero issues in
the three app files. Regression `tests/unit/identity tests/unit/reports
tests/integration/api tests/integration/reports tests/adversarial` = 164
passed, 0 failed. Deviation recorded: the route-foundation file is outside
the R6 list, but its old four-argument router call and token-blind fake
could not survive the rewrite, so it received the minimal mechanical
adaptation — the fake now validates the exact issued coordinates and
emulates the read service's allow-audit side effect, and its two DB-state
denial cases (expired grant, bumped ACL epoch) moved into
`test_report_access.py` where the real service runs (scenario
`test_revoked_token_and_revoked_grant_are_404`).

- [x] Review checkpoint: race read/revoke. A read linearized before revoke may return 200; no read linearized after revoke commits may return content.

Execution evidence (2026-11-07):
`tests/adversarial/test_report_access_revocation.py` runs three rounds per
provisioned database of revoke-then-read (always denied), read-then-revoke
(one 200, then denied), and a gathered read-vs-revoke race (the read may
only return content by linearizing before the revoke; a post-round read is
always denied) — 4 tests passed standalone. A lock probe holds the token
row `FOR UPDATE` from a second connection and proves the in-flight read
blocks behind it (not done after 0.5 s), completes after rollback, and is
denied after `revoke()` commits. Mutating one stored artifact byte fails
closed with `REPORT_ARTIFACT_MISMATCH` and leaves no allow audit fact;
raw tokens are never stored (the only insert persists `token_digest`, and
`test_raw_tokens_are_never_stored_verbatim` proves the stored digests equal
exactly the peppered HMACs of the issued tokens). This is local task
evidence only; no commit, subsystem Acceptance, external connection, or
deployment was performed.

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

- [x] Write RED tests for bundle hash displayed as summary, naked `/reports/...` URL, `https://example.com/cancel`, static metrics, duplicate completion side effect, missing channel derivation and View/Card publisher DTO mismatch.

  Plus: leak-scan tests (no `"url"` key, no 64-hex token material, no `rt1.`/`rpa1.` prefixes in serialized card JSON), issuer binding/expiry/keyring-hygiene tests, superseded-pointer pairing validation, and the duplicate-intent one-receipt-one-effect test.

- [x] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/unit/channel/test_progress_card.py tests/unit/channel/test_completion_card.py tests/integration/test_feishu_report_flow.py -q
```

Execution evidence (2026-11-07): first RED run failed at collection with three
ImportErrors (`SignedCardAction`, `AuthorizedReportLink`,
`PepperedCardActionIssuer` did not exist). A second RED stage after the pure
card/issuer layers landed but before the consumer rewrote failed the three
flow tests on real behavior (naked `/reports/...` URL rendered, zero receipts,
`missing_channels=()`, task-wide citation denominator, `report_versions.summary`
instead of manifest text) while 15 unit tests already passed, proving the
consumer assertions are load-bearing.

- [x] Make publisher accept rendered `TaskProgressCard`/`CompletionCard`, not View DTOs. Extract tenant-scoped card projection repository/service so DB session remains alive for all queries.

  `CardProjectionRepository` in `app/tasks/runtime.py` is tenant-scoped and runs
  progress or completion projection entirely inside one `session.begin()` block
  (the old progress path spanned two transactions); the card publisher is only
  invoked after commit with a rendered card.

- [x] Completion facts:

  - executive summary from `report_version_manifests.executive_summary`;
  - citation/numeric denominator from exact published ReportVersion Claims;
  - missing channels from exact Dossier source failures/gaps;
  - cost/duration/stage state from PostgreSQL task/budget/stage facts.

  Fact binding: manifest rows are required (fail closed when missing);
  citation numerator/denominator and high-risk inferences come from
  `report_version_claims` joined `claims`; numeric flags and citation coverage
  come from `report_version_evidence` joined `claim_evidence`; the manifest-pinned
  `research_dossier_versions` revision is hash/ID verified and missing channels
  are deduped `SourceFailure.connector_name` values (EvidenceGap rows carry no
  channel identity, so they contribute nothing channel-shaped); cost is
  `research_budgets.spent_cost_usd` (fail closed when absent), duration is
  `research_tasks.updated_at - created_at`, stage state is the latest
  `task_stage_runs` row; stale/superseded display comes from the latest
  `report_version_state_events` row.

- [x] Remove fake action URLs. Issue signed action only through approved service; issue report link only through approved ReportLinkIssuer. Persist external publication receipt/idempotency so duplicate event cannot produce two external effects.

  `PepperedCardActionIssuer` (in `app/channel/handlers.py`) mirrors the report
  token keyring rules (URL-safe key IDs, >=32-byte peppers, HMAC-SHA256 with
  domain-separated tag, `SecretStr` transport, 14-day TTL cap) and is the only
  issuance path; it is injected into `create_task3_celery_runtime`, and without
  one the cards render the safe disabled state. No `AuthorizedReportLink` is
  ever constructed in app code (RP-D1 unapproved). The receipt is an
  `outbox_events` row keyed `report.completion_card.published:{tenant}:{report}:{version}`
  inserted `on_conflict_do_nothing ... returning` in the projection transaction;
  the card is published only when the insert claimed the row. The R4 intent
  string `report.publish.completed:{tenant}:{report}:{version}` cannot be reused
  as the receipt key because R4's own intent row already occupies it in the same
  `(tenant_key, idempotency_key)` unique index; the receipt key embeds the same
  intent coordinates so every emitters' intents converge on one receipt per
  (tenant, report, version). Receipt-first ordering gives at-most-once external
  effects by construction.

- [x] Run GREEN and static checks:

```bash
rtk .venv/bin/python -m pytest tests/unit/channel/test_progress_card.py tests/unit/channel/test_completion_card.py tests/integration/test_feishu_report_flow.py -q
rtk .venv/bin/python -m ruff check app/channel/cards app/channel/handlers.py app/tasks/runtime.py tests/unit/channel tests/integration/test_feishu_report_flow.py
rtk .venv/bin/python -m mypy app/channel/cards app/channel/handlers.py app/tasks/runtime.py
```

Execution evidence (2026-11-07): GREEN 18 passed (8 progress-unit incl. issuer
and view hygiene, 7 completion-unit incl. authorized-link and superseded
pairing, 3 flow tests). Ruff passes after adding
`# ruff: noqa: RUF001` module headers for the pre-existing fullwidth-punctuation
Chinese UI copy (38 RUF001 hits already existed at HEAD in these files) and
wrapping five long lines. Strict mypy: zero errors in the four R7 app files;
the 7 remaining followed-import errors in `app/db/session.py` and
`app/tasks/outbox.py` are byte-identical to baseline (same set R5 recorded).

- [x] Review checkpoint: inspect card JSON for token/body/prompt/provider leakage; replay same completion event and prove one persisted publication receipt.

  Structural scan of both rendered cards: payload keys are only
  action/action_token/actions/body/content/elements/header/kind/report_id/
  schema/tag/task_id/text/title/value; zero `"url"` keys, zero
  prompt/quote/span/provider/error keys, zero `rt1.`/`rpa1.`/`sk-`/`Bearer`
  hits. The only secret-material field is the button `action_token` (by design,
  Feishu echoes it on callback — same pattern as research plan cards). Replay
  probe: `gtm.publish_completion_card` run twice on one intent produced one
  captured card and exactly one `report.completion_card.published` receipt row
  (test `test_feishu_duplicate_completion_intent_persists_one_receipt_and_one_effect`).
  Grep for `/reports/` and `https://example.com` over the four app files: zero hits.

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

- [x] Flip the current wrong cross-thread assertion first:

```bash
rtk .venv/bin/python -m pytest tests/unit/sessions/test_followups.py::test_cross_thread_followup_never_reuses_bundle -q
```

Expected: FAIL because current behavior/tests allow REUSE_BUNDLE.

Execution evidence (2026-11-07): the plan-named test did not exist yet; the
wrong assertion lived in `tests/unit/sessions/test_followups.py::
test_cross_thread_followup_still_classifies_as_reuse`, which asserted
cross-thread → `REUSE_BUNDLE`, matching `RuleBasedFollowUpClassifier`, whose
cross-thread branch returned `REUSE_BUNDLE` with a "delegate to
ThreadIsolation" reason. The mandated first run therefore failed with
`ERROR: not found: ...::test_cross_thread_followup_never_reuses_bundle
(no match in any of [<Module test_followups.py>]) / no tests ran`. The suite
was rewritten tests-first with `test_cross_thread_followup_never_reuses_bundle`
asserting never-reuse; the RED run failed on
`ImportError: cannot import name 'FollowUpRequest' from
'app.sessions.followups'`, and after the rewrite the named test passes
(`1 passed in 0.20s`).

- [x] Add RED tests for five-part key `(tenant, chat, thread/root message, user, agent profile)`, caller-forged original_session_id, cross-thread explicit/implicit report reference, same-thread stale/ACL-changed evidence, new source/window/metric, uncertain classifier and contradicts-prior flow.

Execution evidence (2026-11-07): pure decision coverage in
`tests/unit/sessions/test_followups.py` (37 tests: per-component five-part key
equality flips, forged-id fail-closed even with a valid explicit reference,
cross-thread explicit reuse/revise/reject, same-thread explain/reformat gates
for stale/ACL-epoch/invalidated evidence, revision hints, precedence, request
validation). PostgreSQL resolution and persistence covered RED-first in
`tests/integration/sessions/test_report_followups.py` (9 scenarios) and
`tests/adversarial/test_thread_isolation.py` (+2 DB-gated adversarial cases).
RED run: all three files failed collection with `ImportError: cannot import
name 'DatabaseReportFollowUpService' / 'FollowUpRequest' from
'app.sessions.followups'` (3 errors during collection).

- [x] Implement rules:

  - cross-thread implicit reference never reuses;
  - explicit report/version in a new thread may retain IDs only, then reauthorize/revalidate exact Evidence; no old Working Context/body;
  - same-thread explain/reformat reuses only when version non-stale, ACL epoch current and all Evidence valid;
  - new source/window/metric, stale or uncertain => revise and create new Task/Contract revision;
  - prior version becomes superseded only after new validated Report publication;
  - PostgreSQL resolves SessionKey/ID; caller identifiers are hints, not authority.

Execution evidence (2026-11-07): `app/sessions/followups.py` now exposes
`FollowUpDecision`, `FollowUpRequest`, `ReferenceFacts`, `FollowUpResult`,
pure `classify_follow_up_reason`/`decide_follow_up`, and
`DatabaseReportFollowUpService.handle/handle_in_session` (one transaction:
session resolution → decision → persistence). Cross-session implicit requests
reject with `cross_thread` before any other session's Working Context is read;
explicit cross-session reuse persists the report ID into the caller's context
only and re-gates (non-stale version via latest state event + statuses, current
content grant epoch vs `principal_acl_epochs`, no invalidated
`claim_evidence` joined through `report_version_evidence`); stale ⇒ revise,
grant-missing ⇒ reject, moved-epoch/invalidated-evidence ⇒ revise `stale`;
new_source/window/metric, uncertain, contradicts_prior ⇒ revise with a new
`research_tasks` row (state `RECEIVED`, idempotent ingress key
`report-followup:{decision_id}`, kind inherited from the base task). Forged or
foreign-tenant `original_session_id` resolves to None and rejects `uncertain`
fail-closed. A follow-up decision writes no `report_version_state_events` —
the integration scenario proves superseded exists only after a later validated
publication (R4 publish v2 + the R5 propagation row) and that reuse advances
to the newest validated version. `app/sessions/service.py` gains in-session
`load_or_create_in_session`, `find_session_in_session`,
`merge_working_context_references_in_session` (row-locked, CAS, ID-list-only)
and `append_decision_in_session`; `app/channel/handlers.py` routes card
actions with `action_value.kind == "report_followup"` through the service
inside the ingress transaction, rejecting malformed/unconfigured actions.
Documented contract deviations: (1) `report_id`/`base_version` are
`None`-able because reject decisions can lack any PostgreSQL-resolvable
reference (the plan sketch implies they are always present); (2)
`contradicts_prior` maps to reason `new_source` because the plan's reason
Literal has no contradiction code; (3) revise creates the new Task row only —
contract proposal stays with the existing planning/approval stage, since the
sessions service must not fabricate approval-scope contract evidence.

- [x] Run GREEN and static checks:

```bash
rtk .venv/bin/python -m pytest tests/unit/sessions/test_followups.py tests/integration/sessions/test_report_followups.py tests/adversarial/test_thread_isolation.py -q
rtk .venv/bin/python -m ruff check app/sessions/followups.py app/sessions/service.py app/channel/handlers.py tests/unit/sessions/test_followups.py tests/integration/sessions/test_report_followups.py tests/adversarial/test_thread_isolation.py
rtk .venv/bin/python -m mypy app/sessions/followups.py app/sessions/service.py app/channel/handlers.py
```

Execution evidence (2026-11-07): GREEN run `59 passed in 14.32s` (37 unit +
9 integration + 13 adversarial). Regression `tests/unit/sessions
tests/integration/sessions tests/adversarial tests/unit/channel
tests/integration/api`: `163 passed in 41.53s`. ruff: `All checks passed!`.
mypy: `Success: no issues found in 3 source files`.

- [x] Review checkpoint: search persisted Working Context and confirm only IDs/revisions exist; no report/Evidence body crosses thread.

Execution evidence (2026-11-07): a disposable-database checkpoint ran
reuse/revise/reject follow-ups against a published version and dumped every
`sessions.working_context` and `session_decisions.decision_value` row for the
tenant. Working Context rows contain only `report_ids`/`task_ids` UUID lists
(the implicit cross-thread reject left the other thread's context `{}`), and
decision values contain only mode/reason_code/IDs/requires_new_task. A scan of
all persisted rows for the claim statement, the Evidence quote and the chunk
body text found zero occurrences; follow-up questions are never persisted.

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

- [x] Run unit suite:

```bash
rtk .venv/bin/python -m pytest tests/unit/reports tests/unit/identity/test_report_tokens.py tests/unit/channel/test_progress_card.py tests/unit/channel/test_completion_card.py tests/unit/sessions/test_followups.py tests/unit/validation/test_staleness.py -q
```

  R9 evidence (2026-11-07): strict command `1 failed, 114 passed in 2.41s`;
  the single failure is the DB-gated
  `test_authorize_in_session_authorizes_inside_caller_transaction`, which
  requires `M1A_EVIDENCE_TEST_DATABASE_APPROVED=approved` (the plan command
  carries no env). Rerun with the env against a disposable database replayed
  to head: `1 passed in 1.76s`. Unit total 115 passed; deviation recorded in
  the acceptance doc.

- [x] Run PostgreSQL integration only when preflight READY:

```bash
rtk .venv/bin/python -m pytest tests/integration/db/test_report_integrity_schema.py tests/integration/db/test_report_integrity_migration.py tests/integration/reports/test_bundle_binding.py tests/integration/reports/test_report_versioning.py tests/integration/validation/test_report_staleness.py tests/integration/api/test_report_access.py tests/integration/test_feishu_report_flow.py tests/integration/sessions/test_report_followups.py -q
```

  R9 evidence (2026-11-07): `75 passed in 93.30s (0:01:33)`, exit 0, run in
  the listed order with the approved env against the shared 55433 database
  (recreated empty at head `0019_m1a_report_integrity` by the operator
  immediately before) plus harness disposable databases. Note: the approval
  migration round-trip named in the R9 handoff lives in
  `tests/integration/channel/test_research_approval.py` (not in this
  command set), so no reorder was needed; shared-DB pollution behavior is
  recorded as a finding in the acceptance doc.

- [x] Run adversarial/static/migration checks:

```bash
rtk .venv/bin/python -m pytest tests/adversarial/test_duplicate_report_publish.py tests/adversarial/test_report_access_revocation.py tests/adversarial/test_stale_source.py tests/adversarial/test_thread_isolation.py -q
rtk .venv/bin/python -m ruff check app/reports app/api/report_routes.py app/identity/report_tokens.py app/channel/cards app/sessions app/validation/staleness.py app/tasks/runtime.py tests/unit/reports tests/integration/reports tests/integration/api/test_report_access.py tests/integration/validation/test_report_staleness.py
rtk .venv/bin/python -m mypy app/reports app/api/report_routes.py app/identity/report_tokens.py app/channel/cards app/sessions app/validation/staleness.py app/tasks/runtime.py
rtk .venv/bin/python -m alembic heads
rtk .venv/bin/python -m alembic check
rtk git diff --check
```

  R9 evidence (2026-11-07): adversarial `23 passed in 17.64s`; ruff
  `All checks passed!`; mypy zero errors in the 21 checked files with the
  7 pre-existing followed-import baseline errors in `app/db/session.py` /
  `app/tasks/outbox.py` (outside the R target map, unchanged);
  `alembic heads` → `0019_m1a_report_integrity (head)`, `alembic check` →
  `No new upgrade operations detected.`, `alembic current` (dev) matches,
  `git diff --check` clean.

Expected head: `0019_m1a_report_integrity`.

- [x] Acceptance explicitly records old Report/Pilot document as disputed and separates local unit, PostgreSQL integration, CI, deployment, Feishu/auth-link live and Pilot. Any unexecuted class is NOT_EVALUATED.

  Recorded in `docs/evaluation/2026-08-09-m1a-report-correctness-acceptance.md`
  (status `ACCEPTED_OFFLINE`; disputed document explicitly non-inherited).

- [x] Update runbooks with real commands/rollback boundaries only; remove nonexistent flag/no-op command. Update status register only after fresh Evidence hash is available.

  `docs/operations/incident-and-rollback-runbook.md`: removed the nonexistent
  `celery_dispatch_enabled`/write-lock/`incident = true`/`CorrelationReport`
  mechanisms and replaced them with real levers (budget-pair fail-closed
  disable, supervisor worker stop, DB-clock lease fences, owner-role grant
  UPDATE with out-of-band incident record, pepper keyring rotation
  semantics); added the 0019 downgrade boundary (non-`_test` name guard +
  nonempty-lineage guard, forward-fix-only rollback), the asyncpg
  migration-replay recipe (pg_dump/createdb unavailable on this machine) and
  the `gtm.invalidate_knowledge` staleness consumer section.
  `docs/operations/deployment-sop.md`: replaced the nonexistent
  `/healthz` with the real `/health/live` + `/health/ready` routes, added the
  0019 rollback boundary and backup/replay reference to the migration step,
  and the consumer-registration fail-closed note to the startup section.
  Status register updated after the acceptance doc hash was computed.

- [ ] If authorized, commit:

```bash
rtk git add docs/evaluation/2026-08-09-m1a-report-correctness-acceptance.md docs/operations/incident-and-rollback-runbook.md docs/operations/deployment-sop.md docs/evaluation/project-status.json docs/evaluation/status-register.md
rtk git commit -m "docs: record m1a report correctness"
```

## Report Acceptance Checklist

All ten items are evidenced by the R1–R8 task evidence above plus the fresh
R9 regression recorded in
`docs/evaluation/2026-08-09-m1a-report-correctness-acceptance.md`
(unit 115 / integration 75 / adversarial 23 passed on the hash-frozen
working tree).

- [x] Publication policy covers every section and binds Recommendation/Evidence to exact Claims. (R1)
- [x] ReportVersion lineage and StateEvent are immutable, tenant-scoped and migration-tested. (R2)
- [x] Bundle can only be built from exact Dossier/Claim/Evidence/Metric facts. (R3)
- [x] Publish retries/races create one logical version/artifact/completion intent. (R4)
- [x] Content stale is visible; ACL revoke immediately denies content; history is not mutated. (R5)
- [x] Token/grant/ACL/lineage/Artifact read is one linearizable application use case. (R6)
- [x] Cards show real summary/version facts and contain no naked URL/fake action/static metric. (R7)
- [x] Cross thread/user/agent profile cannot reuse Working Context or Evidence body. (R8)
- [x] Superseded is caused only by a later validated publication. (R5 + R8 integration scenarios)
- [x] CI/deployment/live Feishu/auth bridge/Pilot remain NOT_EVALUATED unless actually executed. (none were executed; see acceptance doc "明确不覆盖")
