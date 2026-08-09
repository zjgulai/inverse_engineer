# GTM Agent Foundation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 从空项目交付可运行的 Python 服务底座：飞书事件快速 ACK、身份与 ACL、Session/Task 持久化、Evidence/Claim 数据模型、报告授权、Celery 阶段执行、幂等和不可变审计，为 Knowledge QA 与 Deep Research 提供唯一共享契约。

**Architecture:** FastAPI 暴露健康检查与受保护报告路由；飞书官方独立包 `lark-channel-sdk` 负责传输和事件标准化；PostgreSQL 是身份、权限、任务、证据和报告状态的唯一事实源；Redis/Celery 仅负责队列与短期协调。跨模块只通过 Pydantic DTO、Protocol 与 repository/service 接口通信，数据库表不被其他模块直接访问。

**Tech Stack:** Python 3.12+、FastAPI、`lark-channel-sdk>=1.2,<2`、Pydantic v2、SQLAlchemy 2、Alembic、PostgreSQL 16+、pgvector 0.8+ server extension、Redis、Celery 5.6+、Jinja2、S3-compatible object storage、OpenTelemetry、pytest。

## Global Constraints

- 当前目录不是 Git repository。执行本计划时不得初始化 Git、创建 worktree、commit 或 push；每个 Task 以测试结果和人工 review checkpoint 结束。
- 所有 shell 命令必须以 `rtk` 开头；写文件使用 `apply_patch`。
- 不接入模型供应商、知识检索、外部研究或真实业务写操作；这些属于后续计划。
- PostgreSQL 是业务状态事实源；Celery result backend、Redis 锁和飞书卡片都不能取代数据库状态。
- 所有主表必须有 `tenant_key` 或可通过强外键唯一回溯 tenant；唯一索引不得跨 tenant 误去重。
- 入口幂等键固定为 `tenant_key + ingress_event_key + handler_version`；`message_id` 只是可空业务引用，不能承担 card action/comment 等非消息事件的唯一性。业务阶段幂等键固定为 `task_id + stage_name + stage_revision`。
- Session 隔离键固定为 `tenant_key + chat_id + thread/root_message_id + user_id + agent_profile`。
- 报告令牌必须绑定 tenant、user、report、精确版本/授权范围和短 TTL；数据库只保存带 `pepper_key_id` 的 HMAC digest。权限撤回后即使令牌未过期也拒绝访问。
- 普通日志不得保存 access token、client secret、Authorization header、完整 Prompt 或 L3/L4 正文。
- `DEEP_RESEARCH_MAX_COST_USD` 与 `DEEP_RESEARCH_MAX_WALL_MINUTES` 同时缺失时 Deep Research 为 disabled；只配置其中一个时启动校验失败；两者都为正数时才 enabled。任何情况都不得使用隐式默认上限。

## User Decision Gates

- **F-D1，Task 8 连接真实飞书前暂停：** 请用户在企业 Secret Manager/部署系统中确认私有化飞书 API 与 account base URL、App ID/Secret 引用、WebSocket 或 Webhook、机器人事件/scopes 和测试租户；不得把 secret 粘贴进文档或聊天。
- **F-D2，Foundation Acceptance 后暂停：** 向用户提交 schema、身份/ACL、Task 状态边、ACK/幂等和报告令牌验证证据；用户确认后才开始 Knowledge QA。

## Execution Checkpoint — 2026-07-29

- Task 1–10 的**离线范围**已实现；下方 checkbox 记录实际完成边界，本节是当前状态的权威摘要。
- 已交付配置/健康检查、共享契约、四版可逆迁移、租户身份与嵌套 ACL、Session/Task CAS、Evidence/Claim repository、不可变报告版本、并发审计哈希链、用户绑定报告令牌、S3 ArtifactStore 和 fail-closed report metadata route。
- Feishu Channel 为默认 disabled 的显式 feature flag；SDK 事件标准化、PostgreSQL 入口幂等、outbox 原子提交和 1,000 事件离线事务基准已实现。该基准是**应用事务提交 P95**，不是实际飞书协议 ACK。
- Celery runtime 已具备 PostgreSQL stage lease、过期回收、outbox publish lease、重试、reconciliation、dead letter 与审计；离线测试使用故障注入 publisher，不代表生产 Redis/Celery 多进程 failover 已验收。
- 审计/Task/outbox correlation、W3C TraceContext 传递、敏感字段 redaction 和 24 条 Golden Dataset 已实现；四类问题各 6 条。
- 本地离线门禁：`98 passed`，Ruff 全绿，strict mypy 全绿，四版 migration 可逆且 `alembic check` 无漂移；Compose 的 app/test PostgreSQL、Redis、MinIO 均健康。
- 当前目录仍不是 Git repository；未初始化 Git、未 commit/push，也未连接真实飞书、外部模型或业务数据。
- **F-D1 保留：** 私有化 URL、App credential 引用、传输方式、机器人事件/scopes、真实签名/ACK/delivery 与测试租户均留作部署配置和环境验收，不在代码或文档写入 secret 值。
- **F-D2 未通过：** 在用户确认 Foundation 离线证据和上述 deferred gates 前，不开始 Knowledge QA。
- 此工作区的共享 uv cache 已确认损坏；在其被独立重建前，依赖同步固定使用 `rtk uv sync --locked --python 3.12 --extra dev --no-cache`。

---

## Canonical Shared Contracts

后续所有计划必须导入这些类型，不得复制一套相似定义：

```python
class SessionKey(BaseModel):
    tenant_key: str
    chat_id: str
    thread_key: str  # normalized root_message_id/thread_id/p2p chat key
    user_id: UUID
    agent_profile: str

class AccessContext(BaseModel):
    tenant_key: str
    tenant_id: UUID
    user_id: UUID
    chat_principal_id: UUID | None
    credential_id: UUID | None
    acl_epoch: int

class InboundEventBase(BaseModel):
    tenant_key: str
    ingress_event_key: str  # SDK/header event identity, stable across redelivery
    actor_open_id: str
    event_at: datetime
    message_id: str | None

class InboundMessage(InboundEventBase):
    event_kind: Literal["message"]
    message_id: str
    chat_id: str
    thread_key: str
    content_text: str

class InboundCardAction(InboundEventBase):
    event_kind: Literal["card_action"]
    chat_id: str
    action_name: str
    action_value: dict[str, str]

class InboundDocumentComment(InboundEventBase):
    event_kind: Literal["document_comment"]
    document_id: str
    comment_id: str
    parent_comment_id: str | None
    content_text: str

InboundEvent = Annotated[
    InboundMessage | InboundCardAction | InboundDocumentComment,
    Field(discriminator="event_kind"),
]

class TaskState(StrEnum):
    RECEIVED = "RECEIVED"
    AWAITING_APPROVAL = "AWAITING_APPROVAL"
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    VERIFYING = "VERIFYING"
    COMPLETED = "COMPLETED"
    CANCELLED = "CANCELLED"
    PARTIAL = "PARTIAL"
    FAILED_RETRYABLE = "FAILED_RETRYABLE"
    FAILED_FINAL = "FAILED_FINAL"
    STALE = "STALE"

class TaskStage(StrEnum):
    ROUTE_REQUEST = "route_request"
    RETRIEVE_KNOWLEDGE = "retrieve_knowledge"
    VERIFY_ANSWER = "verify_answer"
    PUBLISH_QA_CARD = "publish_qa_card"
    CREATE_PLAN = "create_plan"
    AWAIT_APPROVAL = "await_approval"
    DISPATCH_SUBQUESTIONS = "dispatch_subquestions"
    COLLECT_SOURCES = "collect_sources"
    NORMALIZE_EVIDENCE = "normalize_evidence"
    RUN_SPECIALIST_WORKERS = "run_specialist_workers"
    ADJUDICATE_CLAIMS = "adjudicate_claims"
    RENDER_REPORT = "render_report"
    PUBLISH_COMPLETION_CARD = "publish_completion_card"

class TaskStageView(BaseModel):
    task_id: UUID
    stage_name: TaskStage
    stage_revision: int
    attempt: int
    state: Literal["pending", "running", "succeeded", "failed", "cancelled"]
    retryable: bool
    cancel_requested_at: datetime | None
    started_at: datetime | None
    finished_at: datetime | None

class RevisionCursor(BaseModel):
    native_revision: str | None
    modified_at: datetime | None
    content_sha256: str | None

class RawArtifact(BaseModel):
    source: SourceRef
    state: Literal["active", "not_modified", "deleted", "forbidden"]
    revision: RevisionCursor
    media_type: str
    body: bytes | None
    captured_at: datetime
    event_time: datetime | None
    source_hash: str | None

class SourceConnector(Protocol):
    async def discover(self, request: DiscoveryRequest) -> list[SourceRef]: ...
    async def fetch(self, source: SourceRef, access: AccessContext) -> RawArtifact: ...
    async def refresh(self, source: SourceRef, access: AccessContext) -> RawArtifact: ...

class ModelGateway(Protocol):
    async def generate_structured(
        self,
        request: ModelRequest,
        output_type: type[BaseModel],
    ) -> BaseModel: ...

class AuditSink(Protocol):
    async def append(self, event: AuditEventDraft) -> AuditEvent: ...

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

`RawArtifact.body` 只允许在 `state="active"` 时出现，`deleted/forbidden/not_modified` 必须为 `None`；所有时间均为 timezone-aware UTC。`InboundEvent` 必须使用 Pydantic discriminated union，未知事件类型 fail closed。

合法 Task 状态边固定为：

```text
RECEIVED -> AWAITING_APPROVAL | QUEUED | FAILED_FINAL
AWAITING_APPROVAL -> QUEUED | CANCELLED | STALE
QUEUED -> RUNNING | CANCELLED | FAILED_RETRYABLE | FAILED_FINAL
RUNNING -> VERIFYING | PARTIAL | CANCELLED | FAILED_RETRYABLE | FAILED_FINAL
VERIFYING -> COMPLETED | PARTIAL | CANCELLED | FAILED_RETRYABLE | FAILED_FINAL
FAILED_RETRYABLE -> QUEUED | PARTIAL | CANCELLED | FAILED_FINAL
COMPLETED | PARTIAL -> STALE
CANCELLED | FAILED_FINAL | STALE -> no successor
```

## Target File Map

```text
pyproject.toml
uv.lock
.gitignore
.env.example
docker-compose.yml
alembic.ini
AGENTS.md
app/
  __init__.py
  main.py
  config.py
  api/health.py
  api/report_routes.py
  audit/contracts.py
  audit/service.py
  channel/contracts.py
  channel/feishu.py
  channel/handlers.py
  connectors/contracts.py
  core/errors.py
  core/time.py
  core/types.py
  db/base.py
  db/session.py
  db/models/
  evaluation/contracts.py
  evidence/contracts.py
  evidence/repository.py
  identity/contracts.py
  identity/service.py
  identity/report_tokens.py
  models/contracts.py
  models/gateway.py
  reports/storage.py
  sessions/contracts.py
  sessions/service.py
  tasks/celery_app.py
  tasks/contracts.py
  tasks/outbox.py
  tasks/repository.py
  tasks/state_machine.py
  tasks/stages.py
  telemetry.py
migrations/
  env.py
  versions/0001_identity_runtime.py
  versions/0002_evidence_reports_audit.py
  versions/0003_runtime_recovery_correlation.py
  versions/0004_runtime_correlation.py
tests/
  conftest.py
  contracts/test_shared_contracts.py
  unit/
  integration/
  golden/fixtures/golden_questions.json
```

## Task 1: Bootstrap the Python package and fail-closed configuration

**Files:**

- Create: `pyproject.toml`
- Create: `uv.lock`
- Create: `.gitignore`
- Create: `.env.example`
- Create: `docker-compose.yml`
- Create: `app/__init__.py`
- Create: `app/config.py`
- Create: `app/main.py`
- Create: `app/api/health.py`
- Create: `tests/conftest.py`
- Create: `tests/unit/test_config.py`
- Create: `tests/unit/test_health.py`

**Produces:** importable `app`, `Settings`, `create_app(settings)`, `/health/live`, `/health/ready`.

- [ ] Create `pyproject.toml` with Python `>=3.12,<3.14`, pin the Channel dependency to `lark-channel-sdk>=1.2,<2`, add the remaining approved runtime stack and dev dependencies `pytest`, `pytest-asyncio`, `pytest-cov`, `ruff`, and `mypy`; configure pytest strict asyncio and test paths.
- [ ] Run `rtk uv venv --python 3.12 .venv`, `rtk uv lock --python 3.12`, and `rtk uv sync --locked --python 3.12 --extra dev --no-cache`; expect an importable but behavior-empty package with a reproducible lockfile. `--no-cache` is required in this workspace until the separately observed corrupt shared uv cache is rebuilt.
- [ ] Write failing configuration tests requiring parsed database/Redis/object-store/Feishu settings, configurable private-deployment API/account base URLs, secret-value redaction and nonempty `APP_ENV`; both Deep Research limits absent means disabled, exactly one means validation failure, and two positive limits mean enabled.
- [ ] Run `rtk .venv/bin/pytest tests/unit/test_config.py -q`; expect failure because `Settings` is absent.
- [ ] Implement `Settings` with `pydantic-settings`; prohibit extra environment keys only within the app prefix, keep secrets as `SecretStr`, validate positive budget values, and expose no plaintext in `repr`/logs.
- [ ] Create a local-only `docker-compose.yml` for PostgreSQL 16 with pgvector `>=0.8`, Redis and an S3-compatible object store; pin images/digests during implementation and run `rtk docker compose config` to validate it.
- [ ] Write failing health tests: liveness is process-only; readiness checks Postgres and Redis adapters and reports named degraded dependencies without secrets.
- [ ] Implement `create_app(settings)` and health routes with dependency injection; do not connect to external systems at import time.
- [ ] Run `rtk .venv/bin/pytest tests/unit/test_config.py tests/unit/test_health.py -q`; expect pass.
- [ ] Run `rtk .venv/bin/ruff check app tests` and `rtk .venv/bin/mypy app`; fix only errors caused by this task.
- [ ] Review checkpoint: inspect `.env.example` and confirm it contains variable names and safe examples only, never real credentials.

## Task 2: Define canonical Pydantic contracts and typed errors

**Files:**

- Create: `app/core/types.py`
- Create: `app/core/errors.py`
- Create: `app/audit/contracts.py`
- Create: `app/channel/contracts.py`
- Create: `app/connectors/contracts.py`
- Create: `app/identity/contracts.py`
- Create: `app/sessions/contracts.py`
- Create: `app/tasks/contracts.py`
- Create: `app/evidence/contracts.py`
- Create: `app/models/contracts.py`
- Create: `app/models/gateway.py`
- Create: `tests/contracts/test_shared_contracts.py`

**Produces:** the canonical contracts shown above plus the discriminated `InboundEvent`, `AuditEvent`/`AuditSink`, `AccessContext`, `SourceRef`, final `RawArtifact`, `ResearchTaskView`, `TaskStageView`, `Observation`, `MetricDefinition`, `ClaimEvidenceRecord`, `ModelRequest`, `ModelRunRecord`.

- [ ] Write contract tests that deserialize stable JSON fixtures and reject missing tenant, naive/non-UTC datetimes, unknown event/task states, invalid Claim type/state/confidence combinations, negative budgets, empty source locators, and `RawArtifact` bodies on `deleted/forbidden/not_modified` states.
- [ ] Run `rtk .venv/bin/pytest tests/contracts/test_shared_contracts.py -q`; expect missing modules.
- [ ] Implement enums and DTOs with timezone-aware UTC datetimes, UUID identifiers, explicit literals, `extra='forbid'`, immutable read models, and no ORM objects in public signatures. `InboundEvent` is a discriminator on `event_kind`; `ingress_event_key` is mandatory for every variant while `message_id` is nullable outside message events.
- [ ] Implement typed domain errors: `AccessDenied`, `ResourceNotFound`, `DuplicateEvent`, `InvalidTransition`, `BudgetExceeded`, `SourceUnavailable`, `ValidationBlocked`, and `StaleArtifact` with safe public code/message and private audit context IDs.
- [ ] Add round-trip tests proving redacted serialization for secrets and stable wire values for event kinds, Task states, Task stages and Claim types; freeze `RawArtifact` here so later plans import rather than redefine it.
- [ ] Run `rtk .venv/bin/pytest tests/contracts/test_shared_contracts.py -q`; expect pass.
- [ ] Review checkpoint: compare every shared field and enum against the approved design; resolve mismatches here before any database model is written.

## Task 3: Create database infrastructure and identity/runtime migration

**Files:**

- Create: `alembic.ini`
- Create: `app/db/base.py`
- Create: `app/db/session.py`
- Create: `app/db/models/identity.py`
- Create: `app/db/models/runtime.py`
- Create: `migrations/env.py`
- Create: `migrations/versions/0001_identity_runtime.py`
- Create: `tests/integration/db/test_identity_runtime_schema.py`

**Produces:** async SQLAlchemy session factory and tenant-scoped tables: `tenants`, `principals`, `principal_memberships`, `principal_acl_epochs`, `user_identities`, `resources`, `resource_acl`, `sessions`, `session_decisions`, `inbound_events`, `research_tasks`, `task_stage_runs`, `outbox_events`.

- [ ] Before any destructive migration command, require separate `DATABASE_URL`, `MIGRATION_DATABASE_URL` and `TEST_DATABASE_URL`; test/migration helpers reject a database name without the fixed `_test` suffix. Start the isolated Compose app/test databases with `rtk docker compose up -d --wait` and verify PostgreSQL, Redis and S3 health.
- [ ] Write a failing integration test that upgrades an empty PostgreSQL test database through explicit `TEST_DATABASE_URL`, inspects all required tables/constraints/indexes, and verifies `downgrade base` then `upgrade head` is reversible on an empty fixture.
- [ ] Run `rtk .venv/bin/pytest tests/integration/db/test_identity_runtime_schema.py -q`; expect missing Alembic setup.
- [ ] Implement SQLAlchemy naming conventions, UTC timestamps, UUID primary keys, optimistic `row_version`, tenant-scoped composite unique keys, and database checks for legal state values.
- [ ] In `0001`, enable required PostgreSQL extensions supported by the deployment, create separate migrator/application roles or equivalent privilege boundaries, create identity/ACL/session/task/outbox tables, and make `inbound_events(tenant_key, ingress_event_key, handler_version)` unique while keeping `message_id` nullable.
- [ ] Add tenant-scoped composite foreign keys for `principal_memberships` and `principal_acl_epochs`; group membership/grant/revoke transactions must atomically increment the affected principal ACL epoch.
- [ ] Add constraints making the Session key unique and `task_stage_runs(task_id, stage_name, stage_revision)` unique.
- [ ] Run `rtk .venv/bin/alembic upgrade head`, `rtk .venv/bin/alembic downgrade base`, and `rtk .venv/bin/alembic upgrade head` only with the guarded disposable `TEST_DATABASE_URL`; expect all three commands to succeed.
- [ ] Run `rtk .venv/bin/pytest tests/integration/db/test_identity_runtime_schema.py -q`; expect pass.
- [ ] Review checkpoint: inspect generated SQL and verify no globally unique `message_id`, `chat_id`, `open_id`, or `resource_external_id` can collide across tenants.

## Task 4: Create Evidence/Claim/report/audit migration and repositories

**Files:**

- Create: `app/db/models/evidence.py`
- Create: `app/db/models/reports.py`
- Create: `app/db/models/audit.py`
- Create: `migrations/versions/0002_evidence_reports_audit.py`
- Create: `app/audit/service.py`
- Create: `app/evidence/repository.py`
- Create: `tests/unit/audit/test_audit_service.py`
- Create: `tests/integration/db/test_evidence_schema.py`
- Create: `tests/integration/evidence/test_repository.py`

**Produces:** `sources`, `source_revisions`, `chunks`, `metric_definitions`, `observations`, `claims`, `claim_evidence`, `model_runs`, `reports`, `report_versions`, `report_grants`, `report_access_tokens`, `audit_events`, tenant audit chain heads, typed repositories and an append-only `AuditService`.

- [ ] Write a failing schema test requiring source hash/revision/event/capture time/root-source/status/ACL lineage, Chunk locator and embedding column, Metric unit/grain/window/formula, Claim fields, supports/contradicts edges, report content hash/version uniqueness, and append-only audit IDs.
- [ ] Run `rtk .venv/bin/pytest tests/integration/db/test_evidence_schema.py -q`; expect missing migration.
- [ ] Implement `0002`, assert server-side pgvector `>=0.8`, add an untyped-dimension `VECTOR()` column plus `embedding_model` and `embedding_dimensions`; add a dimension consistency check, an application-role trigger rejecting UPDATE/DELETE on `audit_events`, and no HNSW/IVFFlat until a later benchmark proves need.
- [ ] Add `report_access_tokens` with token digest, `pepper_key_id`, exact report version/scope, grant ID, issued/expiry/revoked timestamps; raw tokens are never persisted. Add per-tenant audit chain heads locked during append.
- [ ] Add database checks for source tier `T0`–`T4`, Claim types/states/confidence, evidence relation and positive report version. Enforce report content-hash immutability through append-only version rows/trigger, not a tautological `CHECK`.
- [ ] Write failing audit tests and implement `AuditService` append with tenant chain-head locking, prior-event hash and no update/delete API; this service is required by the Task 7 report route.
- [ ] Write failing repository tests for tenant isolation, idempotent source revision upsert by hash, Claim+evidence transactionality, and refusal to attach cross-tenant evidence.
- [ ] Implement repositories that return DTOs and require explicit `tenant_key`; no service imports ORM classes from another module.
- [ ] Run `rtk .venv/bin/pytest tests/integration/db/test_evidence_schema.py tests/integration/evidence/test_repository.py tests/unit/audit/test_audit_service.py -q`; expect pass.
- [ ] Review checkpoint: create two sources that quote one root source and verify the schema can preserve both page identities and the shared `root_source_id`.

## Task 5: Implement identity mapping, ACL decisions, and cache invalidation

**Files:**

- Create: `app/identity/service.py`
- Create: `tests/unit/identity/test_identity_service.py`
- Create: `tests/integration/identity/test_acl_service.py`

**Produces:**

```python
class IdentityService(Protocol):
    async def resolve_feishu_user(
        self, tenant_key: str, app_scoped_open_id: str
    ) -> Principal: ...

class ACLService(Protocol):
    async def allowed_resource_ids(
        self, access: AccessContext, candidates: Collection[UUID] | None = None
    ) -> set[UUID]: ...
    async def require_report_access(
        self, access: AccessContext, report_id: UUID
    ) -> None: ...
    async def revoke_resource(self, tenant_key: str, resource_id: UUID) -> None: ...
```

- [ ] Write failing unit tests for app-scoped `open_id`, tenant separation, disabled user, unknown identity, group context, and no fallback from one tenant's mapping to another.
- [ ] Implement identity resolution with explicit enterprise tenant mapping and typed denial; do not use display name or email as an authorization key.
- [ ] Write failing integration tests with two users and three resources requiring allow, deny, nested group membership, group grant, membership removal, revoked grant, deleted resource, epoch bump and cross-tenant zero leakage.
- [ ] Run `rtk .venv/bin/pytest tests/unit/identity/test_identity_service.py tests/integration/identity/test_acl_service.py -q`; expect failures before ACL implementation.
- [ ] Implement ACL evaluation inside a database transaction, resolve direct and group principals, return only IDs, and atomically increment `principal_acl_epochs` plus append invalidation outbox events for permission/resource/membership/user changes.
- [ ] Verify revoked ACL invalidates query cache keys, report grants and affected sessions through observable outbox records; actual downstream stale processing is implemented later.
- [ ] Run the two identity/ACL test files; expect pass.
- [ ] Review checkpoint: prove a caller cannot distinguish “other tenant resource exists” from “resource absent” through service errors.

## Task 6: Implement Session persistence and the Task state machine

**Files:**

- Create: `app/sessions/service.py`
- Create: `app/tasks/repository.py`
- Create: `app/tasks/state_machine.py`
- Create: `tests/unit/sessions/test_session_service.py`
- Create: `tests/unit/tasks/test_state_machine.py`
- Create: `tests/integration/tasks/test_task_repository.py`

**Produces:** `SessionService.load_or_create(SessionKey)`, `TaskRepository`, and one legal transition table for every `TaskState`.

- [ ] Write failing Session tests requiring exact five-part isolation, idempotent creation, Decision Memory append semantics, no cross-thread Working Context, and optimistic conflict detection.
- [ ] Implement Session service without storing unbounded raw chat history; persist Working Context references and confirmed decisions separately.
- [ ] Write a table-driven failing test covering every allowed and forbidden Task transition, terminal-state behavior, stale propagation, user cancellation, retry exhaustion, retry counters/deadlines and cancellation request timestamps.
- [ ] Define legal transitions explicitly; transition functions are pure and repositories apply compare-and-swap on `row_version`.
- [ ] Write failing integration tests for duplicate task creation, concurrent transition conflict, stage idempotency, and append-only transition audit.
- [ ] Implement `TaskRepository.create_once`, `transition`, `start_stage_once`, `finish_stage_once`, and `request_cancel`; persist retry count, next-retry/deadline and cancel-request metadata. Postgres determines winners, not Redis.
- [ ] Run `rtk .venv/bin/pytest tests/unit/sessions/test_session_service.py tests/unit/tasks/test_state_machine.py tests/integration/tasks/test_task_repository.py -q`; expect pass.
- [ ] Review checkpoint: simulate two workers finishing the same stage and verify one durable stage result, one next-stage dispatch intent, and no duplicate report intent.

## Task 7: Implement user-bound report tokens and artifact storage boundary

**Files:**

- Create: `app/identity/report_tokens.py`
- Create: `app/reports/storage.py`
- Create: `app/api/report_routes.py`
- Create: `tests/unit/identity/test_report_tokens.py`
- Create: `tests/contracts/test_artifact_store.py`
- Create: `tests/integration/api/test_report_route_foundation.py`

**Produces:** `ReportAccessService`, `ArtifactStore.put_once/get`, and a protected report-metadata route stub ready for the Report plan.

- [ ] Write failing token tests for correct `AccessContext`/tenant/user/report/exact version/scope, tampering, wrong user, wrong tenant, expiry, key rotation identifier, revoked token row, and replay after `report_grant` or ACL revocation.
- [ ] Implement token format `rt1.<kid>.<32-byte-random>`; return the raw token only once and store only `HMAC-SHA256(active_pepper, full_raw_token)` with `pepper_key_id`, tenant/user/report/version/scope/grant/expiry. Compare digests in constant time and always re-check the active token row, grant and current ACL epoch in PostgreSQL.
- [ ] Define an async `ArtifactStore` contract using tenant-prefixed content hashes; write contract tests against both an in-memory fake and local S3 for idempotent put, hash mismatch, missing object and metadata round trip.
- [ ] Implement the S3-compatible adapter behind the interface; endpoint, bucket, region and credentials come only from Settings, and synchronous boto3 calls cross an explicit thread boundary.
- [ ] Write a route test requiring an authenticated `AccessContext` before token metadata retrieval, generic 404 for disabled auth bridge/invalid token/expired grant/ACL denial/not found, `private, no-store`, and `AuditService` events for allow/deny.
- [ ] Implement the route stub fail-closed while the enterprise SSO-to-`AccessContext` bridge is absent; once injected, return only authorized report ID/exact version/status metadata. A bearer token alone is never treated as user identity. Object-byte retrieval and HTML streaming arrive in the Report plan behind the same authorization dependency.
- [ ] Run `rtk .venv/bin/pytest tests/unit/identity/test_report_tokens.py tests/contracts/test_artifact_store.py tests/integration/api/test_report_route_foundation.py -q`; expect pass.
- [ ] Review checkpoint: revoke the grant after issuing a token and verify the same token immediately fails.

## Task 8: Integrate Feishu Channel SDK with fast ACK and event idempotency

**Files:**

- Create: `app/channel/feishu.py`
- Create: `app/channel/handlers.py`
- Modify: `app/main.py`
- Create: `tests/contracts/test_feishu_event_normalization.py`
- Create: `tests/integration/channel/test_feishu_ingress.py`
- Create: `tests/performance/test_feishu_ack.py`

**Consumes:** official `lark_channel.FeishuChannel` from `lark-channel-sdk`; application code must not use the legacy `lark_oapi.channel` entry point or a custom webhook bot as the main interactive channel.

**Produces:** normalized discriminated `InboundEvent`, persisted `inbound_event`, an atomic outbox intent for asynchronous routing, and an explicit SDK transport boundary. The public SDK controls protocol ACK; Foundation does not claim that its callback exposes commit-before-ACK semantics.

- [x] Capture sanitized official SDK fixture events for DM, group @mention, duplicate delivery, card action and document comment; write failing normalization contract tests against the real `lark_channel` normalized event shapes.
- [x] Implement a thin `FeishuChannelAdapter` mapping SDK event fields to `InboundMessage`/`InboundCardAction`/`InboundDocumentComment`. Default to WebSocket; retain a FastAPI webhook route that delegates raw headers/body to the SDK adapter. Pass only `FEISHU_API_BASE_URL` as the installed `FeishuChannel(domain=...)` argument; `FEISHU_ACCOUNT_BASE_URL` remains a separate registration/account-flow setting and must not be passed to an unsupported constructor parameter.
- [x] Write ingress tests requiring opaque header/body delegation to the SDK boundary, identity resolution, `inbound_events` persistence, duplicate suppression by `(tenant_key, ingress_event_key, handler_version)`, and an atomic outbox record. Real private-deployment signature acceptance remains F-D1.
- [x] Implement the handler transaction; no retrieval, model call, external fetch, report rendering or Celery wait occurs in the application transaction.
- [x] Configure `SecurityConfig(mode="strict", strict_content_text=True)` in production, permit `audit` in non-production, reject `compat` in production, and add expiry/group-mention policy plus a typed safe reply for unauthorized users.
- [x] Write a performance test over a local fake dependency stack with 1,000 events; calculate application transaction commit P95 and require `< 2.0s`, while also asserting duplicate events create zero duplicate Tasks. This is not a real Feishu ACK metric.
- [x] Run `rtk .venv/bin/python -m pytest tests/contracts/test_feishu_event_normalization.py tests/integration/channel/test_feishu_ingress.py tests/performance/test_feishu_ack.py -q`; passed offline.
- [x] Review checkpoint: SDK dedup/cache are only best-effort traffic controls; the PostgreSQL unique constraint is the authoritative idempotency boundary.

## Task 9: Wire Celery stages with Postgres-authoritative recovery

**Files:**

- Create: `app/tasks/celery_app.py`
- Create: `app/tasks/stages.py`
- Create: `tests/unit/tasks/test_stage_runner.py`
- Create: `tests/integration/tasks/test_celery_recovery.py`

**Produces:** a generic idempotent stage runner; no research business stages are implemented yet.

- [x] Write failing unit tests for `run_stage(task_id, stage_name, stage_revision)`: first execution, duplicate delivery, retryable exception, final exception, cancel requested, and already-finished stage.
- [x] Implement Celery configuration with Redis broker, task acknowledgment after durable stage result, bounded retries with jitter, time limits from Settings, and no Celery result backend as business truth.
- [x] Implement stage wrapper order: load Task from Postgres, claim stage once, check cancellation/budget, execute injected stage function, persist result/error classification, write next-stage outbox intent, then acknowledge.
- [x] Write an offline integration test that simulates acknowledgment loss/redelivery and expired worker lease; require exactly one durable stage result and idempotent redispatch. A real worker-process kill/restart drill remains an environment acceptance item.
- [x] Fault-inject broker unavailability before publish/after Postgres commit, stale leases, lost delivery reconciliation and poison messages; each ends in a recoverable state or dead-letter audit, never silent loss. Real Redis/Celery failover remains deferred.
- [x] Run `rtk .venv/bin/python -m pytest tests/unit/tasks/test_stage_runner.py tests/integration/tasks/test_celery_recovery.py -q`; passed offline.
- [x] Review checkpoint: PostgreSQL Task/stage/outbox state is sufficient to resume without Redis business state.

## Task 10: Complete audit/telemetry redaction and golden dataset skeleton

**Files:**

- Modify: `app/audit/contracts.py`
- Modify: `app/audit/service.py`
- Create: `app/telemetry.py`
- Modify: `tests/unit/audit/test_audit_service.py`
- Create: `tests/unit/test_telemetry_redaction.py`
- Create: `tests/golden/fixtures/golden_questions.json`
- Modify: `AGENTS.md`

**Produces:** fully redaction-tested append-only audit, trace/correlation helpers, a schema-valid 24-record golden dataset, and durable project guidance.

- [x] Write failing audit tests requiring actor, tenant, action, object type/ID, task/session/model correlation, prompt template version, input source IDs, result hash, prior-event hash, timestamp, outcome and safe error code.
- [x] Extend the Task 4 append-only audit with cross-tenant read denial and complete correlation tests; do not add a second audit write path or duplicate trigger.
- [x] Write failing redaction tests containing Feishu tokens, model keys, Authorization headers, cookies, raw L3/L4 body and prompt text; require structured logs/spans and audit payloads to contain IDs, hashes or bounded summaries only, never raw restricted bodies.
- [x] Implement correlation propagation from Feishu ingress to Task, stage/outbox, Celery headers and audit IDs; propagate W3C TraceContext without baggage and keep metric labels bounded. Session/model/report hooks remain canonical placeholders until their plans instantiate those operations.
- [x] Create exactly 24 schema-valid golden question records: six `exact`, six `multihop`, six `synthesis`, six `adversarial`; use stable fixture IDs and complete required fields, while detailed business answers can be refined only through reviewed fixture changes.
- [x] Update project `AGENTS.md` with durable test, Feishu environment-gate, ACK-labeling, recovery and correlation boundaries.
- [x] Run `rtk .venv/bin/python -m pytest tests/unit/audit/test_audit_service.py tests/unit/test_telemetry_redaction.py tests/contracts tests/golden -q`; `39 passed`.
- [x] Review checkpoint: redaction tests confirm sample structured telemetry and audit drafts contain no credential material or restricted source text.

## Foundation Acceptance — offline gates complete, environment gates deferred

执行以下命令并保留输出作为下一计划的启动证据：

- [x] Empty guarded PostgreSQL 16/pgvector 0.8.1 test database completes `downgrade base -> upgrade head`; `alembic check` reports no new operations.
- [x] `rtk .venv/bin/python -m pytest tests/unit tests/contracts tests/integration tests/performance tests/golden -q` passes: `98 passed`.
- [x] `rtk .venv/bin/ruff check app tests migrations` passes after the final Python 3.12 type-alias correction.
- [x] `rtk .venv/bin/mypy app` passes in strict mode across 52 source files.
- [x] Feishu ingress offline benchmark records application transaction commit P95 `< 2s`; 1,000 duplicates create duplicate Task count `0`.
- [x] Two-tenant ACL fixture records cross-user/cross-tenant leakage `0`.
- [x] Fault-injected outbox/Celery recovery resumes from PostgreSQL without duplicate stage result and dead-letters poison messages with audit.
- [x] Revoked report grant invalidates an already issued token.
- [x] Review confirms no external write tool, no model vendor call, and no hidden fallback budget was introduced.
- [ ] **F-D1:** validate private Feishu URLs, credential references, strict signature verification, scopes, WebSocket/Webhook delivery and real protocol ACK P95 in the target environment.
- [ ] Run a real Redis outage plus multi-process Celery worker kill/restart drill in the deployment topology.
- [ ] **F-D2:** user reviews the offline evidence and deferred environment gates, then explicitly authorizes Knowledge QA.

## Primary References Used for This Plan

- [Feishu Channel SDK integration](https://open.feishu.cn/document/mcp_open_tools/integrating-agents-with-feishu/integrate-feishu-channel)
- [Standalone Python Channel SDK](https://github.com/larksuite/channel-sdk-python)
- [lark-channel-sdk package and migration note](https://pypi.org/project/lark-channel-sdk/)
- [FastAPI BackgroundTasks boundary](https://fastapi.tiangolo.com/tutorial/background-tasks/)
- [Celery task idempotency and late acknowledgement](https://docs.celeryq.dev/en/stable/userguide/tasks.html)
- [SQLAlchemy asyncio sessions](https://docs.sqlalchemy.org/en/20/orm/extensions/asyncio.html)
- [Alembic async migrations](https://alembic.sqlalchemy.org/en/latest/cookbook.html#using-asyncio-with-alembic)
- [pgvector SQLAlchemy integration](https://github.com/pgvector/pgvector-python#sqlalchemy)
