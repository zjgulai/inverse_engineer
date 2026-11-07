# Reverse Engineering M1-A Integration and Acceptance Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 将修复后的 Gate、Runtime/Evidence 和 Report 子系统装配为唯一 production composition root，证明一条无外网的真实 PostgreSQL 纵向链路，清零工程门禁，并生成不冒充 live/production 的 M1-A 总 Acceptance。

**Architecture:** `build_production_composition()` 创建并持有唯一 DB engine/session factory、application services、exact Outbox/Celery registries、FastAPI 和可选 Feishu channel；construction 不连接外部系统，lifespan 只启动已启用且完整配置的 adapter。E2E 使用真实本地数据库/Redis/Object Store 与 fake transport/model boundary，走生产 composition 而不是手工 span/直接调用。

**Tech Stack:** Python 3.12、FastAPI、SQLAlchemy/Alembic、PostgreSQL 16、Celery/Redis、Object Storage、OpenTelemetry、pytest、Ruff、mypy；外部 Feishu/OpenAI/Connector 保持 disabled。

## Global Constraints

- 前置：M0 Acceptance；Quality Q1–Q4；Runtime T1–T8；Report R1–R9 全部完成。Quality Q5–Q6 在 I1 后、I4 前执行。
- 所有 shell 命令以 `rtk` 开头；所有数据库/E2E 命令先要求 M0 integration preflight READY。
- composition construction 不连接网络、不启动 Worker、不读取 Object body；startup/lifespan 才执行已批准的连接。
- 任一 enabled capability 缺 registry/auth/transport/service 时 startup fail closed，不能换成 logging/no-op handler。
- Celery/Outbox payload 只携 opaque IDs 和 trace context；consumer 必须从 PostgreSQL 重载 tenant/task/revision/material。
- 只注册实际实现的 task/consumer；unknown event/task 在 publish 前失败，不能被成功 ACK 后丢弃。
- Fake Model/Feishu 只作为边界替身；Task、DAG、Ledger、Metric、Adjudication、Dossier、Report、Access、Card 必须使用生产 application services 和真实 PostgreSQL schema。
- 当前 `tests/e2e/test_shadow_journey.py` 只能保留为 simulated contract test，不能被命名/计入真实 Shadow Acceptance。
- Ruff/mypy 不通过时不得通过 broad ignore/exclude、整文件 noqa、Any 扩散或降低 strictness。
- M1-A 可以在 live product Gates 正确为 NOT_EVALUATED 时获得 `ACCEPTED_OFFLINE`；这只接受正确性修复，不授权 M1-B 或生产发布。
- 只在 `main`，不使用 worktree，不 push；commit 必须再次明确授权。

## Target File Map

```text
app/composition.py
app/main.py
app/tasks/consumers.py
app/tasks/runtime.py
app/tasks/celery_tasks.py
app/api/report_routes.py
scripts/serve.py
tests/unit/test_composition.py
tests/integration/test_production_composition.py
tests/e2e/test_m1a_composed_journey.py
tests/e2e/test_shadow_journey.py
pyproject.toml
docs/operations/deployment-sop.md
docs/operations/shadow-and-pilot-runbook.md
docs/operations/incident-and-rollback-runbook.md
docs/evaluation/2026-08-09-m1a-correctness-acceptance.md
docs/evaluation/project-status.json
docs/evaluation/status-register.md
AGENTS.md
```

## Canonical Composition Interface

```python
@dataclass
class ProductionComposition:
    http_app: FastAPI
    celery_app: Celery
    session_factory: async_sessionmaker[AsyncSession]
    async def close(self) -> None: ...

def build_production_composition(
    settings: Settings,
    *,
    stage_registry: StageExecutorRegistry,
    work_item_registry: WorkItemExecutorRegistry,
    outbox_consumers: OutboxConsumerRegistry,
    report_auth_bridge: AccessContextBridge | None = None,
    card_publisher: Task3CardPublisher | None = None,
) -> ProductionComposition: ...
```

`close()` is idempotent and disposes channel/client/engine exactly once. A test-only builder may inject ports, but it must call the same composition function and cannot bypass capability validation.

---

## Task I1: Build One Fail-Closed Production Composition Root

**Files:**

- Create: `app/composition.py`
- Create: `app/tasks/consumers.py`
- Modify: `app/main.py`
- Rewrite: `scripts/serve.py`
- Modify: `app/tasks/runtime.py`
- Modify: `app/tasks/celery_tasks.py`
- Modify: `app/api/report_routes.py`
- Create: `tests/unit/test_composition.py`
- Create: `tests/integration/test_production_composition.py`

**Interfaces:** Implement the exact `ProductionComposition`/builder interface above plus:

```python
class OutboxConsumer(Protocol):
    event_type: str
    celery_task_name: str
    async def consume(self, *, outbox_event_id: UUID) -> None: ...

class OutboxConsumerRegistry:
    def register(self, consumer: OutboxConsumer) -> None: ...
    def resolve(self, event_type: str) -> OutboxConsumer: ...
    @property
    def event_types(self) -> frozenset[str]: ...
```

Registry rejects duplicates/unknown events. Consumer receives only Outbox ID and reloads canonical row/coordinates.

- [ ] Write RED unit tests for construction no network, disabled Feishu no connect, enabled Feishu missing dependency fails before connect, missing/duplicate consumer, unknown task publish, router mount policy, idempotent close and a single engine/session factory.

- [ ] Write RED PostgreSQL integration test: fake Feishu transport emits a normalized event to real `FeishuIngressHandler`, persists one inbound row/Outbox, duplicate delivery is idempotent, and exact registered route consumer handles it.

- [ ] Assert unauthorized Report endpoint is absent when `report_auth_bridge=None`; when fake bridge is injected it exists and uses ReportReadService, returning 404/no-store for unauthorized access.

- [ ] Run RED:

```bash
rtk .venv/bin/python -m pytest tests/unit/test_composition.py tests/integration/test_production_composition.py -q
```

Expected: no `app.composition`; `scripts/serve.py` uses `_LoggingInboundHandler`; runtime contains no-op consumers.

- [ ] Build services in dependency order from one engine/session factory: Audit, Identity/ACL, Task/Approval/Budget, Evidence/Validation/Dossier, Report Builder/Service/Access, Cards, Outbox registries, Celery, Feishu adapter, FastAPI.

- [ ] Keep `create_app()` as a narrow HTTP assembly helper only if composition owns all application services. It must accept/mount routers explicitly; it cannot instantiate hidden duplicate services.

- [ ] Replace `_task3_outbox_consumer` condition chain with exact consumers. Remove no-op success for `gtm.invalidate_acl`, `gtm.invalidate_knowledge`, `gtm.sync_knowledge_source`; register only implemented consumers. Ensure `gtm.render_report` has a real registered consumer before any publisher may emit it.

- [ ] Refactor Task3 card projections into a tenant-scoped repository/service so every query runs within its session context. Fix `Task3CardPublisher` DTO to rendered Card types and `report_routes` scope to `ReportScope`.

- [ ] Make `scripts/serve.py` do only Settings → `build_production_composition` → uvicorn. Delete logging stub and “stub mode” claims; disabled optional channels still serve health/readiness without pretending business routing exists.

- [ ] Run GREEN and static checks:

```bash
rtk .venv/bin/python -m pytest tests/unit/test_composition.py tests/integration/test_production_composition.py -q
rtk .venv/bin/python -m ruff check app/composition.py app/main.py app/tasks/consumers.py app/tasks/runtime.py app/tasks/celery_tasks.py app/api/report_routes.py scripts/serve.py tests/unit/test_composition.py tests/integration/test_production_composition.py
rtk .venv/bin/python -m mypy app/composition.py app/main.py app/tasks/consumers.py app/tasks/runtime.py app/tasks/celery_tasks.py app/api/report_routes.py scripts/serve.py
```

- [ ] Scan for prohibited production placeholders:

```bash
rtk rg -n "LoggingInboundHandler|Noop|no-op|stub mode|return None" scripts/serve.py app/composition.py app/tasks/consumers.py app/tasks/runtime.py
```

Review each match; no consumer/ingress/card/report path may silently succeed without its effect.

- [ ] Review checkpoint: compare registered Celery tasks/outbox event types against implemented registries; emit every unknown name and prove failure occurs before broker publication.

- [ ] If authorized, commit:

```bash
rtk git add app/composition.py app/main.py app/tasks/consumers.py app/tasks/runtime.py app/tasks/celery_tasks.py app/api/report_routes.py scripts/serve.py tests/unit/test_composition.py tests/integration/test_production_composition.py
rtk git commit -m "feat: add production composition root"
```

## Task I2: Prove a Real Local Composed Journey Without Claiming Shadow

**Files:**

- Create: `tests/e2e/test_m1a_composed_journey.py`
- Modify: `tests/e2e/test_shadow_journey.py`
- Modify: `docs/operations/shadow-and-pilot-runbook.md`

**Interfaces:** The E2E fixture injects `FakeFeishuTransport`, `FakeModelGateway`, and in-memory telemetry exporter into `build_production_composition()`. It uses real PostgreSQL, Redis/Celery delivery mode approved for local tests, and Object Storage. Fake Model outputs are derived from fixture Evidence IDs and validated by production code.

- [ ] Write RED test for the complete path:

```text
Feishu normalized event
→ durable ingress + route outbox
→ Task/approved contract/budget
→ work item/Worker exact Evidence load
→ ModelRun + atomic Ledger
→ Decimal Metric + Adjudication
→ immutable Dossier
→ exact ReportBundle + Report publish
→ grant/read boundary
→ completion Card intent/publication receipt
```

- [ ] Assertions:

  - one correlation ID joins inbound/task/stage/work/model/ledger/dossier/report/card rows;
  - no Evidence/Claim/report fact originates only from Outbox payload;
  - one duplicate inbound and one duplicate worker/card delivery create no duplicate logical effect;
  - report body contains only policy-approved Claims and exact Evidence IDs;
  - unauthorized/revoked read returns no content;
  - logs/spans contain no source body, prompt, token, L3/L4 text or provider raw error;
  - budget and stop state match PostgreSQL facts.

- [ ] Run RED when integration preflight READY:

```bash
rtk .venv/bin/python -m pytest tests/e2e/test_m1a_composed_journey.py -q
```

- [ ] Implement only missing test harness/port injection needed to exercise production composition; do not add a second E2E-only workflow.

- [ ] Rename/downgrade assertions in `test_shadow_journey.py` and runbook so manual empty spans/mock-only flow is labeled `simulated_contract_fixture`, not Shadow Acceptance. Real Shadow remains M3.

- [ ] Run GREEN and retry/failure variants:

```bash
rtk .venv/bin/python -m pytest tests/e2e/test_m1a_composed_journey.py tests/e2e/test_shadow_journey.py -q
```

- [ ] Review checkpoint: temporarily bypass one production layer at a time in the test setup; the test must fail, proving it is not manually constructing final artifacts/spans.

- [ ] If authorized, commit:

```bash
rtk git add tests/e2e/test_m1a_composed_journey.py tests/e2e/test_shadow_journey.py docs/operations/shadow-and-pilot-runbook.md
rtk git commit -m "test: prove composed local research journey"
```

## Task I3: Close Ruff and mypy Without Weakening Policy

**Files:**

- Modify: `pyproject.toml`
- Modify only files reported by fresh Ruff/mypy runs under `app`, `tests`, `migrations`, `scripts`

**Interfaces:** No behavioral interface change unless a discovered type error exposes a real contract bug; such a bug gets a failing targeted test before patch. `pyproject.toml` may add only Ruff `lint.allowed-confusables` for legitimate Chinese prose punctuation; no broad `ignore`, per-file whole-rule disable, exclude, or relaxed mypy strictness.

- [ ] Capture fresh baselines to artifacts, not prose totals:

```bash
rtk .venv/bin/python -m ruff check app tests migrations scripts --statistics
rtk .venv/bin/python -m mypy app scripts
```

The 2026-08-09 audit observed hundreds of Ruff findings and 47 mypy errors/17 files; the fresh output is authoritative.

- [ ] Add only the exact legitimate confusable characters used in Chinese product prose to `lint.allowed-confusables`. Verify against Ruff official configuration before editing. Security-relevant identifier/string confusables remain errors.

- [ ] Fix in bounded batches with targeted tests after each:

  1. composition/runtime/cards/report/access/staleness;
  2. connectors/http policy/social/news/filings;
  3. workers/validation/evaluation/reverse drafts;
  4. tests/migrations/scripts.

Known mypy hotspots to resolve directly include `app/db/session.py`, `app/connectors/http_policy.py`, `app/connectors/web.py`, `app/connectors/registry.py`, social/news/filings connectors, `app/tasks/outbox.py`, `app/tasks/runtime.py`, `app/reports/renderer.py`, `app/api/report_routes.py`, and `scripts/serve.py`.

- [ ] Do not use automated `--fix` over the whole dirty tree. For mechanical import/style fixes, apply only to the current bounded batch and inspect its diff before tests.

- [ ] Run full Ruff after each batch and final:

```bash
rtk .venv/bin/python -m ruff check app tests migrations scripts
```

Expected final exit 0.

- [ ] Run strict mypy after each app batch and final:

```bash
rtk .venv/bin/python -m mypy app scripts
```

Expected final exit 0.

- [ ] Run regressions mapped to each changed file group; at minimum:

```bash
rtk .venv/bin/python -m pytest tests/unit tests/contracts -q
rtk .venv/bin/python -m pytest tests/adversarial tests/golden -q
```

- [ ] Review checkpoint: scan diff for new `# noqa`, `type: ignore`, `Any`, config ignores/excludes and behavior changes. Every remaining targeted suppression must name a verified third-party typing limitation and be line-specific.

- [ ] Do not stage directories for this dynamic cleanup batch. After both tools pass, enumerate the exact changed files in the review checkpoint. If the user authorizes a commit, stage that literal reviewed file list in the execution transcript, then commit `chore: close static quality gates`; any unrelated path aborts staging.

## Task I4: Run Cross-Subsystem Regression and Quality Replay

**Dependency gate:** Execute Quality plan Q5 PBK eight-case replay and Q6 quality subsystem Acceptance before this Task.

**Files:**

- Modify if evidence reveals defects: only directly implicated production/test files, with a new failing targeted test first
- Create outputs only under: `artifacts/preflight/`, `artifacts/evaluations/`, `artifacts/test-results/`

- [ ] Verify dependency and schema state:

```bash
rtk uv lock --check
rtk .venv/bin/python -m alembic heads
rtk .venv/bin/python -m alembic check
rtk .venv/bin/python -m scripts.project_preflight --scope integration --output artifacts/preflight/m1a-integration.json
```

Expected head: `0019_m1a_report_integrity`; integration must be READY for DB/full E2E Acceptance. If unavailable, stop DB claims and record NOT_EVALUATED.

- [ ] Run deterministic/static suites:

```bash
rtk .venv/bin/python -m pytest tests/unit tests/contracts -q
rtk .venv/bin/python -m pytest tests/adversarial tests/golden -q
rtk .venv/bin/python -m ruff check app tests migrations scripts
rtk .venv/bin/python -m mypy app scripts
```

- [ ] Run database/integration/E2E suites:

```bash
rtk .venv/bin/python -m pytest tests/integration -q
rtk .venv/bin/python -m pytest tests/e2e -q
rtk .venv/bin/python -m pytest -q
```

Do not hardcode test totals; retain command, exit, output hash and environment coordinates.

- [ ] Run KQ frozen replay:

```bash
rtk .venv/bin/python -m scripts.run_quality_gates --dataset tests/golden/knowledge_qa --mode frozen-replay --run-id m1a-final-kq --build-id 5d1b0ff --output artifacts/evaluations/m1a-final-kq/evaluation.json
```

Expected release status may remain NOT_EVALUATED/exit 2 because frozen data lacks live runtime and possibly G5 labels. This is the correct result and does not fail the Gate engine implementation Acceptance.

- [ ] Run PBK validator replay:

```bash
rtk .venv/bin/python -m pytest tests/golden/test_pbk_adversarial_audit.py -q
```

Expected: exactly eight expectation IDs observed through canonical validators.

- [ ] Check repository integrity:

```bash
rtk git diff --check
rtk git status --short --branch
rtk git diff --exit-code -- tests/golden/knowledge_qa
```

- [ ] If a command fails, classify code regression vs unavailable environment. Do not stack patches after three failed verification cycles; perform architecture/data-flow review per AGENTS.md.

## Task I5: Produce the M1-A Correctness Acceptance and Stop Before M1-B

**Files:**

- Create: `docs/evaluation/2026-08-09-m1a-correctness-acceptance.md`
- Modify after M0 creates: `docs/evaluation/project-status.json`
- Regenerate: `docs/evaluation/status-register.md`
- Modify: `docs/operations/deployment-sop.md`
- Modify: `docs/operations/incident-and-rollback-runbook.md`
- Modify: `AGENTS.md`

**Interfaces:** The Acceptance document aggregates but does not replace the Quality, Runtime/Evidence and Report subsystem Acceptance documents. It has separate status columns for local contracts, local DB/integration, CI, deployment, Feishu live, Model/Connector live, failure drills, Shadow and Pilot.

- [ ] Bind exact evidence:

  - commit SHA and clean/diff state;
  - migration head and empty/upgrade replay evidence;
  - preflight JSON hash;
  - each pytest/Ruff/mypy/uv/Alembic command, exit and output hash;
  - composed E2E artifact/hash;
  - KQ EvaluationRun status/hash and its NOT_EVALUATED limitations;
  - PBK eight-case result;
  - app-role permission/append-only checks.

- [ ] M1-A `ACCEPTED_OFFLINE` requires all of these implementation gates PASS:

  - three-state Gate engine and raw-observation runner tests;
  - exact Worker/Ledger/Metric/Adjudication/Dossier tests;
  - Report publication/lineage/access/staleness/card/follow-up tests;
  - one real local composed PostgreSQL journey;
  - migrations 0015→0019 and empty-db replay;
  - full Ruff and mypy exit 0;
  - full local test command exit 0;
  - no unexplained worktree changes.

M1-A is PARTIAL if required DB/E2E/static/full regression evidence is absent. Mock-only success cannot upgrade it.

- [ ] Explicitly retain NOT_EVALUATED for CI/deployment, real Feishu/OpenAI/external connectors, prefork/multi-node/broker durability, disaster recovery, real Shadow and Pilot unless those were independently executed.

- [ ] State that KQ frozen overall NOT_EVALUATED blocks product release but does not invalidate correct three-state behavior. State that Report/Pilot historical acceptance remains disputed.

- [ ] Update `project-status.json` with exact M1-A Acceptance hash, regenerate view twice and add the new Acceptance/status docs to AGENTS mandatory reading.

```bash
rtk .venv/bin/python -m scripts.render_project_status --register docs/evaluation/project-status.json --output docs/evaluation/status-register.md
rtk .venv/bin/python -m scripts.render_project_status --register docs/evaluation/project-status.json --output docs/evaluation/status-register.md
rtk git diff --check
```

- [ ] Perform independent review against this plan and the approved design. Any false-green finding keeps M1-A open.

- [ ] Stop and ask the user to review M1-A Acceptance before writing/executing the detailed M1-B plan. Do not start Reverse Core merely because local code is green.

- [ ] If the user explicitly authorizes the final M1-A commit, stage exact files and commit:

```bash
rtk git add AGENTS.md docs/evaluation/2026-08-09-m1a-correctness-acceptance.md docs/evaluation/project-status.json docs/evaluation/status-register.md docs/operations/deployment-sop.md docs/operations/incident-and-rollback-runbook.md
rtk git commit -m "docs: accept m1a correctness baseline"
```

## M1-A Overall Acceptance Checklist

- [ ] One composition root serves HTTP, Celery, Outbox consumers, Report access and optional Feishu lifecycle.
- [ ] No logging/no-op production consumer silently acknowledges required work.
- [ ] Local E2E traverses production services and real PostgreSQL facts; duplicate/revoke/failure paths are tested.
- [ ] Quality, Runtime/Evidence and Report subsystem Acceptances bind fresh evidence.
- [ ] Ruff, mypy, uv lock, Alembic and full local pytest pass without broad suppression.
- [ ] KQ frozen/PBK replay labels correctly distinguish regression, parser ability, live and release state.
- [ ] M1-A Acceptance never claims real Feishu/model/connectors/Shadow/Pilot/production.
- [ ] Project status register and durable docs match code/schema/test reality.
- [ ] User reviews Acceptance before M1-B planning or implementation begins.
