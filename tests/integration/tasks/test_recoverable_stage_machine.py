import asyncio
import hashlib
import json
import os
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from celery.contrib.testing.worker import start_worker
from pydantic import SecretStr
from redis import Redis
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine

from app.audit.service import AuditService
from app.config import Settings
from app.core.errors import InvalidTransition, ResourceNotFound
from app.db.session import (
    create_database_engine,
    create_session_factory,
    require_test_database_url,
)
from app.research.budget import BudgetSnapshot
from app.research.contracts import (
    ConnectorKind,
    MarketScope,
    PlannedSubquestion,
    ResearchContract,
    StopCondition,
    TimeRange,
)
from app.research.dossier import (
    DossierStatus,
    ResearchDossier,
    _dossier_semantic_payload,
    _sha256,
)
from app.tasks.celery_tasks import (
    PostgresStageTaskExecutor,
    PostgresWorkItemTaskExecutor,
    StageExecutorRegistry,
    WorkItemExecutorRegistry,
    full_jitter_retry_delay,
    postgres_stage_runtime_scope,
    postgres_work_item_runner_scope,
)
from app.tasks.contracts import TaskStage, TaskState
from app.tasks.outbox import (
    BrokerPublishError,
    DispatchStats,
    OutboxDispatcher,
    OutboxReconciler,
)
from app.tasks.recovery import WorkItemRecovery
from app.tasks.repository import TaskRepository
from app.tasks.runtime import create_task3_celery_runtime
from app.tasks.stages import (
    PreparedStageResult,
    RetryableStageError,
    StageClaimStatus,
    StageRunner,
    StageRunOutcome,
)
from app.tasks.work_items import (
    PreparedWorkItemResult,
    RetryableWorkItemError,
    WorkItemClaimStatus,
    WorkItemIdentityConflict,
    WorkItemLeaseLost,
    WorkItemRepository,
    WorkItemRunner,
    WorkItemRunOutcome,
    WorkItemState,
)
from app.telemetry import TraceHeaders, extract_trace_headers

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)
LOCAL_TEST_REDIS_URL = "redis://127.0.0.1:56379/14"
NOW = datetime.now(UTC)


def _postgres_error_identity(error: DBAPIError) -> tuple[str | None, str | None]:
    pending: list[BaseException] = [error]
    seen: set[int] = set()
    sqlstate: str | None = None
    constraint_name: str | None = None
    while pending and (sqlstate is None or constraint_name is None):
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        sqlstate = sqlstate or getattr(current, "sqlstate", None)
        sqlstate = sqlstate or getattr(current, "pgcode", None)
        constraint_name = constraint_name or getattr(
            current,
            "constraint_name",
            None,
        )
        diagnostics = getattr(current, "diag", None)
        if diagnostics is not None:
            constraint_name = constraint_name or getattr(
                diagnostics,
                "constraint_name",
                None,
            )
        for related in (
            getattr(current, "orig", None),
            current.__cause__,
            current.__context__,
        ):
            if isinstance(related, BaseException):
                pending.append(related)
    return sqlstate, constraint_name


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


def _test_redis_url() -> str:
    return os.environ.get("TEST_REDIS_URL", LOCAL_TEST_REDIS_URL)


def _migrate() -> None:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous


async def _normalize_task3_model_runs() -> None:
    engine = create_async_engine(_test_database_url())
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE model_runs SET status = 'running', model_revision = NULL, "
                    "latency_ms = NULL, structured_output_valid = NULL, "
                    "safe_error_code = NULL, output_hash = NULL, finished_at = NULL "
                    "WHERE tenant_key LIKE 'work-%' AND status <> 'running'"
                )
            )
    finally:
        await engine.dispose()


@pytest.fixture(scope="module", autouse=True)
def isolate_task3_model_audit() -> Iterator[None]:
    _migrate()
    asyncio.run(_normalize_task3_model_runs())
    try:
        yield
    finally:
        asyncio.run(_normalize_task3_model_runs())


async def _seed_task(
    engine: AsyncEngine,
    *,
    tenant_key: str,
    state: str = "RUNNING",
    deadline_at: datetime | None = None,
) -> UUID:
    principal_id = uuid4()
    session_id = uuid4()
    task_id = uuid4()
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO tenants (tenant_key, display_name) "
                "VALUES (:tenant_key, :tenant_key)"
            ),
            {"tenant_key": tenant_key},
        )
        await connection.execute(
            text(
                "INSERT INTO principals "
                "(tenant_key, principal_id, kind, external_key) "
                "VALUES (:tenant_key, :principal_id, 'user', :external_key)"
            ),
            {
                "tenant_key": tenant_key,
                "principal_id": principal_id,
                "external_key": f"user-{principal_id}",
            },
        )
        await connection.execute(
            text(
                "INSERT INTO sessions "
                "(tenant_key, session_id, chat_id, thread_key, user_id, agent_profile) "
                "VALUES (:tenant_key, :session_id, 'chat', 'thread', :principal_id, 'default')"
            ),
            {
                "tenant_key": tenant_key,
                "session_id": session_id,
                "principal_id": principal_id,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO research_tasks "
                "(tenant_key, task_id, session_id, ingress_event_key, task_kind, state, "
                "max_retries, deadline_at) "
                "VALUES (:tenant_key, :task_id, :session_id, :event_key, "
                "'deep_research', :state, 2, :deadline_at)"
            ),
            {
                "tenant_key": tenant_key,
                "task_id": task_id,
                "session_id": session_id,
                "event_key": f"event-{task_id}",
                "state": state,
                "deadline_at": deadline_at or NOW + timedelta(hours=1),
            },
        )
    return task_id


async def _seed_approved_budget(
    engine: AsyncEngine,
    *,
    tenant_key: str,
    task_id: UUID,
) -> UUID:
    """Seed the approved contract/budget pair a card-rendering task has in production.

    Card projections fail closed without a research budget because approval
    writes budget and QUEUED in the same transaction; only tests can produce a
    budgetless card event, so card tests seed the sanctioned state here.
    """

    contract_id = uuid4()
    async with engine.begin() as connection:
        approver_id = await connection.scalar(
            text(
                "SELECT session.user_id FROM research_tasks AS task "
                "JOIN sessions AS session "
                "ON session.tenant_key = task.tenant_key "
                "AND session.session_id = task.session_id "
                "WHERE task.tenant_key = :tenant_key AND task.task_id = :task_id"
            ),
            {"tenant_key": tenant_key, "task_id": task_id},
        )
        assert isinstance(approver_id, UUID)
        contract = ResearchContract.create(
            contract_id=contract_id,
            task_id=task_id,
            revision=1,
            objective="Approved card-rendering execution context.",
            decision_context="Seeded for Task3 card projection tests.",
            markets=(
                MarketScope(
                    country="US",
                    locale="en-US",
                    currency="USD",
                    timezone="UTC",
                ),
            ),
            time_range=TimeRange(
                start_at=datetime(2026, 1, 1, tzinfo=UTC),
                end_at=datetime(2026, 2, 1, tzinfo=UTC),
            ),
            subquestions=(
                PlannedSubquestion(
                    subquestion_id=uuid4(),
                    question="Approved question 1",
                ),
            ),
            included_sources={ConnectorKind.WEB_PAGE},
            excluded_sources=set(),
            estimated_minutes_low=5,
            estimated_minutes_high=10,
            max_cost_usd=Decimal("5"),
            max_wall_minutes=5,
            source_budget=3,
            max_expansion_rounds=1,
            stop_conditions={StopCondition.EVIDENCE_SUFFICIENT},
            access_limitations=(),
            approver_user_ids={approver_id},
            approval_expires_at=datetime(2030, 1, 1, tzinfo=UTC),
        )
        await connection.execute(
            text(
                "INSERT INTO research_contracts "
                "(tenant_key, task_id, contract_id, current_revision) "
                "VALUES (:tenant_key, :task_id, :contract_id, 1)"
            ),
            {"tenant_key": tenant_key, "task_id": task_id, "contract_id": contract_id},
        )
        await connection.execute(
            text(
                "INSERT INTO research_contract_revisions "
                "(tenant_key, task_id, contract_id, revision, contract_hash, "
                "contract_payload) VALUES "
                "(:tenant_key, :task_id, :contract_id, 1, :contract_hash, "
                "CAST(:contract_payload AS jsonb))"
            ),
            {
                "tenant_key": tenant_key,
                "task_id": task_id,
                "contract_id": contract_id,
                "contract_hash": contract.contract_hash,
                "contract_payload": json.dumps(contract.model_dump(mode="json")),
            },
        )
        await connection.execute(
            text(
                "INSERT INTO research_contract_approvals "
                "(tenant_key, task_id, approval_id, contract_id, revision, "
                "approver_user_id, action_token_hash) VALUES "
                "(:tenant_key, :task_id, :approval_id, :contract_id, 1, "
                ":approver_id, :token_hash)"
            ),
            {
                "tenant_key": tenant_key,
                "task_id": task_id,
                "approval_id": uuid4(),
                "contract_id": contract_id,
                "approver_id": approver_id,
                "token_hash": "a" * 64,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO research_budgets "
                "(tenant_key, task_id, contract_id, contract_revision, "
                "max_cost_usd, reserved_cost_usd, spent_cost_usd, source_limit, "
                "reserved_source_slots, consumed_source_slots) VALUES "
                "(:tenant_key, :task_id, :contract_id, 1, 5, 1, 1, 3, 0, 1)"
            ),
            {"tenant_key": tenant_key, "task_id": task_id, "contract_id": contract_id},
        )
    return contract_id


async def _seed_card_dossier_and_manifest(
    engine: AsyncEngine,
    *,
    tenant_key: str,
    task_id: UUID,
    contract_id: UUID,
    report_id: UUID,
    summary: str,
) -> None:
    """Seed the immutable dossier/manifest lineage the completion card reads.

    The M1-A report lineage only exists through publish, so a completion-card
    event without it is unreachable in production; card tests seed it here.
    """

    dossier_id = uuid4()
    dossier = ResearchDossier(
        tenant_key=tenant_key,
        dossier_id=dossier_id,
        dossier_revision=1,
        task_id=task_id,
        research_contract_revision=1,
        evidence_bundle_version=1,
        task_status=DossierStatus.COMPLETED,
        executive_summary_claim_ids=(),
        body_claim_ids=(),
        excluded_claim_ids=(),
        claim_summaries=(),
        missing_sources=(),
        gaps=(),
        unresolved_contradictions=(),
        budget=BudgetSnapshot(
            task_id=task_id,
            max_cost_usd=Decimal("5.00"),
            reserved_cost_usd=Decimal("1.00"),
            spent_cost_usd=Decimal("1.00"),
            remaining_cost_usd=Decimal("3.00"),
            source_limit=3,
            reserved_source_slots=0,
            consumed_source_slots=1,
            remaining_source_slots=2,
        ),
        stop_reason="evidence_sufficient",
        data_cutoff_at=datetime(2026, 1, 1, tzinfo=UTC),
    )
    payload = json.dumps(
        dossier.model_dump(mode="json"), ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    dossier_hash = _sha256(_dossier_semantic_payload(dossier))

    def _sha_hex(value: str) -> str:
        return hashlib.sha256(value.encode("utf-8")).hexdigest()

    acl_run_id = uuid4()
    async with engine.begin() as connection:
        principal_id = await connection.scalar(
            text(
                "SELECT session.user_id FROM research_tasks AS task "
                "JOIN sessions AS session "
                "ON session.tenant_key = task.tenant_key "
                "AND session.session_id = task.session_id "
                "WHERE task.tenant_key = :t AND task.task_id = :task"
            ),
            {"t": tenant_key, "task": task_id},
        )
        assert isinstance(principal_id, UUID)
        await connection.execute(
            text(
                "INSERT INTO principal_acl_epochs (tenant_key, principal_id) "
                "VALUES (:t, :principal)"
            ),
            {"t": tenant_key, "principal": principal_id},
        )
        await connection.execute(
            text(
                "INSERT INTO acl_check_runs (tenant_key, acl_check_run_id, user_id, "
                "credential_id, acl_epoch, status, started_at) "
                "VALUES (:t, :run_id, :principal, :credential, 0, 'running', :started_at)"
            ),
            {
                "t": tenant_key,
                "run_id": acl_run_id,
                "principal": principal_id,
                "credential": uuid4(),
                "started_at": datetime(2026, 1, 1, tzinfo=UTC),
            },
        )
        await connection.execute(
            text(
                "UPDATE acl_check_runs SET status = 'succeeded', fingerprint = :fingerprint, "
                "completed_at = :completed_at "
                "WHERE tenant_key = :t AND acl_check_run_id = :run_id"
            ),
            {
                "t": tenant_key,
                "run_id": acl_run_id,
                "fingerprint": _sha_hex(""),
                "completed_at": datetime(2026, 1, 1, tzinfo=UTC),
            },
        )
        await connection.execute(
            text(
                "INSERT INTO research_evidence_bundle_versions (tenant_key, task_id, "
                "evidence_bundle_version, bundle_hash, acl_snapshot_id, index_generation) "
                "VALUES (:t, :task, 1, :hash, :snapshot, 0)"
            ),
            {
                "t": tenant_key,
                "task": task_id,
                "hash": _sha_hex("evidence-bundle"),
                "snapshot": acl_run_id,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO research_dossier_versions "
                "(tenant_key, task_id, version, dossier_id, contract_id, "
                "contract_revision, evidence_bundle_version, task_status, "
                "dossier_payload, dossier_hash, data_cutoff_at) "
                "VALUES (:t, :task, 1, :dossier, :contract, 1, 1, 'COMPLETED', "
                "CAST(:payload AS jsonb), :hash, :cutoff)"
            ),
            {
                "t": tenant_key,
                "task": task_id,
                "dossier": dossier_id,
                "contract": contract_id,
                "payload": payload,
                "hash": dossier_hash,
                "cutoff": dossier.data_cutoff_at,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO report_version_manifests "
                "(tenant_key, report_id, report_version, bundle_hash, "
                "rendered_manifest_hash, executive_summary, dossier_id, "
                "dossier_revision, contract_revision) "
                "VALUES (:t, :report, 1, :bundle_hash, :rendered_hash, :summary, "
                ":dossier, 1, 1)"
            ),
            {
                "t": tenant_key,
                "report": report_id,
                "bundle_hash": "b" * 64,
                "rendered_hash": "c" * 64,
                "summary": summary,
                "dossier": dossier_id,
            },
        )


async def _seed_task_in_existing_tenant(
    engine: AsyncEngine,
    *,
    tenant_key: str,
    state: str = "RUNNING",
) -> UUID:
    principal_id = uuid4()
    session_id = uuid4()
    task_id = uuid4()
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO principals "
                "(tenant_key, principal_id, kind, external_key) "
                "VALUES (:tenant_key, :principal_id, 'user', :external_key)"
            ),
            {
                "tenant_key": tenant_key,
                "principal_id": principal_id,
                "external_key": f"user-{principal_id}",
            },
        )
        await connection.execute(
            text(
                "INSERT INTO sessions "
                "(tenant_key, session_id, chat_id, thread_key, user_id, agent_profile) "
                "VALUES (:tenant_key, :session_id, 'chat', :thread_key, "
                ":principal_id, 'default')"
            ),
            {
                "tenant_key": tenant_key,
                "session_id": session_id,
                "thread_key": f"thread-{session_id}",
                "principal_id": principal_id,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO research_tasks "
                "(tenant_key, task_id, session_id, ingress_event_key, task_kind, state, "
                "max_retries, deadline_at) VALUES "
                "(:tenant_key, :task_id, :session_id, :event_key, "
                "'deep_research', :state, 2, :deadline_at)"
            ),
            {
                "tenant_key": tenant_key,
                "task_id": task_id,
                "session_id": session_id,
                "event_key": f"event-{task_id}",
                "state": state,
                "deadline_at": NOW + timedelta(hours=1),
            },
        )
    return task_id


def _repository(engine: AsyncEngine) -> WorkItemRepository:
    session_factory = create_session_factory(engine)
    return WorkItemRepository(session_factory, AuditService(session_factory))


async def _seed_publishable_evidence(
    engine: AsyncEngine,
    *,
    tenant_key: str,
    task_id: UUID,
) -> None:
    model_run_id = uuid4()
    source_id = uuid4()
    revision_id = uuid4()
    chunk_id = uuid4()
    claim_id = uuid4()
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO model_runs "
                "(tenant_key, model_run_id, request_id, task_id, provider, model_name, "
                "status, prompt_template_version, input_hash, started_at) "
                "VALUES (:tenant_key, :model_run_id, :request_id, :task_id, "
                "'fixture', 'fixture', 'running', 'v1', :input_hash, :now)"
            ),
            {
                "tenant_key": tenant_key,
                "model_run_id": model_run_id,
                "request_id": uuid4(),
                "task_id": task_id,
                "input_hash": "a" * 64,
                "now": NOW,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO sources "
                "(tenant_key, source_id, connector_name, external_id, source_locator, "
                "source_tier, status) VALUES "
                "(:tenant_key, :source_id, 'fixture', :external_id, :locator, 'T1', 'active')"
            ),
            {
                "tenant_key": tenant_key,
                "source_id": source_id,
                "external_id": f"source-{source_id}",
                "locator": f"https://example.test/{source_id}",
            },
        )
        await connection.execute(
            text(
                "INSERT INTO source_revisions "
                "(tenant_key, source_revision_id, source_id, revision_fingerprint, "
                "source_hash, captured_at, status, media_type) VALUES "
                "(:tenant_key, :revision_id, :source_id, :fingerprint, :source_hash, "
                ":now, 'active', 'text/html')"
            ),
            {
                "tenant_key": tenant_key,
                "revision_id": revision_id,
                "source_id": source_id,
                "fingerprint": "b" * 64,
                "source_hash": "c" * 64,
                "now": NOW,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO chunks "
                "(tenant_key, chunk_id, source_revision_id, status, locator, spans, "
                "locator_hash, content_hash, content_text, untrusted_content) VALUES "
                "(:tenant_key, :chunk_id, :revision_id, 'active', "
                "CAST(:locator AS jsonb), CAST(:spans AS jsonb), :locator_hash, "
                ":content_hash, 'Verified evidence.', true)"
            ),
            {
                "tenant_key": tenant_key,
                "chunk_id": chunk_id,
                "revision_id": revision_id,
                "locator": '{"paragraph":1}',
                "spans": '[{"span_kind":"web","selector":"p:nth-child(1)"}]',
                "locator_hash": "d" * 64,
                "content_hash": "e" * 64,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO claims "
                "(tenant_key, claim_id, task_id, claim_type, statement, confidence_level, "
                "validation_state, created_by_worker, model_run_id) VALUES "
                "(:tenant_key, :claim_id, :task_id, 'fact', 'Verified claim.', 'high', "
                "'supported', 'fixture', :model_run_id)"
            ),
            {
                "tenant_key": tenant_key,
                "claim_id": claim_id,
                "task_id": task_id,
                "model_run_id": model_run_id,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO claim_evidence "
                "(tenant_key, claim_evidence_id, claim_id, chunk_id, relation, "
                "root_source_id, entailment_verified, evidence_valid) VALUES "
                "(:tenant_key, :claim_evidence_id, :claim_id, :chunk_id, 'supports', "
                ":source_id, true, true)"
            ),
            {
                "tenant_key": tenant_key,
                "claim_evidence_id": uuid4(),
                "claim_id": claim_id,
                "chunk_id": chunk_id,
                "source_id": source_id,
            },
        )


async def _exercise_identity_and_lease_fencing() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-fence-{uuid4()}"
    other_tenant = f"work-fence-{uuid4()}"
    try:
        async with engine.connect() as connection:
            database_now = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(database_now, datetime)
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            deadline_at=database_now + timedelta(hours=1),
        )
        other_task_id = await _seed_task(
            engine,
            tenant_key=other_tenant,
            deadline_at=database_now + timedelta(hours=1),
        )
        repository = _repository(engine)
        work_item_id = uuid4()
        item = await repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_id=work_item_id,
            work_item_key="query:one",
            work_kind="source_query",
            payload_hash="1" * 64,
            max_attempts=2,
            now=database_now,
            dispatch=True,
        )
        duplicate = await repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="query:one",
            work_kind="source_query",
            payload_hash="1" * 64,
            max_attempts=2,
            now=database_now,
            dispatch=False,
        )
        assert duplicate.work_item_id == item.work_item_id
        with pytest.raises(WorkItemIdentityConflict):
            await repository.create_once(
                tenant_key=tenant_key,
                task_id=task_id,
                work_item_key="query:one",
                work_kind="source_query",
                payload_hash="2" * 64,
                max_attempts=2,
                now=database_now,
                dispatch=False,
            )

        with pytest.raises(DBAPIError):
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "INSERT INTO research_work_items "
                        "(tenant_key, task_id, work_item_id, work_item_key, work_kind, "
                        "payload_hash, max_attempts) VALUES "
                        "(:tenant_key, :task_id, :work_item_id, 'other', 'source_query', "
                        ":payload_hash, 2)"
                    ),
                    {
                        "tenant_key": other_tenant,
                        "task_id": other_task_id,
                        "work_item_id": work_item_id,
                        "payload_hash": "3" * 64,
                    },
                )

        stage_run_id = uuid4()
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO task_stage_runs "
                    "(tenant_key, stage_run_id, task_id, stage_name, stage_revision, state) "
                    "VALUES (:tenant_key, :stage_run_id, :task_id, "
                    "'dispatch_subquestions', 1, 'pending')"
                ),
                {
                    "tenant_key": tenant_key,
                    "stage_run_id": stage_run_id,
                    "task_id": task_id,
                },
            )
        with pytest.raises(DBAPIError):
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "INSERT INTO task_stage_runs "
                        "(tenant_key, stage_run_id, task_id, stage_name, stage_revision, state) "
                        "VALUES (:tenant_key, :stage_run_id, :task_id, "
                        "'dispatch_subquestions', 1, 'pending')"
                    ),
                    {
                        "tenant_key": other_tenant,
                        "stage_run_id": stage_run_id,
                        "task_id": other_task_id,
                    },
                )

        duplicate_claims = await asyncio.gather(
            *(
                repository.claim(
                    work_item_id=work_item_id,
                    worker_id="same-worker-id",
                    now=database_now,
                    lease_duration=timedelta(minutes=10),
                )
                for _ in range(2)
            )
        )
        acquired = [claim for claim in duplicate_claims if claim.acquired]
        busy = [
            claim
            for claim in duplicate_claims
            if claim.status.value == "busy"
        ]
        assert len(acquired) == len(busy) == 1
        first = acquired[0]
        assert first.acquired
        assert first.lease_generation is not None
        heartbeat = await repository.heartbeat(
            first,
            worker_id="same-worker-id",
            now=database_now + timedelta(milliseconds=500),
            lease_duration=timedelta(minutes=10),
        )
        assert heartbeat.lease_expires_at == (
            database_now + timedelta(minutes=10, milliseconds=500)
        )
        live_finished = await repository.succeed(
            first,
            worker_id="same-worker-id",
            result_hash="4" * 64,
            now=database_now + timedelta(seconds=1),
        )
        assert live_finished.state is WorkItemState.SUCCEEDED

        stale_item = await repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="query:stale",
            work_kind="source_query",
            payload_hash="6" * 64,
            max_attempts=2,
            now=database_now - timedelta(minutes=2),
            dispatch=True,
        )
        stale_first = await repository.claim(
            work_item_id=stale_item.work_item_id,
            worker_id="same-worker-id",
            now=database_now - timedelta(minutes=2),
            lease_duration=timedelta(minutes=1),
        )
        assert stale_first.acquired

        recovery = WorkItemRecovery(repository, tenant_key=tenant_key)
        recovered = await recovery.reconcile(
            now=database_now,
            minimum_dispatch_age=timedelta(milliseconds=1),
            limit=10,
        )
        assert recovered.requeued == 1
        second = await repository.claim(
            work_item_id=stale_item.work_item_id,
            worker_id="same-worker-id",
            now=database_now,
            lease_duration=timedelta(minutes=2),
        )
        assert second.acquired
        assert second.attempt == 2
        assert second.lease_generation != stale_first.lease_generation

        with pytest.raises(WorkItemLeaseLost):
            await repository.heartbeat(
                stale_first,
                worker_id="same-worker-id",
                now=database_now + timedelta(milliseconds=100),
                lease_duration=timedelta(minutes=1),
            )
        with pytest.raises(WorkItemLeaseLost):
            await repository.succeed(
                stale_first,
                worker_id="same-worker-id",
                result_hash="7" * 64,
                now=database_now + timedelta(milliseconds=100),
            )
        finished = await repository.succeed(
            second,
            worker_id="same-worker-id",
            result_hash="5" * 64,
            now=database_now + timedelta(seconds=1),
        )
        assert finished.state is WorkItemState.SUCCEEDED
        assert finished.result_hash == "5" * 64
    finally:
        await engine.dispose()


def test_opaque_ids_are_global_and_lease_generation_fences_stale_workers() -> None:
    _migrate()
    asyncio.run(_exercise_identity_and_lease_fencing())


async def _exercise_work_recovery_uses_database_lease_clock() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-database-clock-{uuid4()}"
    try:
        async with engine.connect() as connection:
            database_now = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(database_now, datetime)
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            deadline_at=database_now + timedelta(hours=3),
        )
        repository = _repository(engine)
        live_item = await repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="live",
            work_kind="source_query",
            payload_hash="a" * 64,
            max_attempts=2,
            now=database_now,
            dispatch=True,
        )
        live_claim = await repository.claim(
            work_item_id=live_item.work_item_id,
            worker_id="live-worker",
            now=database_now,
            lease_duration=timedelta(minutes=10),
        )
        assert live_claim.acquired
        async with engine.connect() as connection:
            database_sees_live_lease = await connection.scalar(
                text(
                    "SELECT lease_expires_at > statement_timestamp() "
                    "FROM research_work_items WHERE work_item_id = :work_item_id"
                ),
                {"work_item_id": live_item.work_item_id},
            )
        assert database_sees_live_lease is True

        fake_future = database_now + timedelta(hours=2)
        live_recovery = await WorkItemRecovery(
            repository,
            tenant_key=tenant_key,
        ).reconcile(
            now=fake_future,
            minimum_dispatch_age=timedelta(0),
            limit=10,
        )
        assert live_recovery.requeued == 0
        async with engine.connect() as connection:
            live_state = (
                await connection.execute(
                    text(
                        "SELECT w.state, r.status "
                        "FROM research_work_items w "
                        "JOIN research_worker_runs r "
                        "ON r.tenant_key = w.tenant_key "
                        "AND r.work_item_id = w.work_item_id "
                        "AND r.attempt = w.attempt "
                        "WHERE w.work_item_id = :work_item_id"
                    ),
                    {"work_item_id": live_item.work_item_id},
                )
            ).one()
        assert live_state == ("running", "running")

        expired_item = await repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="expired",
            work_kind="source_query",
            payload_hash="b" * 64,
            max_attempts=2,
            now=database_now - timedelta(minutes=2),
            dispatch=True,
        )
        expired_claim = await repository.claim(
            work_item_id=expired_item.work_item_id,
            worker_id="expired-worker",
            now=database_now - timedelta(minutes=2),
            lease_duration=timedelta(minutes=1),
        )
        assert expired_claim.acquired
        async with engine.connect() as connection:
            database_sees_expired_lease = await connection.scalar(
                text(
                    "SELECT lease_expires_at <= statement_timestamp() "
                    "FROM research_work_items WHERE work_item_id = :work_item_id"
                ),
                {"work_item_id": expired_item.work_item_id},
            )
        assert database_sees_expired_lease is True

        expired_recovery = await WorkItemRecovery(
            repository,
            tenant_key=tenant_key,
        ).reconcile(
            now=database_now,
            minimum_dispatch_age=timedelta(0),
            limit=10,
        )
        assert expired_recovery.requeued == 1
        recovered = await repository.get(expired_item.work_item_id)
        assert recovered.state is WorkItemState.FAILED_RETRYABLE
    finally:
        await engine.dispose()


def test_work_recovery_uses_database_clock_for_lease_liveness() -> None:
    _migrate()
    asyncio.run(_exercise_work_recovery_uses_database_lease_clock())


async def _exercise_work_retry_availability_uses_database_clock() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-retry-database-clock-{uuid4()}"
    try:
        async with engine.connect() as connection:
            database_now = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(database_now, datetime)
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            deadline_at=database_now + timedelta(hours=3),
        )
        repository = _repository(engine)
        item = await repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="retry-clock",
            work_kind="source_query",
            payload_hash="c" * 64,
            max_attempts=2,
            now=database_now,
            dispatch=True,
        )
        claim = await repository.claim(
            work_item_id=item.work_item_id,
            worker_id="retry-clock-worker",
            now=database_now,
            lease_duration=timedelta(minutes=5),
        )
        assert claim.acquired
        failed = await repository.fail(
            claim,
            worker_id="retry-clock-worker",
            now=database_now + timedelta(seconds=1),
            retryable=True,
            retry_delay=timedelta(minutes=10),
            safe_error_code="SOURCE_TEMPORARILY_UNAVAILABLE",
        )
        assert failed.state is WorkItemState.FAILED_RETRYABLE

        fake_future = database_now + timedelta(hours=2)
        candidates = await repository.recovery_candidates(
            now=fake_future,
            minimum_dispatch_age=timedelta(0),
            limit=10,
            tenant_key=tenant_key,
        )
        early_claim = await repository.claim(
            work_item_id=item.work_item_id,
            worker_id="early-retry-worker",
            now=fake_future,
            lease_duration=timedelta(minutes=5),
        )

        assert item.work_item_id not in candidates
        assert early_claim.status is WorkItemClaimStatus.BUSY
    finally:
        await engine.dispose()


def test_work_retry_availability_uses_database_clock() -> None:
    _migrate()
    asyncio.run(_exercise_work_retry_availability_uses_database_clock())


async def _exercise_stage_retry_availability_uses_database_clock() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"stage-retry-database-clock-{uuid4()}"
    try:
        async with engine.connect() as connection:
            database_now = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(database_now, datetime)
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            deadline_at=database_now + timedelta(hours=3),
        )
        session_factory = create_session_factory(engine)
        repository = TaskRepository(
            session_factory,
            AuditService(session_factory),
            stage_retry_delay=lambda _attempt: timedelta(minutes=10),
        )
        await repository.enqueue_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=TaskStage.COLLECT_SOURCES,
            stage_revision=1,
            now=database_now,
        )
        claim = await repository.claim_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=TaskStage.COLLECT_SOURCES,
            stage_revision=1,
            worker_id="stage-retry-clock-worker",
            now=database_now,
            lease_expires_at=database_now + timedelta(minutes=5),
        )
        assert claim.status is StageClaimStatus.ACQUIRED
        await repository.fail_stage(
            claim=claim,
            worker_id="stage-retry-clock-worker",
            now=database_now + timedelta(seconds=1),
            retryable=True,
            safe_error_code="SOURCE_TEMPORARILY_UNAVAILABLE",
        )

        fake_future = database_now + timedelta(hours=2)
        early_claim = await repository.claim_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=TaskStage.COLLECT_SOURCES,
            stage_revision=1,
            worker_id="early-stage-retry-worker",
            now=fake_future,
            lease_expires_at=fake_future + timedelta(minutes=5),
        )

        assert early_claim.status is StageClaimStatus.BUSY
    finally:
        await engine.dispose()


def test_stage_retry_availability_uses_database_clock() -> None:
    _migrate()
    asyncio.run(_exercise_stage_retry_availability_uses_database_clock())


async def _exercise_commit_replay_and_cancellation() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-replay-{uuid4()}"
    try:
        async with engine.connect() as connection:
            base = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(base, datetime)
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            deadline_at=base + timedelta(hours=1),
        )
        repository = _repository(engine)
        next_item = await repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="next",
            work_kind="normalize",
            payload_hash="6" * 64,
            max_attempts=2,
            now=base,
            dispatch=False,
        )
        item = await repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="current",
            work_kind="source_query",
            payload_hash="7" * 64,
            max_attempts=2,
            now=base,
            dispatch=True,
        )
        calls = 0

        async def execute(_claim: object) -> dict[str, str]:
            nonlocal calls
            calls += 1
            return {"durable_output_id": "output-1"}

        runner = WorkItemRunner(
            repository,
            lease_duration=timedelta(minutes=1),
            clock=lambda: base,
        )
        first = await runner.run(
            work_item_id=item.work_item_id,
            worker_id="worker-before-ack-loss",
            now=base,
            execute=execute,
            next_work_item_id=next_item.work_item_id,
        )
        redelivery = await runner.run(
            work_item_id=item.work_item_id,
            worker_id="worker-redelivery",
            now=base + timedelta(seconds=1),
            execute=execute,
            next_work_item_id=next_item.work_item_id,
        )
        assert first.outcome is WorkItemRunOutcome.EXECUTED
        assert redelivery.outcome is WorkItemRunOutcome.DUPLICATE
        assert first.result_hash == redelivery.result_hash
        assert calls == 1

        async with engine.begin() as connection:
            rows = (
                await connection.execute(
                    text(
                        "SELECT outbox_event_id, idempotency_key FROM outbox_events "
                        "WHERE tenant_key = :tenant_key "
                        "AND event_type = 'research.work_item.dispatch' "
                        "AND aggregate_id = :aggregate_id"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "aggregate_id": str(next_item.work_item_id),
                    },
                )
            ).all()
            assert len(rows) == 1
            outbox_id = rows[0].outbox_event_id
            await connection.execute(
                text(
                    "UPDATE outbox_events SET "
                    "published_at = statement_timestamp() - INTERVAL '5 seconds', "
                    "publish_attempts = 1 WHERE tenant_key = :tenant_key "
                    "AND outbox_event_id = :outbox_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "outbox_id": outbox_id,
                },
            )
            replay_at = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(replay_at, datetime)

        replay = await WorkItemRecovery(repository, tenant_key=tenant_key).reconcile(
            now=replay_at,
            minimum_dispatch_age=timedelta(seconds=1),
            limit=10,
        )
        assert replay.requeued == 1
        async with engine.connect() as connection:
            replayed = (
                await connection.execute(
                    text(
                        "SELECT outbox_event_id, published_at FROM outbox_events "
                        "WHERE tenant_key = :tenant_key AND outbox_event_id = :outbox_id"
                    ),
                    {"tenant_key": tenant_key, "outbox_id": outbox_id},
                )
            ).one()
        assert replayed == (outbox_id, None)

        cancel_task_id = await _seed_task(
            engine,
            tenant_key=f"work-cancel-{uuid4()}",
            deadline_at=base + timedelta(hours=1),
        )
        async with engine.connect() as connection:
            cancel_tenant = await connection.scalar(
                text(
                    "SELECT tenant_key FROM research_tasks WHERE task_id = :task_id"
                ),
                {"task_id": cancel_task_id},
            )
        assert isinstance(cancel_tenant, str)
        cancel_repository = _repository(engine)
        running = await cancel_repository.create_once(
            tenant_key=cancel_tenant,
            task_id=cancel_task_id,
            work_item_key="running",
            work_kind="source_query",
            payload_hash="8" * 64,
            max_attempts=2,
            now=base,
            dispatch=True,
        )
        queued = await cancel_repository.create_once(
            tenant_key=cancel_tenant,
            task_id=cancel_task_id,
            work_item_key="queued",
            work_kind="normalize",
            payload_hash="9" * 64,
            max_attempts=2,
            now=base,
            dispatch=False,
        )
        claim = await cancel_repository.claim(
            work_item_id=running.work_item_id,
            worker_id="atomic-worker",
            now=base,
            lease_duration=timedelta(minutes=1),
        )
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE research_tasks SET cancel_requested_at = :now, "
                    "row_version = row_version + 1 WHERE tenant_key = :tenant_key "
                    "AND task_id = :task_id"
                ),
                {
                    "tenant_key": cancel_tenant,
                    "task_id": cancel_task_id,
                    "now": base + timedelta(seconds=1),
                },
            )
        cancelled = await WorkItemRecovery(
            cancel_repository,
            tenant_key=cancel_tenant,
        ).reconcile(
            now=base + timedelta(seconds=2),
            minimum_dispatch_age=timedelta(milliseconds=1),
            limit=10,
        )
        assert cancelled.skipped_cancelled == 1
        await cancel_repository.succeed(
            claim,
            worker_id="atomic-worker",
            result_hash="a" * 64,
            now=base + timedelta(seconds=3),
            next_work_item_id=queued.work_item_id,
        )
        async with engine.connect() as connection:
            states = (
                await connection.execute(
                    text(
                        "SELECT work_item_key, state FROM research_work_items "
                        "WHERE tenant_key = :tenant_key ORDER BY work_item_key"
                    ),
                    {"tenant_key": cancel_tenant},
                )
            ).all()
            task_state = await connection.scalar(
                text(
                    "SELECT state FROM research_tasks WHERE tenant_key = :tenant_key "
                    "AND task_id = :task_id"
                ),
                {"tenant_key": cancel_tenant, "task_id": cancel_task_id},
            )
            dispatch_count = await connection.scalar(
                text(
                        "SELECT count(*) FROM outbox_events WHERE tenant_key = :tenant_key "
                        "AND event_type = 'research.work_item.dispatch' "
                        "AND aggregate_id = :queued_work_item_id"
                    ),
                    {
                        "tenant_key": cancel_tenant,
                        "queued_work_item_id": str(queued.work_item_id),
                    },
            )
        assert states == [("queued", "skipped_cancelled"), ("running", "succeeded")]
        assert task_state == "CANCELLED"
        assert dispatch_count == 0
    finally:
        await engine.dispose()


def test_commit_before_ack_is_idempotent_and_cancel_stops_new_dispatch() -> None:
    _migrate()
    asyncio.run(_exercise_commit_replay_and_cancellation())


async def _exercise_atomic_durable_output() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-atomic-{uuid4()}"
    try:
        async with engine.connect() as connection:
            base = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(base, datetime)
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            deadline_at=base + timedelta(hours=1),
        )
        repository = _repository(engine)
        next_item = await repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="atomic-next",
            work_kind="normalize",
            payload_hash="d" * 64,
            max_attempts=2,
            now=base,
            dispatch=False,
        )
        item = await repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="atomic-current",
            work_kind="source_query",
            payload_hash="e" * 64,
            max_attempts=2,
            now=base,
            dispatch=True,
        )
        calls = 0

        async def execute(_claim: object) -> dict[str, str]:
            nonlocal calls
            calls += 1
            return {"output": "atomic"}

        async def write_output(session: AsyncSession) -> None:
            await session.execute(
                text(
                    "INSERT INTO session_decisions "
                    "(tenant_key, decision_id, session_id, decision_key, decision_value) "
                    "SELECT t.tenant_key, :decision_id, t.session_id, 'task3-output', "
                    "CAST(:value AS jsonb) FROM research_tasks t "
                    "WHERE t.tenant_key = :tenant_key AND t.task_id = :task_id"
                ),
                {
                    "decision_id": uuid4(),
                    "value": '{"durable":true}',
                    "tenant_key": tenant_key,
                    "task_id": task_id,
                },
            )

        async def write_then_crash(session: AsyncSession) -> None:
            await write_output(session)
            raise RuntimeError("failpoint-before-commit")

        runner = WorkItemRunner(
            repository,
            lease_duration=timedelta(seconds=1),
            clock=lambda: base,
        )
        with pytest.raises(RuntimeError, match="failpoint-before-commit"):
            await runner.run(
                work_item_id=item.work_item_id,
                worker_id="worker-crash-before-commit",
                now=base,
                execute=execute,
                next_work_item_id=next_item.work_item_id,
                persist_output=write_then_crash,
            )

        async with engine.connect() as connection:
            before_recovery = (
                await connection.execute(
                    text(
                        "SELECT w.state, count(d.decision_id) "
                        "FROM research_work_items w "
                        "LEFT JOIN research_tasks t ON t.tenant_key = w.tenant_key "
                        "AND t.task_id = w.task_id "
                        "LEFT JOIN session_decisions d ON d.tenant_key = t.tenant_key "
                        "AND d.session_id = t.session_id "
                        "AND d.decision_key = 'task3-output' "
                        "WHERE w.tenant_key = :tenant_key "
                        "AND w.work_item_id = :work_item_id GROUP BY w.state"
                    ),
                    {"tenant_key": tenant_key, "work_item_id": item.work_item_id},
                )
            ).one()
        assert before_recovery == ("running", 0)

        wait_deadline = time.monotonic() + 2
        while True:
            async with engine.connect() as connection:
                clock_row = (
                    await connection.execute(
                        text(
                            "SELECT statement_timestamp(), "
                            "lease_expires_at <= statement_timestamp() "
                            "FROM research_work_items "
                            "WHERE work_item_id = :work_item_id"
                        ),
                        {"work_item_id": item.work_item_id},
                    )
                ).one()
            recovery_now = clock_row[0]
            if clock_row[1] is True:
                break
            if time.monotonic() >= wait_deadline:
                raise AssertionError("work item lease did not physically expire")
            await asyncio.sleep(0.02)
        assert isinstance(recovery_now, datetime)

        recovered = await WorkItemRecovery(
            repository,
            tenant_key=tenant_key,
        ).reconcile(
            now=recovery_now,
            minimum_dispatch_age=timedelta(milliseconds=1),
            limit=10,
        )
        assert recovered.requeued == 1
        completed = await runner.run(
            work_item_id=item.work_item_id,
            worker_id="worker-after-recovery",
            now=recovery_now,
            execute=execute,
            next_work_item_id=next_item.work_item_id,
            persist_output=write_output,
        )
        assert completed.outcome is WorkItemRunOutcome.EXECUTED
        redelivery = await runner.run(
            work_item_id=item.work_item_id,
            worker_id="worker-after-commit-before-ack",
            now=recovery_now + timedelta(seconds=1),
            execute=execute,
            next_work_item_id=next_item.work_item_id,
            persist_output=write_output,
        )
        assert redelivery.outcome is WorkItemRunOutcome.DUPLICATE
        assert calls == 2

        async with engine.connect() as connection:
            durable_count = await connection.scalar(
                text(
                    "SELECT count(*) FROM session_decisions d "
                    "JOIN research_tasks t ON t.tenant_key = d.tenant_key "
                    "AND t.session_id = d.session_id "
                    "WHERE t.tenant_key = :tenant_key AND t.task_id = :task_id "
                    "AND d.decision_key = 'task3-output'"
                ),
                {"tenant_key": tenant_key, "task_id": task_id},
            )
            dispatch_count = await connection.scalar(
                text(
                    "SELECT count(*) FROM outbox_events "
                    "WHERE tenant_key = :tenant_key "
                    "AND event_type = 'research.work_item.dispatch' "
                    "AND aggregate_id = :next_item_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "next_item_id": str(next_item.work_item_id),
                },
            )
        assert durable_count == 1
        assert dispatch_count == 1
    finally:
        await engine.dispose()


def test_durable_output_finish_and_next_outbox_share_one_transaction() -> None:
    _migrate()
    asyncio.run(_exercise_atomic_durable_output())


async def _seed_formal_work_executor() -> tuple[str, UUID, UUID, UUID]:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-formal-{uuid4()}"
    try:
        task_id = await _seed_task(engine, tenant_key=tenant_key)
        repository = _repository(engine)
        next_item = await repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="formal-next",
            work_kind="normalize",
            payload_hash="4" * 64,
            max_attempts=2,
            now=datetime.now(UTC),
            dispatch=False,
        )
        current = await repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="formal-current",
            work_kind="source_query",
            payload_hash="5" * 64,
            max_attempts=2,
            now=datetime.now(UTC),
            dispatch=True,
        )
        return tenant_key, task_id, current.work_item_id, next_item.work_item_id
    finally:
        await engine.dispose()


async def _formal_output_count(tenant_key: str, task_id: UUID) -> tuple[int, int]:
    engine = create_async_engine(_test_database_url())
    try:
        async with engine.connect() as connection:
            output_count = await connection.scalar(
                text(
                    "SELECT count(*) FROM session_decisions d "
                    "JOIN research_tasks t ON t.tenant_key = d.tenant_key "
                    "AND t.session_id = d.session_id "
                    "WHERE t.tenant_key = :tenant_key AND t.task_id = :task_id "
                    "AND d.decision_key = 'formal-adapter-output'"
                ),
                {"tenant_key": tenant_key, "task_id": task_id},
            )
            dispatch_count = await connection.scalar(
                text(
                    "SELECT count(*) FROM outbox_events o "
                    "JOIN research_work_items w ON w.tenant_key = o.tenant_key "
                    "AND o.aggregate_id = CAST(w.work_item_id AS text) "
                    "WHERE w.tenant_key = :tenant_key AND w.task_id = :task_id "
                    "AND w.work_item_key = 'formal-next' "
                    "AND o.event_type = 'research.work_item.dispatch'"
                ),
                {"tenant_key": tenant_key, "task_id": task_id},
            )
        return int(output_count or 0), int(dispatch_count or 0)
    finally:
        await engine.dispose()


def test_formal_work_executor_commits_output_finish_and_next_dispatch_once() -> None:
    _migrate()
    tenant_key, task_id, work_item_id, next_work_item_id = asyncio.run(
        _seed_formal_work_executor()
    )
    prepared_calls = 0

    async def execute(_claim: object, _trace: object) -> PreparedWorkItemResult:
        nonlocal prepared_calls
        prepared_calls += 1

        async def persist(session: AsyncSession) -> None:
            await session.execute(
                text(
                    "INSERT INTO session_decisions "
                    "(tenant_key, decision_id, session_id, decision_key, decision_value) "
                    "SELECT t.tenant_key, :decision_id, t.session_id, "
                    "'formal-adapter-output', CAST(:value AS jsonb) "
                    "FROM research_tasks t WHERE t.tenant_key = :tenant_key "
                    "AND t.task_id = :task_id"
                ),
                {
                    "decision_id": uuid4(),
                    "value": '{"durable":true}',
                    "tenant_key": tenant_key,
                    "task_id": task_id,
                },
            )

        return PreparedWorkItemResult(
            value={"formal": "output"},
            persist_output=persist,
            next_work_item_id=next_work_item_id,
        )

    formal_executor = PostgresWorkItemTaskExecutor(
        postgres_work_item_runner_scope(
            database_url=_test_database_url(),
            lease_duration=timedelta(seconds=10),
        ),
        WorkItemExecutorRegistry({"source_query": execute}),
    )
    trace = extract_trace_headers({})
    first = asyncio.run(formal_executor(work_item_id, "formal-worker-1", trace))
    redelivery = asyncio.run(formal_executor(work_item_id, "formal-worker-2", trace))

    assert first.outcome is WorkItemRunOutcome.EXECUTED
    assert redelivery.outcome is WorkItemRunOutcome.DUPLICATE
    assert prepared_calls == 1
    assert asyncio.run(_formal_output_count(tenant_key, task_id)) == (1, 1)


async def _exercise_retry_rearms_published_outbox() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-rearm-{uuid4()}"
    try:
        async with engine.connect() as connection:
            base = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(base, datetime)
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            deadline_at=base + timedelta(hours=1),
        )
        repository = _repository(engine)
        item = await repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="rearm",
            work_kind="source_query",
            payload_hash="6" * 64,
            max_attempts=2,
            now=base,
            dispatch=True,
        )
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE outbox_events SET published_at = :now, publish_attempts = 1 "
                    "WHERE tenant_key = :tenant_key "
                    "AND aggregate_id = :work_item_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "work_item_id": str(item.work_item_id),
                    "now": base,
                },
            )

        async def retryable(_claim: object) -> object:
            raise RetryableWorkItemError("TRANSIENT_SOURCE_FAILURE")

        result = await WorkItemRunner(
            repository,
            lease_duration=timedelta(minutes=1),
            retry_delay=lambda _attempt: timedelta(0),
            clock=lambda: base,
        ).run(
            work_item_id=item.work_item_id,
            worker_id="retry-worker",
            now=base,
            execute=retryable,
        )
        assert result.outcome is WorkItemRunOutcome.RETRYABLE_FAILURE
        async with engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT w.state, o.published_at, o.available_at "
                        "FROM research_work_items w JOIN outbox_events o "
                        "ON o.tenant_key = w.tenant_key "
                        "AND o.aggregate_id = CAST(w.work_item_id AS text) "
                        "WHERE w.tenant_key = :tenant_key "
                        "AND w.work_item_id = :work_item_id"
                    ),
                    {"tenant_key": tenant_key, "work_item_id": item.work_item_id},
                )
            ).one()
        assert row == ("failed_retryable", None, base)
        retry_claim = await repository.claim(
            work_item_id=item.work_item_id,
            worker_id="retry-worker-2",
            now=base + timedelta(milliseconds=1),
            lease_duration=timedelta(minutes=1),
        )
        assert retry_claim.acquired
        assert retry_claim.attempt == 2
    finally:
        await engine.dispose()


def test_retryable_failure_rearms_the_published_logical_outbox() -> None:
    _migrate()
    asyncio.run(_exercise_retry_rearms_published_outbox())


async def _exercise_multi_item_terminal_routing() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-multi-{uuid4()}"
    try:
        async with engine.connect() as connection:
            base = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(base, datetime)
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            deadline_at=base + timedelta(hours=1),
        )
        repository = _repository(engine)
        first = await repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="first",
            work_kind="source_query",
            payload_hash="7" * 64,
            max_attempts=1,
            now=base,
            dispatch=True,
        )
        second = await repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="second",
            work_kind="source_query",
            payload_hash="8" * 64,
            max_attempts=1,
            now=base,
            dispatch=True,
        )
        third = await repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="third",
            work_kind="normalize",
            payload_hash="9" * 64,
            max_attempts=1,
            now=base,
            dispatch=False,
        )
        second_claim = await repository.claim(
            work_item_id=second.work_item_id,
            worker_id="parallel-second",
            now=base,
            lease_duration=timedelta(minutes=1),
        )

        async def fail(_claim: object) -> object:
            raise RetryableWorkItemError("SOURCE_FAILED")

        failed = await WorkItemRunner(
            repository,
            lease_duration=timedelta(minutes=1),
            clock=lambda: base,
        ).run(
            work_item_id=first.work_item_id,
            worker_id="parallel-first",
            now=base,
            execute=fail,
        )
        assert failed.outcome is WorkItemRunOutcome.FINAL_FAILURE
        async with engine.connect() as connection:
            task_state = await connection.scalar(
                text(
                    "SELECT state FROM research_tasks "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                ),
                {"tenant_key": tenant_key, "task_id": task_id},
            )
        assert task_state == "RUNNING"

        async with engine.connect() as connection:
            second_finish_at = await connection.scalar(
                text("SELECT statement_timestamp()")
            )
        assert isinstance(second_finish_at, datetime)
        await repository.succeed(
            second_claim,
            worker_id="parallel-second",
            result_hash="a" * 64,
            now=second_finish_at,
            next_work_item_id=third.work_item_id,
        )
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE research_work_items "
                    "SET dispatch_ready_at = statement_timestamp() "
                    "WHERE work_item_id = :work_item_id"
                ),
                {"work_item_id": third.work_item_id},
            )
            await connection.execute(
                text(
                    "UPDATE outbox_events "
                    "SET available_at = statement_timestamp() "
                    "WHERE tenant_key = :tenant_key "
                    "AND aggregate_type = 'research_work_item' "
                    "AND aggregate_id = :work_item_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "work_item_id": str(third.work_item_id),
                },
            )
            retry_at = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(retry_at, datetime)
        terminal = await WorkItemRunner(
            repository,
            lease_duration=timedelta(minutes=1),
            clock=lambda: retry_at,
        ).run(
            work_item_id=third.work_item_id,
            worker_id="parallel-third",
            now=retry_at,
            execute=fail,
        )
        assert terminal.outcome is WorkItemRunOutcome.FINAL_FAILURE
        async with engine.connect() as connection:
            final_task_state = await connection.scalar(
                text(
                    "SELECT state FROM research_tasks "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                ),
                {"tenant_key": tenant_key, "task_id": task_id},
            )
        assert final_task_state == "FAILED_FINAL"
    finally:
        await engine.dispose()


def test_one_failed_item_does_not_terminalize_live_siblings() -> None:
    _migrate()
    asyncio.run(_exercise_multi_item_terminal_routing())


async def _seed_formal_stage_executor() -> tuple[str, UUID, UUID, str, UUID]:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-stage-formal-{uuid4()}"
    terminal_tenant = f"work-stage-terminal-{uuid4()}"
    try:
        repository = TaskRepository(
            create_session_factory(engine),
            AuditService(create_session_factory(engine)),
        )
        task_id = await _seed_task(engine, tenant_key=tenant_key)
        stage_run_id = await repository.enqueue_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=TaskStage.DISPATCH_SUBQUESTIONS,
            stage_revision=1,
            now=datetime.now(UTC),
        )
        terminal_task_id = await _seed_task(engine, tenant_key=terminal_tenant)
        terminal_stage_run_id = await repository.enqueue_stage(
            tenant_key=terminal_tenant,
            task_id=terminal_task_id,
            stage_name=TaskStage.DISPATCH_SUBQUESTIONS,
            stage_revision=1,
            now=datetime.now(UTC),
        )
        await repository.transition(
            tenant_key=terminal_tenant,
            task_id=terminal_task_id,
            expected_row_version=1,
            target_state=TaskState.FAILED_FINAL,
            now=datetime.now(UTC),
            retry_delay=timedelta(0),
        )
        async with engine.connect() as connection:
            correlation_id = await connection.scalar(
                text(
                    "SELECT correlation_id FROM research_tasks "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                ),
                {"tenant_key": tenant_key, "task_id": task_id},
            )
        assert isinstance(correlation_id, UUID)
        return (
            tenant_key,
            stage_run_id,
            correlation_id,
            terminal_tenant,
            terminal_stage_run_id,
        )
    finally:
        await engine.dispose()


def test_formal_stage_executor_resolves_opaque_id_and_blocks_terminal_task() -> None:
    _migrate()
    (
        tenant_key,
        stage_run_id,
        canonical_correlation_id,
        terminal_tenant,
        terminal_stage_run_id,
    ) = asyncio.run(_seed_formal_stage_executor())
    calls = 0
    seen_correlations: list[UUID] = []

    async def execute(
        _dispatch: object,
        trace_headers: TraceHeaders,
    ) -> PreparedStageResult:
        nonlocal calls
        calls += 1
        seen_correlations.append(trace_headers.correlation_id)

        async def persist(_session: AsyncSession) -> None:
            return None

        return PreparedStageResult(
            value={"persisted": True},
            persist_output=persist,
        )

    formal_executor = PostgresStageTaskExecutor(
        postgres_stage_runtime_scope(
            database_url=_test_database_url(),
            lease_duration=timedelta(seconds=10),
        ),
        StageExecutorRegistry({TaskStage.DISPATCH_SUBQUESTIONS: execute}),
    )
    trace = extract_trace_headers(
        {"x-gtm-correlation-id": str(uuid4())}
    )
    first = asyncio.run(formal_executor(stage_run_id, "stage-worker-1", trace))
    redelivery = asyncio.run(formal_executor(stage_run_id, "stage-worker-2", trace))
    blocked = asyncio.run(
        formal_executor(terminal_stage_run_id, "stage-worker-terminal", trace)
    )

    assert first.outcome is StageRunOutcome.EXECUTED
    assert redelivery.outcome is StageRunOutcome.DUPLICATE
    assert blocked.outcome is StageRunOutcome.FINAL_FAILURE
    assert calls == 1
    assert seen_correlations == [canonical_correlation_id]
    with pytest.raises(ResourceNotFound):
        asyncio.run(formal_executor(uuid4(), "stage-worker-unknown", trace))

    async def stage_states() -> tuple[str, str]:
        engine = create_async_engine(_test_database_url())
        try:
            async with engine.connect() as connection:
                first_state = await connection.scalar(
                    text(
                        "SELECT state FROM task_stage_runs "
                        "WHERE tenant_key = :tenant_key AND stage_run_id = :stage_run_id"
                    ),
                    {"tenant_key": tenant_key, "stage_run_id": stage_run_id},
                )
                blocked_state = await connection.scalar(
                    text(
                        "SELECT state FROM task_stage_runs "
                        "WHERE tenant_key = :tenant_key AND stage_run_id = :stage_run_id"
                    ),
                    {
                        "tenant_key": terminal_tenant,
                        "stage_run_id": terminal_stage_run_id,
                    },
                )
            return str(first_state), str(blocked_state)
        finally:
            await engine.dispose()

    assert asyncio.run(stage_states()) == ("succeeded", "failed")


async def _exercise_stale_stage_writer_fence(
    *,
    stale_result_hash: str,
    expect_conflict: bool,
) -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-stage-stale-writer-{uuid4()}"
    physical_now = datetime.now(UTC)
    first_claimed_at = physical_now - timedelta(minutes=2)
    first_lease_expires_at = physical_now - timedelta(minutes=1)
    second_claimed_at = physical_now - timedelta(seconds=30)
    second_lease_expires_at = physical_now + timedelta(minutes=5)
    winning_result_hash = "a" * 64
    try:
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            deadline_at=physical_now + timedelta(hours=1),
        )
        session_factory = create_session_factory(engine)
        repository = TaskRepository(session_factory, AuditService(session_factory))
        await repository.enqueue_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=TaskStage.COLLECT_SOURCES,
            stage_revision=1,
            now=first_claimed_at,
        )
        first_claim = await repository.claim_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=TaskStage.COLLECT_SOURCES,
            stage_revision=1,
            worker_id="stale-stage-worker",
            now=first_claimed_at,
            lease_expires_at=first_lease_expires_at,
        )
        second_claim = await repository.claim_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=TaskStage.COLLECT_SOURCES,
            stage_revision=1,
            worker_id="winning-stage-worker",
            now=second_claimed_at,
            lease_expires_at=second_lease_expires_at,
        )
        assert first_claim.status.value == "acquired"
        assert second_claim.status.value == "acquired"
        assert (first_claim.attempt, second_claim.attempt) == (1, 2)
        assert first_claim.lease_generation != second_claim.lease_generation

        winning_writer_calls = 0

        async def persist_winning_output(session: AsyncSession) -> None:
            nonlocal winning_writer_calls
            winning_writer_calls += 1
            await session.execute(
                text(
                    "INSERT INTO session_decisions "
                    "(tenant_key, decision_id, session_id, decision_key, decision_value) "
                    "SELECT t.tenant_key, :decision_id, t.session_id, "
                    "'stage-writer-winner', CAST(:value AS jsonb) "
                    "FROM research_tasks t "
                    "WHERE t.tenant_key = :tenant_key AND t.task_id = :task_id"
                ),
                {
                    "decision_id": uuid4(),
                    "value": '{"attempt":2}',
                    "tenant_key": tenant_key,
                    "task_id": task_id,
                },
            )

        await repository.succeed_stage(
            claim=second_claim,
            worker_id="winning-stage-worker",
            result_hash=winning_result_hash,
            now=physical_now,
            persist_output=persist_winning_output,
            next_stage=None,
            emit_report_intent=False,
        )
        assert winning_writer_calls == 1

        stale_writer_calls = 0

        async def persist_stale_output(session: AsyncSession) -> None:
            nonlocal stale_writer_calls
            stale_writer_calls += 1
            await session.execute(
                text(
                    "INSERT INTO session_decisions "
                    "(tenant_key, decision_id, session_id, decision_key, decision_value) "
                    "SELECT t.tenant_key, :decision_id, t.session_id, "
                    "'stage-writer-stale', CAST(:value AS jsonb) "
                    "FROM research_tasks t "
                    "WHERE t.tenant_key = :tenant_key AND t.task_id = :task_id"
                ),
                {
                    "decision_id": uuid4(),
                    "value": '{"attempt":1}',
                    "tenant_key": tenant_key,
                    "task_id": task_id,
                },
            )

        stale_completion = repository.succeed_stage(
            claim=first_claim,
            worker_id="stale-stage-worker",
            result_hash=stale_result_hash,
            now=physical_now + timedelta(milliseconds=1),
            persist_output=persist_stale_output,
            next_stage=None,
            emit_report_intent=False,
        )
        if expect_conflict:
            with pytest.raises(InvalidTransition):
                await stale_completion
        else:
            await stale_completion

        async with engine.connect() as connection:
            markers = list(
                (
                    await connection.execute(
                        text(
                            "SELECT decision_key FROM session_decisions "
                            "WHERE tenant_key = :tenant_key "
                            "AND decision_key LIKE 'stage-writer-%' "
                            "ORDER BY decision_key"
                        ),
                        {"tenant_key": tenant_key},
                    )
                ).scalars()
            )
            stage = (
                await connection.execute(
                    text(
                        "SELECT state, attempt, result_hash FROM task_stage_runs "
                        "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                        "AND stage_name = 'collect_sources' AND stage_revision = 1"
                    ),
                    {"tenant_key": tenant_key, "task_id": task_id},
                )
            ).one()
        assert markers == ["stage-writer-winner"]
        assert stale_writer_calls == 0
        assert stage == ("succeeded", 2, winning_result_hash)
    finally:
        await engine.dispose()


def test_stale_stage_same_hash_does_not_run_or_commit_writer() -> None:
    _migrate()
    asyncio.run(
        _exercise_stale_stage_writer_fence(
            stale_result_hash="a" * 64,
            expect_conflict=False,
        )
    )


def test_stale_stage_different_hash_conflicts_without_committing_writer() -> None:
    _migrate()
    asyncio.run(
        _exercise_stale_stage_writer_fence(
            stale_result_hash="b" * 64,
            expect_conflict=True,
        )
    )


async def _exercise_stage_writer_failure_rolls_back_success_and_followups() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-stage-writer-rollback-{uuid4()}"
    base = datetime.now(UTC)
    try:
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            deadline_at=base + timedelta(hours=1),
        )
        session_factory = create_session_factory(engine)
        repository = TaskRepository(session_factory, AuditService(session_factory))
        await repository.enqueue_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=TaskStage.COLLECT_SOURCES,
            stage_revision=1,
            now=base,
        )
        claim = await repository.claim_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=TaskStage.COLLECT_SOURCES,
            stage_revision=1,
            worker_id="stage-writer-rollback",
            now=base,
            lease_expires_at=base + timedelta(minutes=5),
        )

        async def persist_then_fail(session: AsyncSession) -> None:
            await session.execute(
                text(
                    "INSERT INTO session_decisions "
                    "(tenant_key, decision_id, session_id, decision_key, decision_value) "
                    "SELECT t.tenant_key, :decision_id, t.session_id, "
                    "'stage-writer-must-rollback', CAST(:value AS jsonb) "
                    "FROM research_tasks t "
                    "WHERE t.tenant_key = :tenant_key AND t.task_id = :task_id"
                ),
                {
                    "decision_id": uuid4(),
                    "value": '{"durable":false}',
                    "tenant_key": tenant_key,
                    "task_id": task_id,
                },
            )
            raise RuntimeError("stage-writer-failpoint")

        with pytest.raises(RuntimeError, match="stage-writer-failpoint"):
            await repository.succeed_stage(
                claim=claim,
                worker_id="stage-writer-rollback",
                result_hash="c" * 64,
                now=base + timedelta(seconds=1),
                persist_output=persist_then_fail,
                next_stage=TaskStage.NORMALIZE_EVIDENCE,
                emit_report_intent=True,
            )

        async with engine.connect() as connection:
            stage = (
                await connection.execute(
                    text(
                        "SELECT state, attempt, result_hash, lease_generation "
                        "FROM task_stage_runs WHERE tenant_key = :tenant_key "
                        "AND task_id = :task_id AND stage_name = 'collect_sources' "
                        "AND stage_revision = 1"
                    ),
                    {"tenant_key": tenant_key, "task_id": task_id},
                )
            ).one()
            marker_count = await connection.scalar(
                text(
                    "SELECT count(*) FROM session_decisions "
                    "WHERE tenant_key = :tenant_key "
                    "AND decision_key = 'stage-writer-must-rollback'"
                ),
                {"tenant_key": tenant_key},
            )
            followup_stage_count = await connection.scalar(
                text(
                    "SELECT count(*) FROM task_stage_runs "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND stage_name = 'normalize_evidence'"
                ),
                {"tenant_key": tenant_key, "task_id": task_id},
            )
            report_intent_count = await connection.scalar(
                text(
                    "SELECT count(*) FROM outbox_events "
                    "WHERE tenant_key = :tenant_key "
                    "AND aggregate_type = 'research_task' "
                    "AND aggregate_id = :task_id "
                    "AND event_type = 'report.requested'"
                ),
                {"tenant_key": tenant_key, "task_id": str(task_id)},
            )
        assert stage == ("running", 1, None, claim.lease_generation)
        assert marker_count == 0
        assert followup_stage_count == 0
        assert report_intent_count == 0
    finally:
        await engine.dispose()


def test_stage_writer_failure_rolls_back_success_and_followup_dispatches() -> None:
    _migrate()
    asyncio.run(_exercise_stage_writer_failure_rolls_back_success_and_followups())


async def _exercise_stage_dispatch_identity_guards() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-stage-dispatch-identity-{uuid4()}"
    base = datetime.now(UTC)
    try:
        task_id = await _seed_task(engine, tenant_key=tenant_key)
        session_factory = create_session_factory(engine)
        repository = TaskRepository(session_factory, AuditService(session_factory))

        first_stage_run_id = await repository.enqueue_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=TaskStage.DISPATCH_SUBQUESTIONS,
            stage_revision=1,
            now=base,
        )
        duplicate_stage_run_id = await repository.enqueue_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=TaskStage.DISPATCH_SUBQUESTIONS,
            stage_revision=1,
            now=base + timedelta(milliseconds=1),
        )
        assert duplicate_stage_run_id == first_stage_run_id

        async with engine.connect() as connection:
            task_correlation_id = await connection.scalar(
                text(
                    "SELECT correlation_id FROM research_tasks "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                ),
                {"tenant_key": tenant_key, "task_id": task_id},
            )
            dispatch_rows = (
                await connection.execute(
                    text(
                        "SELECT outbox_event_id, correlation_id, idempotency_key "
                        "FROM outbox_events WHERE tenant_key = :tenant_key "
                        "AND aggregate_type = 'task_stage_run' "
                        "AND aggregate_id = :stage_run_id "
                        "AND event_type = 'task.stage.dispatch'"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "stage_run_id": str(first_stage_run_id),
                    },
                )
            ).all()
        assert len(dispatch_rows) == 1
        assert dispatch_rows[0].correlation_id == task_correlation_id
        assert dispatch_rows[0].idempotency_key == (
            f"task.stage.dispatch:{first_stage_run_id}"
        )

        with pytest.raises(DBAPIError) as stage_duplicate_error:
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "INSERT INTO outbox_events "
                        "(tenant_key, outbox_event_id, correlation_id, aggregate_type, "
                        "aggregate_id, event_type, idempotency_key, payload, available_at) "
                        "VALUES (:tenant_key, :outbox_event_id, :correlation_id, "
                        "'task_stage_run', :stage_run_id, 'task.stage.dispatch', "
                        ":idempotency_key, CAST('{}' AS jsonb), :available_at)"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "outbox_event_id": uuid4(),
                        "correlation_id": task_correlation_id,
                        "stage_run_id": str(first_stage_run_id),
                        "idempotency_key": f"caller-owned:{uuid4()}",
                        "available_at": base,
                    },
                )
        assert _postgres_error_identity(stage_duplicate_error.value) == (
            "23505",
            "uq_outbox_logical_runtime_dispatch",
        )

        async with engine.connect() as connection:
            persisted_dispatches = await connection.scalar(
                text(
                    "SELECT count(*) FROM outbox_events "
                    "WHERE tenant_key = :tenant_key "
                    "AND aggregate_type = 'task_stage_run' "
                    "AND aggregate_id = :stage_run_id "
                    "AND event_type = 'task.stage.dispatch'"
                ),
                {
                    "tenant_key": tenant_key,
                    "stage_run_id": str(first_stage_run_id),
                },
            )
        assert persisted_dispatches == 1

        work_item = await _repository(engine).create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="logical-dispatch-identity",
            work_kind="source_query",
            payload_hash="4" * 64,
            max_attempts=2,
            now=base,
            dispatch=True,
        )
        with pytest.raises(DBAPIError) as work_duplicate_error:
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "INSERT INTO outbox_events "
                        "(tenant_key, outbox_event_id, correlation_id, aggregate_type, "
                        "aggregate_id, event_type, idempotency_key, payload, available_at) "
                        "VALUES (:tenant_key, :outbox_event_id, :correlation_id, "
                        "'research_work_item', :work_item_id, "
                        "'research.work_item.dispatch', :idempotency_key, "
                        "CAST('{}' AS jsonb), :available_at)"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "outbox_event_id": uuid4(),
                        "correlation_id": task_correlation_id,
                        "work_item_id": str(work_item.work_item_id),
                        "idempotency_key": f"caller-owned:{uuid4()}",
                        "available_at": base,
                    },
                )
        assert _postgres_error_identity(work_duplicate_error.value) == (
            "23505",
            "uq_outbox_logical_runtime_dispatch",
        )
        async with engine.connect() as connection:
            persisted_work_dispatches = await connection.scalar(
                text(
                    "SELECT count(*) FROM outbox_events "
                    "WHERE tenant_key = :tenant_key "
                    "AND aggregate_type = 'research_work_item' "
                    "AND aggregate_id = :work_item_id "
                    "AND event_type = 'research.work_item.dispatch'"
                ),
                {
                    "tenant_key": tenant_key,
                    "work_item_id": str(work_item.work_item_id),
                },
            )
        assert persisted_work_dispatches == 1
    finally:
        await engine.dispose()


def test_stage_enqueue_reuses_one_canonical_logical_dispatch() -> None:
    _migrate()
    asyncio.run(_exercise_stage_dispatch_identity_guards())


async def _exercise_closed_parent_blocks_new_stage_dispatch() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-stage-dispatch-closed-{uuid4()}"
    base = datetime.now(UTC)
    try:
        task_id = await _seed_task(engine, tenant_key=tenant_key)
        session_factory = create_session_factory(engine)
        repository = TaskRepository(session_factory, AuditService(session_factory))
        existing_stage_run_id = await repository.enqueue_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=TaskStage.COLLECT_SOURCES,
            stage_revision=1,
            now=base,
        )
        await repository.claim_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=TaskStage.COLLECT_SOURCES,
            stage_revision=1,
            worker_id="cancelled-parent-worker",
            now=base,
            lease_expires_at=base + timedelta(minutes=5),
        )
        cancel_requested = await repository.request_cancel(
            tenant_key=tenant_key,
            task_id=task_id,
            expected_row_version=1,
            now=base + timedelta(seconds=1),
        )
        assert cancel_requested.state is TaskState.RUNNING
        assert cancel_requested.cancel_requested_at == base + timedelta(seconds=1)
        async with engine.connect() as connection:
            canonical_correlation_id = await connection.scalar(
                text(
                    "SELECT correlation_id FROM research_tasks "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                ),
                {"tenant_key": tenant_key, "task_id": task_id},
            )
            dispatches_before_cancelled_parent_rejection = list(
                (
                    await connection.execute(
                        text(
                            "SELECT aggregate_id, correlation_id FROM outbox_events "
                            "WHERE tenant_key = :tenant_key "
                            "AND event_type = 'task.stage.dispatch' "
                            "ORDER BY aggregate_id"
                        ),
                        {"tenant_key": tenant_key},
                    )
                )
                .tuples()
                .all()
            )
        assert dispatches_before_cancelled_parent_rejection == [
            (str(existing_stage_run_id), canonical_correlation_id)
        ]
        with pytest.raises(InvalidTransition):
            await repository.enqueue_stage(
                tenant_key=tenant_key,
                task_id=task_id,
                stage_name=TaskStage.NORMALIZE_EVIDENCE,
                stage_revision=1,
                now=base + timedelta(seconds=2),
            )
        async with engine.connect() as connection:
            dispatches_after_cancelled_parent_rejection = list(
                (
                    await connection.execute(
                        text(
                            "SELECT aggregate_id, correlation_id FROM outbox_events "
                            "WHERE tenant_key = :tenant_key "
                            "AND event_type = 'task.stage.dispatch' "
                            "ORDER BY aggregate_id"
                        ),
                        {"tenant_key": tenant_key},
                    )
                )
                .tuples()
                .all()
            )
        assert (
            dispatches_after_cancelled_parent_rejection
            == dispatches_before_cancelled_parent_rejection
        )

        terminal_task_id = await _seed_task_in_existing_tenant(
            engine,
            tenant_key=tenant_key,
        )
        terminal = await repository.transition(
            tenant_key=tenant_key,
            task_id=terminal_task_id,
            expected_row_version=1,
            target_state=TaskState.FAILED_FINAL,
            now=base + timedelta(seconds=3),
            retry_delay=timedelta(0),
        )
        assert terminal.state is TaskState.FAILED_FINAL
        async with engine.connect() as connection:
            dispatches_before_terminal_parent_rejection = list(
                (
                    await connection.execute(
                        text(
                            "SELECT aggregate_id, correlation_id FROM outbox_events "
                            "WHERE tenant_key = :tenant_key "
                            "AND event_type = 'task.stage.dispatch' "
                            "ORDER BY aggregate_id"
                        ),
                        {"tenant_key": tenant_key},
                    )
                )
                .tuples()
                .all()
            )
        assert (
            dispatches_before_terminal_parent_rejection
            == dispatches_before_cancelled_parent_rejection
        )
        with pytest.raises(InvalidTransition):
            await repository.enqueue_stage(
                tenant_key=tenant_key,
                task_id=terminal_task_id,
                stage_name=TaskStage.COLLECT_SOURCES,
                stage_revision=1,
                now=base + timedelta(seconds=4),
            )

        async with engine.connect() as connection:
            forbidden_stage_rows = await connection.scalar(
                text(
                    "SELECT count(*) FROM task_stage_runs "
                    "WHERE tenant_key = :tenant_key AND ("
                    "(task_id = :cancelled_task_id "
                    "AND stage_name = 'normalize_evidence') "
                    "OR task_id = :terminal_task_id)"
                ),
                {
                    "tenant_key": tenant_key,
                    "cancelled_task_id": task_id,
                    "terminal_task_id": terminal_task_id,
                },
            )
            final_dispatch_snapshot = list(
                (
                    await connection.execute(
                        text(
                            "SELECT aggregate_id, correlation_id FROM outbox_events "
                            "WHERE tenant_key = :tenant_key "
                            "AND event_type = 'task.stage.dispatch' "
                            "ORDER BY aggregate_id"
                        ),
                        {"tenant_key": tenant_key},
                    )
                )
                .tuples()
                .all()
            )
            orphan_dispatch_rows = await connection.scalar(
                text(
                    "SELECT count(*) FROM outbox_events o "
                    "LEFT JOIN task_stage_runs s "
                    "ON s.tenant_key = o.tenant_key "
                    "AND CAST(s.stage_run_id AS text) = o.aggregate_id "
                    "WHERE o.tenant_key = :tenant_key "
                    "AND o.event_type = 'task.stage.dispatch' "
                    "AND s.stage_run_id IS NULL"
                ),
                {"tenant_key": tenant_key},
            )
        assert forbidden_stage_rows == 0
        assert final_dispatch_snapshot == dispatches_before_terminal_parent_rejection
        assert orphan_dispatch_rows == 0
    finally:
        await engine.dispose()


def test_cancel_requested_and_terminal_parents_block_new_stage_dispatch() -> None:
    _migrate()
    asyncio.run(_exercise_closed_parent_blocks_new_stage_dispatch())


class _BlockingStagePublisher:
    def __init__(self) -> None:
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def publish(self, _message: object) -> None:
        self.entered.set()
        await self.release.wait()


async def _exercise_stage_failure_preserves_live_publisher_fence(
    *,
    task_state: TaskState = TaskState.RUNNING,
    stage_name: TaskStage = TaskStage.COLLECT_SOURCES,
) -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-stage-publisher-fence-{stage_name.value}-{uuid4()}"
    publisher = _BlockingStagePublisher()
    dispatch_task: asyncio.Task[DispatchStats] | None = None
    try:
        async with engine.connect() as connection:
            base = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(base, datetime)
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            state=task_state.value,
            deadline_at=base + timedelta(hours=1),
        )
        session_factory = create_session_factory(engine)
        audit_service = AuditService(session_factory)
        repository = TaskRepository(
            session_factory,
            audit_service,
            stage_retry_delay=lambda _attempt: timedelta(seconds=30),
        )
        stage_run_id = await repository.enqueue_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=stage_name,
            stage_revision=1,
            now=base,
        )
        claim = await repository.claim_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=stage_name,
            stage_revision=1,
            worker_id="retryable-stage-worker",
            now=base,
            lease_expires_at=base + timedelta(minutes=5),
        )
        dispatcher = OutboxDispatcher(
            session_factory=session_factory,
            audit_service=audit_service,
            publisher=publisher,
            worker_id="stage-outbox-publisher",
            tenant_key=tenant_key,
            event_types=frozenset({"task.stage.dispatch"}),
            lease_duration=timedelta(minutes=5),
            retry_delay=timedelta(seconds=1),
            clock=lambda: base + timedelta(seconds=3),
        )
        dispatch_task = asyncio.create_task(
            dispatcher.dispatch_once(
                now=base + timedelta(seconds=1),
                limit=1,
            )
        )
        await publisher.entered.wait()

        async with engine.connect() as connection:
            claimed_fence = (
                await connection.execute(
                    text(
                        "SELECT lease_owner, lease_generation, lease_expires_at, "
                        "published_at, publish_attempts FROM outbox_events "
                        "WHERE tenant_key = :tenant_key "
                        "AND aggregate_id = :stage_run_id "
                        "AND event_type = 'task.stage.dispatch'"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "stage_run_id": str(stage_run_id),
                    },
                )
            ).one()
        assert claimed_fence.lease_owner == "stage-outbox-publisher"
        assert isinstance(claimed_fence.lease_generation, UUID)
        assert claimed_fence.published_at is None
        assert claimed_fence.publish_attempts == 0

        await repository.fail_stage(
            claim=claim,
            worker_id="retryable-stage-worker",
            now=base + timedelta(seconds=2),
            retryable=True,
            safe_error_code="SOURCE_TEMPORARILY_UNAVAILABLE",
        )
        async with engine.connect() as connection:
            retry_and_fence = (
                await connection.execute(
                    text(
                        "SELECT s.state, s.retryable, s.next_retry_at, "
                        "o.lease_owner, o.lease_generation, o.lease_expires_at, "
                        "o.published_at, o.publish_attempts "
                        "FROM task_stage_runs s JOIN outbox_events o "
                        "ON o.tenant_key = s.tenant_key "
                        "AND o.aggregate_id = CAST(s.stage_run_id AS text) "
                        "WHERE s.stage_run_id = :stage_run_id "
                        "AND o.event_type = 'task.stage.dispatch'"
                    ),
                    {"stage_run_id": stage_run_id},
                )
            ).one()
        assert retry_and_fence == (
            "failed",
            True,
            base + timedelta(seconds=32),
            claimed_fence.lease_owner,
            claimed_fence.lease_generation,
            claimed_fence.lease_expires_at,
            None,
            0,
        )

        publisher.release.set()
        dispatch_stats = await dispatch_task
        assert dispatch_stats.published == 1
        assert dispatch_stats.failed == 0
        async with engine.connect() as connection:
            published = (
                await connection.execute(
                    text(
                        "SELECT published_at IS NOT NULL, "
                        "published_at <= statement_timestamp(), "
                        "publish_attempts, lease_owner, "
                        "lease_generation, lease_expires_at "
                        "FROM outbox_events WHERE tenant_key = :tenant_key "
                        "AND aggregate_id = :stage_run_id "
                        "AND event_type = 'task.stage.dispatch'"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "stage_run_id": str(stage_run_id),
                    },
                )
            ).one()
        assert published == (
            True,
            True,
            1,
            None,
            None,
            None,
        )

        reconciler = OutboxReconciler(
            session_factory,
            audit_service,
            tenant_key=tenant_key,
        )
        assert await reconciler.requeue_unconsumed_stage_dispatches(
            now=base + timedelta(hours=2),
            minimum_age=timedelta(seconds=1),
            limit=10,
        ) == 0
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE task_stage_runs "
                    "SET next_retry_at = statement_timestamp() - INTERVAL '1 second' "
                    "WHERE stage_run_id = :stage_run_id"
                ),
                {"stage_run_id": stage_run_id},
            )
            await connection.execute(
                text(
                    "UPDATE outbox_events "
                    "SET published_at = statement_timestamp() - INTERVAL '2 seconds' "
                    "WHERE tenant_key = :tenant_key "
                    "AND aggregate_id = :stage_run_id "
                    "AND event_type = 'task.stage.dispatch'"
                ),
                {
                    "tenant_key": tenant_key,
                    "stage_run_id": str(stage_run_id),
                },
            )
        assert await reconciler.requeue_unconsumed_stage_dispatches(
            now=base - timedelta(hours=2),
            minimum_age=timedelta(seconds=1),
            limit=10,
        ) == 1

        async with engine.connect() as connection:
            persisted = (
                await connection.execute(
                    text(
                        "SELECT s.state, s.retryable, "
                        "s.next_retry_at <= statement_timestamp(), "
                        "o.published_at, o.publish_attempts, o.lease_owner, "
                        "o.lease_generation, count(*) OVER () AS logical_dispatches "
                        "FROM task_stage_runs s JOIN outbox_events o "
                        "ON o.tenant_key = s.tenant_key "
                        "AND o.aggregate_id = CAST(s.stage_run_id AS text) "
                        "WHERE s.stage_run_id = :stage_run_id "
                        "AND o.event_type = 'task.stage.dispatch'"
                    ),
                    {"stage_run_id": stage_run_id},
                )
            ).one()
        assert persisted == (
            "failed",
            True,
            True,
            None,
            1,
            None,
            None,
            1,
        )
    finally:
        publisher.release.set()
        if dispatch_task is not None and not dispatch_task.done():
            await dispatch_task
        await engine.dispose()


def test_retryable_stage_failure_preserves_live_publisher_fence_until_due() -> None:
    _migrate()
    asyncio.run(_exercise_stage_failure_preserves_live_publisher_fence())


def test_await_approval_retry_dispatch_rearms_when_due() -> None:
    _migrate()
    asyncio.run(
        _exercise_stage_failure_preserves_live_publisher_fence(
            task_state=TaskState.AWAITING_APPROVAL,
            stage_name=TaskStage.AWAIT_APPROVAL,
        )
    )


async def _exercise_stage_retry_uses_postgres_outbox_clock() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-stage-retry-{uuid4()}"
    try:
        async with engine.connect() as connection:
            base = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(base, datetime)
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            deadline_at=base + timedelta(hours=1),
        )
        session_factory = create_session_factory(engine)
        repository = TaskRepository(session_factory, AuditService(session_factory))
        stage_run_id = await repository.enqueue_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=TaskStage.COLLECT_SOURCES,
            stage_revision=1,
            now=base,
        )
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE outbox_events SET published_at = :now, publish_attempts = 1 "
                    "WHERE tenant_key = :tenant_key AND aggregate_id = :stage_run_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "stage_run_id": str(stage_run_id),
                    "now": base,
                },
            )

        async def fail() -> object:
            raise RetryableStageError("SOURCE_TEMPORARILY_UNAVAILABLE")

        result = await StageRunner(
            repository,
            lease_duration=timedelta(seconds=10),
            clock=lambda: base,
        ).run_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=TaskStage.COLLECT_SOURCES,
            stage_revision=1,
            worker_id="stage-retry-worker",
            now=base,
            execute=fail,
        )
        assert result.outcome is StageRunOutcome.RETRYABLE_FAILURE
        async with engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT s.state, s.retryable, s.next_retry_at, "
                        "o.published_at, o.available_at "
                        "FROM task_stage_runs s JOIN outbox_events o "
                        "ON o.tenant_key = s.tenant_key "
                        "AND o.aggregate_id = CAST(s.stage_run_id AS text) "
                        "WHERE s.stage_run_id = :stage_run_id"
                    ),
                    {"stage_run_id": stage_run_id},
                )
            ).one()
        assert row == (
            "failed",
            True,
            base + timedelta(seconds=30),
            None,
            base + timedelta(seconds=30),
        )

        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE outbox_events SET published_at = :published_at "
                    "WHERE tenant_key = :tenant_key AND aggregate_id = :stage_run_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "stage_run_id": str(stage_run_id),
                    "published_at": base - timedelta(minutes=5),
                },
            )
        reconciler = OutboxReconciler(
            session_factory,
            AuditService(session_factory),
            tenant_key=tenant_key,
        )
        not_due = await reconciler.requeue_unconsumed_stage_dispatches(
            now=base + timedelta(hours=2),
            minimum_age=timedelta(seconds=1),
            limit=10,
        )
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE task_stage_runs "
                    "SET next_retry_at = statement_timestamp() - INTERVAL '1 second' "
                    "WHERE stage_run_id = :stage_run_id"
                ),
                {"stage_run_id": stage_run_id},
            )
        due = await reconciler.requeue_unconsumed_stage_dispatches(
            now=base - timedelta(hours=2),
            minimum_age=timedelta(seconds=1),
            limit=10,
        )
        assert not_due == 0
        assert due == 1
    finally:
        await engine.dispose()


def test_stage_retry_rearms_outbox_and_reconciles_only_when_due() -> None:
    _migrate()
    asyncio.run(_exercise_stage_retry_uses_postgres_outbox_clock())


async def _exercise_await_approval_stage_retry() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-await-approval-retry-{uuid4()}"
    try:
        async with engine.connect() as connection:
            base = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(base, datetime)
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            state=TaskState.AWAITING_APPROVAL.value,
            deadline_at=base + timedelta(hours=1),
        )
        session_factory = create_session_factory(engine)
        repository = TaskRepository(
            session_factory,
            AuditService(session_factory),
            stage_retry_delay=lambda _attempt: timedelta(seconds=1),
        )
        stage_run_id = await repository.enqueue_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=TaskStage.AWAIT_APPROVAL,
            stage_revision=1,
            now=base,
        )

        async def temporarily_unavailable() -> object:
            raise RetryableStageError("CARD_RENDER_TEMPORARILY_UNAVAILABLE")

        first = await StageRunner(
            repository,
            lease_duration=timedelta(minutes=1),
            clock=lambda: base,
        ).run_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=TaskStage.AWAIT_APPROVAL,
            stage_revision=1,
            worker_id="await-approval-retry-1",
            now=base,
            execute=temporarily_unavailable,
        )
        assert first.outcome is StageRunOutcome.RETRYABLE_FAILURE

        async with engine.connect() as connection:
            failed_stage = (
                await connection.execute(
                    text(
                        "SELECT state, retryable, next_retry_at FROM task_stage_runs "
                        "WHERE stage_run_id = :stage_run_id"
                    ),
                    {"stage_run_id": stage_run_id},
                )
            ).one()
        assert failed_stage == ("failed", True, base + timedelta(seconds=1))

        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE task_stage_runs "
                    "SET next_retry_at = statement_timestamp() - INTERVAL '1 millisecond' "
                    "WHERE stage_run_id = :stage_run_id"
                ),
                {"stage_run_id": stage_run_id},
            )
            retry_at = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(retry_at, datetime)

        second = await StageRunner(
            repository,
            lease_duration=timedelta(minutes=1),
            clock=lambda: retry_at,
        ).run_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=TaskStage.AWAIT_APPROVAL,
            stage_revision=1,
            worker_id="await-approval-retry-2",
            now=retry_at,
            execute=lambda: _prepared_stage_result({"card_revision": 1}),
        )
        assert second.outcome is StageRunOutcome.EXECUTED
        async with engine.connect() as connection:
            state = await connection.scalar(
                text(
                    "SELECT state FROM research_tasks "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                ),
                {"tenant_key": tenant_key, "task_id": task_id},
            )
            stage_state = await connection.scalar(
                text(
                    "SELECT state FROM task_stage_runs "
                    "WHERE stage_run_id = :stage_run_id"
                ),
                {"stage_run_id": stage_run_id},
            )
        assert (state, stage_state) == ("AWAITING_APPROVAL", "succeeded")
    finally:
        await engine.dispose()


async def _prepared_stage_result(value: object) -> PreparedStageResult:
    async def persist(_session: AsyncSession) -> None:
        return None

    return PreparedStageResult(value=value, persist_output=persist)


def test_await_approval_stage_retry_reclaims_while_task_awaits_approval() -> None:
    _migrate()
    asyncio.run(_exercise_await_approval_stage_retry())


async def _exercise_non_approval_stage_is_closed_while_awaiting_approval() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-await-approval-closed-{uuid4()}"
    try:
        async with engine.connect() as connection:
            base = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(base, datetime)
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            state=TaskState.AWAITING_APPROVAL.value,
            deadline_at=base + timedelta(hours=1),
        )
        session_factory = create_session_factory(engine)
        repository = TaskRepository(session_factory, AuditService(session_factory))
        with pytest.raises(InvalidTransition):
            await repository.enqueue_stage(
                tenant_key=tenant_key,
                task_id=task_id,
                stage_name=TaskStage.DISPATCH_SUBQUESTIONS,
                stage_revision=1,
                now=base,
            )
        async with engine.connect() as connection:
            count = await connection.scalar(
                text(
                    "SELECT count(*) FROM task_stage_runs "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                ),
                {"tenant_key": tenant_key, "task_id": task_id},
            )
        assert count == 0

        persisted_stage_run_id = uuid4()
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO task_stage_runs "
                    "(tenant_key, stage_run_id, task_id, stage_name, stage_revision, "
                    "attempt, state, retryable) "
                    "VALUES (:tenant_key, :stage_run_id, :task_id, "
                    "'dispatch_subquestions', 1, 1, 'pending', false)"
                ),
                {
                    "tenant_key": tenant_key,
                    "stage_run_id": persisted_stage_run_id,
                    "task_id": task_id,
                },
            )
            canonical_correlation_id = await connection.scalar(
                text(
                    "SELECT correlation_id FROM research_tasks "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                ),
                {"tenant_key": tenant_key, "task_id": task_id},
            )
            await connection.execute(
                text(
                    "INSERT INTO outbox_events "
                    "(tenant_key, outbox_event_id, correlation_id, aggregate_type, "
                    "aggregate_id, event_type, idempotency_key, payload, available_at) "
                    "VALUES (:tenant_key, :outbox_event_id, :correlation_id, "
                    "'task_stage_run', :stage_run_id, 'task.stage.dispatch', "
                    ":idempotency_key, CAST('{}' AS jsonb), :available_at)"
                ),
                {
                    "tenant_key": tenant_key,
                    "outbox_event_id": uuid4(),
                    "correlation_id": canonical_correlation_id,
                    "stage_run_id": str(persisted_stage_run_id),
                    "idempotency_key": (
                        f"task.stage.dispatch:{persisted_stage_run_id}"
                    ),
                    "available_at": base,
                },
            )

        dispatcher = OutboxDispatcher(
            session_factory=session_factory,
            audit_service=AuditService(session_factory),
            publisher=_SuccessfulPublisher(),
            worker_id="closed-stage-publisher",
            tenant_key=tenant_key,
            event_types=frozenset({"task.stage.dispatch"}),
            lease_duration=timedelta(seconds=10),
            retry_delay=timedelta(seconds=1),
            clock=lambda: base + timedelta(seconds=1),
        )
        published = await dispatcher.dispatch_once(now=base, limit=1)
        assert published.published == 1

        async def dispatch_subquestions(
            _dispatch: object,
            _trace_headers: object,
        ) -> PreparedStageResult:
            return await _prepared_stage_result({"unexpected": "execution"})

        executor = PostgresStageTaskExecutor(
            postgres_stage_runtime_scope(
                database_url=_test_database_url(),
                lease_duration=timedelta(seconds=10),
            ),
            StageExecutorRegistry(
                {TaskStage.DISPATCH_SUBQUESTIONS: dispatch_subquestions}
            ),
        )
        result = await executor(
            persisted_stage_run_id,
            "closed-stage-worker",
            extract_trace_headers({}),
        )
        assert result.outcome is StageRunOutcome.FINAL_FAILURE
        async with engine.connect() as connection:
            stage = (
                await connection.execute(
                    text(
                        "SELECT state, retryable, safe_error_code "
                        "FROM task_stage_runs WHERE stage_run_id = :stage_run_id"
                    ),
                    {"stage_run_id": persisted_stage_run_id},
                )
            ).one()
            outbox_before_reconcile = (
                await connection.execute(
                    text(
                        "SELECT published_at IS NOT NULL, publish_attempts "
                        "FROM outbox_events WHERE tenant_key = :tenant_key "
                        "AND aggregate_id = :stage_run_id "
                        "AND event_type = 'task.stage.dispatch'"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "stage_run_id": str(persisted_stage_run_id),
                    },
                )
            ).one()
        assert stage == ("failed", False, "TASK_NOT_EXECUTABLE")
        assert outbox_before_reconcile == (True, 1)
        reconciler = OutboxReconciler(
            session_factory,
            AuditService(session_factory),
            tenant_key=tenant_key,
        )
        assert await reconciler.requeue_unconsumed_stage_dispatches(
            now=base + timedelta(minutes=1),
            minimum_age=timedelta(seconds=1),
            limit=10,
        ) == 0
        async with engine.connect() as connection:
            outbox_after_reconcile = (
                await connection.execute(
                    text(
                        "SELECT published_at IS NOT NULL, publish_attempts "
                        "FROM outbox_events WHERE tenant_key = :tenant_key "
                        "AND aggregate_id = :stage_run_id "
                        "AND event_type = 'task.stage.dispatch'"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "stage_run_id": str(persisted_stage_run_id),
                    },
                )
            ).one()
        assert outbox_after_reconcile == outbox_before_reconcile
    finally:
        await engine.dispose()


def test_non_approval_stage_is_closed_while_task_awaits_approval() -> None:
    _migrate()
    asyncio.run(_exercise_non_approval_stage_is_closed_while_awaiting_approval())


class _SuccessfulPublisher:
    async def publish(self, _message: object) -> None:
        return None


async def _exercise_outbox_expiry_cas() -> None:
    engine = create_async_engine(_test_database_url())
    runtime_engine = create_database_engine(_test_database_url())
    tenant_key = f"work-outbox-expiry-{uuid4()}"
    try:
        async with engine.connect() as connection:
            base = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(base, datetime)
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            deadline_at=base + timedelta(hours=1),
        )
        repository = _repository(engine)
        item = await repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="outbox-expiry",
            work_kind="source_query",
            payload_hash="1" * 64,
            max_attempts=2,
            now=base,
            dispatch=True,
        )
        session_factory = create_session_factory(runtime_engine)
        async with runtime_engine.connect() as connection:
            assert await connection.scalar(text("SELECT current_user")) == "gtm_agent_app"
        dispatcher = OutboxDispatcher(
            session_factory=session_factory,
            audit_service=AuditService(session_factory),
            publisher=_SuccessfulPublisher(),
            worker_id="slow-publisher",
            tenant_key=tenant_key,
            lease_duration=timedelta(minutes=10),
            retry_delay=timedelta(seconds=1),
        )
        messages = await dispatcher._claim(now=base, limit=1)
        assert len(messages) == 1
        message = messages[0]
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE outbox_events "
                    "SET lease_expires_at = statement_timestamp() - INTERVAL '1 second' "
                    "WHERE outbox_event_id = :outbox_event_id"
                ),
                {"outbox_event_id": message.outbox_event_id},
            )

        with pytest.raises(RuntimeError, match="lease was lost"):
            await dispatcher._mark_published(
                message,
                base - timedelta(hours=1),
            )
        with pytest.raises(RuntimeError, match="lease was lost"):
            await dispatcher._mark_failed(
                message,
                base - timedelta(hours=1),
                "BROKER_PUBLISH_FAILED",
            )
        async with engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT published_at, publish_attempts, lease_owner, "
                        "lease_expires_at <= statement_timestamp() "
                        "FROM outbox_events WHERE tenant_key = :tenant_key "
                        "AND aggregate_id = :aggregate_id"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "aggregate_id": str(item.work_item_id),
                    },
                )
            ).one()
        assert row == (None, 0, "slow-publisher", True)

        replacement = OutboxDispatcher(
            session_factory=session_factory,
            audit_service=AuditService(session_factory),
            publisher=_SuccessfulPublisher(),
            worker_id="replacement-publisher",
            tenant_key=tenant_key,
            lease_duration=timedelta(minutes=10),
            retry_delay=timedelta(seconds=1),
        )
        reclaimed = await replacement._claim(
            now=base - timedelta(hours=1),
            limit=1,
        )
        assert [candidate.outbox_event_id for candidate in reclaimed] == [
            message.outbox_event_id
        ]
        assert await replacement._mark_failed(
            reclaimed[0],
            base + timedelta(hours=2),
            "BROKER_PUBLISH_FAILED",
        ) is False
        async with engine.connect() as connection:
            retry_clock = (
                await connection.execute(
                    text(
                        "SELECT publish_attempts, last_error_code, "
                        "available_at > statement_timestamp() - INTERVAL '5 seconds', "
                        "available_at < statement_timestamp() + INTERVAL '5 seconds' "
                        "FROM outbox_events WHERE outbox_event_id = :outbox_event_id"
                    ),
                    {"outbox_event_id": message.outbox_event_id},
                )
            ).one()
        assert retry_clock == (1, "BROKER_PUBLISH_FAILED", True, True)
    finally:
        await runtime_engine.dispose()
        await engine.dispose()


def test_outbox_completion_rejects_an_expired_unreplaced_lease() -> None:
    _migrate()
    asyncio.run(_exercise_outbox_expiry_cas())


async def _exercise_outbox_claim_skips_physically_live_fence_before_limit() -> None:
    engine = create_async_engine(_test_database_url())
    runtime_engine = create_database_engine(_test_database_url())
    tenant_key = f"work-outbox-live-skip-{uuid4()}"
    try:
        async with engine.connect() as connection:
            base = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(base, datetime)
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            deadline_at=base + timedelta(hours=3),
        )
        repository = _repository(engine)
        first_item = await repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="first-live-fence",
            work_kind="source_query",
            payload_hash="a" * 64,
            max_attempts=2,
            now=base,
            dispatch=True,
        )
        runtime_factory = create_session_factory(runtime_engine)
        async with runtime_engine.connect() as connection:
            assert await connection.scalar(text("SELECT current_user")) == "gtm_agent_app"
        first_dispatcher = OutboxDispatcher(
            session_factory=runtime_factory,
            audit_service=AuditService(runtime_factory),
            publisher=_SuccessfulPublisher(),
            worker_id="first-publisher",
            tenant_key=tenant_key,
            lease_duration=timedelta(minutes=10),
            retry_delay=timedelta(seconds=1),
        )
        first_messages = await first_dispatcher._claim(now=base, limit=1)
        assert len(first_messages) == 1
        first_message = first_messages[0]

        second_item = await repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="second-eligible",
            work_kind="source_query",
            payload_hash="b" * 64,
            max_attempts=2,
            now=base,
            dispatch=True,
        )
        second_dispatcher = OutboxDispatcher(
            session_factory=runtime_factory,
            audit_service=AuditService(runtime_factory),
            publisher=_SuccessfulPublisher(),
            worker_id="second-publisher",
            tenant_key=tenant_key,
            lease_duration=timedelta(minutes=10),
            retry_delay=timedelta(seconds=1),
        )
        second_messages = await second_dispatcher._claim(
            now=base + timedelta(hours=2),
            limit=2,
        )
        assert [message.aggregate_id for message in second_messages] == [
            str(second_item.work_item_id)
        ]
        async with engine.connect() as connection:
            fences = (
                await connection.execute(
                    text(
                        "SELECT aggregate_id, lease_owner, lease_generation, "
                        "lease_expires_at > statement_timestamp() "
                        "FROM outbox_events WHERE tenant_key = :tenant_key "
                        "ORDER BY aggregate_id"
                    ),
                    {"tenant_key": tenant_key},
                )
            ).all()
        by_aggregate = {row.aggregate_id: row for row in fences}
        assert by_aggregate[str(first_item.work_item_id)].lease_owner == "first-publisher"
        assert (
            by_aggregate[str(first_item.work_item_id)].lease_generation
            == first_message.lease_generation
        )
        assert by_aggregate[str(first_item.work_item_id)][3] is True
        assert (
            by_aggregate[str(second_item.work_item_id)].lease_owner
            == "second-publisher"
        )
    finally:
        await runtime_engine.dispose()
        await engine.dispose()


def test_outbox_claim_filters_live_fences_before_batch_limit() -> None:
    _migrate()
    asyncio.run(_exercise_outbox_claim_skips_physically_live_fence_before_limit())


async def _exercise_exhausted_stage_reclaim() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-stage-exhaust-{uuid4()}"
    expired_base = datetime.now(UTC) - timedelta(minutes=1)
    try:
        task_id = await _seed_task(engine, tenant_key=tenant_key)
        session_factory = create_session_factory(engine)
        repository = TaskRepository(session_factory, AuditService(session_factory))
        claims = []
        for attempt in range(3):
            claimed_at = expired_base + timedelta(seconds=attempt * 2)
            claims.append(
                await repository.claim_stage(
                    tenant_key=tenant_key,
                    task_id=task_id,
                    stage_name=TaskStage.COLLECT_SOURCES,
                    stage_revision=1,
                    worker_id=f"abandoned-stage-{attempt}",
                    now=claimed_at,
                    lease_expires_at=claimed_at + timedelta(seconds=1),
                )
            )
        exhausted = await repository.claim_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=TaskStage.COLLECT_SOURCES,
            stage_revision=1,
            worker_id="must-not-claim",
            now=expired_base + timedelta(seconds=6),
            lease_expires_at=expired_base + timedelta(seconds=7),
        )
        assert [claim.attempt for claim in claims] == [1, 2, 3]
        assert exhausted.status.value == "failed_final"
        async with engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT state, retryable, next_retry_at, result_hash, "
                        "lease_owner, lease_generation FROM task_stage_runs "
                        "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                    ),
                    {"tenant_key": tenant_key, "task_id": task_id},
                )
            ).one()
        assert row == ("failed", False, None, None, None, None)
    finally:
        await engine.dispose()


def test_exhausted_stage_reclaim_becomes_consistent_final_failure() -> None:
    _migrate()
    asyncio.run(_exercise_exhausted_stage_reclaim())


async def _exercise_runtime_role_and_database_guards() -> None:
    owner_engine = create_async_engine(_test_database_url())
    runtime_engine = create_database_engine(_test_database_url())
    tenant_key = f"work-role-guard-{uuid4()}"
    try:
        task_id = await _seed_task(owner_engine, tenant_key=tenant_key)
        owner_repository = _repository(owner_engine)
        item = await owner_repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="role-guard-running",
            work_kind="source_query",
            payload_hash="2" * 64,
            max_attempts=2,
            now=NOW,
            dispatch=True,
        )
        runtime_factory = create_session_factory(runtime_engine)
        runtime_repository = WorkItemRepository(
            runtime_factory,
            AuditService(runtime_factory),
        )
        claim = await runtime_repository.claim(
            work_item_id=item.work_item_id,
            worker_id="runtime-role-worker",
            now=NOW,
            lease_duration=timedelta(minutes=5),
        )
        assert claim.acquired

        async with runtime_engine.connect() as connection:
            identity = (
                await connection.execute(text("SELECT current_user, session_user"))
            ).one()
        assert identity == ("gtm_agent_app", "gtm_agent_test")

        with pytest.raises(DBAPIError):
            async with runtime_engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE research_work_items SET lease_generation = :generation "
                        "WHERE work_item_id = :work_item_id"
                    ),
                    {"generation": uuid4(), "work_item_id": item.work_item_id},
                )

        with pytest.raises(DBAPIError):
            async with runtime_engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE research_tasks SET deadline_at = deadline_at + interval '1 hour', "
                        "row_version = row_version + 1 WHERE tenant_key = :tenant_key "
                        "AND task_id = :task_id"
                    ),
                    {"tenant_key": tenant_key, "task_id": task_id},
                )

        with pytest.raises(DBAPIError):
            async with runtime_engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE outbox_events SET publish_attempts = publish_attempts + 2 "
                        "WHERE tenant_key = :tenant_key AND aggregate_id = :aggregate_id"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "aggregate_id": str(item.work_item_id),
                    },
                )

        stage_guard_tenant = f"work-role-stage-{uuid4()}"
        stage_guard_task_id = await _seed_task(
            owner_engine,
            tenant_key=stage_guard_tenant,
        )
        stage_guard_now = datetime.now(UTC)
        owner_stage_factory = create_session_factory(owner_engine)
        stage_guard_run_id = await TaskRepository(
            owner_stage_factory,
            AuditService(owner_stage_factory),
        ).enqueue_stage(
            tenant_key=stage_guard_tenant,
            task_id=stage_guard_task_id,
            stage_name=TaskStage.COLLECT_SOURCES,
            stage_revision=1,
            now=stage_guard_now,
        )
        stage_repository = TaskRepository(
            runtime_factory,
            AuditService(runtime_factory),
        )
        stage_claim = await stage_repository.claim_stage(
            tenant_key=stage_guard_tenant,
            task_id=stage_guard_task_id,
            stage_name=TaskStage.COLLECT_SOURCES,
            stage_revision=1,
            worker_id="runtime-stage-owner",
            now=stage_guard_now,
            lease_expires_at=stage_guard_now + timedelta(hours=1),
        )
        assert stage_claim.lease_generation is not None
        with pytest.raises(DBAPIError):
            async with runtime_engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE task_stage_runs SET attempt = attempt + 1, "
                        "lease_owner = 'forged-stage-owner', "
                        "lease_generation = :generation, "
                        "last_heartbeat_at = :heartbeat_at, "
                        "lease_expires_at = :lease_expires_at "
                        "WHERE tenant_key = :tenant_key AND stage_run_id = :stage_run_id"
                    ),
                    {
                        "tenant_key": stage_guard_tenant,
                        "stage_run_id": stage_guard_run_id,
                        "generation": uuid4(),
                        "heartbeat_at": stage_guard_now + timedelta(days=1),
                        "lease_expires_at": stage_guard_now + timedelta(days=2),
                    },
                )

        with pytest.raises(DBAPIError):
            async with runtime_engine.begin() as connection:
                await connection.execute(
                    text(
                        "INSERT INTO outbox_events "
                        "(tenant_key, outbox_event_id, correlation_id, aggregate_type, "
                        "aggregate_id, event_type, idempotency_key, payload) "
                        "SELECT :tenant_key, :outbox_event_id, t.correlation_id, "
                        "'task_stage_run', :aggregate_id, 'task.stage.dispatch', "
                        ":idempotency_key, CAST('{}' AS jsonb) FROM research_tasks t "
                        "WHERE t.tenant_key = :tenant_key AND t.task_id = :task_id"
                    ),
                    {
                        "tenant_key": stage_guard_tenant,
                        "task_id": stage_guard_task_id,
                        "outbox_event_id": uuid4(),
                        "aggregate_id": str(stage_guard_run_id),
                        "idempotency_key": f"forged-duplicate:{uuid4()}",
                    },
                )

        with pytest.raises(DBAPIError):
            async with runtime_engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE outbox_events SET published_at = :published_at "
                        "WHERE tenant_key = :tenant_key AND aggregate_id = :aggregate_id"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "aggregate_id": str(item.work_item_id),
                        "published_at": NOW,
                    },
                )

        outbox_generation = uuid4()
        async with runtime_engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE outbox_events SET lease_owner = 'forged-publisher', "
                    "lease_generation = :generation, lease_expires_at = :expires_at "
                    "WHERE tenant_key = :tenant_key AND aggregate_id = :aggregate_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "aggregate_id": str(item.work_item_id),
                    "generation": outbox_generation,
                    "expires_at": NOW + timedelta(days=1),
                },
            )
        with pytest.raises(DBAPIError):
            async with runtime_engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE outbox_events SET lease_owner = 'stolen-publisher', "
                        "lease_expires_at = lease_expires_at + interval '1 hour' "
                        "WHERE tenant_key = :tenant_key AND aggregate_id = :aggregate_id"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "aggregate_id": str(item.work_item_id),
                    },
                )
        with pytest.raises(DBAPIError):
            async with runtime_engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE outbox_events SET lease_owner = NULL, "
                        "lease_generation = NULL, lease_expires_at = NULL "
                        "WHERE tenant_key = :tenant_key AND aggregate_id = :aggregate_id"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "aggregate_id": str(item.work_item_id),
                    },
                )
        with pytest.raises(DBAPIError):
            async with runtime_engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE outbox_events SET publish_attempts = publish_attempts + 1, "
                        "lease_owner = NULL, lease_generation = NULL, "
                        "lease_expires_at = NULL WHERE tenant_key = :tenant_key "
                        "AND aggregate_id = :aggregate_id"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "aggregate_id": str(item.work_item_id),
                    },
                )
        async with runtime_engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE outbox_events SET cancelled_at = :cancelled_at, "
                    "lease_owner = NULL, lease_generation = NULL, lease_expires_at = NULL "
                    "WHERE tenant_key = :tenant_key AND aggregate_id = :aggregate_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "aggregate_id": str(item.work_item_id),
                    "cancelled_at": NOW,
                },
            )
        with pytest.raises(DBAPIError):
            async with runtime_engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE outbox_events SET available_at = available_at + interval '1 hour' "
                        "WHERE tenant_key = :tenant_key AND aggregate_id = :aggregate_id"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "aggregate_id": str(item.work_item_id),
                    },
                )

        with pytest.raises(DBAPIError):
            async with runtime_engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE research_worker_runs SET status = 'succeeded', "
                        "output_hash = :output_hash, finished_at = :finished_at "
                        "WHERE tenant_key = :tenant_key AND work_item_id = :work_item_id"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "work_item_id": item.work_item_id,
                        "output_hash": "4" * 64,
                        "finished_at": NOW + timedelta(milliseconds=500),
                    },
                )

        await runtime_repository.succeed(
            claim,
            worker_id="runtime-role-worker",
            result_hash="3" * 64,
            now=NOW + timedelta(seconds=1),
        )
        with pytest.raises(DBAPIError):
            async with runtime_engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE research_worker_runs SET status = 'running', "
                        "output_hash = NULL, finished_at = NULL "
                        "WHERE tenant_key = :tenant_key AND work_item_id = :work_item_id"
                    ),
                    {"tenant_key": tenant_key, "work_item_id": item.work_item_id},
                )

        retry_tenant = f"work-role-retry-{uuid4()}"
        retry_task_id = await _seed_task(owner_engine, tenant_key=retry_tenant)
        for _attempt in range(2):
            async with runtime_engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE research_tasks SET state = 'FAILED_RETRYABLE', "
                        "retry_count = retry_count + 1, next_retry_at = :retry_at, "
                        "row_version = row_version + 1 WHERE tenant_key = :tenant_key "
                        "AND task_id = :task_id"
                    ),
                    {
                        "tenant_key": retry_tenant,
                        "task_id": retry_task_id,
                        "retry_at": NOW,
                    },
                )
            async with runtime_engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE research_tasks SET state = 'QUEUED', next_retry_at = NULL, "
                        "row_version = row_version + 1 WHERE tenant_key = :tenant_key "
                        "AND task_id = :task_id"
                    ),
                    {"tenant_key": retry_tenant, "task_id": retry_task_id},
                )
        with pytest.raises(DBAPIError):
            async with runtime_engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE research_tasks SET state = 'FAILED_RETRYABLE', "
                        "retry_count = retry_count + 1, next_retry_at = :retry_at, "
                        "row_version = row_version + 1 WHERE tenant_key = :tenant_key "
                        "AND task_id = :task_id"
                    ),
                    {
                        "tenant_key": retry_tenant,
                        "task_id": retry_task_id,
                        "retry_at": NOW,
                    },
                )

        terminal_tenant = f"work-role-terminal-{uuid4()}"
        terminal_task_id = await _seed_task(
            owner_engine,
            tenant_key=terminal_tenant,
        )
        task_factory = create_session_factory(owner_engine)
        await TaskRepository(task_factory, AuditService(task_factory)).transition(
            tenant_key=terminal_tenant,
            task_id=terminal_task_id,
            expected_row_version=1,
            target_state=TaskState.FAILED_FINAL,
            now=NOW,
            retry_delay=timedelta(0),
        )
        with pytest.raises(DBAPIError):
            async with runtime_engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE research_tasks SET state = 'RUNNING', "
                        "row_version = row_version + 1 WHERE tenant_key = :tenant_key "
                        "AND task_id = :task_id"
                    ),
                    {
                        "tenant_key": terminal_tenant,
                        "task_id": terminal_task_id,
                    },
                )
    finally:
        await runtime_engine.dispose()
        await owner_engine.dispose()


def test_runtime_engine_forces_application_role_and_database_guards() -> None:
    _migrate()
    asyncio.run(_exercise_runtime_role_and_database_guards())


async def _exercise_retry_exhaustion() -> None:
    engine = create_async_engine(_test_database_url())
    try:
        for has_evidence, expected_state in ((False, "FAILED_FINAL"), (True, "PARTIAL")):
            tenant_key = f"work-exhaust-{uuid4()}"
            async with engine.connect() as connection:
                base = await connection.scalar(text("SELECT statement_timestamp()"))
            assert isinstance(base, datetime)
            task_id = await _seed_task(
                engine,
                tenant_key=tenant_key,
                deadline_at=base + timedelta(hours=1),
            )
            if has_evidence:
                await _seed_publishable_evidence(
                    engine,
                    tenant_key=tenant_key,
                    task_id=task_id,
                )
            repository = _repository(engine)
            item = await repository.create_once(
                tenant_key=tenant_key,
                task_id=task_id,
                work_item_key="exhaust",
                work_kind="source_query",
                payload_hash="b" * 64,
                max_attempts=2,
                now=base,
                dispatch=True,
            )

            async def fail(_claim: object) -> object:
                raise RetryableWorkItemError("SOURCE_TEMPORARILY_UNAVAILABLE")

            runner = WorkItemRunner(
                repository,
                lease_duration=timedelta(minutes=1),
                retry_delay=lambda _attempt: timedelta(0),
            )
            first = await runner.run(
                work_item_id=item.work_item_id,
                worker_id="retry-1",
                now=base,
                execute=fail,
            )
            final = await runner.run(
                work_item_id=item.work_item_id,
                worker_id="retry-2",
                now=base + timedelta(seconds=1),
                execute=fail,
            )
            late = await runner.run(
                work_item_id=item.work_item_id,
                worker_id="celery-says-success",
                now=base + timedelta(seconds=2),
                execute=lambda _claim: _async_value({"late": "success"}),
            )
            assert first.outcome is WorkItemRunOutcome.RETRYABLE_FAILURE
            assert final.outcome is WorkItemRunOutcome.FINAL_FAILURE
            assert late.outcome is WorkItemRunOutcome.FINAL_FAILURE

            async with engine.connect() as connection:
                row = (
                    await connection.execute(
                        text(
                            "SELECT w.state, w.attempt, w.lease_owner, w.lease_generation, "
                            "t.state FROM research_work_items w JOIN research_tasks t "
                            "ON t.tenant_key = w.tenant_key AND t.task_id = w.task_id "
                            "WHERE w.tenant_key = :tenant_key "
                            "AND w.work_item_id = :work_item_id"
                        ),
                        {
                            "tenant_key": tenant_key,
                            "work_item_id": item.work_item_id,
                        },
                    )
                ).one()
            assert row == ("failed_final", 2, None, None, expected_state)
    finally:
        await engine.dispose()


async def _async_value(value: object) -> object:
    return value


def test_retry_exhaustion_uses_verified_postgres_evidence_not_celery_state() -> None:
    _migrate()
    asyncio.run(_exercise_retry_exhaustion())


async def _exercise_fail_closed_runtime_boundaries() -> None:
    engine = create_async_engine(_test_database_url())
    try:
        awaiting_tenant = f"work-awaiting-{uuid4()}"
        awaiting_task_id = await _seed_task(
            engine,
            tenant_key=awaiting_tenant,
            state="AWAITING_APPROVAL",
        )
        with pytest.raises(WorkItemIdentityConflict, match="TASK_NOT_EXECUTABLE"):
            await _repository(engine).create_once(
                tenant_key=awaiting_tenant,
                task_id=awaiting_task_id,
                work_item_key="must-not-run",
                work_kind="source_query",
                payload_hash="1" * 64,
                max_attempts=2,
                now=NOW,
                dispatch=True,
            )

        tenant_key = f"work-terminal-{uuid4()}"
        async with engine.connect() as connection:
            base = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(base, datetime)
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            deadline_at=base + timedelta(hours=1),
        )
        repository = _repository(engine)
        item = await repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="lease-boundary",
            work_kind="source_query",
            payload_hash="2" * 64,
            max_attempts=2,
            now=base,
            dispatch=True,
        )

        async def finish_after_physical_expiry(_claim: object) -> object:
            await asyncio.sleep(0.15)
            return {"late": True}

        expired_runner = WorkItemRunner(
            repository,
            lease_duration=timedelta(milliseconds=100),
        )
        with pytest.raises(WorkItemLeaseLost, match="WORK_ITEM_LEASE_LOST"):
            await expired_runner.run(
                work_item_id=item.work_item_id,
                worker_id="worker-finishes-too-late",
                now=base,
                execute=finish_after_physical_expiry,
            )

        async with engine.connect() as connection:
            recovery_clock = (
                await connection.execute(
                    text(
                        "SELECT statement_timestamp(), "
                        "lease_expires_at <= statement_timestamp() "
                        "FROM research_work_items "
                        "WHERE work_item_id = :work_item_id"
                    ),
                    {"work_item_id": item.work_item_id},
                )
            ).one()
        recovery_now = recovery_clock[0]
        assert isinstance(recovery_now, datetime)
        assert recovery_clock[1] is True
        recovered = await WorkItemRecovery(repository, tenant_key=tenant_key).reconcile(
            now=recovery_now,
            minimum_dispatch_age=timedelta(milliseconds=1),
            limit=10,
        )
        assert recovered.requeued == 1
        completed = await WorkItemRunner(
            repository,
            lease_duration=timedelta(seconds=5),
            clock=lambda: recovery_now,
        ).run(
            work_item_id=item.work_item_id,
            worker_id="worker-after-expiry",
            now=recovery_now,
            execute=lambda _claim: _async_value({"late": False}),
        )
        assert completed.outcome is WorkItemRunOutcome.EXECUTED

        with pytest.raises(DBAPIError):
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE research_work_items SET result_hash = :result_hash "
                        "WHERE tenant_key = :tenant_key AND work_item_id = :work_item_id"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "work_item_id": item.work_item_id,
                        "result_hash": "f" * 64,
                    },
                )
    finally:
        await engine.dispose()


def test_unapproved_work_expired_completion_and_terminal_mutation_fail_closed() -> None:
    _migrate()
    asyncio.run(_exercise_fail_closed_runtime_boundaries())


async def _exercise_outbox_replay_exhaustion(
    *,
    task_state: TaskState = TaskState.RUNNING,
    with_publishable_evidence: bool = False,
    expected_task_state: TaskState = TaskState.FAILED_FINAL,
) -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-outbox-exhaust-{uuid4()}"
    try:
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            state=task_state.value,
        )
        if with_publishable_evidence:
            await _seed_publishable_evidence(
                engine,
                tenant_key=tenant_key,
                task_id=task_id,
            )
        repository = _repository(engine)
        item = await repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="never-delivered",
            work_kind="source_query",
            payload_hash="3" * 64,
            max_attempts=2,
            now=NOW,
            dispatch=True,
        )
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE outbox_events SET published_at = :now, "
                    "publish_attempts = max_publish_attempts "
                    "WHERE tenant_key = :tenant_key "
                    "AND aggregate_type = 'research_work_item' "
                    "AND aggregate_id = :work_item_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "work_item_id": str(item.work_item_id),
                    "now": NOW,
                },
            )

        recovered = await WorkItemRecovery(repository, tenant_key=tenant_key).reconcile(
            now=NOW + timedelta(seconds=2),
            minimum_dispatch_age=timedelta(seconds=1),
            limit=10,
        )
        assert recovered.failed_final == 1
        async with engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT w.state, w.safe_error_code, t.state, "
                        "o.dead_lettered_at IS NOT NULL, o.cancelled_at IS NOT NULL "
                        "FROM research_work_items w "
                        "JOIN research_tasks t ON t.tenant_key = w.tenant_key "
                        "AND t.task_id = w.task_id "
                        "JOIN outbox_events o ON o.tenant_key = w.tenant_key "
                        "AND o.aggregate_type = 'research_work_item' "
                        "AND o.aggregate_id = CAST(w.work_item_id AS text) "
                        "WHERE w.tenant_key = :tenant_key "
                        "AND w.work_item_id = :work_item_id"
                    ),
                    {"tenant_key": tenant_key, "work_item_id": item.work_item_id},
                )
            ).one()
            audit_count = await connection.scalar(
                text(
                    "SELECT count(*) FROM audit_events "
                    "WHERE tenant_key = :tenant_key "
                    "AND action = 'outbox.dead_lettered' "
                    "AND task_id = :task_id"
                ),
                {"tenant_key": tenant_key, "task_id": task_id},
            )
        assert row == (
            "failed_final",
            "OUTBOX_REPLAY_EXHAUSTED",
            expected_task_state.value,
            True,
            True,
        )
        assert audit_count == 1
    finally:
        await engine.dispose()


def test_outbox_replay_exhaustion_reaches_audited_postgres_terminal_state() -> None:
    _migrate()
    asyncio.run(_exercise_outbox_replay_exhaustion())


def test_queued_outbox_exhaustion_with_evidence_fails_final_without_illegal_partial() -> None:
    _migrate()
    asyncio.run(
        _exercise_outbox_replay_exhaustion(
            task_state=TaskState.QUEUED,
            with_publishable_evidence=True,
            expected_task_state=TaskState.FAILED_FINAL,
        )
    )


def _settings(
    redis_url: str,
    *,
    database_url: str | None = None,
) -> Settings:
    return Settings.model_construct(
        database_url=SecretStr(database_url or _test_database_url()),
        redis_url=SecretStr(redis_url),
        celery_stage_soft_time_limit_seconds=20,
        celery_stage_hard_time_limit_seconds=30,
        celery_stage_lease_seconds=40,
        celery_stage_max_retries=2,
        celery_publish_max_retries=2,
        celery_retry_base_seconds=1,
        celery_retry_max_seconds=4,
        celery_recovery_interval_seconds=1,
    )


class _Task3TestCardPublisher:
    def __init__(self) -> None:
        self.progress_cards: list[object] = []
        self.completion_cards: list[object] = []

    async def publish_progress_card(self, card: object) -> None:
        self.progress_cards.append(card)

    async def publish_completion_card(self, card: object) -> None:
        self.completion_cards.append(card)


async def _noop_task3_stage_executor(
    _dispatch: object,
    _trace: object,
) -> PreparedStageResult:
    async def persist_output(_session: AsyncSession) -> None:
        return None

    return PreparedStageResult(value={"task3": "noop"}, persist_output=persist_output)


async def _noop_task3_work_item_executor(
    _claim: object,
    _trace: object,
) -> PreparedWorkItemResult:
    async def persist_output(_session: AsyncSession) -> None:
        return None

    return PreparedWorkItemResult(value={"task3": "noop"}, persist_output=persist_output)


def test_full_jitter_retry_is_exponential_and_bounded() -> None:
    retry_delay = full_jitter_retry_delay(
        base_seconds=2,
        max_seconds=10,
        randbelow=lambda upper: upper - 1,
    )

    assert [retry_delay(attempt) for attempt in range(1, 6)] == [
        timedelta(seconds=2),
        timedelta(seconds=4),
        timedelta(seconds=8),
        timedelta(seconds=10),
        timedelta(seconds=10),
    ]
    with pytest.raises(ValueError, match="attempt must be positive"):
        retry_delay(0)


def test_task3_runtime_registers_closed_consumers_and_periodic_maintenance() -> None:
    settings = _settings(
        "redis://127.0.0.1:1/0",
        database_url=(
            "postgresql+asyncpg://ignored:ignored@127.0.0.1:1/ignored_test"
        ),
    )

    async def stage_executor(_dispatch: object, _trace: object) -> object:
        return {"stage": "unused"}

    async def persist_output(_session: AsyncSession) -> None:
        return None

    async def work_executor(
        _claim: object,
        _trace: object,
    ) -> PreparedWorkItemResult:
        return PreparedWorkItemResult(
            value={"work": "unused"},
            persist_output=persist_output,
        )

    runtime = create_task3_celery_runtime(
        settings,
        stage_registry=StageExecutorRegistry(
            {TaskStage.DISPATCH_SUBQUESTIONS: stage_executor}
        ),
        work_item_registry=WorkItemExecutorRegistry(
            {"live_fixture": work_executor}
        ),
    )

    assert {
        "gtm.run_stage",
        "gtm.run_work_item",
        "gtm.maintain_runtime",
        "gtm.render_progress_card",
        "gtm.publish_completion_card",
    }.issubset(runtime.application.tasks)
    assert runtime.application.conf.beat_schedule == {
        "task3-runtime-maintenance": {
            "task": "gtm.maintain_runtime",
            "schedule": 1,
        }
    }


async def _exercise_task3_progress_card_reads_task_state_from_task_row() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"task3-progress-state-{uuid4()}"
    outbox_event_id = uuid4()
    publisher = _Task3TestCardPublisher()
    try:
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            state="VERIFYING",
        )
        await _seed_approved_budget(engine, tenant_key=tenant_key, task_id=task_id)
        async with engine.begin() as connection:
            correlation_id = await connection.scalar(
                text(
                    "SELECT correlation_id FROM research_tasks "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                ),
                {"tenant_key": tenant_key, "task_id": task_id},
            )
            assert correlation_id is not None
            await connection.execute(
                text(
                    "INSERT INTO task_stage_runs "
                    "(tenant_key, task_id, stage_name, stage_revision, state, retryable) "
                    "VALUES (:tenant_key, :task_id, 'collect_sources', 1, 'pending', false)"
                ),
                {"tenant_key": tenant_key, "task_id": task_id},
            )
            await connection.execute(
                text(
                    "INSERT INTO outbox_events "
                    "(tenant_key, outbox_event_id, correlation_id, aggregate_type, "
                    "aggregate_id, event_type, idempotency_key, payload) "
                    "VALUES (:tenant_key, :outbox_event_id, :correlation_id, "
                    "'research_task', :task_id, 'progress-card.requested', "
                    ":idempotency_key, :payload)"
                ),
                {
                    "tenant_key": tenant_key,
                    "outbox_event_id": outbox_event_id,
                    "correlation_id": correlation_id,
                    "task_id": str(task_id),
                    "idempotency_key": f"task3-progress-state:{outbox_event_id}",
                    "payload": json.dumps(
                        {
                            "task_state": "RUNNING",
                            "stage_name": "collect_sources",
                            "stage_revision": 1,
                        },
                        ensure_ascii=False,
                        separators=(",", ":"),
                    ),
                },
            )

        runtime = create_task3_celery_runtime(
            _settings(
                _test_redis_url(),
                database_url=_test_database_url(),
            ),
            stage_registry=StageExecutorRegistry(
                {TaskStage.COLLECT_SOURCES: _noop_task3_stage_executor}
            ),
            work_item_registry=WorkItemExecutorRegistry(
                {"task3-noop": _noop_task3_work_item_executor}
            ),
            card_publisher=publisher,
        )
        await asyncio.to_thread(
            runtime.application.tasks["gtm.render_progress_card"].run,
            tenant_key,
            str(outbox_event_id),
        )

        assert len(publisher.progress_cards) == 1
        progress_card = publisher.progress_cards[0]
        assert "VERIFYING" in str(progress_card.idempotency_key)
    finally:
        await engine.dispose()


def test_task3_progress_card_reads_task_state_from_task_row() -> None:
    _migrate()
    asyncio.run(_exercise_task3_progress_card_reads_task_state_from_task_row())


async def _exercise_task3_completion_card_uses_report_rows() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"task3-completion-card-{uuid4()}"
    report_id = uuid4()
    outbox_event_id = uuid4()
    publisher = _Task3TestCardPublisher()
    try:
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            state="COMPLETED",
        )
        contract_id = await _seed_approved_budget(
            engine,
            tenant_key=tenant_key,
            task_id=task_id,
        )
        async with engine.begin() as connection:
            correlation_id = await connection.scalar(
                text(
                    "SELECT correlation_id FROM research_tasks "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                ),
                {"tenant_key": tenant_key, "task_id": task_id},
            )
            assert correlation_id is not None
            await connection.execute(
                text(
                    "INSERT INTO reports "
                    "(tenant_key, report_id, task_id, title, status, current_version) "
                    "VALUES (:tenant_key, :report_id, :task_id, 'Task3 report', 'ready', 1)"
                ),
                {"tenant_key": tenant_key, "report_id": report_id, "task_id": task_id},
            )
            await connection.execute(
                text(
                    "INSERT INTO report_versions "
                    "(tenant_key, report_id, version, content_hash, artifact_key, "
                    "media_type, status, summary) "
                    "VALUES (:tenant_key, :report_id, 1, :content_hash, "
                    "'reports/task3-report.html', 'text/html', 'ready', :summary)"
                ),
                {
                    "tenant_key": tenant_key,
                    "report_id": report_id,
                    "content_hash": "a" * 64,
                    "summary": "任务完成摘要",
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO outbox_events "
                    "(tenant_key, outbox_event_id, correlation_id, aggregate_type, "
                    "aggregate_id, event_type, idempotency_key, payload) "
                    "VALUES (:tenant_key, :outbox_event_id, :correlation_id, "
                    "'research_task', :task_id, 'completion-card.requested', "
                    ":idempotency_key, :payload)"
                ),
                {
                    "tenant_key": tenant_key,
                    "outbox_event_id": outbox_event_id,
                    "correlation_id": correlation_id,
                    "task_id": str(task_id),
                    "idempotency_key": f"task3-completion:{outbox_event_id}",
                    "payload": json.dumps(
                        {
                            "task_id": str(task_id),
                            "report_id": str(report_id),
                            "report_version": 1,
                        },
                        ensure_ascii=False,
                        separators=(",", ":"),
                    ),
                },
            )

        await _seed_card_dossier_and_manifest(
            engine,
            tenant_key=tenant_key,
            task_id=task_id,
            contract_id=contract_id,
            report_id=report_id,
            summary="任务完成摘要",
        )

        runtime = create_task3_celery_runtime(
            _settings(
                _test_redis_url(),
                database_url=_test_database_url(),
            ),
            stage_registry=StageExecutorRegistry(
                {TaskStage.COLLECT_SOURCES: _noop_task3_stage_executor}
            ),
            work_item_registry=WorkItemExecutorRegistry(
                {"task3-noop": _noop_task3_work_item_executor}
            ),
            card_publisher=publisher,
        )
        await asyncio.to_thread(
            runtime.application.tasks["gtm.publish_completion_card"].run,
            tenant_key,
            str(outbox_event_id),
        )

        assert len(publisher.completion_cards) == 1
        completion_card = publisher.completion_cards[0]
        assert completion_card.idempotency_key == (
            f"completion-card:{task_id}:{report_id}:1"
        )
        body = completion_card.payload["body"]["elements"]
        assert body[1]["text"]["content"] == "任务完成摘要"
        assert body[6]["text"]["content"] == "报告版本：1"
        assert body[7]["text"]["content"] == "报告状态：ready"
        assert all("actions" not in element for element in body)
        disabled_notes = [
            element["elements"][0]["content"]
            for element in body
            if element["tag"] == "note"
        ]
        assert (
            "报告链接暂未开放，报告查看功能等待授权开通。" in disabled_notes
        )
        assert (
            "报告操作暂未开放，操作功能等待授权开通。" in disabled_notes
        )
    finally:
        await engine.dispose()


def test_task3_completion_card_uses_report_rows() -> None:
    _migrate()
    asyncio.run(_exercise_task3_completion_card_uses_report_rows())


async def _seed_live_item() -> tuple[str, UUID, UUID]:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-live-{uuid4()}"
    try:
        task_id = await _seed_task(engine, tenant_key=tenant_key)
        item = await _repository(engine).create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="live",
            work_kind="live_fixture",
            payload_hash="c" * 64,
            max_attempts=2,
            now=datetime.now(UTC),
            dispatch=True,
        )
        return tenant_key, task_id, item.work_item_id
    finally:
        await engine.dispose()


async def _live_state(work_item_id: UUID) -> tuple[str, int]:
    engine = create_async_engine(_test_database_url())
    try:
        async with engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT w.state, count(r.worker_run_id) "
                        "FROM research_work_items w LEFT JOIN research_worker_runs r "
                        "ON r.tenant_key = w.tenant_key AND r.task_id = w.task_id "
                        "AND r.work_item_id = w.work_item_id "
                        "WHERE w.work_item_id = :work_item_id GROUP BY w.state"
                    ),
                    {"work_item_id": work_item_id},
                )
            ).one()
        return str(row[0]), int(row[1])
    finally:
        await engine.dispose()


async def _seed_unrelated_outbox(tenant_key: str, task_id: UUID) -> UUID:
    engine = create_async_engine(_test_database_url())
    outbox_event_id = uuid4()
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO outbox_events "
                    "(tenant_key, outbox_event_id, aggregate_type, aggregate_id, "
                    "event_type, idempotency_key, payload) VALUES "
                    "(:tenant_key, :outbox_event_id, 'research_task', :task_id, "
                    "'report.requested', :idempotency_key, CAST('{}' AS jsonb))"
                ),
                {
                    "tenant_key": tenant_key,
                    "outbox_event_id": outbox_event_id,
                    "task_id": str(task_id),
                    "idempotency_key": f"unrelated-report:{outbox_event_id}",
                },
            )
        return outbox_event_id
    finally:
        await engine.dispose()


async def _unrelated_outbox_state(
    tenant_key: str,
    outbox_event_id: UUID,
) -> tuple[int, bool]:
    engine = create_async_engine(_test_database_url())
    try:
        async with engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT publish_attempts, published_at IS NULL "
                        "FROM outbox_events WHERE tenant_key = :tenant_key "
                        "AND outbox_event_id = :outbox_event_id"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "outbox_event_id": outbox_event_id,
                    },
                )
            ).one()
        return int(row[0]), bool(row[1])
    finally:
        await engine.dispose()


def test_formal_runtime_retries_through_registered_maintenance_and_real_worker() -> None:
    _migrate()
    redis_url = _test_redis_url()
    redis = Redis.from_url(redis_url)
    redis.flushdb()
    tenant_key, task_id, work_item_id = asyncio.run(_seed_live_item())
    unrelated_outbox_id = asyncio.run(_seed_unrelated_outbox(tenant_key, task_id))
    calls = 0

    async def stage_executor(_dispatch: object, _trace: object) -> object:
        return {"stage": "unused"}

    async def persist_output(_session: AsyncSession) -> None:
        return None

    async def work_executor(
        _claim: object,
        _trace: object,
    ) -> PreparedWorkItemResult:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RetryableWorkItemError("TRANSIENT_LIVE_FIXTURE")
        return PreparedWorkItemResult(
            value={"live": "recovered"},
            persist_output=persist_output,
        )

    runtime = create_task3_celery_runtime(
        _settings(redis_url),
        stage_registry=StageExecutorRegistry(
            {TaskStage.DISPATCH_SUBQUESTIONS: stage_executor}
        ),
        work_item_registry=WorkItemExecutorRegistry(
            {"live_fixture": work_executor}
        ),
        tenant_key=tenant_key,
    )
    application = runtime.application
    queue_name = f"task3-formal-{uuid4()}"
    application.conf.update(
        task_always_eager=False,
        task_default_queue=queue_name,
    )
    first_maintenance = asyncio.run(runtime.maintenance())
    assert first_maintenance["outbox_published"] == 1
    redis.flushdb()
    time.sleep(1.05)
    loss_recovery = asyncio.run(runtime.maintenance())
    assert loss_recovery["work_requeued"] == 1
    assert loss_recovery["outbox_published"] == 1

    with start_worker(
        application,
        pool="solo",
        concurrency=1,
        queues=[queue_name],
        perform_ping_check=False,
        loglevel="WARNING",
    ):
        first_attempt_deadline = time.monotonic() + 10
        while time.monotonic() < first_attempt_deadline:
            state, runs = asyncio.run(_live_state(work_item_id))
            if state == "failed_retryable":
                assert runs == 1
                break
            time.sleep(0.1)
        else:
            pytest.fail("formal Task 3 worker did not persist retryable failure")

        time.sleep(1.05)
        application.send_task("gtm.maintain_runtime")
        final_deadline = time.monotonic() + 10
        while time.monotonic() < final_deadline:
            state, runs = asyncio.run(_live_state(work_item_id))
            if state == "succeeded":
                assert runs == 2
                break
            time.sleep(0.1)
        else:
            pytest.fail("formal Task 3 runtime did not converge after retry")

    assert calls == 2
    assert asyncio.run(_live_state(work_item_id)) == ("succeeded", 2)
    assert asyncio.run(
        _unrelated_outbox_state(tenant_key, unrelated_outbox_id)
    ) == (0, True)
    redis.flushdb()


async def _exercise_cancelled_live_stage_converges_after_crash() -> None:
    engine = create_async_engine(_test_database_url())
    live_tenant_key = f"work-stage-cancel-live-{uuid4()}"
    expired_tenant_key = f"work-stage-cancel-expired-{uuid4()}"
    try:
        async with engine.connect() as connection:
            database_now = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(database_now, datetime)
        session_factory = create_session_factory(engine)
        repository = TaskRepository(session_factory, AuditService(session_factory))

        live_task_id = await _seed_task(
            engine,
            tenant_key=live_tenant_key,
            deadline_at=database_now + timedelta(hours=3),
        )
        live_stage_run_id = await repository.enqueue_stage(
            tenant_key=live_tenant_key,
            task_id=live_task_id,
            stage_name=TaskStage.COLLECT_SOURCES,
            stage_revision=1,
            now=database_now,
        )
        live_claim = await repository.claim_stage(
            tenant_key=live_tenant_key,
            task_id=live_task_id,
            stage_name=TaskStage.COLLECT_SOURCES,
            stage_revision=1,
            worker_id="crashed-stage-worker",
            now=database_now,
            lease_expires_at=database_now + timedelta(minutes=10),
        )
        assert live_claim.lease_generation is not None

        requested = await repository.request_cancel(
            tenant_key=live_tenant_key,
            task_id=live_task_id,
            expected_row_version=1,
            now=database_now + timedelta(seconds=1),
        )
        assert requested.state is TaskState.RUNNING
        assert await repository.reconcile_cancelled_stages(
            now=database_now + timedelta(hours=2),
            limit=10,
            tenant_key=live_tenant_key,
        ) == (0, 0)

        async with engine.connect() as connection:
            live = (
                await connection.execute(
                    text(
                        "SELECT t.state, s.state, "
                        "s.lease_expires_at > statement_timestamp(), "
                        "o.cancelled_at IS NULL "
                        "FROM research_tasks t JOIN task_stage_runs s "
                        "ON s.tenant_key = t.tenant_key AND s.task_id = t.task_id "
                        "JOIN outbox_events o "
                        "ON o.tenant_key = s.tenant_key "
                        "AND o.aggregate_id = CAST(s.stage_run_id AS text) "
                        "WHERE s.stage_run_id = :stage_run_id"
                    ),
                    {"stage_run_id": live_stage_run_id},
                )
            ).one()
        assert live == ("RUNNING", "running", True, True)

        expired_task_id = await _seed_task(
            engine,
            tenant_key=expired_tenant_key,
            deadline_at=database_now + timedelta(hours=3),
        )
        await repository.enqueue_stage(
            tenant_key=expired_tenant_key,
            task_id=expired_task_id,
            stage_name=TaskStage.COLLECT_SOURCES,
            stage_revision=1,
            now=database_now - timedelta(minutes=2),
        )
        expired_claim = await repository.claim_stage(
            tenant_key=expired_tenant_key,
            task_id=expired_task_id,
            stage_name=TaskStage.COLLECT_SOURCES,
            stage_revision=1,
            worker_id="expired-stage-worker",
            now=database_now - timedelta(minutes=2),
            lease_expires_at=database_now - timedelta(minutes=1),
        )
        assert expired_claim.lease_generation is not None
        await repository.request_cancel(
            tenant_key=expired_tenant_key,
            task_id=expired_task_id,
            expected_row_version=1,
            now=database_now,
        )

        assert await repository.reconcile_cancelled_stages(
            now=database_now,
            limit=10,
            tenant_key=expired_tenant_key,
        ) == (1, 1)
        async with engine.connect() as connection:
            settled = (
                await connection.execute(
                    text(
                        "SELECT t.state, s.state, s.safe_error_code, "
                        "o.cancelled_at IS NOT NULL "
                        "FROM research_tasks t JOIN task_stage_runs s "
                        "ON s.tenant_key = t.tenant_key AND s.task_id = t.task_id "
                        "JOIN outbox_events o ON o.tenant_key = s.tenant_key "
                        "AND o.aggregate_id = CAST(s.stage_run_id AS text) "
                        "WHERE t.tenant_key = :tenant_key AND t.task_id = :task_id"
                    ),
                    {
                        "tenant_key": expired_tenant_key,
                        "task_id": expired_task_id,
                    },
                )
            ).one()
        assert settled == ("CANCELLED", "cancelled", "TASK_CANCELLED", True)
    finally:
        await engine.dispose()


def test_cancelled_live_stage_crash_converges_after_lease_expiry() -> None:
    _migrate()
    asyncio.run(_exercise_cancelled_live_stage_converges_after_crash())


class _AlwaysFailPublisher:
    async def publish(self, _message: object) -> None:
        raise BrokerPublishError("REDIS_UNAVAILABLE")


async def _exercise_direct_stage_dead_letter_converges(
    *,
    task_state: TaskState = TaskState.RUNNING,
    stage_name: TaskStage = TaskStage.COLLECT_SOURCES,
    expected_task_state: TaskState = TaskState.FAILED_FINAL,
) -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-stage-direct-dead-{uuid4()}"
    try:
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            state=task_state.value,
        )
        session_factory = create_session_factory(engine)
        audit_service = AuditService(session_factory)
        repository = TaskRepository(session_factory, audit_service)
        stage_run_id = await repository.enqueue_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=stage_name,
            stage_revision=1,
            now=datetime.now(UTC),
        )
        async with engine.connect() as connection:
            max_attempts = await connection.scalar(
                text(
                    "SELECT max_publish_attempts FROM outbox_events "
                    "WHERE tenant_key = :tenant_key AND aggregate_id = :aggregate_id"
                ),
                {"tenant_key": tenant_key, "aggregate_id": str(stage_run_id)},
            )
        assert isinstance(max_attempts, int)
        dispatch_at = datetime.now(UTC) + timedelta(seconds=1)
        dispatcher = OutboxDispatcher(
            session_factory=session_factory,
            audit_service=audit_service,
            publisher=_AlwaysFailPublisher(),
            worker_id="dead-letter-publisher",
            tenant_key=tenant_key,
            event_types=frozenset({"task.stage.dispatch"}),
            lease_duration=timedelta(seconds=10),
            retry_delay=timedelta(0),
            clock=lambda: dispatch_at,
        )
        result = None
        for _attempt in range(max_attempts):
            result = await dispatcher.dispatch_once(now=dispatch_at, limit=1)
        assert result is not None and result.dead_lettered == 1

        reconciler = OutboxReconciler(
            session_factory,
            audit_service,
            tenant_key=tenant_key,
        )
        assert await reconciler.finalize_dead_lettered_stage_dispatches(
            store=repository,
            now=dispatch_at,
            limit=10,
        ) == 1
        assert await reconciler.finalize_dead_lettered_stage_dispatches(
            store=repository,
            now=dispatch_at,
            limit=10,
        ) == 0

        async with engine.connect() as connection:
            state = (
                await connection.execute(
                    text(
                        "SELECT t.state, s.state, s.retryable, s.safe_error_code "
                        "FROM research_tasks t JOIN task_stage_runs s "
                        "ON s.tenant_key = t.tenant_key AND s.task_id = t.task_id "
                        "WHERE s.stage_run_id = :stage_run_id"
                    ),
                    {"stage_run_id": stage_run_id},
                )
            ).one()
            audits = await connection.scalar(
                text(
                    "SELECT count(*) FROM audit_events "
                    "WHERE tenant_key = :tenant_key "
                    "AND action = 'outbox.dead_lettered'"
                ),
                {"tenant_key": tenant_key},
            )
            canonical_correlation = await connection.scalar(
                text(
                    "SELECT correlation_id FROM research_tasks "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                ),
                {"tenant_key": tenant_key, "task_id": task_id},
            )
            outbox_correlation = await connection.scalar(
                text(
                    "SELECT correlation_id FROM outbox_events "
                    "WHERE tenant_key = :tenant_key AND aggregate_id = :aggregate_id"
                ),
                {"tenant_key": tenant_key, "aggregate_id": str(stage_run_id)},
            )
            audit_correlations = (
                await connection.execute(
                    text(
                        "SELECT action, correlation_id FROM audit_events "
                        "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                        "AND action IN ('outbox.dead_lettered', 'task.transition')"
                    ),
                    {"tenant_key": tenant_key, "task_id": task_id},
                )
            ).all()
        assert state == (
            expected_task_state.value,
            "failed",
            False,
            "STAGE_DISPATCH_EXHAUSTED",
        )
        assert audits == 1
        assert isinstance(canonical_correlation, UUID)
        assert outbox_correlation == canonical_correlation
        assert {row.action for row in audit_correlations} == {
            "outbox.dead_lettered",
            "task.transition",
        }
        assert all(
            row.correlation_id == canonical_correlation
            for row in audit_correlations
        )
    finally:
        await engine.dispose()


def test_direct_stage_publish_exhaustion_is_audited_and_terminal() -> None:
    _migrate()
    asyncio.run(_exercise_direct_stage_dead_letter_converges())


def test_await_approval_publish_exhaustion_marks_parent_stale() -> None:
    _migrate()
    asyncio.run(
        _exercise_direct_stage_dead_letter_converges(
            task_state=TaskState.AWAITING_APPROVAL,
            stage_name=TaskStage.AWAIT_APPROVAL,
            expected_task_state=TaskState.STALE,
        )
    )


async def _exercise_replay_dead_letter_backlog_does_not_starve(
    *,
    task_state: TaskState = TaskState.RUNNING,
    stage_name: TaskStage = TaskStage.COLLECT_SOURCES,
    expected_task_state: TaskState = TaskState.FAILED_FINAL,
) -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-stage-replay-dead-{uuid4()}"
    try:
        async with engine.connect() as connection:
            replay_at = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(replay_at, datetime)
        session_factory = create_session_factory(engine)
        audit_service = AuditService(session_factory)
        repository = TaskRepository(session_factory, audit_service)
        task_ids: list[UUID] = []
        stage_ids: list[UUID] = []
        for ordinal in range(2):
            task_id = (
                await _seed_task(
                    engine,
                    tenant_key=tenant_key,
                    state=task_state.value,
                )
                if ordinal == 0
                else await _seed_task_in_existing_tenant(
                    engine,
                    tenant_key=tenant_key,
                    state=task_state.value,
                )
            )
            task_ids.append(task_id)
            stage_ids.append(
                await repository.enqueue_stage(
                    tenant_key=tenant_key,
                    task_id=task_id,
                    stage_name=stage_name,
                    stage_revision=1,
                    now=replay_at,
                )
            )
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE outbox_events SET published_at = :published_at, "
                    "publish_attempts = max_publish_attempts "
                    "WHERE aggregate_id IN (:first_stage_id, :second_stage_id)"
                ),
                {
                    "published_at": replay_at - timedelta(minutes=1),
                    "first_stage_id": str(stage_ids[0]),
                    "second_stage_id": str(stage_ids[1]),
                },
            )

        reconciler = OutboxReconciler(
            session_factory,
            audit_service,
            tenant_key=tenant_key,
        )
        await reconciler.requeue_unconsumed_stage_dispatches(
            now=replay_at,
            minimum_age=timedelta(seconds=1),
            limit=10,
        )
        assert await reconciler.finalize_dead_lettered_stage_dispatches(
            store=repository,
            now=replay_at,
            limit=1,
        ) == 1
        assert await reconciler.finalize_dead_lettered_stage_dispatches(
            store=repository,
            now=replay_at,
            limit=1,
        ) == 1
        assert await reconciler.finalize_dead_lettered_stage_dispatches(
            store=repository,
            now=replay_at,
            limit=1,
        ) == 0

        async with engine.connect() as connection:
            states = (
                await connection.execute(
                    text(
                        "SELECT state FROM research_tasks "
                        "WHERE task_id IN (:first_task_id, :second_task_id) "
                        "ORDER BY task_id"
                    ),
                    {
                        "first_task_id": task_ids[0],
                        "second_task_id": task_ids[1],
                    },
                )
            ).scalars().all()
            audits = await connection.scalar(
                text(
                    "SELECT count(*) FROM audit_events "
                    "WHERE action = 'outbox.dead_lettered' "
                    "AND task_id IN (:first_task_id, :second_task_id)"
                ),
                {
                    "first_task_id": task_ids[0],
                    "second_task_id": task_ids[1],
                },
            )
        assert states == [expected_task_state.value, expected_task_state.value]
        assert audits == 2
    finally:
        await engine.dispose()


def test_replay_exhaustion_is_audited_and_backlog_progresses_past_limit() -> None:
    _migrate()
    asyncio.run(_exercise_replay_dead_letter_backlog_does_not_starve())


def test_await_approval_replay_exhaustion_marks_parent_stale() -> None:
    _migrate()
    asyncio.run(
        _exercise_replay_dead_letter_backlog_does_not_starve(
            task_state=TaskState.AWAITING_APPROVAL,
            stage_name=TaskStage.AWAIT_APPROVAL,
            expected_task_state=TaskState.STALE,
        )
    )


async def _exercise_terminal_stage_history_does_not_starve_replay_limit() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-stage-replay-terminal-backlog-{uuid4()}"
    terminal_stage_ids: list[UUID] = []
    try:
        async with engine.connect() as connection:
            base = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(base, datetime)
        session_factory = create_session_factory(engine)
        repository = TaskRepository(
            session_factory,
            AuditService(session_factory),
        )
        for ordinal in range(3):
            task_id = (
                await _seed_task(engine, tenant_key=tenant_key)
                if ordinal == 0
                else await _seed_task_in_existing_tenant(
                    engine,
                    tenant_key=tenant_key,
                )
            )
            stage_run_id = await repository.enqueue_stage(
                tenant_key=tenant_key,
                task_id=task_id,
                stage_name=TaskStage.COLLECT_SOURCES,
                stage_revision=1,
                now=base,
            )
            claim = await repository.claim_stage(
                tenant_key=tenant_key,
                task_id=task_id,
                stage_name=TaskStage.COLLECT_SOURCES,
                stage_revision=1,
                worker_id=f"terminal-stage-{ordinal}",
                now=base,
                lease_expires_at=base + timedelta(minutes=5),
            )
            await repository.succeed_stage(
                claim=claim,
                worker_id=f"terminal-stage-{ordinal}",
                result_hash=f"{ordinal + 1:x}" * 64,
                now=base + timedelta(seconds=1),
                persist_output=None,
                next_stage=None,
                emit_report_intent=False,
            )
            terminal_stage_ids.append(stage_run_id)

        target_task_id = await _seed_task_in_existing_tenant(
            engine,
            tenant_key=tenant_key,
        )
        target_stage_id = await repository.enqueue_stage(
            tenant_key=tenant_key,
            task_id=target_task_id,
            stage_name=TaskStage.COLLECT_SOURCES,
            stage_revision=1,
            now=base,
        )
        replay_at = base
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE outbox_events SET published_at = :published_at, "
                    "publish_attempts = 1 WHERE tenant_key = :tenant_key "
                    "AND aggregate_id = ANY(:stage_ids)"
                ),
                {
                    "tenant_key": tenant_key,
                    "stage_ids": [str(stage_id) for stage_id in terminal_stage_ids],
                    "published_at": replay_at - timedelta(minutes=5),
                },
            )
            await connection.execute(
                text(
                    "UPDATE outbox_events SET published_at = :published_at, "
                    "publish_attempts = 1 WHERE tenant_key = :tenant_key "
                    "AND aggregate_id = :stage_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "stage_id": str(target_stage_id),
                    "published_at": replay_at - timedelta(minutes=4),
                },
            )

        reconciler = OutboxReconciler(
            session_factory,
            AuditService(session_factory),
            tenant_key=tenant_key,
        )
        assert await reconciler.requeue_unconsumed_stage_dispatches(
            now=replay_at,
            minimum_age=timedelta(seconds=1),
            limit=3,
        ) == 1

        async with engine.connect() as connection:
            rows = (
                await connection.execute(
                    text(
                        "SELECT aggregate_id, published_at IS NULL "
                        "FROM outbox_events WHERE tenant_key = :tenant_key "
                        "AND event_type = 'task.stage.dispatch'"
                    ),
                    {"tenant_key": tenant_key},
                )
            ).all()
        replay_state = {UUID(row.aggregate_id): row[1] for row in rows}
        assert replay_state[target_stage_id] is True
        assert all(replay_state[stage_id] is False for stage_id in terminal_stage_ids)
    finally:
        await engine.dispose()


def test_terminal_stage_history_does_not_starve_replay_limit() -> None:
    _migrate()
    asyncio.run(_exercise_terminal_stage_history_does_not_starve_replay_limit())


async def _exercise_verifying_stage_failure_routes_parent() -> None:
    engine = create_async_engine(_test_database_url())
    try:
        for has_evidence, expected_state in (
            (False, "FAILED_FINAL"),
            (True, "PARTIAL"),
        ):
            tenant_key = f"work-verifying-stage-{has_evidence}-{uuid4()}"
            task_id = await _seed_task(
                engine,
                tenant_key=tenant_key,
                state="VERIFYING",
            )
            if has_evidence:
                await _seed_publishable_evidence(
                    engine,
                    tenant_key=tenant_key,
                    task_id=task_id,
                )
            session_factory = create_session_factory(engine)
            repository = TaskRepository(
                session_factory,
                AuditService(session_factory),
            )
            base = datetime.now(UTC)
            claim = await repository.claim_stage(
                tenant_key=tenant_key,
                task_id=task_id,
                stage_name=TaskStage.ADJUDICATE_CLAIMS,
                stage_revision=1,
                worker_id="verifying-stage-worker",
                now=base,
                lease_expires_at=base + timedelta(seconds=10),
            )
            await repository.fail_stage(
                claim=claim,
                worker_id="verifying-stage-worker",
                now=base + timedelta(seconds=1),
                retryable=False,
                safe_error_code="ADJUDICATION_FAILED",
            )
            async with engine.connect() as connection:
                state = await connection.scalar(
                    text(
                        "SELECT state FROM research_tasks "
                        "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                    ),
                    {"tenant_key": tenant_key, "task_id": task_id},
                )
            assert state == expected_state
    finally:
        await engine.dispose()


def test_verifying_stage_failure_routes_to_partial_or_final() -> None:
    _migrate()
    asyncio.run(_exercise_verifying_stage_failure_routes_parent())


async def _exercise_expired_stage_fence_rolls_back_prepared_output() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-stage-output-fence-{uuid4()}"
    output_event_id = uuid4()
    try:
        async with engine.connect() as connection:
            base = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(base, datetime)
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            deadline_at=base + timedelta(hours=1),
        )
        session_factory = create_session_factory(engine)
        repository = TaskRepository(session_factory, AuditService(session_factory))
        claim = await repository.claim_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=TaskStage.COLLECT_SOURCES,
            stage_revision=1,
            worker_id="expired-output-worker",
            now=base - timedelta(minutes=2),
            lease_expires_at=base - timedelta(minutes=1),
        )

        async def persist_output(session: AsyncSession) -> None:
            await session.execute(
                text(
                    "INSERT INTO outbox_events "
                    "(tenant_key, outbox_event_id, correlation_id, aggregate_type, "
                    "aggregate_id, event_type, idempotency_key, payload) VALUES "
                    "(:tenant_key, :outbox_event_id, :correlation_id, "
                    "'research_task', :task_id, 'report.requested', "
                    ":idempotency_key, CAST('{}' AS jsonb))"
                ),
                {
                    "tenant_key": tenant_key,
                    "outbox_event_id": output_event_id,
                    "correlation_id": claim.correlation_id,
                    "task_id": str(task_id),
                    "idempotency_key": f"expired-output:{task_id}",
                },
            )

        with pytest.raises(InvalidTransition):
            await repository.succeed_stage(
                claim=claim,
                worker_id="expired-output-worker",
                result_hash="f" * 64,
                now=base,
                persist_output=persist_output,
                next_stage=None,
                emit_report_intent=False,
            )
        async with engine.connect() as connection:
            output_count = await connection.scalar(
                text(
                    "SELECT count(*) FROM outbox_events "
                    "WHERE outbox_event_id = :outbox_event_id"
                ),
                {"outbox_event_id": output_event_id},
            )
        assert output_count == 0
    finally:
        await engine.dispose()


def test_expired_stage_fence_rolls_back_prepared_output() -> None:
    _migrate()
    asyncio.run(_exercise_expired_stage_fence_rolls_back_prepared_output())


async def _exercise_terminal_parent_blocks_followup_work() -> None:
    engine = create_async_engine(_test_database_url())
    try:
        for outcome in ("succeed", "fail"):
            tenant_key = f"work-parent-terminal-{outcome}-{uuid4()}"
            async with engine.connect() as connection:
                base = await connection.scalar(text("SELECT statement_timestamp()"))
            assert isinstance(base, datetime)
            task_id = await _seed_task(
                engine,
                tenant_key=tenant_key,
                deadline_at=base + timedelta(hours=1),
            )
            session_factory = create_session_factory(engine)
            audit_service = AuditService(session_factory)
            work_repository = WorkItemRepository(session_factory, audit_service)
            task_repository = TaskRepository(session_factory, audit_service)
            first = await work_repository.create_once(
                tenant_key=tenant_key,
                task_id=task_id,
                work_item_key="first",
                work_kind="source_query",
                payload_hash="6" * 64,
                max_attempts=2,
                now=base,
                dispatch=True,
            )
            next_item = await work_repository.create_once(
                tenant_key=tenant_key,
                task_id=task_id,
                work_item_key="next",
                work_kind="normalize",
                payload_hash="7" * 64,
                max_attempts=2,
                now=base,
                dispatch=False,
            )
            claim = await work_repository.claim(
                work_item_id=first.work_item_id,
                worker_id=f"terminal-{outcome}-worker",
                now=base,
                lease_duration=timedelta(minutes=10),
            )
            await task_repository.transition(
                tenant_key=tenant_key,
                task_id=task_id,
                expected_row_version=1,
                target_state=TaskState.FAILED_FINAL,
                now=base + timedelta(milliseconds=100),
                retry_delay=timedelta(0),
            )
            if outcome == "succeed":
                await work_repository.succeed(
                    claim,
                    worker_id=f"terminal-{outcome}-worker",
                    result_hash="8" * 64,
                    now=base + timedelta(seconds=1),
                    next_work_item_id=next_item.work_item_id,
                )
            else:
                failed = await work_repository.fail(
                    claim,
                    worker_id=f"terminal-{outcome}-worker",
                    now=base + timedelta(seconds=1),
                    retryable=True,
                    retry_delay=timedelta(0),
                    safe_error_code="TRANSIENT_AFTER_TERMINAL",
                )
                assert failed.state.value == "failed_final"

            async with engine.connect() as connection:
                next_dispatches = await connection.scalar(
                    text(
                        "SELECT count(*) FROM outbox_events "
                        "WHERE tenant_key = :tenant_key "
                        "AND aggregate_id = :aggregate_id "
                        "AND event_type = 'research.work_item.dispatch'"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "aggregate_id": str(next_item.work_item_id),
                    },
                )
                task_state = await connection.scalar(
                    text(
                        "SELECT state FROM research_tasks "
                        "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                    ),
                    {"tenant_key": tenant_key, "task_id": task_id},
                )
                first_failure = (
                    await connection.execute(
                        text(
                            "SELECT state, safe_error_code FROM research_work_items "
                            "WHERE tenant_key = :tenant_key "
                            "AND work_item_id = :work_item_id"
                        ),
                        {
                            "tenant_key": tenant_key,
                            "work_item_id": first.work_item_id,
                        },
                    )
                ).one()
            assert next_dispatches == 0
            assert task_state == "FAILED_FINAL"
            if outcome == "fail":
                assert first_failure == ("failed_final", "TASK_NOT_EXECUTABLE")
    finally:
        await engine.dispose()


def test_terminal_parent_never_rearms_or_dispatches_followup_work() -> None:
    _migrate()
    asyncio.run(_exercise_terminal_parent_blocks_followup_work())


async def _exercise_recovery_preserves_live_outbox_fence() -> None:
    engine = create_async_engine(_test_database_url())
    runtime_engine = create_database_engine(_test_database_url())
    tenant_key = f"work-live-outbox-recovery-{uuid4()}"
    base = datetime.now(UTC)
    try:
        task_id = await _seed_task(engine, tenant_key=tenant_key)
        item = await _repository(engine).create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key="live-outbox",
            work_kind="source_query",
            payload_hash="9" * 64,
            max_attempts=2,
            now=base,
            dispatch=True,
        )
        runtime_factory = create_session_factory(runtime_engine)
        repository = WorkItemRepository(
            runtime_factory,
            AuditService(runtime_factory),
        )
        generation = uuid4()
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE outbox_events SET lease_owner = 'blocking-publisher', "
                    "lease_generation = :generation, lease_expires_at = :expires_at "
                    "WHERE tenant_key = :tenant_key AND aggregate_id = :aggregate_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "aggregate_id": str(item.work_item_id),
                    "generation": generation,
                    "expires_at": base + timedelta(seconds=10),
                },
            )
        recovery = WorkItemRecovery(repository, tenant_key=tenant_key)
        live = await recovery.reconcile(
            now=base + timedelta(seconds=1),
            minimum_dispatch_age=timedelta(milliseconds=1),
            limit=10,
        )
        assert live.requeued == 0
        async with engine.connect() as connection:
            live_fence = (
                await connection.execute(
                    text(
                        "SELECT lease_owner, lease_generation FROM outbox_events "
                        "WHERE tenant_key = :tenant_key AND aggregate_id = :aggregate_id"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "aggregate_id": str(item.work_item_id),
                    },
                )
            ).one()
        assert live_fence == ("blocking-publisher", generation)

        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE outbox_events SET lease_expires_at = :expires_at "
                    "WHERE tenant_key = :tenant_key AND aggregate_id = :aggregate_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "aggregate_id": str(item.work_item_id),
                    "expires_at": datetime.now(UTC) - timedelta(seconds=1),
                },
            )
        expired = await recovery.reconcile(
            now=base + timedelta(seconds=11),
            minimum_dispatch_age=timedelta(milliseconds=1),
            limit=10,
        )
        assert expired.requeued == 1
        async with engine.connect() as connection:
            cleared = (
                await connection.execute(
                    text(
                        "SELECT lease_owner, lease_generation FROM outbox_events "
                        "WHERE tenant_key = :tenant_key AND aggregate_id = :aggregate_id"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "aggregate_id": str(item.work_item_id),
                    },
                )
            ).one()
        assert cleared == (None, None)
    finally:
        await runtime_engine.dispose()
        await engine.dispose()


def test_recovery_never_clears_a_live_outbox_publisher_fence() -> None:
    _migrate()
    asyncio.run(_exercise_recovery_preserves_live_outbox_fence())


async def _exercise_expired_worker_run_terminalization(
    terminalization: str,
) -> tuple[str, str, str]:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"work-terminal-worker-run-{terminalization}-{uuid4()}"
    try:
        async with engine.connect() as connection:
            base = await connection.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(base, datetime)
        claim_at = base - timedelta(minutes=2)
        terminal_at = base + timedelta(seconds=2)
        task_id = await _seed_task(
            engine,
            tenant_key=tenant_key,
            deadline_at=(
                base + timedelta(seconds=1)
                if terminalization == "deadline"
                else None
            ),
        )
        session_factory = create_session_factory(engine)
        repository = WorkItemRepository(
            session_factory,
            AuditService(session_factory),
        )
        item = await repository.create_once(
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_key=f"terminal-worker-run-{terminalization}",
            work_kind="source_query",
            payload_hash="a" * 64,
            max_attempts=1 if terminalization == "max_attempts" else 2,
            now=claim_at,
            dispatch=True,
        )
        claim = await repository.claim(
            work_item_id=item.work_item_id,
            worker_id="crashed-worker",
            now=claim_at,
            lease_duration=timedelta(minutes=1),
        )
        assert claim.status is WorkItemClaimStatus.ACQUIRED

        if terminalization == "cancel":
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE research_tasks SET cancel_requested_at = :now, "
                        "row_version = row_version + 1 WHERE tenant_key = :tenant_key "
                        "AND task_id = :task_id"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "task_id": task_id,
                        "now": terminal_at,
                    },
                )
            terminal = await repository.claim(
                work_item_id=item.work_item_id,
                worker_id="recovery-worker",
                now=terminal_at,
                lease_duration=timedelta(seconds=1),
            )
            outcome = terminal.status.value
        elif terminalization == "deadline":
            terminal = await repository.claim(
                work_item_id=item.work_item_id,
                worker_id="recovery-worker",
                now=terminal_at,
                lease_duration=timedelta(seconds=1),
            )
            outcome = terminal.status.value
        elif terminalization == "max_attempts":
            terminal = await repository.claim(
                work_item_id=item.work_item_id,
                worker_id="recovery-worker",
                now=terminal_at,
                lease_duration=timedelta(seconds=1),
            )
            outcome = terminal.status.value
        elif terminalization == "terminal_parent":
            await TaskRepository(session_factory, AuditService(session_factory)).transition(
                tenant_key=tenant_key,
                task_id=task_id,
                expected_row_version=1,
                target_state=TaskState.FAILED_FINAL,
                now=terminal_at,
                retry_delay=timedelta(0),
            )
            outcome = await repository.recover_one(
                work_item_id=item.work_item_id,
                now=terminal_at,
                minimum_dispatch_age=timedelta(0),
            )
        else:
            raise AssertionError(f"unknown terminalization: {terminalization}")

        async with engine.connect() as connection:
            states = (
                await connection.execute(
                    text(
                        "SELECT w.state, r.status FROM research_work_items w "
                        "JOIN research_worker_runs r "
                        "ON r.tenant_key = w.tenant_key AND r.task_id = w.task_id "
                        "AND r.work_item_id = w.work_item_id "
                        "WHERE w.tenant_key = :tenant_key "
                        "AND w.work_item_id = :work_item_id"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "work_item_id": item.work_item_id,
                    },
                )
            ).one()
        return outcome, str(states[0]), str(states[1])
    finally:
        await engine.dispose()


@pytest.mark.parametrize(
    ("terminalization", "expected_outcome", "expected_state", "expected_run_status"),
    [
        ("cancel", "skipped_cancelled", "skipped_cancelled", "cancelled"),
        ("deadline", "failed_final", "failed_final", "failed"),
        ("max_attempts", "failed_final", "failed_final", "failed"),
        ("terminal_parent", "failed_final", "failed_final", "failed"),
    ],
)
def test_expired_crashed_worker_run_closes_with_terminal_work_item(
    terminalization: str,
    expected_outcome: str,
    expected_state: str,
    expected_run_status: str,
) -> None:
    _migrate()
    assert asyncio.run(
        _exercise_expired_worker_run_terminalization(terminalization)
    ) == (expected_outcome, expected_state, expected_run_status)
