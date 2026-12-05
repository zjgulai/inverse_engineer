import asyncio
import json
import os
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine

from app.audit.service import AuditService
from app.channel.contracts import InboundCardAction
from app.channel.handlers import FeishuIngressHandler, IngressOutcome
from app.db.session import create_session_factory, require_test_database_url
from app.identity.service import DatabaseIdentityService
from app.research.contracts import (
    ConnectorKind,
    MarketScope,
    PlannedSubquestion,
    ResearchContract,
    StopCondition,
    TimeRange,
)
from app.tasks.celery_tasks import (
    PostgresStageTaskExecutor,
    StageExecutorRegistry,
    postgres_stage_runtime_scope,
)
from app.tasks.contracts import TaskStage, TaskStageDispatch
from app.tasks.repository import TaskRepository
from app.tasks.stages import PreparedStageResult, StageRunOutcome
from app.telemetry import TraceHeaders, extract_trace_headers

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)
TEST_NOW = datetime(2026, 7, 30, 12, tzinfo=UTC)


def _test_database_url() -> str:
    return require_test_database_url(
        os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL)
    )


@pytest.fixture(scope="module", autouse=True)
def migration_environment() -> Iterator[None]:
    from tests.integration.database_utils import temporary_test_database_url

    with temporary_test_database_url(LOCAL_TEST_DATABASE_URL, "approval_rt") as database_url:
        previous_alembic = os.environ.get("ALEMBIC_DATABASE_URL")
        previous_test = os.environ.get("TEST_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        os.environ["TEST_DATABASE_URL"] = database_url
        try:
            command.upgrade(Config("alembic.ini"), "head")
            yield
        finally:
            if previous_alembic is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous_alembic
            if previous_test is None:
                os.environ.pop("TEST_DATABASE_URL", None)
            else:
                os.environ["TEST_DATABASE_URL"] = previous_test


class _SeededPlan:
    def __init__(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        contract: ResearchContract,
        actor_ids: tuple[UUID, ...],
        actor_open_ids: tuple[str, ...],
    ) -> None:
        self.tenant_key = tenant_key
        self.task_id = task_id
        self.contract = contract
        self.actor_ids = actor_ids
        self.actor_open_ids = actor_open_ids


def _contract(
    *,
    task_id: UUID,
    contract_id: UUID,
    approver_user_ids: set[UUID],
    revision: int = 1,
    objective: str = "Choose the highest-value Q4 channel experiment",
) -> ResearchContract:
    return ResearchContract.create(
        contract_id=contract_id,
        task_id=task_id,
        revision=revision,
        objective=objective,
        decision_context="Allocate the approved pilot budget",
        markets=[
            MarketScope(
                country="US",
                locale="en-US",
                currency="USD",
                timezone="America/Los_Angeles",
            )
        ],
        time_range=TimeRange(
            start_at=datetime(2026, 1, 1, tzinfo=UTC),
            end_at=datetime(2026, 6, 30, tzinfo=UTC),
        ),
        subquestions=[
            PlannedSubquestion(
                subquestion_id=uuid4(),
                question="Which channel actions changed during the window?",
            ),
            PlannedSubquestion(
                subquestion_id=uuid4(),
                question="Which claims remain supported after counterevidence review?",
            ),
        ],
        included_sources={
            ConnectorKind.WEB_PAGE,
            ConnectorKind.OFFICIAL_FILING_SEC,
        },
        excluded_sources={ConnectorKind.REDDIT},
        estimated_minutes_low=15,
        estimated_minutes_high=30,
        max_cost_usd=Decimal("5.00"),
        max_wall_minutes=30,
        source_budget=30,
        max_expansion_rounds=2,
        stop_conditions={
            StopCondition.EVIDENCE_SUFFICIENT,
            StopCondition.BUDGET_EXHAUSTED,
        },
        access_limitations=[],
        approver_user_ids=approver_user_ids,
        approval_expires_at=datetime(2026, 8, 13, tzinfo=UTC),
    )


async def _seed_plan(
    engine: AsyncEngine,
    *,
    actor_count: int = 2,
    deadline_at: datetime | None = None,
) -> _SeededPlan:
    tenant_key = f"research-approval-{uuid4()}"
    task_id = uuid4()
    contract_id = uuid4()
    session_id = uuid4()
    actor_ids = tuple(uuid4() for _ in range(actor_count))
    actor_open_ids = tuple(f"ou_{actor_id.hex}" for actor_id in actor_ids)
    contract = _contract(
        task_id=task_id,
        contract_id=contract_id,
        approver_user_ids=set(actor_ids),
    )
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO tenants (tenant_key, display_name) "
                "VALUES (:tenant_key, :tenant_key)"
            ),
            {"tenant_key": tenant_key},
        )
        for actor_id, open_id in zip(actor_ids, actor_open_ids, strict=True):
            await connection.execute(
                text(
                    "INSERT INTO principals "
                    "(tenant_key, principal_id, kind, external_key) "
                    "VALUES (:tenant_key, :actor_id, 'user', :external_key)"
                ),
                {
                    "tenant_key": tenant_key,
                    "actor_id": actor_id,
                    "external_key": f"feishu:{open_id}",
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO user_identities "
                    "(tenant_key, principal_id, provider, app_scoped_open_id) "
                    "VALUES (:tenant_key, :actor_id, 'feishu', :open_id)"
                ),
                {
                    "tenant_key": tenant_key,
                    "actor_id": actor_id,
                    "open_id": open_id,
                },
            )
        await connection.execute(
            text(
                "INSERT INTO sessions "
                "(tenant_key, session_id, chat_id, thread_key, user_id, agent_profile) "
                "VALUES (:tenant_key, :session_id, 'chat', 'thread', :user_id, 'default')"
            ),
            {
                "tenant_key": tenant_key,
                "session_id": session_id,
                "user_id": actor_ids[0],
            },
        )
        await connection.execute(
            text(
                "INSERT INTO research_tasks "
                "(tenant_key, task_id, session_id, ingress_event_key, task_kind, state, "
                "deadline_at) "
                "VALUES (:tenant_key, :task_id, :session_id, :event_key, "
                "'deep_research', 'AWAITING_APPROVAL', :deadline_at)"
            ),
            {
                "tenant_key": tenant_key,
                "task_id": task_id,
                "session_id": session_id,
                "event_key": f"plan-{task_id}",
                "deadline_at": deadline_at,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO research_contracts "
                "(tenant_key, task_id, contract_id, current_revision) "
                "VALUES (:tenant_key, :task_id, :contract_id, 1)"
            ),
            {
                "tenant_key": tenant_key,
                "task_id": task_id,
                "contract_id": contract_id,
            },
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
    return _SeededPlan(
        tenant_key=tenant_key,
        task_id=task_id,
        contract=contract,
        actor_ids=actor_ids,
        actor_open_ids=actor_open_ids,
    )


def _service(engine: AsyncEngine, *, clock=None):
    from app.research.approval import ApprovalService
    from app.research.planner import ResearchPlannerPolicy

    session_factory = create_session_factory(engine)
    audit_service = AuditService(session_factory)
    resolved_clock = clock or (lambda: TEST_NOW)
    return ApprovalService(
        session_factory=session_factory,
        task_repository=TaskRepository(session_factory, audit_service),
        audit_service=audit_service,
        planner_policy=ResearchPlannerPolicy(
            max_cost_usd=Decimal("10.00"),
            max_wall_minutes=60,
        ),
        active_key_id="test-key",
        peppers={"test-key": "p" * 32},
        clock=resolved_clock,
    )


def _action(seed: _SeededPlan, issued, action_name, *, replacement=None):
    from app.research.cards import ResearchCardAction

    return ResearchCardAction(
        action=action_name,
        task_id=seed.task_id,
        contract_id=seed.contract.contract_id,
        contract_revision=seed.contract.revision,
        contract_hash=seed.contract.contract_hash,
        task_row_version=issued.task_row_version,
        action_token=issued.action_token,
        replacement_contract=replacement,
    )


def test_dr_d1_a_plan_card_is_complete_and_uses_json_object_actions() -> None:
    from app.research.cards import ResearchAction, build_research_plan_card

    task_id = uuid4()
    actor_id = uuid4()
    contract = _contract(
        task_id=task_id,
        contract_id=uuid4(),
        approver_user_ids={actor_id},
    )
    card = build_research_plan_card(
        contract,
        action_tokens={
            ResearchAction.APPROVE: "a" * 48,
            ResearchAction.MODIFY: "b" * 48,
            ResearchAction.CANCEL: "c" * 48,
        },
    )
    serialized = json.dumps(card.payload, ensure_ascii=False)

    assert "Choose the highest-value Q4 channel experiment" in serialized
    assert "Allocate the approved pilot budget" in serialized
    assert "US / en-US / USD / America/Los_Angeles" in serialized
    assert "2026-01-01" in serialized and "2026-06-30" in serialized
    assert "Which channel actions changed" in serialized
    assert "web_page" in serialized and "official_filing_sec" in serialized
    assert "reddit" in serialized
    assert "15-30 分钟" in serialized
    assert "USD 5" in serialized
    assert "30 个来源" in serialized
    assert "SOURCE_UNAVAILABLE" in serialized
    assert "PARTIAL" in serialized
    assert "evidence_sufficient" in serialized
    assert "budget_exhausted" in serialized

    action_values = card.action_values()
    assert {value["action"] for value in action_values} == {
        "approve",
        "modify",
        "cancel",
    }
    assert all(isinstance(value, dict) for value in action_values)
    assert all(value["kind"] == "research_plan" for value in action_values)
    assert {value["action_token"] for value in action_values} == {
        "a" * 48,
        "b" * 48,
        "c" * 48,
    }
    modify_value = next(
        value for value in action_values if value["action"] == "modify"
    )
    assert modify_value["replacement_contract"]["revision"] == 2
    assert '"tag": "form"' in serialized
    assert '"name": "contract_patch"' in serialized
    assert '"action_type": "form_submit"' in serialized


async def _exercise_approve_and_duplicate() -> None:
    from app.research.approval import ResearchActionOutcome
    from app.research.cards import ResearchAction

    engine = create_async_engine(_test_database_url())
    now = datetime(2026, 7, 30, 12, tzinfo=UTC)
    try:
        seed = await _seed_plan(engine)
        service = _service(engine)
        issued = await service.issue_action_token(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            contract_id=seed.contract.contract_id,
            contract_revision=1,
            actor_user_id=seed.actor_ids[0],
            action=ResearchAction.APPROVE,
            now=now,
        )
        raw_token = issued.action_token.get_secret_value()
        action = _action(seed, issued, ResearchAction.APPROVE)

        first = await service.handle(
            tenant_key=seed.tenant_key,
            actor_user_id=seed.actor_ids[0],
            action=action,
            now=now + timedelta(seconds=1),
        )
        repeated = await service.handle(
            tenant_key=seed.tenant_key,
            actor_user_id=seed.actor_ids[0],
            action=action,
            now=now + timedelta(seconds=2),
        )

        assert first.outcome is ResearchActionOutcome.APPROVED
        assert repeated.outcome is ResearchActionOutcome.DUPLICATE
        assert first.task_state == repeated.task_state == "QUEUED"

        async with engine.connect() as connection:
            state = await connection.scalar(
                text(
                    "SELECT state FROM research_tasks "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                ),
                {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
            )
            budget = (
                await connection.execute(
                    text(
                        "SELECT contract_revision, max_cost_usd, source_limit "
                        "FROM research_budgets "
                        "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                    ),
                    {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
                )
            ).one()
            approval_count = await connection.scalar(
                text(
                    "SELECT count(*) FROM research_contract_approvals "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                ),
                {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
            )
            outbox_rows = (
                await connection.execute(
                    text(
                        "SELECT o.event_type, o.idempotency_key, o.payload, s.stage_name "
                        "FROM outbox_events o JOIN task_stage_runs s "
                        "ON s.tenant_key = o.tenant_key "
                        "AND CAST(s.stage_run_id AS text) = o.aggregate_id "
                        "WHERE s.tenant_key = :tenant_key AND s.task_id = :task_id"
                    ),
                    {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
                )
            ).all()
            leaked = await connection.scalar(
                text(
                    "SELECT EXISTS ("
                    "SELECT 1 FROM research_plan_action_tokens t "
                    "WHERE t.tenant_key = :tenant_key AND row_to_json(t)::text LIKE :needle "
                    "UNION ALL SELECT 1 FROM research_contract_approvals a "
                    "WHERE a.tenant_key = :tenant_key AND row_to_json(a)::text LIKE :needle "
                    "UNION ALL SELECT 1 FROM outbox_events o "
                    "WHERE o.tenant_key = :tenant_key AND row_to_json(o)::text LIKE :needle "
                    "UNION ALL SELECT 1 FROM audit_events e "
                    "WHERE e.tenant_key = :tenant_key AND row_to_json(e)::text LIKE :needle)"
                ),
                {"tenant_key": seed.tenant_key, "needle": f"%{raw_token}%"},
            )

        assert state == "QUEUED"
        assert budget == (1, Decimal("5.000000000000"), 30)
        assert approval_count == 1
        assert len(outbox_rows) == 1
        assert outbox_rows[0].event_type == "task.stage.dispatch"
        assert outbox_rows[0].payload == {}
        assert outbox_rows[0].stage_name == "dispatch_subquestions"
        assert leaked is False
    finally:
        await engine.dispose()


def test_authorized_approve_is_idempotent_and_persists_hash_only() -> None:
    asyncio.run(_exercise_approve_and_duplicate())


async def _exercise_approval_replaces_planning_deadline_atomically() -> None:
    from app.research.approval import ResearchActionOutcome
    from app.research.cards import ResearchAction

    engine = create_async_engine(_test_database_url())
    now = datetime(2026, 7, 30, 12, tzinfo=UTC)
    decision_now = now + timedelta(minutes=5)
    try:
        seed = await _seed_plan(engine, deadline_at=now - timedelta(minutes=1))
        service = _service(engine, clock=lambda: decision_now)
        issued = await service.issue_action_token(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            contract_id=seed.contract.contract_id,
            contract_revision=1,
            actor_user_id=seed.actor_ids[0],
            action=ResearchAction.APPROVE,
            now=now,
        )

        result = await service.handle(
            tenant_key=seed.tenant_key,
            actor_user_id=seed.actor_ids[0],
            action=_action(seed, issued, ResearchAction.APPROVE),
            now=now + timedelta(seconds=1),
        )

        assert result.outcome is ResearchActionOutcome.APPROVED
        assert result.task_state == "QUEUED"
        async with engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT t.state, t.created_at, t.deadline_at, "
                        "r.result_state, "
                        "(SELECT count(*) FROM outbox_events o "
                        " JOIN task_stage_runs s ON s.tenant_key = o.tenant_key "
                        " AND CAST(s.stage_run_id AS text) = o.aggregate_id "
                        " WHERE s.tenant_key = t.tenant_key AND s.task_id = t.task_id) "
                        "FROM research_tasks t "
                        "JOIN research_plan_action_receipts r "
                        "  ON r.tenant_key = t.tenant_key AND r.task_id = t.task_id "
                        "WHERE t.tenant_key = :tenant_key AND t.task_id = :task_id"
                    ),
                    {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
                )
            ).one()
        assert row.state == "QUEUED"
        assert row.result_state == "QUEUED"
        assert row.deadline_at == max(decision_now, row.created_at) + timedelta(minutes=30)
        assert row[4] == 1
    finally:
        await engine.dispose()


def test_approval_replaces_expired_planning_deadline_without_split_state() -> None:
    asyncio.run(_exercise_approval_replaces_planning_deadline_atomically())


async def _exercise_wrong_actor_and_expiry() -> None:
    from app.research.approval import ResearchActionOutcome
    from app.research.cards import ResearchAction

    engine = create_async_engine(_test_database_url())
    now = datetime(2026, 7, 30, 12, tzinfo=UTC)
    try:
        seed = await _seed_plan(engine)
        service = _service(engine)
        wrong_actor_token = await service.issue_action_token(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            contract_id=seed.contract.contract_id,
            contract_revision=1,
            actor_user_id=seed.actor_ids[0],
            action=ResearchAction.APPROVE,
            now=now,
        )
        wrong_actor_raw_token = wrong_actor_token.action_token.get_secret_value()
        denied = await service.handle(
            tenant_key=seed.tenant_key,
            actor_user_id=seed.actor_ids[1],
            action=_action(seed, wrong_actor_token, ResearchAction.APPROVE),
            now=now + timedelta(seconds=1),
        )
        expiring_token = await service.issue_action_token(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            contract_id=seed.contract.contract_id,
            contract_revision=1,
            actor_user_id=seed.actor_ids[0],
            action=ResearchAction.APPROVE,
            now=now,
            expires_at=now + timedelta(minutes=1),
        )
        expired_raw_token = expiring_token.action_token.get_secret_value()
        expired = await service.handle(
            tenant_key=seed.tenant_key,
            actor_user_id=seed.actor_ids[0],
            action=_action(seed, expiring_token, ResearchAction.APPROVE),
            now=now + timedelta(minutes=2),
        )

        assert denied.outcome is ResearchActionOutcome.DENIED
        assert expired.outcome is ResearchActionOutcome.EXPIRED
        async with engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT state, "
                        "(SELECT count(*) FROM research_contract_approvals a "
                        " WHERE a.tenant_key = t.tenant_key AND a.task_id = t.task_id), "
                        "(SELECT count(*) FROM outbox_events o "
                        " JOIN task_stage_runs s ON s.tenant_key = o.tenant_key "
                        " AND CAST(s.stage_run_id AS text) = o.aggregate_id "
                        " WHERE s.tenant_key = t.tenant_key AND s.task_id = t.task_id) "
                        "FROM research_tasks t "
                        "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                    ),
                    {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
                )
            ).one()
            denial_audits = (
                await connection.execute(
                    text(
                        "SELECT safe_error_code, canonical_payload, task_id, "
                        "session_id, correlation_id FROM audit_events "
                        "WHERE tenant_key = :tenant_key "
                        "AND action = 'research.plan.action_denied' "
                        "ORDER BY tenant_sequence"
                    ),
                    {"tenant_key": seed.tenant_key},
                )
            ).all()
            task_trace = (
                await connection.execute(
                    text(
                        "SELECT task_id, session_id, correlation_id "
                        "FROM research_tasks "
                        "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                    ),
                    {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
                )
            ).one()
        assert row == ("AWAITING_APPROVAL", 0, 0)
        assert [item.safe_error_code for item in denial_audits] == [
            "ACTION_SCOPE_MISMATCH",
            "ACTION_TOKEN_EXPIRED",
        ]
        serialized_audits = "\n".join(item.canonical_payload for item in denial_audits)
        assert wrong_actor_raw_token not in serialized_audits
        assert expired_raw_token not in serialized_audits
        assert all(
            (item.task_id, item.session_id, item.correlation_id) == task_trace
            for item in denial_audits
        )
    finally:
        await engine.dispose()


def test_wrong_actor_and_expired_token_fail_closed() -> None:
    asyncio.run(_exercise_wrong_actor_and_expiry())


async def _exercise_expiry_is_rechecked_after_lock_boundary() -> None:
    from app.research.approval import ResearchActionOutcome
    from app.research.cards import ResearchAction

    engine = create_async_engine(_test_database_url())
    now = datetime(2026, 7, 30, 12, tzinfo=UTC)
    try:
        seed = await _seed_plan(engine)
        service = _service(engine, clock=lambda: now + timedelta(minutes=2))
        issued = await service.issue_action_token(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            contract_id=seed.contract.contract_id,
            contract_revision=1,
            actor_user_id=seed.actor_ids[0],
            action=ResearchAction.APPROVE,
            now=now,
            expires_at=now + timedelta(minutes=1),
        )

        result = await service.handle(
            tenant_key=seed.tenant_key,
            actor_user_id=seed.actor_ids[0],
            action=_action(seed, issued, ResearchAction.APPROVE),
            now=now + timedelta(seconds=1),
        )

        assert result.outcome is ResearchActionOutcome.EXPIRED
    finally:
        await engine.dispose()


def test_expiry_is_rechecked_inside_locked_decision_boundary() -> None:
    asyncio.run(_exercise_expiry_is_rechecked_after_lock_boundary())


async def _exercise_actor_is_rechecked_inside_lock_boundary() -> None:
    from app.research.approval import ResearchActionOutcome
    from app.research.cards import ResearchAction

    engine = create_async_engine(_test_database_url())
    now = TEST_NOW
    try:
        seed = await _seed_plan(engine)
        service = _service(engine)
        issued = await service.issue_action_token(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            contract_id=seed.contract.contract_id,
            contract_revision=1,
            actor_user_id=seed.actor_ids[0],
            action=ResearchAction.APPROVE,
            now=now,
        )
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE principals SET active = false "
                    "WHERE tenant_key = :tenant_key AND principal_id = :actor_id"
                ),
                {"tenant_key": seed.tenant_key, "actor_id": seed.actor_ids[0]},
            )

        result = await service.handle(
            tenant_key=seed.tenant_key,
            actor_user_id=seed.actor_ids[0],
            action=_action(seed, issued, ResearchAction.APPROVE),
            now=now + timedelta(seconds=1),
        )

        assert result.outcome is ResearchActionOutcome.DENIED
        async with engine.connect() as connection:
            persisted = (
                await connection.execute(
                    text(
                        "SELECT t.state, a.safe_error_code "
                        "FROM research_tasks t "
                        "JOIN audit_events a "
                        "  ON a.tenant_key = t.tenant_key "
                        " AND a.action = 'research.plan.action_denied' "
                        "WHERE t.tenant_key = :tenant_key AND t.task_id = :task_id"
                    ),
                    {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
                )
            ).one()
        assert persisted == ("AWAITING_APPROVAL", "ACTION_ACTOR_INACTIVE")
    finally:
        await engine.dispose()


def test_actor_is_rechecked_inside_locked_decision_boundary() -> None:
    asyncio.run(_exercise_actor_is_rechecked_inside_lock_boundary())


async def _exercise_modify_old_revision_and_new_approval() -> None:
    from app.research.approval import ResearchActionOutcome
    from app.research.cards import ResearchAction

    engine = create_async_engine(_test_database_url())
    now = datetime(2026, 7, 30, 12, tzinfo=UTC)
    try:
        seed = await _seed_plan(engine)
        service = _service(engine)
        modify_token = await service.issue_action_token(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            contract_id=seed.contract.contract_id,
            contract_revision=1,
            actor_user_id=seed.actor_ids[0],
            action=ResearchAction.MODIFY,
            now=now,
        )
        old_token = await service.issue_action_token(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            contract_id=seed.contract.contract_id,
            contract_revision=1,
            actor_user_id=seed.actor_ids[0],
            action=ResearchAction.APPROVE,
            now=now,
        )
        replacement = _contract(
            task_id=seed.task_id,
            contract_id=seed.contract.contract_id,
            approver_user_ids=set(seed.actor_ids),
            revision=2,
            objective="Compare only the approved US channel experiments",
        )
        modified = await service.handle(
            tenant_key=seed.tenant_key,
            actor_user_id=seed.actor_ids[0],
            action=_action(
                seed,
                modify_token,
                ResearchAction.MODIFY,
                replacement=replacement,
            ),
            now=now + timedelta(seconds=1),
        )
        stale = await service.handle(
            tenant_key=seed.tenant_key,
            actor_user_id=seed.actor_ids[0],
            action=_action(seed, old_token, ResearchAction.APPROVE),
            now=now + timedelta(seconds=2),
        )

        assert modified.outcome is ResearchActionOutcome.MODIFIED
        assert modified.task_state == "AWAITING_APPROVAL"
        assert modified.contract_revision == 2
        assert stale.outcome is ResearchActionOutcome.STALE

        revised_seed = _SeededPlan(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            contract=replacement,
            actor_ids=seed.actor_ids,
            actor_open_ids=seed.actor_open_ids,
        )
        new_token = await service.issue_action_token(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            contract_id=seed.contract.contract_id,
            contract_revision=2,
            actor_user_id=seed.actor_ids[0],
            action=ResearchAction.APPROVE,
            now=now + timedelta(seconds=3),
        )
        approved = await service.handle(
            tenant_key=seed.tenant_key,
            actor_user_id=seed.actor_ids[0],
            action=_action(revised_seed, new_token, ResearchAction.APPROVE),
            now=now + timedelta(seconds=4),
        )
        assert approved.outcome is ResearchActionOutcome.APPROVED

        async with engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT t.state, c.current_revision, count(r.revision) "
                        "FROM research_tasks t "
                        "JOIN research_contracts c USING (tenant_key, task_id) "
                        "JOIN research_contract_revisions r "
                        "  ON r.tenant_key = c.tenant_key "
                        " AND r.task_id = c.task_id AND r.contract_id = c.contract_id "
                        "WHERE t.tenant_key = :tenant_key AND t.task_id = :task_id "
                        "GROUP BY t.state, c.current_revision"
                    ),
                    {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
                )
            ).one()
            dispatches = (
                await connection.execute(
                    text(
                        "SELECT s.stage_name FROM outbox_events o "
                        "JOIN task_stage_runs s ON s.tenant_key = o.tenant_key "
                        "AND CAST(s.stage_run_id AS text) = o.aggregate_id "
                        "WHERE s.tenant_key = :tenant_key AND s.task_id = :task_id "
                        "ORDER BY o.created_at"
                    ),
                    {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
                )
            ).scalars().all()
            stale_audit_code = await connection.scalar(
                text(
                    "SELECT safe_error_code FROM audit_events "
                    "WHERE tenant_key = :tenant_key "
                    "AND action = 'research.plan.action_denied'"
                ),
                {"tenant_key": seed.tenant_key},
            )
        assert row == ("QUEUED", 2, 2)
        assert dispatches == ["await_approval", "dispatch_subquestions"]
        assert stale_audit_code == "ACTION_REVISION_STALE"
    finally:
        await engine.dispose()


def test_modify_creates_revision_and_old_revision_cannot_approve() -> None:
    asyncio.run(_exercise_modify_old_revision_and_new_approval())


async def _exercise_modified_await_approval_stage() -> None:
    from app.research.approval import ResearchActionOutcome
    from app.research.cards import ResearchAction

    engine = create_async_engine(_test_database_url())
    now = datetime(2026, 7, 30, 12, tzinfo=UTC)
    try:
        seed = await _seed_plan(engine)
        service = _service(engine)
        modify_token = await service.issue_action_token(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            contract_id=seed.contract.contract_id,
            contract_revision=1,
            actor_user_id=seed.actor_ids[0],
            action=ResearchAction.MODIFY,
            now=now,
        )
        replacement = _contract(
            task_id=seed.task_id,
            contract_id=seed.contract.contract_id,
            approver_user_ids=set(seed.actor_ids),
            revision=2,
            objective="Compare only the approved US channel experiments",
        )
        modified = await service.handle(
            tenant_key=seed.tenant_key,
            actor_user_id=seed.actor_ids[0],
            action=_action(
                seed,
                modify_token,
                ResearchAction.MODIFY,
                replacement=replacement,
            ),
            now=now + timedelta(seconds=1),
        )
        assert modified.outcome is ResearchActionOutcome.MODIFIED

        async with engine.connect() as connection:
            stage_run_id = await connection.scalar(
                text(
                    "SELECT s.stage_run_id FROM task_stage_runs s "
                    "WHERE s.tenant_key = :tenant_key AND s.task_id = :task_id "
                    "AND s.stage_name = 'await_approval' AND s.stage_revision = 2"
                ),
                {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
            )
        assert isinstance(stage_run_id, UUID)

        rendered_card_revisions: list[int] = []

        async def render_updated_plan_card(
            dispatch: TaskStageDispatch,
            _trace_headers: TraceHeaders,
        ) -> PreparedStageResult:
            revision = dispatch.stage_revision
            rendered_card_revisions.append(revision)

            async def persist(_session: AsyncSession) -> None:
                return None

            return PreparedStageResult(
                value={"card_revision": revision},
                persist_output=persist,
            )

        executor = PostgresStageTaskExecutor(
            postgres_stage_runtime_scope(
                database_url=_test_database_url(),
                lease_duration=timedelta(seconds=10),
            ),
            StageExecutorRegistry(
                {TaskStage.AWAIT_APPROVAL: render_updated_plan_card}
            ),
        )
        result = await executor(
            stage_run_id,
            "await-approval-worker",
            extract_trace_headers({}),
        )
        assert result.outcome is StageRunOutcome.EXECUTED
        assert rendered_card_revisions == [2]
        async with engine.connect() as connection:
            state = await connection.scalar(
                text(
                    "SELECT state FROM research_tasks "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                ),
                {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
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


def test_modified_plan_await_approval_stage_renders_the_new_revision() -> None:
    asyncio.run(_exercise_modified_await_approval_stage())


async def _exercise_cancel_and_race() -> None:
    from app.research.approval import ResearchActionOutcome
    from app.research.cards import ResearchAction

    engine = create_async_engine(_test_database_url(), pool_size=4, max_overflow=0)
    now = datetime(2026, 7, 30, 12, tzinfo=UTC)
    try:
        cancel_seed = await _seed_plan(engine)
        cancel_service = _service(engine)
        cancel_token = await cancel_service.issue_action_token(
            tenant_key=cancel_seed.tenant_key,
            task_id=cancel_seed.task_id,
            contract_id=cancel_seed.contract.contract_id,
            contract_revision=1,
            actor_user_id=cancel_seed.actor_ids[0],
            action=ResearchAction.CANCEL,
            now=now,
        )
        cancel_action = _action(cancel_seed, cancel_token, ResearchAction.CANCEL)
        cancelled = await cancel_service.handle(
            tenant_key=cancel_seed.tenant_key,
            actor_user_id=cancel_seed.actor_ids[0],
            action=cancel_action,
            now=now + timedelta(seconds=1),
        )
        duplicate = await cancel_service.handle(
            tenant_key=cancel_seed.tenant_key,
            actor_user_id=cancel_seed.actor_ids[0],
            action=cancel_action,
            now=now + timedelta(seconds=2),
        )
        assert cancelled.outcome is ResearchActionOutcome.CANCELLED
        assert duplicate.outcome is ResearchActionOutcome.DUPLICATE

        race_seed = await _seed_plan(engine)
        race_service = _service(engine)
        approve_token = await race_service.issue_action_token(
            tenant_key=race_seed.tenant_key,
            task_id=race_seed.task_id,
            contract_id=race_seed.contract.contract_id,
            contract_revision=1,
            actor_user_id=race_seed.actor_ids[0],
            action=ResearchAction.APPROVE,
            now=now,
        )
        cancel_token = await race_service.issue_action_token(
            tenant_key=race_seed.tenant_key,
            task_id=race_seed.task_id,
            contract_id=race_seed.contract.contract_id,
            contract_revision=1,
            actor_user_id=race_seed.actor_ids[0],
            action=ResearchAction.CANCEL,
            now=now,
        )
        outcomes = await asyncio.gather(
            race_service.handle(
                tenant_key=race_seed.tenant_key,
                actor_user_id=race_seed.actor_ids[0],
                action=_action(race_seed, approve_token, ResearchAction.APPROVE),
                now=now + timedelta(seconds=1),
            ),
            race_service.handle(
                tenant_key=race_seed.tenant_key,
                actor_user_id=race_seed.actor_ids[0],
                action=_action(race_seed, cancel_token, ResearchAction.CANCEL),
                now=now + timedelta(seconds=1),
            ),
        )
        outcome_set = {item.outcome for item in outcomes}
        assert ResearchActionOutcome.CONFLICT in outcome_set
        assert len(
            outcome_set
            & {ResearchActionOutcome.APPROVED, ResearchActionOutcome.CANCELLED}
        ) == 1

        async with engine.connect() as connection:
            race_row = (
                await connection.execute(
                    text(
                        "SELECT state, "
                        "(SELECT count(*) FROM research_contract_approvals a "
                        " WHERE a.tenant_key = t.tenant_key AND a.task_id = t.task_id), "
                        "(SELECT count(*) FROM research_budgets b "
                        " WHERE b.tenant_key = t.tenant_key AND b.task_id = t.task_id) "
                        "FROM research_tasks t "
                        "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                    ),
                    {"tenant_key": race_seed.tenant_key, "task_id": race_seed.task_id},
                )
            ).one()
            conflict_audit_code = await connection.scalar(
                text(
                    "SELECT safe_error_code FROM audit_events "
                    "WHERE tenant_key = :tenant_key "
                    "AND action = 'research.plan.action_denied'"
                ),
                {"tenant_key": race_seed.tenant_key},
            )
        assert race_row in {("QUEUED", 1, 1), ("CANCELLED", 0, 0)}
        assert conflict_audit_code == "ACTION_STATE_CONFLICT"
    finally:
        await engine.dispose()


def test_cancel_is_idempotent_and_approve_cancel_race_has_one_winner() -> None:
    asyncio.run(_exercise_cancel_and_race())


async def _exercise_ingress_action() -> None:
    from app.research.cards import ResearchAction

    engine = create_async_engine(_test_database_url())
    now = datetime(2026, 7, 30, 12, tzinfo=UTC)
    try:
        seed = await _seed_plan(engine)
        service = _service(engine)
        issued = await service.issue_action_token(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            contract_id=seed.contract.contract_id,
            contract_revision=1,
            actor_user_id=seed.actor_ids[0],
            action=ResearchAction.APPROVE,
            now=now,
            expires_at=now + timedelta(minutes=1),
        )
        raw_token = issued.action_token.get_secret_value()
        session_factory = create_session_factory(engine)
        handler = FeishuIngressHandler(
            session_factory=session_factory,
            identity_service=DatabaseIdentityService(session_factory),
            handler_version="research-plan-v1",
            research_action_service=service,
            clock=lambda: now,
        )
        action = _action(seed, issued, ResearchAction.APPROVE)
        event = InboundCardAction(
            event_kind="card_action",
            tenant_key=seed.tenant_key,
            ingress_event_key="research-card-action-001",
            actor_open_id=seed.actor_open_ids[0],
            event_at=now + timedelta(minutes=2),
            message_id="om_research_plan",
            chat_id="oc_research_plan",
            action_name="approve",
            action_value=action.to_action_value(),
        )

        accepted = await handler.handle(event)
        duplicate = await handler.handle(event)
        assert accepted.outcome is IngressOutcome.ACCEPTED
        assert duplicate.outcome is IngressOutcome.DUPLICATE

        async with engine.connect() as connection:
            rows = (
                await connection.execute(
                    text(
                        "SELECT event_type, published_at, payload FROM outbox_events "
                        "WHERE tenant_key = :tenant_key ORDER BY created_at"
                    ),
                    {"tenant_key": seed.tenant_key},
                )
            ).all()
            inbound_count = await connection.scalar(
                text(
                    "SELECT count(*) FROM inbound_events "
                    "WHERE tenant_key = :tenant_key"
                ),
                {"tenant_key": seed.tenant_key},
            )
            correlations = (
                await connection.execute(
                    text(
                        "SELECT i.correlation_id, t.correlation_id, "
                        "r.correlation_id, o.correlation_id, a.correlation_id "
                        "FROM inbound_events i "
                        "JOIN research_tasks t "
                        "  ON t.tenant_key = i.tenant_key AND t.task_id = :task_id "
                        "JOIN research_plan_action_receipts r "
                        "  ON r.tenant_key = t.tenant_key AND r.task_id = t.task_id "
                        "JOIN task_stage_runs s "
                        "  ON s.tenant_key = t.tenant_key AND s.task_id = t.task_id "
                        "JOIN outbox_events o "
                        "  ON o.tenant_key = s.tenant_key "
                        " AND o.aggregate_id = CAST(s.stage_run_id AS text) "
                        "JOIN audit_events a "
                        "  ON a.tenant_key = t.tenant_key "
                        " AND a.action = 'research.plan.approved' "
                        "WHERE i.tenant_key = :tenant_key"
                    ),
                    {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
                )
            ).one()
        assert inbound_count == 1
        assert [row.event_type for row in rows] == ["task.stage.dispatch"]
        assert rows[0].published_at is None
        assert raw_token not in json.dumps(rows[0].payload)
        assert len(set(correlations)) == 1
        assert accepted.correlation_id == duplicate.correlation_id == correlations[0]
    finally:
        await engine.dispose()


def test_card_callback_only_persists_transition_and_outbox() -> None:
    asyncio.run(_exercise_ingress_action())


async def _exercise_ingress_modify_form() -> None:
    from app.research.cards import ResearchAction, build_research_plan_card

    engine = create_async_engine(_test_database_url())
    now = datetime(2026, 7, 30, 12, tzinfo=UTC)
    try:
        seed = await _seed_plan(engine)
        service = _service(engine)
        issued = await service.issue_action_token(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            contract_id=seed.contract.contract_id,
            contract_revision=1,
            actor_user_id=seed.actor_ids[0],
            action=ResearchAction.MODIFY,
            now=now,
        )
        card = build_research_plan_card(
            seed.contract,
            action_tokens={
                ResearchAction.APPROVE: "a" * 48,
                ResearchAction.MODIFY: issued.action_token.get_secret_value(),
                ResearchAction.CANCEL: "c" * 48,
            },
        )
        modify_value = next(
            value for value in card.action_values() if value["action"] == "modify"
        )
        session_factory = create_session_factory(engine)
        handler = FeishuIngressHandler(
            session_factory=session_factory,
            identity_service=DatabaseIdentityService(session_factory),
            handler_version="research-plan-v1",
            research_action_service=service,
            clock=lambda: now,
        )
        event = InboundCardAction(
            event_kind="card_action",
            tenant_key=seed.tenant_key,
            ingress_event_key="research-card-modify-001",
            actor_open_id=seed.actor_open_ids[0],
            event_at=now + timedelta(seconds=1),
            message_id="om_research_modify",
            chat_id="oc_research_modify",
            action_name="modify",
            action_value=modify_value,
            form_value={
                "contract_patch": json.dumps(
                    {
                        "objective": "Prioritize the approved US retention channel",
                        "source_budget": 20,
                    }
                )
            },
        )

        result = await handler.handle(event)

        assert result.outcome is IngressOutcome.ACCEPTED
        async with engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT t.state, c.current_revision, "
                        "r.contract_payload->>'objective', "
                        "r.contract_payload->>'source_budget' "
                        "FROM research_tasks t "
                        "JOIN research_contracts c USING (tenant_key, task_id) "
                        "JOIN research_contract_revisions r "
                        "  ON r.tenant_key = c.tenant_key "
                        " AND r.task_id = c.task_id "
                        " AND r.contract_id = c.contract_id "
                        " AND r.revision = c.current_revision "
                        "WHERE t.tenant_key = :tenant_key AND t.task_id = :task_id"
                    ),
                    {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
                )
            ).one()
        assert row == (
            "AWAITING_APPROVAL",
            2,
            "Prioritize the approved US retention channel",
            "20",
        )
    finally:
        await engine.dispose()


def test_card_form_submission_creates_valid_modified_revision() -> None:
    asyncio.run(_exercise_ingress_modify_form())


async def _exercise_malformed_form_is_audited_without_raw_token() -> None:
    from app.research.cards import ResearchAction, build_research_plan_card

    engine = create_async_engine(_test_database_url())
    now = TEST_NOW
    try:
        seed = await _seed_plan(engine)
        service = _service(engine)
        issued = await service.issue_action_token(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            contract_id=seed.contract.contract_id,
            contract_revision=1,
            actor_user_id=seed.actor_ids[0],
            action=ResearchAction.MODIFY,
            now=now,
        )
        raw_token = issued.action_token.get_secret_value()
        card = build_research_plan_card(
            seed.contract,
            action_tokens={
                ResearchAction.APPROVE: "a" * 48,
                ResearchAction.MODIFY: raw_token,
                ResearchAction.CANCEL: "c" * 48,
            },
        )
        modify_value = next(
            value for value in card.action_values() if value["action"] == "modify"
        )
        session_factory = create_session_factory(engine)
        handler = FeishuIngressHandler(
            session_factory=session_factory,
            identity_service=DatabaseIdentityService(session_factory),
            handler_version="research-plan-v1",
            research_action_service=service,
            clock=lambda: now,
        )
        event = InboundCardAction(
            event_kind="card_action",
            tenant_key=seed.tenant_key,
            ingress_event_key=f"raw-token-{raw_token}",
            actor_open_id=seed.actor_open_ids[0],
            event_at=now + timedelta(seconds=1),
            message_id="om_research_modify_invalid",
            chat_id="oc_research_modify_invalid",
            action_name="modify",
            action_value=modify_value,
            form_value={
                "contract_patch": json.dumps({"contract_hash": "f" * 64})
            },
        )

        result = await handler.handle(event)

        assert result.outcome is IngressOutcome.REJECTED
        async with engine.connect() as connection:
            persisted = (
                await connection.execute(
                    text(
                        "SELECT i.status, i.ingress_event_key, c.current_revision, "
                        "a.safe_error_code, a.canonical_payload, "
                        "(SELECT count(*) FROM outbox_events o "
                        " WHERE o.tenant_key = i.tenant_key) "
                        "FROM inbound_events i "
                        "JOIN research_contracts c "
                        "  ON c.tenant_key = i.tenant_key AND c.task_id = :task_id "
                        "JOIN audit_events a "
                        "  ON a.tenant_key = i.tenant_key "
                        " AND a.action = 'research.plan.action_denied' "
                        "WHERE i.tenant_key = :tenant_key"
                    ),
                    {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
                )
            ).one()
        assert persisted.status == "rejected"
        assert persisted.current_revision == 1
        assert persisted.safe_error_code == "ACTION_PAYLOAD_INVALID"
        assert persisted[5] == 0
        assert raw_token not in persisted.ingress_event_key
        assert raw_token not in persisted.canonical_payload
    finally:
        await engine.dispose()


def test_malformed_form_is_denied_and_audited_without_raw_token() -> None:
    asyncio.run(_exercise_malformed_form_is_audited_without_raw_token())


async def _exercise_token_database_guards() -> None:
    engine = create_async_engine(_test_database_url())
    now = datetime(2026, 7, 30, 12, tzinfo=UTC)
    try:
        seed = await _seed_plan(engine)
        from app.research.cards import ResearchAction

        service = _service(engine)
        issued = await service.issue_action_token(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            contract_id=seed.contract.contract_id,
            contract_revision=1,
            actor_user_id=seed.actor_ids[0],
            action=ResearchAction.APPROVE,
            now=now,
        )
        with pytest.raises(DBAPIError):
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE research_plan_action_tokens SET token_digest = :token_hash "
                        "WHERE tenant_key = :tenant_key AND action_token_id = :token_id"
                    ),
                    {
                        "tenant_key": seed.tenant_key,
                        "token_id": issued.action_token_id,
                        "token_hash": "f" * 64,
                    },
                )
        with pytest.raises(DBAPIError):
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "DELETE FROM research_plan_action_tokens "
                        "WHERE tenant_key = :tenant_key AND action_token_id = :token_id"
                    ),
                    {
                        "tenant_key": seed.tenant_key,
                        "token_id": issued.action_token_id,
                    },
                )
        with pytest.raises(DBAPIError):
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "INSERT INTO research_plan_action_tokens "
                        "(tenant_key, action_token_id, task_id, contract_id, "
                        "contract_revision, contract_hash, task_row_version, action, "
                        "actor_principal_id, token_digest, pepper_key_id, issued_at, "
                        "expires_at) "
                        "SELECT tenant_key, gen_random_uuid(), task_id, contract_id, "
                        "contract_revision, contract_hash, task_row_version, action, "
                        "actor_principal_id, :token_digest, pepper_key_id, issued_at, "
                        "issued_at + interval '14 days 1 second' "
                        "FROM research_plan_action_tokens "
                        "WHERE tenant_key = :tenant_key AND action_token_id = :token_id"
                    ),
                    {
                        "tenant_key": seed.tenant_key,
                        "token_id": issued.action_token_id,
                        "token_digest": "e" * 64,
                    },
                )
        await service.handle(
            tenant_key=seed.tenant_key,
            actor_user_id=seed.actor_ids[0],
            action=_action(seed, issued, ResearchAction.APPROVE),
            now=now + timedelta(seconds=1),
        )
        with pytest.raises(DBAPIError):
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE research_plan_action_receipts "
                        "SET processed_at = processed_at "
                        "WHERE tenant_key = :tenant_key AND action_token_id = :token_id"
                    ),
                    {
                        "tenant_key": seed.tenant_key,
                        "token_id": issued.action_token_id,
                    },
                )
        with pytest.raises(DBAPIError):
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "DELETE FROM research_plan_action_receipts "
                        "WHERE tenant_key = :tenant_key AND action_token_id = :token_id"
                    ),
                    {
                        "tenant_key": seed.tenant_key,
                        "token_id": issued.action_token_id,
                    },
                )
        with pytest.raises(ValueError, match="14 days"):
            await service.issue_action_token(
                tenant_key=seed.tenant_key,
                task_id=seed.task_id,
                contract_id=seed.contract.contract_id,
                contract_revision=1,
                actor_user_id=seed.actor_ids[0],
                action=ResearchAction.APPROVE,
                now=now,
                expires_at=now + timedelta(days=14, seconds=1),
            )
    finally:
        await engine.dispose()


def test_action_token_identity_is_immutable_and_expiry_is_bounded() -> None:
    asyncio.run(_exercise_token_database_guards())


def test_application_role_has_only_required_plan_action_privileges() -> None:
    async def exercise() -> None:
        engine = create_async_engine(_test_database_url())
        try:
            async with engine.begin() as connection:
                for table_name in (
                    "research_plan_action_tokens",
                    "research_plan_action_receipts",
                ):
                    for privilege in ("SELECT", "INSERT"):
                        assert await connection.scalar(
                            text(
                                "SELECT has_table_privilege("
                                f"'gtm_agent_app', '{table_name}', '{privilege}')"
                            )
                        ) is True
                    for privilege in ("UPDATE", "DELETE", "TRUNCATE"):
                        assert await connection.scalar(
                            text(
                                "SELECT has_table_privilege("
                                f"'gtm_agent_app', '{table_name}', '{privilege}')"
                            )
                        ) is False
                await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
                await connection.execute(
                    text("SELECT 1 FROM research_plan_action_tokens LIMIT 1")
                )
                await connection.execute(
                    text("SELECT 1 FROM research_plan_action_receipts LIMIT 1")
                )
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_approval_migration_round_trip_matches_metadata() -> None:
    config = Config("alembic.ini")
    command.downgrade(config, "0007_deep_research_runtime")
    command.upgrade(config, "head")
    command.check(config)
