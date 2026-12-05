import asyncio
import os
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.audit.service import AuditService
from app.core.errors import InvalidTransition
from app.db.session import create_session_factory, require_test_database_url
from app.tasks.contracts import TaskKind, TaskStage, TaskState
from app.tasks.repository import TaskRepository

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


async def _seed_session(engine: AsyncEngine, tenant_key: str) -> UUID:
    user_id = uuid4()
    session_id = uuid4()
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
                "VALUES (:tenant_key, :user_id, 'user', :external_key)"
            ),
            {
                "tenant_key": tenant_key,
                "user_id": user_id,
                "external_key": f"user-{user_id}",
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
                "user_id": user_id,
            },
        )
    return session_id


async def _exercise_task_repository() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"task-{uuid4()}"
    now = datetime.now(UTC)
    try:
        session_id = await _seed_session(engine, tenant_key)
        session_factory = create_session_factory(engine)
        repository = TaskRepository(session_factory, AuditService(session_factory))

        task = await repository.create_once(
            tenant_key=tenant_key,
            session_id=session_id,
            ingress_event_key="event-1",
            task_kind=TaskKind.KNOWLEDGE_QA,
            max_retries=2,
            deadline_at=now + timedelta(hours=1),
        )
        duplicate = await repository.create_once(
            tenant_key=tenant_key,
            session_id=session_id,
            ingress_event_key="event-1",
            task_kind=TaskKind.KNOWLEDGE_QA,
            max_retries=2,
            deadline_at=now + timedelta(hours=1),
        )
        assert duplicate.task_id == task.task_id
        assert duplicate.row_version == task.row_version == 1

        transition_results = await asyncio.gather(
            *(
                repository.transition(
                    tenant_key=tenant_key,
                    task_id=task.task_id,
                    expected_row_version=1,
                    target_state=TaskState.QUEUED,
                    now=now,
                    retry_delay=timedelta(minutes=1),
                )
                for _ in range(2)
            ),
            return_exceptions=True,
        )
        successful = [item for item in transition_results if not isinstance(item, Exception)]
        conflicts = [item for item in transition_results if isinstance(item, InvalidTransition)]
        assert len(successful) == 1
        assert len(conflicts) == 1
        queued = successful[0]
        assert queued.state is TaskState.QUEUED  # type: ignore[union-attr]
        assert queued.row_version == 2  # type: ignore[union-attr]

        running = await repository.transition(
            tenant_key=tenant_key,
            task_id=task.task_id,
            expected_row_version=2,
            target_state=TaskState.RUNNING,
            now=now + timedelta(seconds=1),
            retry_delay=timedelta(minutes=1),
        )
        assert running.state is TaskState.RUNNING

        first_stage = await repository.start_stage_once(
            tenant_key=tenant_key,
            task_id=task.task_id,
            stage_name=TaskStage.RETRIEVE_KNOWLEDGE,
            stage_revision=1,
            now=now,
        )
        repeated_stage = await repository.start_stage_once(
            tenant_key=tenant_key,
            task_id=task.task_id,
            stage_name=TaskStage.RETRIEVE_KNOWLEDGE,
            stage_revision=1,
            now=now + timedelta(seconds=2),
        )
        assert repeated_stage == first_stage

        finish_results = await asyncio.gather(
            *(
                repository.finish_stage_once(
                    tenant_key=tenant_key,
                    task_id=task.task_id,
                    stage_name=TaskStage.RETRIEVE_KNOWLEDGE,
                    stage_revision=1,
                    final_state="succeeded",
                    result_hash="a" * 64,
                    now=now + timedelta(seconds=5),
                    next_stage=TaskStage.VERIFY_ANSWER,
                    emit_report_intent=True,
                )
                for _ in range(2)
            )
        )
        assert finish_results[0] == finish_results[1]
        assert finish_results[0].state == "succeeded"

        cancel_task = await repository.create_once(
            tenant_key=tenant_key,
            session_id=session_id,
            ingress_event_key="event-cancel",
            task_kind=TaskKind.DEEP_RESEARCH,
            max_retries=0,
            deadline_at=now + timedelta(hours=1),
        )
        cancel_task = await repository.transition(
            tenant_key=tenant_key,
            task_id=cancel_task.task_id,
            expected_row_version=1,
            target_state=TaskState.AWAITING_APPROVAL,
            now=now,
            retry_delay=timedelta(0),
        )
        cancel_task = await repository.request_cancel(
            tenant_key=tenant_key,
            task_id=cancel_task.task_id,
            expected_row_version=2,
            now=now + timedelta(seconds=10),
        )
        assert cancel_task.cancel_requested_at == now + timedelta(seconds=10)
        assert cancel_task.state is TaskState.CANCELLED
        assert cancel_task.row_version == 4

        async with engine.connect() as connection:
            stage_row = (
                await connection.execute(
                    text(
                        "SELECT state, result_hash FROM task_stage_runs "
                        "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                        "AND stage_name = 'retrieve_knowledge' AND stage_revision = 1"
                    ),
                    {"tenant_key": tenant_key, "task_id": task.task_id},
                )
            ).one()
            outbox_counts = dict(
                (
                    await connection.execute(
                            text(
                                "SELECT event_type, count(*) FROM outbox_events "
                                "WHERE tenant_key = :tenant_key "
                                "GROUP BY event_type"
                            ),
                            {"tenant_key": tenant_key},
                    )
                    ).tuples().all()
                )
            transition_audits = (
                await connection.execute(
                    text(
                        "SELECT count(*) FROM audit_events "
                        "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                        "AND action IN ('task.transition', 'task.cancel_requested')"
                    ),
                    {"tenant_key": tenant_key, "task_id": task.task_id},
                )
            ).scalar_one()

        assert stage_row == ("succeeded", "a" * 64)
        assert outbox_counts["task.stage.dispatch"] == 1
        assert outbox_counts["report.requested"] == 1
        assert transition_audits == 2
    finally:
        await engine.dispose()


def test_task_repository_uses_postgres_cas_stage_idempotency_and_transition_audit() -> None:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
        asyncio.run(_exercise_task_repository())
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_task_repository_finish_stage_once_emits_card_events_once() -> None:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
        asyncio.run(_exercise_finish_stage_once_card_events())
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous


async def _exercise_finish_stage_once_card_events() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"task-cards-{uuid4()}"
    now = datetime.now(UTC)
    try:
        session_id = await _seed_session(engine, tenant_key)
        session_factory = create_session_factory(engine)
        repository = TaskRepository(session_factory, AuditService(session_factory))

        task = await repository.create_once(
            tenant_key=tenant_key,
            session_id=session_id,
            ingress_event_key="event-cards",
            task_kind=TaskKind.DEEP_RESEARCH,
            max_retries=2,
            deadline_at=now + timedelta(hours=1),
        )
        await repository.transition(
            tenant_key=tenant_key,
            task_id=task.task_id,
            expected_row_version=1,
            target_state=TaskState.QUEUED,
            now=now,
            retry_delay=timedelta(minutes=1),
        )
        await repository.transition(
            tenant_key=tenant_key,
            task_id=task.task_id,
            expected_row_version=2,
            target_state=TaskState.RUNNING,
            now=now + timedelta(seconds=1),
            retry_delay=timedelta(minutes=1),
        )
        await repository.start_stage_once(
            tenant_key=tenant_key,
            task_id=task.task_id,
            stage_name=TaskStage.RETRIEVE_KNOWLEDGE,
            stage_revision=1,
            now=now,
        )
        async with engine.begin() as connection:
            report_id = uuid4()
            await connection.execute(
                text(
                    "INSERT INTO reports "
                    "(tenant_key, report_id, task_id, title, status, current_version) "
                    "VALUES (:tenant_key, :report_id, :task_id, :title, 'ready', 1)"
                ),
                {
                    "tenant_key": tenant_key,
                    "report_id": report_id,
                    "task_id": task.task_id,
                    "title": "Deep Research Report",
                },
            )

        stage_outcomes = await asyncio.gather(
            *(
                repository.finish_stage_once(
                    tenant_key=tenant_key,
                    task_id=task.task_id,
                    stage_name=TaskStage.RETRIEVE_KNOWLEDGE,
                    stage_revision=1,
                    final_state="succeeded",
                    result_hash="a" * 64,
                    now=now + timedelta(seconds=5),
                    next_stage=TaskStage.VERIFY_ANSWER,
                    emit_report_intent=True,
                )
                for _ in range(2)
            )
        )
        assert stage_outcomes[0] == stage_outcomes[1]
        assert stage_outcomes[0].state == "succeeded"

        async with engine.connect() as connection:
            outbox_counts = dict(
                (
                    await connection.execute(
                        text(
                            "SELECT event_type, count(*) FROM outbox_events "
                            "WHERE tenant_key = :tenant_key "
                            "GROUP BY event_type"
                        ),
                        {"tenant_key": tenant_key},
                    )
                ).tuples().all()
            )
            progress_keys = dict(
                (
                    await connection.execute(
                        text(
                            "SELECT event_type, idempotency_key FROM outbox_events "
                            "WHERE tenant_key = :tenant_key "
                            "  AND event_type IN ("
                            "'progress-card.requested', 'completion-card.requested')"
                        ),
                        {"tenant_key": tenant_key},
                    )
                ).all()
            )

        assert outbox_counts["task.stage.dispatch"] == 1
        assert outbox_counts["report.requested"] == 1
        assert outbox_counts["progress-card.requested"] == 1
        assert outbox_counts["completion-card.requested"] == 1
        assert progress_keys["progress-card.requested"] == (
            f"progress-card:{task.task_id}:{TaskState.RUNNING.value}:1"
        )
        assert progress_keys["completion-card.requested"] == (
            f"completion-card:{task.task_id}:{report_id}:1"
        )
    finally:
        await engine.dispose()
