import asyncio
import os
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.audit.service import AuditService
from app.db.session import create_session_factory, require_test_database_url
from app.tasks.contracts import TaskKind, TaskStage, TaskState
from app.tasks.outbox import (
    BrokerPublishError,
    OutboxDispatcher,
    OutboxReconciler,
)
from app.tasks.repository import TaskRepository
from app.tasks.stages import StageClaimStatus, StageRunner, StageRunOutcome

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)
NOW = datetime.now(UTC)


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


class _FlakyPublisher:
    def __init__(self, failures_remaining: int) -> None:
        self.failures_remaining = failures_remaining
        self.published_ids: list[UUID] = []

    async def publish(self, message: object) -> None:
        if self.failures_remaining > 0:
            self.failures_remaining -= 1
            raise BrokerPublishError("REDIS_UNAVAILABLE")
        self.published_ids.append(message.outbox_event_id)  # type: ignore[attr-defined]


async def _seed_runtime(engine: AsyncEngine, tenant_key: str) -> UUID:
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
                "VALUES (:tenant_key, :user_id, 'user', 'stage-user')"
            ),
            {"tenant_key": tenant_key, "user_id": user_id},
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


async def _create_running_task(
    repository: TaskRepository,
    tenant_key: str,
    session_id: UUID,
    ingress_event_key: str,
) -> UUID:
    task = await repository.create_once(
        tenant_key=tenant_key,
        session_id=session_id,
        ingress_event_key=ingress_event_key,
        task_kind=TaskKind.KNOWLEDGE_QA,
        max_retries=2,
        deadline_at=NOW + timedelta(hours=1),
    )
    task = await repository.transition(
        tenant_key=tenant_key,
        task_id=task.task_id,
        expected_row_version=1,
        target_state=TaskState.QUEUED,
        now=NOW,
        retry_delay=timedelta(0),
    )
    task = await repository.transition(
        tenant_key=tenant_key,
        task_id=task.task_id,
        expected_row_version=2,
        target_state=TaskState.RUNNING,
        now=NOW,
        retry_delay=timedelta(0),
    )
    return task.task_id


async def _exercise_stage_recovery() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"stage-recovery-{uuid4()}"
    try:
        session_id = await _seed_runtime(engine, tenant_key)
        session_factory = create_session_factory(engine)
        repository = TaskRepository(session_factory, AuditService(session_factory))
        runner = StageRunner(repository, lease_duration=timedelta(seconds=30))

        first_task_id = await _create_running_task(
            repository,
            tenant_key,
            session_id,
            "event-first",
        )
        side_effect_count = 0

        async def execute_once() -> dict[str, str]:
            nonlocal side_effect_count
            side_effect_count += 1
            return {"intent_id": "durable-intent-1"}

        first = await runner.run_stage(
            tenant_key=tenant_key,
            task_id=first_task_id,
            stage_name=TaskStage.RETRIEVE_KNOWLEDGE,
            stage_revision=1,
            worker_id="worker-before-ack-loss",
            now=NOW,
            execute=execute_once,
            next_stage=TaskStage.VERIFY_ANSWER,
        )
        redelivery = await runner.run_stage(
            tenant_key=tenant_key,
            task_id=first_task_id,
            stage_name=TaskStage.RETRIEVE_KNOWLEDGE,
            stage_revision=1,
            worker_id="worker-redelivery",
            now=NOW + timedelta(seconds=1),
            execute=execute_once,
            next_stage=TaskStage.VERIFY_ANSWER,
        )

        assert first.outcome is StageRunOutcome.EXECUTED
        assert redelivery.outcome is StageRunOutcome.DUPLICATE
        assert redelivery.result_hash == first.result_hash
        assert side_effect_count == 1

        stale_task_id = await _create_running_task(
            repository,
            tenant_key,
            session_id,
            "event-stale-lease",
        )
        async with engine.connect() as connection:
            database_now = (
                await connection.execute(text("SELECT statement_timestamp()"))
            ).scalar_one()
        stale_claimed_at = database_now - timedelta(minutes=2)
        stale_lease_expires_at = database_now - timedelta(minutes=1)
        abandoned = await repository.claim_stage(
            tenant_key=tenant_key,
            task_id=stale_task_id,
            stage_name=TaskStage.RETRIEVE_KNOWLEDGE,
            stage_revision=1,
            worker_id="dead-worker",
            now=stale_claimed_at,
            lease_expires_at=stale_lease_expires_at,
        )
        assert abandoned.status is StageClaimStatus.ACQUIRED
        assert abandoned.attempt == 1

        async with engine.connect() as connection:
            recovery_at, database_sees_expired_lease = (
                await connection.execute(
                    text(
                        "SELECT statement_timestamp(), "
                        "lease_expires_at <= statement_timestamp() "
                        "FROM task_stage_runs "
                        "WHERE tenant_key = :tenant_key "
                        "AND task_id = :task_id "
                        "AND stage_name = 'retrieve_knowledge'"
                    ),
                    {"tenant_key": tenant_key, "task_id": stale_task_id},
                )
            ).one()
        assert database_sees_expired_lease is True

        recovered = await runner.run_stage(
            tenant_key=tenant_key,
            task_id=stale_task_id,
            stage_name=TaskStage.RETRIEVE_KNOWLEDGE,
            stage_revision=1,
            worker_id="replacement-worker",
            now=recovery_at,
            execute=lambda: _async_value({"intent_id": "durable-intent-2"}),
        )

        assert recovered.outcome is StageRunOutcome.EXECUTED
        assert recovered.attempt == 2

        async with engine.connect() as connection:
            stage_rows = (
                await connection.execute(
                    text(
                        "SELECT task_id, state, attempt, lease_owner, lease_expires_at, "
                        "result_hash FROM task_stage_runs WHERE tenant_key = :tenant_key "
                        "AND stage_name = 'retrieve_knowledge' "
                        "ORDER BY task_id"
                    ),
                    {"tenant_key": tenant_key},
                )
            ).all()
            next_dispatches = (
                await connection.execute(
                    text(
                        "SELECT count(*) FROM outbox_events "
                        "WHERE tenant_key = :tenant_key "
                        "AND event_type = 'task.stage.dispatch'"
                    ),
                    {"tenant_key": tenant_key},
                )
            ).scalar_one()
            task_and_outbox_correlation = (
                await connection.execute(
                    text(
                        "SELECT t.correlation_id, o.correlation_id "
                        "FROM research_tasks t JOIN task_stage_runs s "
                        "ON s.tenant_key = t.tenant_key AND s.task_id = t.task_id "
                        "JOIN outbox_events o ON o.tenant_key = s.tenant_key "
                        "AND o.aggregate_id = CAST(s.stage_run_id AS text) "
                        "WHERE t.tenant_key = :tenant_key "
                        "AND t.task_id = :task_id "
                        "AND o.event_type = 'task.stage.dispatch'"
                    ),
                    {"tenant_key": tenant_key, "task_id": first_task_id},
                )
            ).one()

        assert len(stage_rows) == 2
        assert all(row.state == "succeeded" for row in stage_rows)
        assert all(row.lease_owner is None for row in stage_rows)
        assert all(row.lease_expires_at is None for row in stage_rows)
        assert next_dispatches == 1
        assert task_and_outbox_correlation[0] == task_and_outbox_correlation[1]

        publisher = _FlakyPublisher(failures_remaining=1)
        dispatcher = OutboxDispatcher(
            session_factory=session_factory,
            audit_service=AuditService(session_factory),
            publisher=publisher,
            worker_id="outbox-worker",
            tenant_key=tenant_key,
            event_types=frozenset({"task.stage.dispatch"}),
            lease_duration=timedelta(seconds=10),
            retry_delay=timedelta(seconds=30),
        )
        dispatch_at = datetime.now(UTC) + timedelta(seconds=1)
        first_dispatch = await dispatcher.dispatch_once(now=dispatch_at, limit=10)
        assert first_dispatch.claimed == 1
        assert first_dispatch.failed == 1
        assert first_dispatch.published == 0

        async with engine.connect() as connection:
            failed_publish = (
                await connection.execute(
                    text(
                        "SELECT publish_attempts, published_at, last_error_code, "
                        "lease_owner FROM outbox_events WHERE tenant_key = :tenant_key "
                        "AND event_type = 'task.stage.dispatch'"
                    ),
                    {"tenant_key": tenant_key},
                )
            ).one()
        assert failed_publish == (1, None, "REDIS_UNAVAILABLE", None)

        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE outbox_events "
                    "SET available_at = statement_timestamp() - INTERVAL '1 second' "
                    "WHERE tenant_key = :tenant_key "
                    "AND event_type = 'task.stage.dispatch'"
                ),
                {"tenant_key": tenant_key},
            )
        second_dispatch = await dispatcher.dispatch_once(
            now=dispatch_at - timedelta(hours=1),
            limit=10,
        )
        assert second_dispatch.published == 1
        assert len(publisher.published_ids) == 1

        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE outbox_events "
                    "SET published_at = statement_timestamp() - INTERVAL '10 minutes' "
                    "WHERE tenant_key = :tenant_key "
                    "AND event_type = 'task.stage.dispatch'"
                ),
                {"tenant_key": tenant_key},
            )
        reconciler = OutboxReconciler(
            session_factory,
            AuditService(session_factory),
            tenant_key=tenant_key,
        )
        requeued = await reconciler.requeue_unconsumed_stage_dispatches(
            now=dispatch_at - timedelta(hours=1),
            minimum_age=timedelta(minutes=5),
            limit=10,
        )
        assert requeued == 1
        replayed = await dispatcher.dispatch_once(
            now=dispatch_at - timedelta(hours=1),
            limit=10,
        )
        assert replayed.published == 1
        assert len(publisher.published_ids) == 2

        poison_id = uuid4()
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO outbox_events "
                    "(tenant_key, outbox_event_id, aggregate_type, aggregate_id, "
                    "event_type, idempotency_key, payload, max_publish_attempts) "
                    "VALUES (:tenant_key, :outbox_id, 'research_task', :task_id, "
                    "'task.stage.dispatch', :idempotency_key, "
                    "CAST(:payload AS jsonb), 1)"
                ),
                {
                    "tenant_key": tenant_key,
                    "outbox_id": poison_id,
                    "task_id": str(first_task_id),
                    "idempotency_key": f"poison:{poison_id}",
                    "payload": (
                        '{"next_stage":"publish_qa_card","stage_revision":1}'
                    ),
                },
            )
        poison_dispatcher = OutboxDispatcher(
            session_factory=session_factory,
            audit_service=AuditService(session_factory),
            publisher=_FlakyPublisher(failures_remaining=1),
            worker_id="poison-worker",
            tenant_key=tenant_key,
            event_types=frozenset({"task.stage.dispatch"}),
            lease_duration=timedelta(seconds=10),
            retry_delay=timedelta(seconds=30),
        )
        poison_result = await poison_dispatcher.dispatch_once(
            now=dispatch_at + timedelta(minutes=11),
            limit=10,
        )
        assert poison_result.dead_lettered == 1

        async with engine.connect() as connection:
            poison_row = (
                await connection.execute(
                    text(
                        "SELECT publish_attempts, last_error_code, "
                        "dead_lettered_at IS NOT NULL FROM outbox_events "
                        "WHERE tenant_key = :tenant_key AND outbox_event_id = :outbox_id"
                    ),
                    {"tenant_key": tenant_key, "outbox_id": poison_id},
                )
            ).one()
            dead_letter_audit = (
                await connection.execute(
                    text(
                        "SELECT count(*) FROM audit_events "
                        "WHERE tenant_key = :tenant_key "
                        "AND action = 'outbox.dead_lettered' "
                        "AND object_id = :object_id"
                    ),
                    {"tenant_key": tenant_key, "object_id": str(poison_id)},
                )
            ).scalar_one()
        assert poison_row == (1, "REDIS_UNAVAILABLE", True)
        assert dead_letter_audit == 1
    finally:
        await engine.dispose()


async def _async_value(value: object) -> object:
    return value


def test_stage_result_survives_ack_loss_and_expired_worker_lease_is_reclaimed() -> None:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
        asyncio.run(_exercise_stage_recovery())
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous
