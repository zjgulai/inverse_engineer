from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.audit.service import AuditService
from app.config import Settings
from app.db.session import create_session_factory, require_test_database_url
from app.tasks.celery_tasks import (
    StageExecutorRegistry,
    WorkItemExecutorRegistry,
)
from app.tasks.contracts import TaskKind, TaskStage, TaskState
from app.tasks.repository import TaskRepository
from app.tasks.runtime import create_task3_celery_runtime
from app.tasks.stages import PreparedStageResult
from app.tasks.work_items import PreparedWorkItemResult

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


@pytest.fixture(scope="module", autouse=True)
def migration_environment() -> Iterator[None]:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    command.upgrade(Config("alembic.ini"), "head")
    try:
        yield
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous


def _runtime_settings(*, database_url: str | None = None) -> Settings:
    return Settings.model_construct(
        database_url=SecretStr(database_url or _test_database_url()),
        redis_url=SecretStr("redis://127.0.0.1:1/0"),
        celery_stage_soft_time_limit_seconds=20,
        celery_stage_hard_time_limit_seconds=30,
        celery_stage_lease_seconds=40,
        celery_stage_max_retries=2,
        celery_publish_max_retries=2,
        celery_retry_base_seconds=1,
        celery_retry_max_seconds=4,
        celery_recovery_interval_seconds=1,
    )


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


async def _seed_task_with_report(engine: AsyncEngine) -> tuple[str, UUID, UUID]:
    tenant_key = f"feishu-report-flow-{uuid4()}"
    now = datetime.now(UTC)
    session_id = await _seed_session(engine, tenant_key)
    session_factory = create_session_factory(engine)
    repository = TaskRepository(session_factory, AuditService(session_factory))

    task = await repository.create_once(
        tenant_key=tenant_key,
        session_id=session_id,
        ingress_event_key="event-completion",
        task_kind=TaskKind.DEEP_RESEARCH,
        max_retries=0,
        deadline_at=now + timedelta(minutes=10),
    )
    queued = await repository.transition(
        tenant_key=tenant_key,
        task_id=task.task_id,
        expected_row_version=task.row_version,
        target_state=TaskState.QUEUED,
        now=now,
        retry_delay=timedelta(minutes=1),
    )
    await repository.transition(
        tenant_key=tenant_key,
        task_id=task.task_id,
        expected_row_version=queued.row_version,
        target_state=TaskState.RUNNING,
        now=now + timedelta(seconds=1),
        retry_delay=timedelta(minutes=1),
    )
    await repository.start_stage_once(
        tenant_key=tenant_key,
        task_id=task.task_id,
        stage_name=TaskStage.RETRIEVE_KNOWLEDGE,
        stage_revision=1,
        now=now + timedelta(seconds=2),
    )

    report_id = uuid4()
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO reports "
                "(tenant_key, report_id, task_id, title, status, current_version) "
                "VALUES (:tenant_key, :report_id, :task_id, 'Report for flow test', 'ready', 1)"
            ),
            {
                "tenant_key": tenant_key,
                "report_id": report_id,
                "task_id": task.task_id,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO report_versions "
                "(tenant_key, report_id, version, content_hash, artifact_key, "
                "media_type, status, summary) "
                "VALUES (:tenant_key, :report_id, 1, :content_hash, "
                "'reports/flow-report-v1.html', 'text/html', 'ready', :summary)"
            ),
            {
                "tenant_key": tenant_key,
                "report_id": report_id,
                "content_hash": "a" * 64,
                "summary": "Deep Research 结果摘要",
            },
        )

    await asyncio.gather(
        *(
            repository.finish_stage_once(
                tenant_key=tenant_key,
                task_id=task.task_id,
                stage_name=TaskStage.RETRIEVE_KNOWLEDGE,
                stage_revision=1,
                final_state="succeeded",
                result_hash="b" * 64,
                now=now + timedelta(seconds=3),
                next_stage=None,
                emit_report_intent=False,
            )
            for _ in range(2)
        )
    )
    return tenant_key, task.task_id, report_id


async def _noop_task3_work_item_executor(
    *_args: object,
    **_kwargs: object,
) -> PreparedWorkItemResult:
    async def persist_output(_session: object) -> None:
        return None

    return PreparedWorkItemResult(value={"task3": "noop"}, persist_output=persist_output)


async def _noop_task3_stage_executor(
    *_args: object,
    **_kwargs: object,
) -> PreparedStageResult:
    async def persist_output(_session: object) -> None:
        return None

    return PreparedStageResult(value={"task3": "noop"}, persist_output=persist_output)


class _CaptureCompletionCards:
    def __init__(self) -> None:
        self.cards: list[object] = []

    async def publish_completion_card(self, card: object) -> None:
        self.cards.append(card)


def _extract_report_links(card: object) -> list[str]:
    if hasattr(card, "payload"):
        payload = getattr(card, "payload", None)
        if isinstance(payload, dict):
            card = {"payload": payload}
        else:
            return []
    elif not isinstance(card, dict):
        return []
    payload = card.get("payload")
    if not isinstance(payload, dict):
        return []
    body = payload.get("body")
    if not isinstance(body, dict):
        return []
    links: list[str] = []
    for element in body.get("elements", []):
        if not isinstance(element, dict):
            continue
        actions = element.get("actions")
        if not isinstance(actions, list):
            continue
        for action in actions:
            if not isinstance(action, dict):
                continue
            value = action.get("url")
            if isinstance(value, str):
                links.append(value)
    return links


def test_feishu_completion_card_flow_is_idempotent_for_duplicate_stage_completion() -> None:
    engine = create_async_engine(_test_database_url())
    runtime_settings = _runtime_settings(database_url=_test_database_url())

    async def _exercise() -> None:
        try:
            tenant_key, task_id, report_id = await _seed_task_with_report(engine)
            async with engine.begin() as connection:
                outbox_rows = (
                    await connection.execute(
                        text(
                            "SELECT outbox_event_id, payload FROM outbox_events "
                            "WHERE tenant_key = :tenant_key "
                            "AND event_type = 'completion-card.requested' "
                            "ORDER BY outbox_event_id"
                        ),
                        {"tenant_key": tenant_key},
                    )
                ).all()

            assert len(outbox_rows) == 1
            outbox_event_id, payload = outbox_rows[0]
            if isinstance(payload, str):
                payload = json.loads(payload)
            assert isinstance(payload, dict)
            assert payload["report_id"] == str(report_id)
            assert payload["report_version"] == 1
            assert payload["task_id"] == str(task_id)

            publisher = _CaptureCompletionCards()
            runtime = create_task3_celery_runtime(
                runtime_settings,
                stage_registry=StageExecutorRegistry(
                    {TaskStage.RETRIEVE_KNOWLEDGE: _noop_task3_stage_executor}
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
            assert len(publisher.cards) == 1
            card = publisher.cards[0]
            links = _extract_report_links(card)
            assert links == [f"/reports/{report_id}/versions/1"]
        finally:
            await engine.dispose()

    asyncio.run(_exercise())


def test_feishu_completion_card_is_idempotent_for_duplicate_completion_events() -> None:
    engine = create_async_engine(_test_database_url())
    runtime_settings = _runtime_settings(database_url=_test_database_url())

    async def _exercise() -> None:
        try:
            tenant_key, task_id, report_id = await _seed_task_with_report(engine)
            async with engine.begin() as connection:
                outbox_row = (
                    await connection.execute(
                        text(
                            "SELECT outbox_event_id FROM outbox_events "
                            "WHERE tenant_key = :tenant_key "
                            "AND event_type = 'completion-card.requested' "
                            "ORDER BY outbox_event_id "
                            "LIMIT 1"
                        ),
                        {"tenant_key": tenant_key},
                    )
                ).one_or_none()
                assert outbox_row is not None
                outbox_event_id = outbox_row[0]

            publisher = _CaptureCompletionCards()
            runtime = create_task3_celery_runtime(
                runtime_settings,
                stage_registry=StageExecutorRegistry(
                    {TaskStage.RETRIEVE_KNOWLEDGE: _noop_task3_stage_executor}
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
            await asyncio.to_thread(
                runtime.application.tasks["gtm.publish_completion_card"].run,
                tenant_key,
                str(outbox_event_id),
            )

            assert len(publisher.cards) == 2
            assert len({card.idempotency_key for card in publisher.cards}) == 1
            assert {link for card in publisher.cards for link in _extract_report_links(card)} == {
                f"/reports/{report_id}/versions/1"
            }
            assert {tuple(_extract_report_links(card)) for card in publisher.cards} == {
                (f"/reports/{report_id}/versions/1",),
            }
            assert {card.idempotency_key for card in publisher.cards} == {
                f"completion-card:{task_id}:{report_id}:1"
            }
        finally:
            await engine.dispose()

    asyncio.run(_exercise())
