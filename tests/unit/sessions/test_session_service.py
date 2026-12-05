import asyncio
import os
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.core.errors import InvalidTransition
from app.db.session import create_session_factory, require_test_database_url
from app.sessions.contracts import SessionKey
from app.sessions.service import DatabaseSessionService

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


async def _seed_tenant_and_user(engine: AsyncEngine, tenant_key: str) -> UUID:
    user_id = uuid4()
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
    return user_id


async def _exercise_session_service() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_a = f"session-{uuid4()}"
    tenant_b = f"session-{uuid4()}"
    try:
        user_a = await _seed_tenant_and_user(engine, tenant_a)
        user_b = await _seed_tenant_and_user(engine, tenant_b)
        other_user_a = uuid4()
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO principals "
                    "(tenant_key, principal_id, kind, external_key) "
                    "VALUES (:tenant_key, :user_id, 'user', :external_key)"
                ),
                {
                    "tenant_key": tenant_a,
                    "user_id": other_user_a,
                    "external_key": f"user-{other_user_a}",
                },
            )

        service = DatabaseSessionService(create_session_factory(engine))
        key = SessionKey(
            tenant_key=tenant_a,
            chat_id="chat-1",
            thread_key="thread-1",
            user_id=user_a,
            agent_profile="gtm-default",
        )
        original = await service.load_or_create(key)
        repeated = await service.load_or_create(key)
        assert repeated == original

        variants = (
            key.model_copy(update={"chat_id": "chat-2"}),
            key.model_copy(update={"thread_key": "thread-2"}),
            key.model_copy(update={"user_id": other_user_a}),
            key.model_copy(update={"agent_profile": "gtm-specialist"}),
            key.model_copy(update={"tenant_key": tenant_b, "user_id": user_b}),
        )
        variant_sessions = [await service.load_or_create(variant) for variant in variants]
        assert len({original.session_id, *(item.session_id for item in variant_sessions)}) == 6

        session_factory = create_session_factory(engine)

        async with session_factory() as session, session.begin():
            updated = await service.merge_working_context_references_in_session(
                session,
                tenant_a,
                original.session_id,
                expected_row_version=1,
                append_task_ids=(uuid4(),),
            )
        assert updated.row_version == 2
        assert len(updated.working_context["task_ids"]) == 1
        untouched_thread = await service.load_or_create(variants[1])
        assert untouched_thread.working_context == {}

        with pytest.raises(InvalidTransition):
            async with session_factory() as session, session.begin():
                await service.merge_working_context_references_in_session(
                    session,
                    tenant_a,
                    original.session_id,
                    expected_row_version=1,
                    append_task_ids=(uuid4(),),
                )
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE sessions SET working_context = "
                    "CAST(:raw AS jsonb) WHERE tenant_key = :tenant_key "
                    "AND session_id = :session_id"
                ),
                {
                    "raw": '{"raw_messages": ["unbounded"]}',
                    "tenant_key": tenant_a,
                    "session_id": str(original.session_id),
                },
            )
        with pytest.raises(ValueError, match="raw chat history"):
            async with session_factory() as session, session.begin():
                await service.merge_working_context_references_in_session(
                    session,
                    tenant_a,
                    original.session_id,
                    expected_row_version=2,
                    append_task_ids=(uuid4(),),
                )

        async with session_factory() as session, session.begin():
            await service.append_decision_in_session(
                session,
                tenant_a,
                original.session_id,
                decision_key="target_market",
                decision_value={"value": "US"},
            )
        async with session_factory() as session, session.begin():
            await service.append_decision_in_session(
                session,
                tenant_a,
                original.session_id,
                decision_key="target_market",
                decision_value={"value": "EU"},
            )
        decisions = await service.list_decisions(tenant_a, original.session_id)
        assert [item.decision_value for item in decisions] == [
            {"value": "US"},
            {"value": "EU"},
        ]
        assert decisions[0].decision_id != decisions[1].decision_id
    finally:
        await engine.dispose()


def test_session_service_isolates_five_part_key_context_and_append_only_decisions() -> None:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
        asyncio.run(_exercise_session_service())
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous
