import asyncio
import os
import re
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.core.errors import AccessDenied
from app.db.session import create_session_factory, require_test_database_url
from app.identity.contracts import AccessContext
from app.identity.report_tokens import DatabaseReportAccessService
from tests.integration.validation.test_report_staleness import _provisioned_database

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


class MutableClock:
    def __init__(self, current: datetime) -> None:
        self.current = current

    def __call__(self) -> datetime:
        return self.current


async def _insert_principal(
    engine: AsyncEngine,
    tenant_key: str,
    *,
    with_epoch: bool = True,
) -> UUID:
    principal_id = uuid4()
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
        if with_epoch:
            await connection.execute(
                text(
                    "INSERT INTO principal_acl_epochs (tenant_key, principal_id) "
                    "VALUES (:tenant_key, :principal_id)"
                ),
                {"tenant_key": tenant_key, "principal_id": principal_id},
            )
    return principal_id


async def _seed_report_fixture(
    engine: AsyncEngine,
) -> tuple[AccessContext, AccessContext, AccessContext, UUID, UUID, UUID, UUID]:
    tenant_a = f"token-{uuid4()}"
    tenant_b = f"token-{uuid4()}"
    async with engine.begin() as connection:
        tenant_a_id = (
            await connection.execute(
                text(
                    "INSERT INTO tenants (tenant_key, display_name) "
                    "VALUES (:tenant_key, :tenant_key) RETURNING tenant_id"
                ),
                {"tenant_key": tenant_a},
            )
        ).scalar_one()
        tenant_b_id = (
            await connection.execute(
                text(
                    "INSERT INTO tenants (tenant_key, display_name) "
                    "VALUES (:tenant_key, :tenant_key) RETURNING tenant_id"
                ),
                {"tenant_key": tenant_b},
            )
        ).scalar_one()

    user_a = await _insert_principal(engine, tenant_a)
    other_user_a = await _insert_principal(engine, tenant_a)
    user_b = await _insert_principal(engine, tenant_b)
    report_ids = (uuid4(), uuid4())
    grant_ids = (uuid4(), uuid4())
    async with engine.begin() as connection:
        for index, (report_id, grant_id) in enumerate(
            zip(report_ids, grant_ids, strict=True), start=1
        ):
            session_id = uuid4()
            task_id = uuid4()
            await connection.execute(
                text(
                    "INSERT INTO sessions "
                    "(tenant_key, session_id, chat_id, thread_key, user_id, agent_profile) "
                    "VALUES (:tenant_key, :session_id, :chat_id, :thread_key, "
                    ":user_id, 'default')"
                ),
                {
                    "tenant_key": tenant_a,
                    "session_id": session_id,
                    "chat_id": f"chat-{index}",
                    "thread_key": f"thread-{index}",
                    "user_id": user_a,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO research_tasks "
                    "(tenant_key, task_id, session_id, ingress_event_key, task_kind, state) "
                    "VALUES (:tenant_key, :task_id, :session_id, :event_key, "
                    "'deep_research', 'COMPLETED')"
                ),
                {
                    "tenant_key": tenant_a,
                    "task_id": task_id,
                    "session_id": session_id,
                    "event_key": f"event-{index}-{task_id}",
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO reports "
                    "(tenant_key, report_id, task_id, title, status, current_version) "
                    "VALUES (:tenant_key, :report_id, :task_id, :title, 'ready', 2)"
                ),
                {
                    "tenant_key": tenant_a,
                    "report_id": report_id,
                    "task_id": task_id,
                    "title": f"Report {index}",
                },
            )
            for version in (1, 2):
                await connection.execute(
                    text(
                        "INSERT INTO report_versions "
                        "(tenant_key, report_id, version, content_hash, artifact_key, "
                        "media_type, status) "
                        "VALUES (:tenant_key, :report_id, :version, :content_hash, "
                        ":artifact_key, 'text/html', 'ready')"
                    ),
                    {
                        "tenant_key": tenant_a,
                        "report_id": report_id,
                        "version": version,
                        "content_hash": f"{index}{version}".ljust(64, "a"),
                        "artifact_key": f"reports/{report_id}/{version}.html",
                    },
                )
            await connection.execute(
                text(
                    "INSERT INTO report_grants "
                    "(tenant_key, grant_id, report_id, principal_id, scope, "
                    "acl_epoch_at_issue) "
                    "VALUES (:tenant_key, :grant_id, :report_id, :principal_id, "
                    "'metadata', 0)"
                ),
                {
                    "tenant_key": tenant_a,
                    "grant_id": grant_id,
                    "report_id": report_id,
                    "principal_id": user_a,
                },
            )

    access = AccessContext(
        tenant_key=tenant_a,
        tenant_id=tenant_a_id,
        user_id=user_a,
        chat_principal_id=None,
        credential_id=None,
        acl_epoch=0,
    )
    wrong_user = access.model_copy(update={"user_id": other_user_a})
    wrong_tenant = AccessContext(
        tenant_key=tenant_b,
        tenant_id=tenant_b_id,
        user_id=user_b,
        chat_principal_id=None,
        credential_id=None,
        acl_epoch=0,
    )
    return access, wrong_user, wrong_tenant, *report_ids, *grant_ids


async def _exercise_report_tokens() -> None:
    engine = create_async_engine(_test_database_url())
    clock = MutableClock(datetime(2026, 7, 29, 12, 0, tzinfo=UTC))
    try:
        access, wrong_user, wrong_tenant, report_one, report_two, grant_one, _ = (
            await _seed_report_fixture(engine)
        )
        peppers = {
            "key-old": SecretStr("old-pepper-with-at-least-thirty-two-bytes"),
            "key-new": SecretStr("new-pepper-with-at-least-thirty-two-bytes"),
        }
        session_factory = create_session_factory(engine)
        service = DatabaseReportAccessService(
            session_factory,
            active_key_id="key-old",
            peppers=peppers,
            clock=clock,
        )
        token = await service.issue(
            access=access,
            report_id=report_one,
            report_version=1,
            scope="metadata",
            ttl_seconds=300,
        )
        assert re.fullmatch(r"rt1\.key-old\.[A-Za-z0-9_-]{43}", token)
        authorized = await service.authorize(
            token=token,
            access=access,
            report_id=report_one,
            report_version=1,
            scope="metadata",
        )
        assert authorized.report_id == report_one
        assert authorized.report_version == 1
        assert authorized.user_id == access.user_id
        assert authorized.status == "ready"

        async with engine.connect() as connection:
            persisted = (
                await connection.execute(
                    text(
                        "SELECT token_digest, pepper_key_id FROM report_access_tokens "
                        "WHERE tenant_key = :tenant_key"
                    ),
                    {"tenant_key": access.tenant_key},
                )
            ).one()
        assert persisted[0] != token
        assert len(persisted[0]) == 64
        assert persisted[1] == "key-old"

        denied_calls = (
            {"token": f"{token[:-1]}x", "access": access, "version": 1, "scope": "metadata"},
            {"token": token, "access": wrong_user, "version": 1, "scope": "metadata"},
            {"token": token, "access": wrong_tenant, "version": 1, "scope": "metadata"},
            {"token": token, "access": access, "version": 2, "scope": "metadata"},
            {"token": token, "access": access, "version": 1, "scope": "content"},
        )
        for case in denied_calls:
            with pytest.raises(AccessDenied):
                await service.authorize(
                    token=case["token"],  # type: ignore[arg-type]
                    access=case["access"],  # type: ignore[arg-type]
                    report_id=report_one,
                    report_version=case["version"],  # type: ignore[arg-type]
                    scope=case["scope"],  # type: ignore[arg-type]
                )

        rotated = DatabaseReportAccessService(
            session_factory,
            active_key_id="key-new",
            peppers=peppers,
            clock=clock,
        )
        assert (
            await rotated.authorize(
                token=token,
                access=access,
                report_id=report_one,
                report_version=1,
                scope="metadata",
            )
        ).report_id == report_one
        new_token = await rotated.issue(
            access=access,
            report_id=report_one,
            report_version=1,
            scope="metadata",
            ttl_seconds=300,
        )
        assert new_token.startswith("rt1.key-new.")

        expiring_token = await service.issue(
            access=access,
            report_id=report_one,
            report_version=2,
            scope="metadata",
            ttl_seconds=10,
        )
        clock.current += timedelta(seconds=11)
        with pytest.raises(AccessDenied):
            await service.authorize(
                token=expiring_token,
                access=access,
                report_id=report_one,
                report_version=2,
                scope="metadata",
            )
        clock.current -= timedelta(seconds=11)

        revoked_token = await service.issue(
            access=access,
            report_id=report_one,
            report_version=2,
            scope="metadata",
            ttl_seconds=300,
        )
        await service.revoke(token=revoked_token, access=access)
        with pytest.raises(AccessDenied):
            await service.authorize(
                token=revoked_token,
                access=access,
                report_id=report_one,
                report_version=2,
                scope="metadata",
            )

        acl_token = await service.issue(
            access=access,
            report_id=report_two,
            report_version=1,
            scope="metadata",
            ttl_seconds=300,
        )
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE principal_acl_epochs SET acl_epoch = 1 "
                    "WHERE tenant_key = :tenant_key AND principal_id = :principal_id"
                ),
                {"tenant_key": access.tenant_key, "principal_id": access.user_id},
            )
        with pytest.raises(AccessDenied):
            await service.authorize(
                token=acl_token,
                access=access.model_copy(update={"acl_epoch": 1}),
                report_id=report_two,
                report_version=1,
                scope="metadata",
            )

        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE principal_acl_epochs SET acl_epoch = 0 "
                    "WHERE tenant_key = :tenant_key AND principal_id = :principal_id"
                ),
                {"tenant_key": access.tenant_key, "principal_id": access.user_id},
            )
            await connection.execute(
                text(
                    "UPDATE report_grants SET revoked_at = :revoked_at "
                    "WHERE tenant_key = :tenant_key AND grant_id = :grant_id"
                ),
                {
                    "tenant_key": access.tenant_key,
                    "grant_id": grant_one,
                    "revoked_at": clock.current,
                },
            )
        with pytest.raises(AccessDenied):
            await service.authorize(
                token=token,
                access=access,
                report_id=report_one,
                report_version=1,
                scope="metadata",
            )
    finally:
        await engine.dispose()


def test_report_tokens_bind_user_tenant_version_scope_epoch_and_revocation() -> None:
    with _provisioned_database() as database_url:
        previous_test_url = os.environ.get("TEST_DATABASE_URL")
        previous_alembic_url = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["TEST_DATABASE_URL"] = database_url
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        try:
            command.downgrade(Config("alembic.ini"), "0001_identity_runtime")
            command.upgrade(Config("alembic.ini"), "head")
            asyncio.run(_exercise_report_tokens())
        finally:
            if previous_test_url is None:
                os.environ.pop("TEST_DATABASE_URL", None)
            else:
                os.environ["TEST_DATABASE_URL"] = previous_test_url
            if previous_alembic_url is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous_alembic_url


async def _exercise_authorize_in_session(database_url: str) -> None:
    engine = create_async_engine(database_url)
    clock = MutableClock(datetime(2026, 8, 14, 9, 0, tzinfo=UTC))
    try:
        tenant_key = f"session-{uuid4()}"
        user_id = uuid4()
        session_id = uuid4()
        task_id = uuid4()
        report_id = uuid4()
        grant_id = uuid4()
        content_hash = "a" * 64
        async with engine.begin() as connection:
            tenant_id = (
                await connection.execute(
                    text(
                        "INSERT INTO tenants (tenant_key, display_name) "
                        "VALUES (:tenant_key, :tenant_key) RETURNING tenant_id"
                    ),
                    {"tenant_key": tenant_key},
                )
            ).scalar_one()
            await connection.execute(
                text(
                    "INSERT INTO principals "
                    "(tenant_key, principal_id, kind, external_key) "
                    "VALUES (:tenant_key, :principal_id, 'user', :external_key)"
                ),
                {
                    "tenant_key": tenant_key,
                    "principal_id": user_id,
                    "external_key": f"user-{user_id}",
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO principal_acl_epochs (tenant_key, principal_id) "
                    "VALUES (:tenant_key, :principal_id)"
                ),
                {"tenant_key": tenant_key, "principal_id": user_id},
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
            await connection.execute(
                text(
                    "INSERT INTO research_tasks "
                    "(tenant_key, task_id, session_id, ingress_event_key, task_kind, state) "
                    "VALUES (:tenant_key, :task_id, :session_id, :event_key, "
                    "'deep_research', 'COMPLETED')"
                ),
                {
                    "tenant_key": tenant_key,
                    "task_id": task_id,
                    "session_id": session_id,
                    "event_key": f"event-{task_id}",
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO reports "
                    "(tenant_key, report_id, task_id, title, status, current_version) "
                    "VALUES (:tenant_key, :report_id, :task_id, 'Session test', 'ready', 1)"
                ),
                {"tenant_key": tenant_key, "report_id": report_id, "task_id": task_id},
            )
            await connection.execute(
                text(
                    "INSERT INTO report_versions "
                    "(tenant_key, report_id, version, content_hash, artifact_key, "
                    "media_type, status) "
                    "VALUES (:tenant_key, :report_id, 1, :content_hash, "
                    ":artifact_key, 'text/html', 'ready')"
                ),
                {
                    "tenant_key": tenant_key,
                    "report_id": report_id,
                    "content_hash": content_hash,
                    "artifact_key": f"reports/{report_id}/1.html",
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO report_grants "
                    "(tenant_key, grant_id, report_id, principal_id, scope, "
                    "acl_epoch_at_issue) "
                    "VALUES (:tenant_key, :grant_id, :report_id, :principal_id, "
                    "'content', 0)"
                ),
                {
                    "tenant_key": tenant_key,
                    "grant_id": grant_id,
                    "report_id": report_id,
                    "principal_id": user_id,
                },
            )

        access = AccessContext(
            tenant_key=tenant_key,
            tenant_id=tenant_id,
            user_id=user_id,
            chat_principal_id=None,
            credential_id=None,
            acl_epoch=0,
        )
        session_factory = create_session_factory(engine)
        service = DatabaseReportAccessService(
            session_factory,
            active_key_id="key-session",
            peppers={"key-session": SecretStr("session-pepper-with-at-least-32-bytes!!")},
            clock=clock,
        )
        token = await service.issue(
            access=access,
            report_id=report_id,
            report_version=1,
            scope="content",
            ttl_seconds=300,
        )

        async with session_factory() as session:
            async with session.begin():
                authorization = await service.authorize_in_session(
                    session,
                    token=SecretStr(token),
                    access=access,
                    report_id=report_id,
                    report_version=1,
                    scope="content",
                )
        assert authorization.grant_id == grant_id
        assert authorization.content_hash == content_hash
        assert authorization.media_type == "text/html"
        assert authorization.report_status == "ready"
        assert authorization.version_status == "ready"
        assert authorization.expires_at == datetime(2026, 8, 14, 9, 5, tzinfo=UTC)

        async with session_factory() as session:
            await session.begin()
            try:
                await session.execute(
                    text(
                        "UPDATE report_grants SET revoked_at = :revoked_at "
                        "WHERE tenant_key = :tenant_key AND grant_id = :grant_id"
                    ),
                    {
                        "revoked_at": clock.current,
                        "tenant_key": tenant_key,
                        "grant_id": grant_id,
                    },
                )
                with pytest.raises(AccessDenied):
                    await service.authorize_in_session(
                        session,
                        token=SecretStr(token),
                        access=access,
                        report_id=report_id,
                        report_version=1,
                        scope="content",
                    )
            finally:
                await session.rollback()
        granted = await service.authorize(
            token=token,
            access=access,
            report_id=report_id,
            report_version=1,
            scope="content",
        )
        assert granted.status == "ready"

        async with session_factory() as session:
            async with session.begin():
                for version, scope in ((2, "content"), (1, "metadata")):
                    with pytest.raises(AccessDenied):
                        await service.authorize_in_session(
                            session,
                            token=SecretStr(token),
                            access=access,
                            report_id=report_id,
                            report_version=version,
                            scope=scope,
                        )
    finally:
        await engine.dispose()


def test_authorize_in_session_authorizes_inside_caller_transaction() -> None:
    with _provisioned_database() as database_url:
        asyncio.run(_exercise_authorize_in_session(database_url))
