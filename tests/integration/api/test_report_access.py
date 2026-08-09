from __future__ import annotations

import asyncio
import os
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import httpx
from alembic import command
from alembic.config import Config
from fastapi import FastAPI, Request
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.api.report_routes import AccessContextBridge, create_report_router
from app.audit.service import AuditService
from app.db.session import create_session_factory, require_test_database_url
from app.identity.contracts import AccessContext
from app.identity.report_tokens import DatabaseReportAccessService

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


class _ReportServiceResult:
    def __init__(self, *, html: str, media_type: str = "text/html; charset=utf-8") -> None:
        self.html = html
        self.media_type = media_type


class _StaticReportService:
    def __init__(self, versions: dict[tuple[str, int], str]) -> None:
        self._versions = versions

    async def publish(self, *args: object, **kwargs: object) -> object:
        raise NotImplementedError

    async def get_version(self, report_id: str, report_version: int) -> _ReportServiceResult:
        html = self._versions[(report_id, report_version)]
        return _ReportServiceResult(html=html)

    async def mark_stale(self, report_id: str, reason: str) -> None:
        del report_id, reason
        raise NotImplementedError


class StaticBridge:
    def __init__(self, access: AccessContext | None) -> None:
        self._access = access

    async def authenticate(self, request: Request) -> AccessContext | None:
        del request
        return self._access


async def _seed_report_access_fixture(
    engine: AsyncEngine,
) -> tuple[
    AccessContext,
    AccessContext,
    AccessContext,
    UUID,
    UUID,
]:
    tenant_a = f"access-{uuid4()}"
    tenant_b = f"access-{uuid4()}"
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

        user_a_id = uuid4()
        user_a_other_id = uuid4()
        user_b_id = uuid4()
        for tenant_key, principal_id in (
            (tenant_a, user_a_id),
            (tenant_a, user_a_other_id),
            (tenant_b, user_b_id),
        ):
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
            if tenant_key == tenant_a:
                await connection.execute(
                    text(
                        "INSERT INTO principal_acl_epochs (tenant_key, principal_id) "
                        "VALUES (:tenant_key, :principal_id)"
                    ),
                    {"tenant_key": tenant_key, "principal_id": principal_id},
                )
            elif tenant_key == tenant_b:
                await connection.execute(
                    text(
                        "INSERT INTO principal_acl_epochs (tenant_key, principal_id) "
                        "VALUES (:tenant_key, :principal_id)"
                    ),
                    {"tenant_key": tenant_key, "principal_id": principal_id},
                )

        session_id = uuid4()
        task_id = uuid4()
        report_id = uuid4()
        content_grant_id = uuid4()
        metadata_grant_id = uuid4()

        await connection.execute(
            text(
                "INSERT INTO sessions "
                "(tenant_key, session_id, chat_id, thread_key, user_id, agent_profile) "
                "VALUES (:tenant_key, :session_id, 'chat', 'thread', :user_id, 'default')"
            ),
            {
                "tenant_key": tenant_a,
                "session_id": session_id,
                "user_id": user_a_id,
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
                "event_key": f"event-{task_id}",
            },
        )
        await connection.execute(
            text(
                "INSERT INTO reports "
                "(tenant_key, report_id, task_id, title, status, current_version) "
                "VALUES (:tenant_key, :report_id, :task_id, 'Access test report', 'ready', 2)"
            ),
            {"tenant_key": tenant_a, "report_id": report_id, "task_id": task_id},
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
                    "content_hash": f"{str(version).ljust(64, 'a')}",
                    "artifact_key": f"reports/{report_id}/{version}.html",
                },
            )

        for grant_id, scope in ((content_grant_id, "content"), (metadata_grant_id, "metadata")):
            await connection.execute(
                text(
                    "INSERT INTO report_grants "
                    "(tenant_key, grant_id, report_id, principal_id, scope, "
                    "acl_epoch_at_issue) "
                    "VALUES (:tenant_key, :grant_id, :report_id, :principal_id, :scope, 0)"
                ),
                {
                    "tenant_key": tenant_a,
                    "grant_id": grant_id,
                    "report_id": report_id,
                    "principal_id": user_a_id,
                    "scope": scope,
                },
            )

    access = AccessContext(
        tenant_key=tenant_a,
        tenant_id=tenant_a_id,
        user_id=user_a_id,
        chat_principal_id=None,
        credential_id=None,
        acl_epoch=0,
    )
    wrong_user = access.model_copy(update={"user_id": user_a_other_id})
    wrong_tenant = AccessContext(
        tenant_key=tenant_b,
        tenant_id=tenant_b_id,
        user_id=user_b_id,
        chat_principal_id=None,
        credential_id=None,
        acl_epoch=0,
    )

    return access, wrong_user, wrong_tenant, report_id, content_grant_id


def _app(
    access_service: DatabaseReportAccessService,
    report_service: _StaticReportService,
    audit_service: AuditService,
    bridge: AccessContextBridge | None,
) -> FastAPI:
    application = FastAPI()
    application.include_router(
        create_report_router(
            access_service,
            audit_service,
            report_service,
            bridge,
        )
    )
    return application


async def _get(application: FastAPI, path: str, token: str) -> httpx.Response:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=application),
        base_url="http://test",
    ) as client:
        return await client.get(path, headers={"Authorization": f"Bearer {token}"})


async def _exercise_report_access() -> None:
    engine = create_async_engine(_test_database_url())
    now = datetime.now(UTC)
    try:
        (
            access,
            wrong_user,
            wrong_tenant,
            report_id,
            content_grant_id,
        ) = await _seed_report_access_fixture(engine)

        session_factory = create_session_factory(engine)
        access_service = DatabaseReportAccessService(
            session_factory,
            active_key_id="access-key",
            peppers={"access-key": SecretStr("access-pepper-with-at-least-thirty-two-bytes")},
            clock=lambda: now,
        )
        audit_service = AuditService(session_factory)
        report_service = _StaticReportService(
            {
                (str(report_id), 1): "<h1>version 1</h1>",
                (str(report_id), 2): "<h1>version 2</h1>",
            }
        )

        token_v1 = await access_service.issue(
            access=access,
            report_id=report_id,
            report_version=1,
            scope="content",
            ttl_seconds=300,
        )
        token_v2 = await access_service.issue(
            access=access,
            report_id=report_id,
            report_version=2,
            scope="content",
            ttl_seconds=300,
        )
        path_v1 = f"/reports/{report_id}/versions/1"
        path_v2 = f"/reports/{report_id}/versions/2"
        path_wrong_version = f"/reports/{report_id}/versions/999"
        path_missing = f"/reports/{uuid4()}/versions/1"

        allowed_v1 = await _get(_app(access_service, report_service, audit_service, StaticBridge(access)), path_v1, token_v1)
        assert allowed_v1.status_code == 200
        assert allowed_v1.text == "<h1>version 1</h1>"
        assert allowed_v1.headers["cache-control"] == "private, no-store"

        allowed_v2 = await _get(_app(access_service, report_service, audit_service, StaticBridge(access)), path_v2, token_v2)
        assert allowed_v2.status_code == 200
        assert allowed_v2.text == "<h1>version 2</h1>"
        assert allowed_v2.headers["cache-control"] == "private, no-store"

        no_bridge = await _get(
            _app(access_service, report_service, audit_service, None),
            path_v1,
            token_v1,
        )
        assert no_bridge.status_code == 404
        assert no_bridge.json() == {"detail": "Not found."}

        metadata_token = await access_service.issue(
            access=access,
            report_id=report_id,
            report_version=1,
            scope="metadata",
            ttl_seconds=300,
        )
        denied_responses = [
            await _get(
                _app(access_service, report_service, audit_service, StaticBridge(access)),
                path_v1,
                f"{token_v1[:-1]}x",
            ),
            await _get(
                _app(access_service, report_service, audit_service, StaticBridge(wrong_user)),
                path_v1,
                token_v1,
            ),
            await _get(
                _app(access_service, report_service, audit_service, StaticBridge(wrong_tenant)),
                path_v1,
                token_v1,
            ),
            await _get(
                _app(access_service, report_service, audit_service, StaticBridge(access)),
                path_missing,
                token_v1,
            ),
            await _get(
                _app(access_service, report_service, audit_service, StaticBridge(access)),
                path_wrong_version,
                token_v1,
            ),
            await _get(
                _app(access_service, report_service, audit_service, StaticBridge(access)),
                path_v1,
                metadata_token,
            ),
        ]

        expired_access_service = DatabaseReportAccessService(
            session_factory,
            active_key_id="access-key",
            peppers={"access-key": SecretStr("access-pepper-with-at-least-thirty-two-bytes")},
            clock=lambda: now + timedelta(seconds=400),
        )
        denied_responses.append(
            await _get(
                _app(expired_access_service, report_service, audit_service, StaticBridge(access)),
                path_v1,
                token_v1,
            )
        )

        acl_token = await access_service.issue(
            access=access,
            report_id=report_id,
            report_version=1,
            scope="content",
            ttl_seconds=300,
        )
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE principal_acl_epochs SET acl_epoch = :acl_epoch "
                    "WHERE tenant_key = :tenant_key AND principal_id = :principal_id"
                ),
                {
                    "tenant_key": access.tenant_key,
                    "principal_id": access.user_id,
                    "acl_epoch": 1,
                },
            )
        denied_responses.append(
            await _get(
                _app(access_service, report_service, audit_service, StaticBridge(access)),
                path_v1,
                acl_token,
            )
        )

        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE principal_acl_epochs SET acl_epoch = :acl_epoch "
                    "WHERE tenant_key = :tenant_key AND principal_id = :principal_id"
                ),
                {
                    "tenant_key": access.tenant_key,
                    "principal_id": access.user_id,
                    "acl_epoch": 0,
                },
            )
            await connection.execute(
                text(
                    "UPDATE report_access_tokens SET expires_at = :expires_at "
                    "WHERE tenant_key = :tenant_key AND report_id = :report_id "
                    "AND principal_id = :principal_id AND scope = 'content'"
                ),
                {
                    "tenant_key": access.tenant_key,
                    "report_id": report_id,
                    "principal_id": access.user_id,
                    "expires_at": now + timedelta(seconds=300),
                },
            )
        revoked_token = await access_service.issue(
            access=access,
            report_id=report_id,
            report_version=1,
            scope="content",
            ttl_seconds=300,
        )
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE report_grants SET revoked_at = :revoked_at "
                    "WHERE tenant_key = :tenant_key AND grant_id = :grant_id"
                ),
                {
                    "tenant_key": access.tenant_key,
                    "grant_id": content_grant_id,
                    "revoked_at": now,
                },
            )
        denied_responses.append(
            await _get(
                _app(access_service, report_service, audit_service, StaticBridge(access)),
                path_v1,
                revoked_token,
            )
        )

        for response in denied_responses:
            assert response.status_code == 404
            assert response.json() == {"detail": "Not found."}
            assert response.headers["cache-control"] == "private, no-store"

        async with engine.connect() as connection:
            outcomes_access_tenant = (
                await connection.execute(
                    text(
                        "SELECT outcome FROM audit_events "
                        "WHERE tenant_key = :tenant_key "
                        "AND action = 'report.content.read' ORDER BY tenant_sequence"
                    ),
                    {"tenant_key": access.tenant_key},
                )
            ).scalars().all()
            outcomes_wrong_tenant = (
                await connection.execute(
                    text(
                        "SELECT outcome FROM audit_events "
                        "WHERE tenant_key = :tenant_key "
                        "AND action = 'report.content.read' ORDER BY tenant_sequence"
                    ),
                    {"tenant_key": wrong_tenant.tenant_key},
                )
            ).scalars().all()
        assert outcomes_access_tenant.count("allow") == 2
        assert outcomes_access_tenant.count("deny") == len(denied_responses) - 1
        assert outcomes_wrong_tenant.count("deny") == 1
    finally:
        await engine.dispose()


def test_report_version_route_requires_identity_and_hides_all_denial_reasons() -> None:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
        asyncio.run(_exercise_report_access())
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous
