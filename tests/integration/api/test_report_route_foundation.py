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


class _StubVersion:
    def __init__(self, *, html: str, media_type: str = "text/html; charset=utf-8") -> None:
        super().__init__()
        self.html = html
        self.media_type = media_type


class _MetadataOnlyReportService:
    async def publish(self, *args: object, **kwargs: object) -> object:
        raise NotImplementedError

    async def get_version(self, report_id: str, report_version: int) -> _StubVersion:
        del report_id, report_version
        return _StubVersion(html="<h1>fixture</h1>")

    async def mark_stale(self, report_id: str, reason: str) -> None:
        del report_id, reason
        raise NotImplementedError


class StaticBridge:
    def __init__(self, access: AccessContext | None) -> None:
        self._access = access

    async def authenticate(self, request: Request) -> AccessContext | None:
        del request
        return self._access


async def _seed_route_fixture(
    engine: AsyncEngine,
) -> tuple[AccessContext, UUID, UUID]:
    tenant_key = f"route-{uuid4()}"
    user_id = uuid4()
    session_id = uuid4()
    task_id = uuid4()
    report_id = uuid4()
    grant_id = uuid4()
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
                "INSERT INTO principal_acl_epochs (tenant_key, principal_id) "
                "VALUES (:tenant_key, :user_id)"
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
                "VALUES (:tenant_key, :report_id, :task_id, 'Route report', 'ready', 1)"
            ),
            {"tenant_key": tenant_key, "report_id": report_id, "task_id": task_id},
        )
        await connection.execute(
            text(
                "INSERT INTO report_versions "
                "(tenant_key, report_id, version, content_hash, artifact_key, "
                "media_type, status) "
                "VALUES (:tenant_key, :report_id, 1, :content_hash, "
                "'reports/fixture.html', 'text/html', 'ready')"
            ),
            {"tenant_key": tenant_key, "report_id": report_id, "content_hash": "a" * 64},
        )
        await connection.execute(
            text(
                "INSERT INTO report_grants "
                "(tenant_key, grant_id, report_id, principal_id, scope, acl_epoch_at_issue) "
                "VALUES (:tenant_key, :grant_id, :report_id, :user_id, 'metadata', 0)"
            ),
            {
                "tenant_key": tenant_key,
                "grant_id": grant_id,
                "report_id": report_id,
                "user_id": user_id,
            },
        )
    return (
        AccessContext(
            tenant_key=tenant_key,
            tenant_id=tenant_id,
            user_id=user_id,
            chat_principal_id=None,
            credential_id=None,
            acl_epoch=0,
        ),
        report_id,
        grant_id,
    )


def _app(
    access_service: DatabaseReportAccessService,
    audit_service: AuditService,
    bridge: AccessContextBridge | None,
    report_service: _MetadataOnlyReportService | None = None,
) -> FastAPI:
    application = FastAPI()
    application.include_router(
        create_report_router(
            access_service,
            audit_service,
            report_service or _MetadataOnlyReportService(),
            bridge,
        )
    )
    return application


async def _get(
    application: FastAPI,
    path: str,
    token: str,
) -> httpx.Response:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=application),
        base_url="http://test",
    ) as client:
        return await client.get(path, headers={"Authorization": f"Bearer {token}"})


async def _exercise_report_route() -> None:
    engine = create_async_engine(_test_database_url())
    now = datetime.now(UTC)
    try:
        access, report_id, grant_id = await _seed_route_fixture(engine)
        session_factory = create_session_factory(engine)
        access_service = DatabaseReportAccessService(
            session_factory,
            active_key_id="route-key",
            peppers={"route-key": SecretStr("route-pepper-with-at-least-thirty-two-bytes")},
            clock=lambda: now,
        )
        audit_service = AuditService(session_factory)
        token = await access_service.issue(
            access=access,
            report_id=report_id,
            report_version=1,
            scope="metadata",
            ttl_seconds=300,
        )
        path = f"/reports/{report_id}/versions/1/metadata"

        allowed = await _get(
            _app(access_service, audit_service, StaticBridge(access)),
            path,
            token,
        )
        assert allowed.status_code == 200
        assert allowed.json() == {
            "report_id": str(report_id),
            "report_version": 1,
            "status": "ready",
        }
        assert allowed.headers["cache-control"] == "private, no-store"

        denied_responses = [
            await _get(_app(access_service, audit_service, None), path, token),
            await _get(
                _app(access_service, audit_service, StaticBridge(access)),
                path,
                f"{token[:-1]}x",
            ),
            await _get(
                _app(access_service, audit_service, StaticBridge(access)),
                f"/reports/{uuid4()}/versions/1/metadata",
                token,
            ),
        ]

        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE report_grants SET expires_at = :expires_at "
                    "WHERE tenant_key = :tenant_key AND grant_id = :grant_id"
                ),
                {
                    "tenant_key": access.tenant_key,
                    "grant_id": grant_id,
                    "expires_at": now - timedelta(seconds=1),
                },
            )
        denied_responses.append(
            await _get(
                _app(access_service, audit_service, StaticBridge(access)),
                path,
                token,
            )
        )

        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE report_grants SET expires_at = NULL "
                    "WHERE tenant_key = :tenant_key AND grant_id = :grant_id"
                ),
                {"tenant_key": access.tenant_key, "grant_id": grant_id},
            )
            await connection.execute(
                text(
                    "UPDATE principal_acl_epochs SET acl_epoch = 1 "
                    "WHERE tenant_key = :tenant_key AND principal_id = :principal_id"
                ),
                {"tenant_key": access.tenant_key, "principal_id": access.user_id},
            )
        denied_responses.append(
            await _get(
                _app(access_service, audit_service, StaticBridge(access)),
                path,
                token,
            )
        )

        for response in denied_responses:
            assert response.status_code == 404
            assert response.json() == {"detail": "Not found."}
            assert response.headers["cache-control"] == "private, no-store"

        async with engine.connect() as connection:
            outcomes = (
                await connection.execute(
                    text(
                        "SELECT outcome FROM audit_events "
                        "WHERE tenant_key = :tenant_key "
                        "AND action = 'report.metadata.read' ORDER BY tenant_sequence"
                    ),
                    {"tenant_key": access.tenant_key},
                )
            ).scalars().all()
        assert outcomes.count("allow") == 1
        assert outcomes.count("deny") == 4
    finally:
        await engine.dispose()


def test_report_metadata_route_requires_identity_and_hides_all_denial_reasons() -> None:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
        asyncio.run(_exercise_report_route())
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous
