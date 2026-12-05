from __future__ import annotations

import asyncio
import os
from datetime import UTC, datetime
from uuid import UUID, uuid4

import httpx
from alembic import command
from alembic.config import Config
from fastapi import FastAPI, Request
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.api.report_routes import AccessContextBridge, create_report_router
from app.audit.contracts import AuditEventDraft, AuditOutcome
from app.audit.service import AuditService
from app.core.errors import AccessDenied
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
    def __init__(self, *, report_id: UUID, report_version: int) -> None:
        self.report_id = report_id
        self.report_version = report_version
        self.effective_state = "ready"
        self.html = None


class _MetadataOnlyReportService:
    """Route-shape stub: allows only the exact issued coordinates, denies the rest."""

    def __init__(
        self,
        *,
        valid_token: str,
        valid_report_id: UUID,
        valid_report_version: int,
        audit_service: AuditService,
    ) -> None:
        self._valid_token = valid_token
        self._valid_report_id = valid_report_id
        self._valid_report_version = valid_report_version
        self._audit_service = audit_service

    async def read(
        self,
        *,
        token: object,
        access: AccessContext,
        report_id: UUID,
        report_version: int,
        scope: str,
    ) -> _StubVersion:
        if (
            not isinstance(token, SecretStr)
            or token.get_secret_value() != self._valid_token
            or report_id != self._valid_report_id
            or report_version != self._valid_report_version
            or scope != "metadata"
        ):
            raise AccessDenied(audit_context_id=uuid4())
        await self._audit_service.append(
            AuditEventDraft(
                tenant_key=access.tenant_key,
                actor_principal_id=access.user_id,
                action=f"report.{scope}.read",
                object_type="report",
                object_id=str(report_id),
                task_id=None,
                session_id=None,
                model_run_id=None,
                prompt_template_version=None,
                input_source_ids=(),
                parameters_summary_hash=None,
                result_hash=None,
                occurred_at=datetime.now(UTC),
                outcome=AuditOutcome.ALLOW,
                safe_error_code=None,
            )
        )
        return _StubVersion(report_id=report_id, report_version=report_version)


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
    report_service: _MetadataOnlyReportService,
) -> FastAPI:
    del access_service
    application = FastAPI()
    application.include_router(
        create_report_router(report_service, audit_service, bridge)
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
        access, report_id, _grant_id = await _seed_route_fixture(engine)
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
        report_service = _MetadataOnlyReportService(
            valid_token=token,
            valid_report_id=report_id,
            valid_report_version=1,
            audit_service=audit_service,
        )

        allowed = await _get(
            _app(access_service, audit_service, StaticBridge(access), report_service),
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
            await _get(
                _app(access_service, audit_service, None, report_service), path, token
            ),
            await _get(
                _app(access_service, audit_service, StaticBridge(access), report_service),
                path,
                f"{token[:-1]}x",
            ),
            await _get(
                _app(access_service, audit_service, StaticBridge(access), report_service),
                f"/reports/{uuid4()}/versions/1/metadata",
                token,
            ),
        ]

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
        assert outcomes.count("deny") == 2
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
