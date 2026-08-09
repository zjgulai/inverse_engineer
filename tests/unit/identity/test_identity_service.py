import asyncio
import os
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.core.errors import AccessDenied
from app.db.session import create_session_factory, require_test_database_url
from app.identity.contracts import PrincipalKind
from app.identity.service import DatabaseIdentityService

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


async def _insert_identity(
    engine: AsyncEngine,
    *,
    tenant_key: str,
    open_id: str,
    kind: str = "user",
    principal_active: bool = True,
    identity_active: bool = True,
) -> UUID:
    principal_id = uuid4()
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO principals "
                "(tenant_key, principal_id, kind, external_key, active) "
                "VALUES (:tenant_key, :principal_id, :kind, :external_key, :active)"
            ),
            {
                "tenant_key": tenant_key,
                "principal_id": principal_id,
                "kind": kind,
                "external_key": f"external-{principal_id}",
                "active": principal_active,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO user_identities "
                "(tenant_key, principal_id, provider, app_scoped_open_id, active) "
                "VALUES (:tenant_key, :principal_id, 'feishu', :open_id, :active)"
            ),
            {
                "tenant_key": tenant_key,
                "principal_id": principal_id,
                "open_id": open_id,
                "active": identity_active,
            },
        )
    return principal_id


async def _exercise_identity_service() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_a = f"identity-{uuid4()}"
    tenant_b = f"identity-{uuid4()}"
    try:
        async with engine.begin() as connection:
            for tenant_key in (tenant_a, tenant_b):
                await connection.execute(
                    text(
                        "INSERT INTO tenants (tenant_key, display_name) "
                        "VALUES (:tenant_key, :tenant_key)"
                    ),
                    {"tenant_key": tenant_key},
                )

        principal_a = await _insert_identity(
            engine, tenant_key=tenant_a, open_id="same-app-open-id"
        )
        principal_b = await _insert_identity(
            engine, tenant_key=tenant_b, open_id="same-app-open-id"
        )
        await _insert_identity(
            engine,
            tenant_key=tenant_a,
            open_id="disabled-principal",
            principal_active=False,
        )
        await _insert_identity(
            engine,
            tenant_key=tenant_a,
            open_id="disabled-identity",
            identity_active=False,
        )
        await _insert_identity(
            engine,
            tenant_key=tenant_a,
            open_id="group-must-not-authenticate-as-user",
            kind="group",
        )

        service = DatabaseIdentityService(create_session_factory(engine))
        resolved_a = await service.resolve_feishu_user(tenant_a, "same-app-open-id")
        resolved_b = await service.resolve_feishu_user(tenant_b, "same-app-open-id")

        assert resolved_a.principal_id == principal_a
        assert resolved_b.principal_id == principal_b
        assert resolved_a.tenant_key == tenant_a
        assert resolved_a.kind is PrincipalKind.USER

        for tenant_key, open_id in (
            (tenant_a, "unknown"),
            (tenant_b, "disabled-principal"),
            (tenant_a, "disabled-principal"),
            (tenant_a, "disabled-identity"),
            (tenant_a, "group-must-not-authenticate-as-user"),
        ):
            with pytest.raises(AccessDenied) as denied:
                await service.resolve_feishu_user(tenant_key, open_id)
            assert denied.value.to_public() == {
                "code": "ACCESS_DENIED",
                "message": "Access denied.",
            }
    finally:
        await engine.dispose()


def test_identity_mapping_is_app_scoped_tenant_scoped_and_fail_closed() -> None:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
        asyncio.run(_exercise_identity_service())
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous
