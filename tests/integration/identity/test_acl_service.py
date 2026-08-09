import asyncio
import os
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.core.errors import AccessDenied, ResourceNotFound
from app.db.session import create_session_factory, require_test_database_url
from app.identity.contracts import AccessContext
from app.identity.service import DatabaseACLService

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


async def _insert_tenant(engine: AsyncEngine, tenant_key: str) -> UUID:
    async with engine.begin() as connection:
        return (
            await connection.execute(
                text(
                    "INSERT INTO tenants (tenant_key, display_name) "
                    "VALUES (:tenant_key, :tenant_key) RETURNING tenant_id"
                ),
                {"tenant_key": tenant_key},
            )
        ).scalar_one()


async def _insert_principal(
    engine: AsyncEngine,
    tenant_key: str,
    kind: str,
    *,
    with_epoch: bool = False,
) -> UUID:
    principal_id = uuid4()
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO principals "
                "(tenant_key, principal_id, kind, external_key) "
                "VALUES (:tenant_key, :principal_id, :kind, :external_key)"
            ),
            {
                "tenant_key": tenant_key,
                "principal_id": principal_id,
                "kind": kind,
                "external_key": f"{kind}-{principal_id}",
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


async def _insert_resource(engine: AsyncEngine, tenant_key: str, external_id: str) -> UUID:
    resource_id = uuid4()
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO resources "
                "(tenant_key, resource_id, connector_name, external_id, resource_type) "
                "VALUES (:tenant_key, :resource_id, 'fixture', :external_id, 'document')"
            ),
            {
                "tenant_key": tenant_key,
                "resource_id": resource_id,
                "external_id": external_id,
            },
        )
    return resource_id


async def _acl_epoch(engine: AsyncEngine, tenant_key: str, principal_id: UUID) -> int:
    async with engine.connect() as connection:
        return (
            await connection.execute(
                text(
                    "SELECT acl_epoch FROM principal_acl_epochs "
                    "WHERE tenant_key = :tenant_key AND principal_id = :principal_id"
                ),
                {"tenant_key": tenant_key, "principal_id": principal_id},
            )
        ).scalar_one()


async def _exercise_acl_service() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_a = f"acl-{uuid4()}"
    tenant_b = f"acl-{uuid4()}"
    try:
        tenant_a_id = await _insert_tenant(engine, tenant_a)
        tenant_b_id = await _insert_tenant(engine, tenant_b)
        user_a = await _insert_principal(engine, tenant_a, "user", with_epoch=True)
        inner_group = await _insert_principal(engine, tenant_a, "group")
        outer_group = await _insert_principal(engine, tenant_a, "group")
        user_b = await _insert_principal(engine, tenant_b, "user", with_epoch=True)

        direct_resource = await _insert_resource(engine, tenant_a, "direct")
        nested_resource = await _insert_resource(engine, tenant_a, "nested")
        denied_resource = await _insert_resource(engine, tenant_a, "denied")
        cross_tenant_resource = await _insert_resource(engine, tenant_b, "cross-tenant")

        async with engine.begin() as connection:
            for group_id, member_id in (
                (inner_group, user_a),
                (outer_group, inner_group),
            ):
                await connection.execute(
                    text(
                        "INSERT INTO principal_memberships "
                        "(tenant_key, group_principal_id, member_principal_id) "
                        "VALUES (:tenant_key, :group_id, :member_id)"
                    ),
                    {"tenant_key": tenant_a, "group_id": group_id, "member_id": member_id},
                )
            for resource_id, principal_id in (
                (direct_resource, user_a),
                (nested_resource, outer_group),
            ):
                await connection.execute(
                    text(
                        "INSERT INTO resource_acl "
                        "(tenant_key, resource_id, principal_id, permission) "
                        "VALUES (:tenant_key, :resource_id, :principal_id, 'read')"
                    ),
                    {
                        "tenant_key": tenant_a,
                        "resource_id": resource_id,
                        "principal_id": principal_id,
                    },
                )

        service = DatabaseACLService(create_session_factory(engine))
        access = AccessContext(
            tenant_key=tenant_a,
            tenant_id=tenant_a_id,
            user_id=user_a,
            chat_principal_id=None,
            credential_id=None,
            acl_epoch=0,
        )
        candidates = {
            direct_resource,
            nested_resource,
            denied_resource,
            cross_tenant_resource,
        }
        assert await service.allowed_resource_ids(access, candidates) == {
            direct_resource,
            nested_resource,
        }

        wrong_tenant_identity = access.model_copy(update={"tenant_id": tenant_b_id})
        with pytest.raises(AccessDenied):
            await service.allowed_resource_ids(wrong_tenant_identity, candidates)

        await service.remove_membership(tenant_a, inner_group, user_a)
        assert await _acl_epoch(engine, tenant_a, user_a) == 1
        with pytest.raises(AccessDenied):
            await service.allowed_resource_ids(access, candidates)
        access = access.model_copy(update={"acl_epoch": 1})
        assert await service.allowed_resource_ids(access, candidates) == {direct_resource}

        await service.revoke_resource_access(tenant_a, direct_resource, user_a)
        assert await _acl_epoch(engine, tenant_a, user_a) == 2
        access = access.model_copy(update={"acl_epoch": 2})
        assert await service.allowed_resource_ids(access, candidates) == set()

        await service.grant_resource_access(tenant_a, direct_resource, user_a)
        access = access.model_copy(update={"acl_epoch": 3})
        assert await service.allowed_resource_ids(access, candidates) == {direct_resource}
        await service.mark_resource_deleted(tenant_a, direct_resource)
        access = access.model_copy(update={"acl_epoch": 4})
        assert await service.allowed_resource_ids(access, candidates) == set()

        await service.disable_user(tenant_a, user_a)
        assert await _acl_epoch(engine, tenant_a, user_a) == 5
        with pytest.raises(AccessDenied):
            await service.allowed_resource_ids(
                access.model_copy(update={"acl_epoch": 5}), candidates
            )

        for invisible_resource_id in (cross_tenant_resource, uuid4()):
            with pytest.raises(ResourceNotFound) as not_found:
                await service.revoke_resource(tenant_a, invisible_resource_id)
            assert not_found.value.to_public() == {
                "code": "RESOURCE_NOT_FOUND",
                "message": "Resource not found.",
            }

        async with engine.connect() as connection:
            invalidations = (
                await connection.execute(
                    text(
                        "SELECT payload FROM outbox_events "
                        "WHERE tenant_key = :tenant_key "
                        "AND event_type = 'acl.invalidated'"
                    ),
                    {"tenant_key": tenant_a},
                )
            ).scalars().all()
        assert invalidations
        assert all(
            event["targets"] == ["query_cache", "report_grants", "sessions"]
            for event in invalidations
        )
        assert all(event["principal_id"] == str(user_a) for event in invalidations)
        assert user_b != user_a
    finally:
        await engine.dispose()


def test_acl_service_handles_nested_groups_revocation_epochs_and_tenant_isolation() -> None:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
        asyncio.run(_exercise_acl_service())
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous
