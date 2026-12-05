import asyncio
import os
from collections.abc import Iterator
from typing import Any
from uuid import UUID

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import inspect, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine

from app.db.session import require_test_database_url

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)
EXPECTED_TABLES = {
    "tenants",
    "principals",
    "principal_memberships",
    "principal_acl_epochs",
    "user_identities",
    "resources",
    "resource_acl",
    "sessions",
    "session_decisions",
    "inbound_events",
    "research_tasks",
    "task_stage_runs",
    "outbox_events",
}


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


@pytest.fixture(scope="module", autouse=True)
def migration_environment() -> Iterator[None]:
    from tests.integration.database_utils import temporary_test_database_url

    with temporary_test_database_url(LOCAL_TEST_DATABASE_URL, "identity_schema") as database_url:
        previous_alembic = os.environ.get("ALEMBIC_DATABASE_URL")
        previous_test = os.environ.get("TEST_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        os.environ["TEST_DATABASE_URL"] = database_url
        try:
            command.upgrade(Config("alembic.ini"), "head")
            yield
        finally:
            if previous_alembic is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous_alembic
            if previous_test is None:
                os.environ.pop("TEST_DATABASE_URL", None)
            else:
                os.environ["TEST_DATABASE_URL"] = previous_test


def _alembic_config() -> Config:
    return Config("alembic.ini")


async def _inspect_schema() -> dict[str, Any]:
    engine = create_async_engine(_test_database_url())
    try:
        async with engine.connect() as connection:
            def inspect_current_schema(sync_connection: Any) -> dict[str, Any]:
                inspector = inspect(sync_connection)
                tables = set(inspector.get_table_names())
                expected_tables_present = EXPECTED_TABLES & tables
                return {
                    "tables": tables,
                    "columns": {
                        table: {
                            column["name"]: column
                            for column in inspector.get_columns(table)
                        }
                        for table in expected_tables_present
                    },
                    "uniques": {
                        table: inspector.get_unique_constraints(table)
                        for table in expected_tables_present
                    },
                    "foreign_keys": {
                        table: inspector.get_foreign_keys(table)
                        for table in expected_tables_present
                    },
                    "checks": {
                        table: inspector.get_check_constraints(table)
                        for table in expected_tables_present
                    },
                }

            return await connection.run_sync(inspect_current_schema)
    finally:
        await engine.dispose()


async def _clear_knowledge_qa_revision_lineage() -> None:
    engine = create_async_engine(_test_database_url())
    try:
        async with engine.begin() as connection:
            await connection.execute(text("TRUNCATE TABLE source_revisions CASCADE"))
    finally:
        await engine.dispose()


def _column_sets(constraints: list[dict[str, Any]]) -> set[tuple[str, ...]]:
    return {
        tuple(constraint["column_names"])
        for constraint in constraints
        if constraint.get("column_names")
    }


def test_empty_database_upgrade_downgrade_upgrade_round_trip() -> None:
    config = _alembic_config()

    asyncio.run(_clear_knowledge_qa_revision_lineage())
    command.downgrade(config, "base")
    command.upgrade(config, "head")
    first_tables = asyncio.run(_inspect_schema())["tables"]
    command.downgrade(config, "base")
    base_tables = asyncio.run(_inspect_schema())["tables"]
    command.upgrade(config, "head")
    final_tables = asyncio.run(_inspect_schema())["tables"]

    assert EXPECTED_TABLES <= first_tables
    assert EXPECTED_TABLES.isdisjoint(base_tables)
    assert EXPECTED_TABLES <= final_tables


def test_identity_runtime_schema_has_tenant_scoped_constraints() -> None:
    command.upgrade(_alembic_config(), "head")
    schema = asyncio.run(_inspect_schema())

    assert EXPECTED_TABLES <= schema["tables"]
    assert (
        "tenant_key",
        "ingress_event_key",
        "handler_version",
    ) in _column_sets(schema["uniques"]["inbound_events"])
    assert (
        "tenant_key",
        "chat_id",
        "thread_key",
        "user_id",
        "agent_profile",
    ) in _column_sets(schema["uniques"]["sessions"])
    assert (
        "tenant_key",
        "task_id",
        "stage_name",
        "stage_revision",
    ) in _column_sets(schema["uniques"]["task_stage_runs"])

    membership_foreign_keys = {
        tuple(foreign_key["constrained_columns"])
        for foreign_key in schema["foreign_keys"]["principal_memberships"]
    }
    assert ("tenant_key", "group_principal_id") in membership_foreign_keys
    assert ("tenant_key", "member_principal_id") in membership_foreign_keys
    assert ("tenant_key", "principal_id") in {
        tuple(foreign_key["constrained_columns"])
        for foreign_key in schema["foreign_keys"]["principal_acl_epochs"]
    }


def test_inbound_message_reference_is_nullable_but_event_identity_is_not() -> None:
    command.upgrade(_alembic_config(), "head")
    columns = asyncio.run(_inspect_schema())["columns"]["inbound_events"]

    assert columns["message_id"]["nullable"] is True
    assert columns["ingress_event_key"]["nullable"] is False
    assert columns["handler_version"]["nullable"] is False


def test_task_state_and_epoch_checks_exist() -> None:
    command.upgrade(_alembic_config(), "head")
    checks = asyncio.run(_inspect_schema())["checks"]
    task_checks = " ".join(check["sqltext"] for check in checks["research_tasks"])
    epoch_checks = " ".join(
        check["sqltext"] for check in checks["principal_acl_epochs"]
    )

    assert "RECEIVED" in task_checks
    assert "FAILED_FINAL" in task_checks
    assert "acl_epoch" in epoch_checks


async def _exercise_event_tenant_scope() -> None:
    engine = create_async_engine(_test_database_url())
    try:
        async with engine.connect() as connection:
            transaction = await connection.begin()
            try:
                for tenant_key, tenant_id, principal_id in (
                    (
                        "tenant-idempotency-a",
                        "00000000-0000-4000-8000-000000000101",
                        "00000000-0000-4000-8000-000000000111",
                    ),
                    (
                        "tenant-idempotency-b",
                        "00000000-0000-4000-8000-000000000102",
                        "00000000-0000-4000-8000-000000000112",
                    ),
                ):
                    await connection.execute(
                        text(
                            "INSERT INTO tenants "
                            "(tenant_id, tenant_key, display_name) "
                            "VALUES (:tenant_id, :tenant_key, :tenant_key)"
                        ),
                        {"tenant_id": UUID(tenant_id), "tenant_key": tenant_key},
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO principals "
                            "(tenant_key, principal_id, kind, external_key) "
                            "VALUES (:tenant_key, :principal_id, 'user', :external_key)"
                        ),
                        {
                            "tenant_key": tenant_key,
                            "principal_id": UUID(principal_id),
                            "external_key": principal_id,
                        },
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO inbound_events "
                            "(tenant_key, ingress_event_key, handler_version, event_kind, "
                            "message_id, actor_principal_id, payload_hash) "
                            "VALUES (:tenant_key, 'same-event', 'v1', 'message', "
                            "'same-message', :principal_id, :payload_hash)"
                        ),
                        {
                            "tenant_key": tenant_key,
                            "principal_id": UUID(principal_id),
                            "payload_hash": "a" * 64,
                        },
                    )

                with pytest.raises(IntegrityError):
                    async with connection.begin_nested():
                        await connection.execute(
                            text(
                                "INSERT INTO inbound_events "
                                "(tenant_key, ingress_event_key, handler_version, event_kind, "
                                "message_id, actor_principal_id, payload_hash) "
                                "VALUES ('tenant-idempotency-a', 'same-event', 'v1', "
                                "'card_action', 'same-message', "
                                "'00000000-0000-4000-8000-000000000111', :payload_hash)"
                            ),
                            {"payload_hash": "b" * 64},
                        )
            finally:
                await transaction.rollback()
    finally:
        await engine.dispose()


def test_event_idempotency_is_tenant_scoped_not_message_scoped() -> None:
    command.upgrade(_alembic_config(), "head")

    asyncio.run(_exercise_event_tenant_scope())
