import asyncio
import os
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import create_async_engine

from app.audit.service import AuditService
from app.db.session import (
    create_database_engine,
    create_session_factory,
    require_test_database_url,
)
from app.tasks.contracts import TaskState
from app.tasks.repository import TaskRepository
from app.tasks.work_items import WorkItemClaimStatus, WorkItemRepository
from tests.integration.database_utils import temporary_test_database_url

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@127.0.0.1:55433/gtm_agent_test"
)


def _current_migration_head() -> str:
    current_head = ScriptDirectory.from_config(
        Config("alembic.ini")
    ).get_current_head()
    assert current_head is not None
    return current_head


WEAK_WORK_ITEM_TRANSITION_SQL = """
CREATE OR REPLACE FUNCTION enforce_research_work_item_transition()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    RETURN NEW;
END;
$$
"""
WEAK_OUTBOX_TRANSITION_SQL = """
CREATE OR REPLACE FUNCTION enforce_outbox_event_transition()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    RETURN NEW;
END;
$$
"""
EXPECTED_TRIGGER_FUNCTIONS = {
    "research_work_items_transition_guard": "enforce_research_work_item_transition",
    "task_stage_runs_transition_guard": "enforce_task_stage_run_transition",
    "outbox_events_transition_guard": "enforce_outbox_event_transition",
    "research_worker_runs_transition_guard": "enforce_research_worker_run_transition",
    "research_tasks_transition_guard": "enforce_research_task_transition",
}
EXPECTED_RUNTIME_CONSTRAINTS = {
    "ck_research_work_items_research_work_item_attempt_bounds",
    "ck_research_work_items_research_work_item_runtime_consistency",
    "ck_task_stage_runs_task_stage_result_hash_sha256",
    "ck_task_stage_runs_task_stage_runtime_consistency",
    "ck_outbox_events_outbox_publish_attempt_bounds",
    "ck_outbox_events_outbox_runtime_consistency",
    "ck_research_worker_runs_research_worker_run_runtime_consistency",
    "ck_research_tasks_research_task_retry_bounds",
    "ck_research_tasks_research_task_retry_runtime_consistency",
}
EXPECTED_RUNTIME_UPDATE_COLUMNS = {
    "research_tasks": {
        "state",
        "row_version",
        "retry_count",
        "next_retry_at",
        "deadline_at",
        "cancel_requested_at",
        "updated_at",
    },
    "task_stage_runs": {
        "attempt",
        "state",
        "retryable",
        "cancel_requested_at",
        "started_at",
        "finished_at",
        "result_hash",
        "safe_error_code",
        "lease_owner",
        "lease_generation",
        "lease_expires_at",
        "last_heartbeat_at",
        "next_retry_at",
    },
    "outbox_events": {
        "available_at",
        "published_at",
        "publish_attempts",
        "lease_owner",
        "lease_generation",
        "lease_expires_at",
        "last_error_code",
        "dead_lettered_at",
        "cancelled_at",
    },
    "research_work_items": {
        "state",
        "attempt",
        "updated_at",
        "lease_owner",
        "lease_generation",
        "lease_expires_at",
        "last_heartbeat_at",
        "started_at",
        "finished_at",
        "next_retry_at",
        "dispatch_ready_at",
        "result_hash",
        "safe_error_code",
    },
    "research_worker_runs": {
        "status",
        "output_hash",
        "finished_at",
    },
}


def _base_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


def test_migration_revision_ids_fit_alembic_version_storage() -> None:
    """Reject IDs that Alembic cannot persist in its default version table."""
    script_directory = ScriptDirectory.from_config(Config("alembic.ini"))

    revisions = tuple(script_directory.walk_revisions())

    assert revisions
    assert all(len(revision.revision) <= 32 for revision in revisions)


async def _seed_0008_task(
    database_url: str,
    *,
    state: str = "RUNNING",
    deadline_at: datetime | None = None,
) -> tuple[str, UUID]:
    engine = create_async_engine(database_url)
    tenant_key = f"task3-migration-{uuid4()}"
    principal_id = uuid4()
    session_id = uuid4()
    task_id = uuid4()
    try:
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
                    "VALUES (:tenant_key, :principal_id, 'user', :external_key)"
                ),
                {
                    "tenant_key": tenant_key,
                    "principal_id": principal_id,
                    "external_key": f"migration-{principal_id}",
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO sessions "
                    "(tenant_key, session_id, chat_id, thread_key, user_id, agent_profile) "
                    "VALUES (:tenant_key, :session_id, 'migration', 'migration', "
                    ":principal_id, 'default')"
                ),
                {
                    "tenant_key": tenant_key,
                    "session_id": session_id,
                    "principal_id": principal_id,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO research_tasks "
                    "(tenant_key, task_id, session_id, ingress_event_key, task_kind, "
                    "state, max_retries, deadline_at) VALUES "
                    "(:tenant_key, :task_id, :session_id, :event_key, "
                    "'deep_research', :state, 2, :deadline_at)"
                ),
                {
                    "tenant_key": tenant_key,
                    "task_id": task_id,
                    "session_id": session_id,
                    "event_key": f"migration-{task_id}",
                    "state": state,
                    "deadline_at": (
                        deadline_at
                        if deadline_at is not None
                        else datetime.now(UTC) + timedelta(hours=1)
                    ),
                },
            )
    finally:
        await engine.dispose()
    return tenant_key, task_id


async def _insert_legacy_work_item(
    database_url: str,
    tenant_key: str,
    task_id: UUID,
) -> None:
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO research_work_items "
                    "(tenant_key, work_item_id, task_id, work_item_key, work_kind, "
                    "state, payload_hash, attempt) VALUES "
                    "(:tenant_key, :work_item_id, :task_id, 'legacy', 'source_query', "
                    "'pending', :payload_hash, 1)"
                ),
                {
                    "tenant_key": tenant_key,
                    "work_item_id": uuid4(),
                    "task_id": task_id,
                    "payload_hash": "a" * 64,
                },
            )
    finally:
        await engine.dispose()


async def _delete_legacy_work_items(database_url: str, tenant_key: str) -> None:
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text("DELETE FROM research_work_items WHERE tenant_key = :tenant_key"),
                {"tenant_key": tenant_key},
            )
    finally:
        await engine.dispose()


async def _insert_legacy_running_stage(
    database_url: str,
    tenant_key: str,
    task_id: UUID,
) -> None:
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO task_stage_runs "
                    "(tenant_key, stage_run_id, task_id, stage_name, stage_revision, "
                    "attempt, state, retryable, started_at) VALUES "
                    "(:tenant_key, :stage_run_id, :task_id, 'collect_sources', 1, "
                    "1, 'running', false, :started_at)"
                ),
                {
                    "tenant_key": tenant_key,
                    "stage_run_id": uuid4(),
                    "task_id": task_id,
                    "started_at": datetime.now(UTC),
                },
            )
    finally:
        await engine.dispose()


async def _delete_legacy_stages(database_url: str, tenant_key: str) -> None:
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text("DELETE FROM task_stage_runs WHERE tenant_key = :tenant_key"),
                {"tenant_key": tenant_key},
            )
    finally:
        await engine.dispose()


async def _seed_live_runtime(
    database_url: str,
    tenant_key: str,
    task_id: UUID,
    *,
    include_stage_and_worker: bool,
) -> tuple[UUID, UUID, UUID | None]:
    engine = create_async_engine(database_url)
    work_item_id = uuid4()
    stage_run_id = uuid4()
    worker_run_id = uuid4() if include_stage_and_worker else None
    now = datetime.now(UTC)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO research_work_items "
                    "(tenant_key, work_item_id, task_id, work_item_key, work_kind, "
                    "state, payload_hash, attempt) VALUES "
                    "(:tenant_key, :work_item_id, :task_id, :work_item_key, "
                    "'source_query', 'pending', :payload_hash, 1)"
                ),
                {
                    "tenant_key": tenant_key,
                    "work_item_id": work_item_id,
                    "task_id": task_id,
                    "work_item_key": f"migration-live-{work_item_id}",
                    "payload_hash": "b" * 64,
                },
            )
            await connection.execute(
                text(
                    "UPDATE research_work_items SET state = 'running', "
                    "lease_owner = 'migration-worker', "
                    "lease_generation = :lease_generation, "
                    "lease_expires_at = :lease_expires_at, "
                    "last_heartbeat_at = :now, started_at = :now, "
                    "dispatch_ready_at = NULL "
                    "WHERE tenant_key = :tenant_key AND work_item_id = :work_item_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "work_item_id": work_item_id,
                    "lease_generation": uuid4(),
                    "lease_expires_at": now + timedelta(hours=1),
                    "now": now,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO outbox_events "
                    "(tenant_key, outbox_event_id, correlation_id, aggregate_type, "
                    "aggregate_id, event_type, idempotency_key, payload) VALUES "
                    "(:tenant_key, :outbox_event_id, :correlation_id, "
                    "'research_work_item', :aggregate_id, "
                    "'research.work_item.dispatch', :idempotency_key, "
                    "CAST('{}' AS jsonb))"
                ),
                {
                    "tenant_key": tenant_key,
                    "outbox_event_id": uuid4(),
                    "correlation_id": uuid4(),
                    "aggregate_id": str(work_item_id),
                    "idempotency_key": f"migration-dispatch-{work_item_id}",
                },
            )
            await connection.execute(
                text(
                    "UPDATE outbox_events SET lease_owner = 'migration-publisher', "
                    "lease_generation = :lease_generation, "
                    "lease_expires_at = :lease_expires_at "
                    "WHERE tenant_key = :tenant_key AND aggregate_id = :aggregate_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "aggregate_id": str(work_item_id),
                    "lease_generation": uuid4(),
                    "lease_expires_at": now + timedelta(hours=1),
                },
            )
            if include_stage_and_worker:
                await connection.execute(
                    text(
                        "INSERT INTO task_stage_runs "
                        "(tenant_key, stage_run_id, task_id, stage_name, "
                        "stage_revision, attempt, state, retryable) VALUES "
                        "(:tenant_key, :stage_run_id, :task_id, "
                        "'collect_sources', 1, 1, 'pending', false)"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "stage_run_id": stage_run_id,
                        "task_id": task_id,
                    },
                )
                await connection.execute(
                    text(
                        "UPDATE task_stage_runs SET state = 'running', "
                        "lease_owner = 'migration-stage-worker', "
                        "lease_generation = :lease_generation, "
                        "lease_expires_at = :lease_expires_at, "
                        "last_heartbeat_at = :now, started_at = :now "
                        "WHERE tenant_key = :tenant_key "
                        "AND stage_run_id = :stage_run_id"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "stage_run_id": stage_run_id,
                        "lease_generation": uuid4(),
                        "lease_expires_at": now + timedelta(hours=1),
                        "now": now,
                    },
                )
                await connection.execute(
                    text(
                        "INSERT INTO research_worker_runs "
                        "(tenant_key, worker_run_id, task_id, work_item_id, "
                        "worker_name, attempt, status, input_hash, started_at) "
                        "VALUES (:tenant_key, :worker_run_id, :task_id, "
                        ":work_item_id, 'migration-worker', 1, 'running', "
                        ":input_hash, :now)"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "worker_run_id": worker_run_id,
                        "task_id": task_id,
                        "work_item_id": work_item_id,
                        "input_hash": "b" * 64,
                        "now": now,
                    },
                )
    finally:
        await engine.dispose()
    return work_item_id, stage_run_id, worker_run_id


async def _install_weak_0010_functions(database_url: str) -> None:
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(text(WEAK_WORK_ITEM_TRANSITION_SQL))
            await connection.execute(text(WEAK_OUTBOX_TRANSITION_SQL))
    finally:
        await engine.dispose()


async def _assert_0011_rejects_weak_fence_bypasses(
    database_url: str,
    tenant_key: str,
    work_item_id: UUID,
) -> None:
    engine = create_async_engine(database_url)
    try:
        with pytest.raises(DBAPIError):
            async with engine.begin() as connection:
                await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
                await connection.execute(
                    text(
                        "UPDATE research_work_items "
                        "SET lease_owner = 'stolen-worker', "
                        "lease_generation = :lease_generation "
                        "WHERE tenant_key = :tenant_key "
                        "AND work_item_id = :work_item_id"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "work_item_id": work_item_id,
                        "lease_generation": uuid4(),
                    },
                )
        with pytest.raises(DBAPIError):
            async with engine.begin() as connection:
                await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
                await connection.execute(
                    text(
                        "UPDATE outbox_events SET lease_owner = NULL, "
                        "lease_generation = NULL, lease_expires_at = NULL "
                        "WHERE tenant_key = :tenant_key "
                        "AND aggregate_id = :aggregate_id"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "aggregate_id": str(work_item_id),
                    },
                )
    finally:
        await engine.dispose()


async def _insert_duplicate_logical_dispatches(
    database_url: str,
) -> tuple[str, str]:
    tenant_key, _task_id = await _seed_0008_task(database_url)
    aggregate_id = str(uuid4())
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            for suffix in ("first", "second"):
                await connection.execute(
                    text(
                        "INSERT INTO outbox_events "
                        "(tenant_key, outbox_event_id, correlation_id, aggregate_type, "
                        "aggregate_id, event_type, idempotency_key, payload) VALUES "
                        "(:tenant_key, :outbox_event_id, :correlation_id, "
                        "'task_stage_run', :aggregate_id, 'task.stage.dispatch', "
                        ":idempotency_key, CAST('{}' AS jsonb))"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "outbox_event_id": uuid4(),
                        "correlation_id": uuid4(),
                        "aggregate_id": aggregate_id,
                        "idempotency_key": f"duplicate-{suffix}-{uuid4()}",
                    },
                )
    finally:
        await engine.dispose()
    return tenant_key, aggregate_id


async def _duplicate_state(database_url: str, tenant_key: str) -> tuple[str, int]:
    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            revision = str(await connection.scalar(text("SELECT version_num FROM alembic_version")))
            duplicate_count = int(
                await connection.scalar(
                    text(
                        "SELECT count(*) FROM outbox_events "
                        "WHERE tenant_key = :tenant_key "
                        "AND event_type = 'task.stage.dispatch'"
                    ),
                    {"tenant_key": tenant_key},
                )
            )
        return revision, duplicate_count
    finally:
        await engine.dispose()


async def _remove_one_duplicate(database_url: str, tenant_key: str) -> None:
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "DELETE FROM outbox_events WHERE outbox_event_id = ("
                    "SELECT outbox_event_id FROM outbox_events "
                    "WHERE tenant_key = :tenant_key "
                    "AND event_type = 'task.stage.dispatch' "
                    "ORDER BY outbox_event_id LIMIT 1)"
                ),
                {"tenant_key": tenant_key},
            )
    finally:
        await engine.dispose()


async def _weaken_stamped_0012(
    database_url: str,
    tenant_key: str,
    task_id: UUID,
) -> None:
    engine = create_async_engine(database_url)
    weak_other_functions = (
        """
        CREATE OR REPLACE FUNCTION enforce_task_stage_run_transition()
        RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RETURN NEW; END;
        $$
        """,
        """
        CREATE OR REPLACE FUNCTION enforce_research_worker_run_transition()
        RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RETURN NEW; END;
        $$
        """,
        """
        CREATE OR REPLACE FUNCTION enforce_research_task_transition()
        RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RETURN NEW; END;
        $$
        """,
    )
    try:
        async with engine.begin() as connection:
            for trigger_name, table_name in (
                ("task_stage_runs_transition_guard", "task_stage_runs"),
                ("outbox_events_transition_guard", "outbox_events"),
                ("research_worker_runs_transition_guard", "research_worker_runs"),
                ("research_tasks_transition_guard", "research_tasks"),
            ):
                await connection.execute(text(f"DROP TRIGGER {trigger_name} ON {table_name}"))
            for constraint_name, table_name in (
                (
                    "ck_task_stage_runs_task_stage_result_hash_sha256",
                    "task_stage_runs",
                ),
                (
                    "ck_task_stage_runs_task_stage_runtime_consistency",
                    "task_stage_runs",
                ),
                (
                    "ck_outbox_events_outbox_publish_attempt_bounds",
                    "outbox_events",
                ),
                (
                    "ck_outbox_events_outbox_runtime_consistency",
                    "outbox_events",
                ),
                (
                    "ck_research_worker_runs_research_worker_run_runtime_consistency",
                    "research_worker_runs",
                ),
                (
                    "ck_research_tasks_research_task_retry_bounds",
                    "research_tasks",
                ),
                (
                    "ck_research_tasks_research_task_retry_runtime_consistency",
                    "research_tasks",
                ),
            ):
                await connection.execute(
                    text(f"ALTER TABLE {table_name} DROP CONSTRAINT IF EXISTS {constraint_name}")
                )
            await connection.execute(text(WEAK_WORK_ITEM_TRANSITION_SQL))
            await connection.execute(text(WEAK_OUTBOX_TRANSITION_SQL))
            for statement in weak_other_functions:
                await connection.execute(text(statement))
            for table_name in (
                "research_tasks",
                "task_stage_runs",
                "outbox_events",
                "research_work_items",
                "research_worker_runs",
            ):
                await connection.execute(
                    text(f"GRANT UPDATE, DELETE ON TABLE {table_name} TO gtm_agent_app")
                )
            await connection.execute(
                text(
                    "UPDATE research_tasks SET retry_count = max_retries + 1 "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                ),
                {"tenant_key": tenant_key, "task_id": task_id},
            )
    finally:
        await engine.dispose()


async def _read_drift_row(
    database_url: str,
    tenant_key: str,
    task_id: UUID,
) -> tuple[str, int]:
    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT v.version_num, t.retry_count "
                        "FROM alembic_version v CROSS JOIN research_tasks t "
                        "WHERE t.tenant_key = :tenant_key AND t.task_id = :task_id"
                    ),
                    {"tenant_key": tenant_key, "task_id": task_id},
                )
            ).one()
        return str(row[0]), int(row[1])
    finally:
        await engine.dispose()


async def _repair_drift_row(
    database_url: str,
    tenant_key: str,
    task_id: UUID,
) -> None:
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE research_tasks SET retry_count = 0 "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                ),
                {"tenant_key": tenant_key, "task_id": task_id},
            )
    finally:
        await engine.dispose()


async def _inspect_forward_replay(
    database_url: str,
) -> tuple[
    dict[str, tuple[str, str, str, bool, bool, bool, bool, bool, bool]],
    dict[str, tuple[bool, str]],
    dict[str, tuple[bool, bool, bool, bool]],
    set[str],
]:
    engine = create_async_engine(database_url)
    allowed_and_identity_columns = {
        "research_tasks": ("deadline_at", "task_id"),
        "task_stage_runs": ("lease_generation", "stage_run_id"),
        "outbox_events": ("lease_generation", "outbox_event_id"),
        "research_work_items": ("lease_generation", "work_item_id"),
        "research_worker_runs": ("status", "worker_name"),
    }
    try:
        async with engine.connect() as connection:
            trigger_rows = (
                await connection.execute(
                    text(
                        "SELECT t.tgname, c.relname, p.proname, t.tgenabled, "
                        "(t.tgtype & 1) <> 0, (t.tgtype & 2) <> 0, "
                        "(t.tgtype & 4) <> 0, (t.tgtype & 16) <> 0, "
                        "(t.tgtype & 8) <> 0, (t.tgtype & 32) <> 0 "
                        "FROM pg_trigger t "
                        "JOIN pg_class c ON c.oid = t.tgrelid "
                        "JOIN pg_proc p ON p.oid = t.tgfoid "
                        "WHERE NOT t.tgisinternal "
                        "AND t.tgname = ANY(:trigger_names)"
                    ),
                    {"trigger_names": list(EXPECTED_TRIGGER_FUNCTIONS)},
                )
            ).all()
            triggers = {
                str(row[0]): (
                    str(row[1]),
                    str(row[2]),
                    (row[3].decode("ascii") if isinstance(row[3], bytes) else str(row[3])),
                    bool(row[4]),
                    bool(row[5]),
                    bool(row[6]),
                    bool(row[7]),
                    bool(row[8]),
                    bool(row[9]),
                )
                for row in trigger_rows
            }
            constraint_rows = (
                await connection.execute(
                    text(
                        "SELECT conname, convalidated, pg_get_constraintdef(oid) "
                        "FROM pg_constraint "
                        "WHERE conname = ANY(:constraint_names)"
                    ),
                    {"constraint_names": list(EXPECTED_RUNTIME_CONSTRAINTS)},
                )
            ).all()
            constraints = {str(row[0]): (bool(row[1]), str(row[2])) for row in constraint_rows}
            permissions: dict[str, tuple[bool, bool, bool, bool]] = {}
            for table_name, (
                allowed_column,
                identity_column,
            ) in allowed_and_identity_columns.items():
                permission_row = (
                    await connection.execute(
                        text(
                            "SELECT "
                            "has_table_privilege('gtm_agent_app', :table_name, 'UPDATE'), "
                            "has_table_privilege('gtm_agent_app', :table_name, 'DELETE'), "
                            "has_column_privilege("
                            "'gtm_agent_app', :table_name, :allowed_column, 'UPDATE'), "
                            "has_column_privilege("
                            "'gtm_agent_app', :table_name, :identity_column, 'UPDATE')"
                        ),
                        {
                            "table_name": table_name,
                            "allowed_column": allowed_column,
                            "identity_column": identity_column,
                        },
                    )
                ).one()
                permissions[table_name] = tuple(bool(value) for value in permission_row)
            public_execute = set(
                await connection.scalars(
                    text(
                        "SELECT p.proname FROM pg_proc p "
                        "WHERE p.proname = ANY(:function_names) AND EXISTS ("
                        "SELECT 1 FROM aclexplode(COALESCE("
                        "p.proacl, acldefault('f', p.proowner))) a "
                        "WHERE a.grantee = 0 AND a.privilege_type = 'EXECUTE')"
                    ),
                    {"function_names": list(EXPECTED_TRIGGER_FUNCTIONS.values())},
                )
            )
        return triggers, constraints, permissions, public_execute
    finally:
        await engine.dispose()


async def _assert_forward_replay_guards(
    database_url: str,
    tenant_key: str,
    task_id: UUID,
    work_item_id: UUID,
    stage_run_id: UUID,
    worker_run_id: UUID,
) -> None:
    engine = create_async_engine(database_url)
    malicious_updates = (
        (
            "UPDATE research_work_items "
            "SET lease_generation = :replacement "
            "WHERE tenant_key = :tenant_key AND work_item_id = :work_item_id",
            {
                "tenant_key": tenant_key,
                "work_item_id": work_item_id,
                "replacement": uuid4(),
            },
        ),
        (
            "UPDATE research_tasks SET deadline_at = deadline_at + interval '1 hour', "
            "row_version = row_version + 1 "
            "WHERE tenant_key = :tenant_key AND task_id = :task_id",
            {"tenant_key": tenant_key, "task_id": task_id},
        ),
        (
            "UPDATE task_stage_runs SET attempt = attempt + 1, "
            "lease_owner = 'forged-stage-owner', "
            "lease_generation = :replacement, "
            "last_heartbeat_at = statement_timestamp() + interval '1 day', "
            "lease_expires_at = statement_timestamp() + interval '2 days' "
            "WHERE tenant_key = :tenant_key AND stage_run_id = :stage_run_id",
            {
                "tenant_key": tenant_key,
                "stage_run_id": stage_run_id,
                "replacement": uuid4(),
            },
        ),
        (
            "UPDATE outbox_events SET lease_owner = NULL, "
            "lease_generation = NULL, lease_expires_at = NULL "
            "WHERE tenant_key = :tenant_key AND aggregate_id = :aggregate_id",
            {"tenant_key": tenant_key, "aggregate_id": str(work_item_id)},
        ),
        (
            "UPDATE research_worker_runs SET status = 'succeeded', "
            "output_hash = :output_hash, finished_at = statement_timestamp() "
            "WHERE tenant_key = :tenant_key AND worker_run_id = :worker_run_id",
            {
                "tenant_key": tenant_key,
                "worker_run_id": worker_run_id,
                "output_hash": "c" * 64,
            },
        ),
    )
    try:
        for statement, parameters in malicious_updates:
            with pytest.raises(DBAPIError):
                async with engine.begin() as connection:
                    await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
                    await connection.execute(text(statement), parameters)
    finally:
        await engine.dispose()


async def _approve_through_repository(
    database_url: str,
    tenant_key: str,
    task_id: UUID,
    deadline_at: datetime,
) -> tuple[TaskState, datetime | None, int]:
    engine = create_database_engine(database_url)
    try:
        session_factory = create_session_factory(engine)
        repository = TaskRepository(
            session_factory,
            AuditService(session_factory),
        )
        async with session_factory() as session, session.begin():
            changed = await repository.transition_in_session(
                session,
                tenant_key=tenant_key,
                task_id=task_id,
                expected_row_version=1,
                target_state=TaskState.QUEUED,
                now=deadline_at - timedelta(minutes=30),
                retry_delay=timedelta(0),
                deadline_at=deadline_at,
            )
        return changed.state, changed.deadline_at, changed.row_version
    finally:
        await engine.dispose()


async def _drop_stage_result_hash_constraint(database_url: str) -> None:
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "ALTER TABLE task_stage_runs DROP CONSTRAINT "
                    "ck_task_stage_runs_task_stage_result_hash_sha256"
                )
            )
    finally:
        await engine.dispose()


async def _stage_result_hash_constraint_state(
    database_url: str,
) -> tuple[str, bool | None, str | None]:
    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            revision = str(await connection.scalar(text("SELECT version_num FROM alembic_version")))
            constraint = (
                await connection.execute(
                    text(
                        "SELECT convalidated, pg_get_constraintdef(oid) "
                        "FROM pg_constraint WHERE conname = "
                        "'ck_task_stage_runs_task_stage_result_hash_sha256'"
                    )
                )
            ).one_or_none()
        if constraint is None:
            return revision, None, None
        return revision, bool(constraint[0]), str(constraint[1])
    finally:
        await engine.dispose()


async def _insert_invalid_stage_result_hash(
    database_url: str,
    tenant_key: str,
    task_id: UUID,
) -> UUID:
    engine = create_async_engine(database_url)
    stage_run_id = uuid4()
    now = datetime.now(UTC)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO task_stage_runs "
                    "(tenant_key, stage_run_id, task_id, stage_name, "
                    "stage_revision, attempt, state, retryable) VALUES "
                    "(:tenant_key, :stage_run_id, :task_id, "
                    "'collect_sources', 1, 1, 'pending', false)"
                ),
                {
                    "tenant_key": tenant_key,
                    "stage_run_id": stage_run_id,
                    "task_id": task_id,
                },
            )
            await connection.execute(
                text(
                    "UPDATE task_stage_runs SET state = 'running', "
                    "lease_owner = 'migration-stage-worker', "
                    "lease_generation = :lease_generation, "
                    "lease_expires_at = :lease_expires_at, "
                    "last_heartbeat_at = :now, started_at = :now "
                    "WHERE tenant_key = :tenant_key "
                    "AND stage_run_id = :stage_run_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "stage_run_id": stage_run_id,
                    "lease_generation": uuid4(),
                    "lease_expires_at": now + timedelta(hours=1),
                    "now": now,
                },
            )
            await connection.execute(
                text(
                    "UPDATE task_stage_runs SET state = 'succeeded', "
                    "result_hash = 'not-a-sha256', finished_at = :finished_at, "
                    "lease_owner = NULL, lease_generation = NULL, "
                    "lease_expires_at = NULL "
                    "WHERE tenant_key = :tenant_key "
                    "AND stage_run_id = :stage_run_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "stage_run_id": stage_run_id,
                    "finished_at": now + timedelta(seconds=1),
                },
            )
    finally:
        await engine.dispose()
    return stage_run_id


async def _invalid_stage_result_hash_state(
    database_url: str,
    stage_run_id: UUID,
) -> tuple[str, str | None]:
    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            revision = str(await connection.scalar(text("SELECT version_num FROM alembic_version")))
            result_hash = await connection.scalar(
                text("SELECT result_hash FROM task_stage_runs WHERE stage_run_id = :stage_run_id"),
                {"stage_run_id": stage_run_id},
            )
        return revision, result_hash
    finally:
        await engine.dispose()


async def _delete_stage_run(database_url: str, stage_run_id: UUID) -> None:
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text("DELETE FROM task_stage_runs WHERE stage_run_id = :stage_run_id"),
                {"stage_run_id": stage_run_id},
            )
    finally:
        await engine.dispose()


async def _inspect_0009_guards(database_url: str) -> tuple[set[str], set[str], tuple[bool, ...]]:
    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            triggers = set(
                await connection.scalars(
                    text(
                        "SELECT tgname FROM pg_trigger WHERE NOT tgisinternal "
                        "AND tgname IN ('research_work_items_transition_guard', "
                        "'task_stage_runs_transition_guard', "
                        "'outbox_events_transition_guard', "
                        "'research_worker_runs_transition_guard', "
                        "'research_tasks_transition_guard')"
                    )
                )
            )
            constraints = set(
                await connection.scalars(
                    text(
                        "SELECT conname FROM pg_constraint "
                        "WHERE conrelid::regclass::text IN ("
                        "'research_work_items', 'task_stage_runs', 'outbox_events', "
                        "'research_worker_runs', 'research_tasks') AND ("
                        "conname LIKE '%runtime_consistency' "
                        "OR conname LIKE '%retry_bounds')"
                    )
                )
            )
            permissions = (
                bool(
                    await connection.scalar(
                        text(
                            "SELECT has_table_privilege("
                            "'gtm_agent_app', 'research_worker_runs', 'DELETE')"
                        )
                    )
                ),
                bool(
                    await connection.scalar(
                        text(
                            "SELECT has_column_privilege("
                            "'gtm_agent_app', 'research_worker_runs', 'status', 'UPDATE')"
                        )
                    )
                ),
                bool(
                    await connection.scalar(
                        text(
                            "SELECT has_column_privilege("
                            "'gtm_agent_app', 'research_worker_runs', "
                            "'worker_name', 'UPDATE')"
                        )
                    )
                ),
            )
        return triggers, constraints, permissions
    finally:
        await engine.dispose()


async def _drop_logical_dispatch_index(database_url: str) -> None:
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(text("DROP INDEX uq_outbox_logical_runtime_dispatch"))
    finally:
        await engine.dispose()


async def _logical_dispatch_index_state(
    database_url: str,
) -> tuple[str, bool | None, str | None, str | None]:
    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            revision = str(await connection.scalar(text("SELECT version_num FROM alembic_version")))
            row = (
                await connection.execute(
                    text(
                        "SELECT i.indisunique, pg_get_expr(i.indpred, i.indrelid), "
                        "pg_get_indexdef(i.indexrelid) "
                        "FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
                        "WHERE c.relname = 'uq_outbox_logical_runtime_dispatch'"
                    )
                )
            ).one_or_none()
        if row is None:
            return revision, None, None, None
        return revision, bool(row[0]), str(row[1]), str(row[2])
    finally:
        await engine.dispose()


async def _drop_0015_integrity_constraints(database_url: str) -> None:
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            for table_name, constraint_name in (
                (
                    "research_work_items",
                    "ck_research_work_items_research_work_item_payload_hash_sha256",
                ),
                (
                    "research_work_items",
                    "ck_research_work_items_research_work_item_result_hash_sha256",
                ),
                (
                    "research_work_items",
                    "uq_research_work_items_global_id",
                ),
                (
                    "task_stage_runs",
                    "uq_task_stage_runs_global_id",
                ),
            ):
                await connection.execute(
                    text(f"ALTER TABLE {table_name} DROP CONSTRAINT IF EXISTS {constraint_name}")
                )
    finally:
        await engine.dispose()


async def _seed_0015_integrity_drift(
    database_url: str,
) -> dict[str, object]:
    first_tenant, first_task = await _seed_0008_task(database_url)
    second_tenant, second_task = await _seed_0008_task(database_url)
    duplicate_work_item_id = uuid4()
    duplicate_stage_run_id = uuid4()
    invalid_payload_work_item_id = uuid4()
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            for tenant_key, task_id, suffix in (
                (first_tenant, first_task, "first"),
                (second_tenant, second_task, "second"),
            ):
                await connection.execute(
                    text(
                        "INSERT INTO research_work_items "
                        "(tenant_key, work_item_id, task_id, work_item_key, "
                        "work_kind, state, payload_hash, attempt) VALUES "
                        "(:tenant_key, :work_item_id, :task_id, :work_item_key, "
                        "'source_query', 'pending', :payload_hash, 1)"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "work_item_id": duplicate_work_item_id,
                        "task_id": task_id,
                        "work_item_key": f"duplicate-opaque-work-{suffix}",
                        "payload_hash": "d" * 64,
                    },
                )
                await connection.execute(
                    text(
                        "INSERT INTO task_stage_runs "
                        "(tenant_key, stage_run_id, task_id, stage_name, "
                        "stage_revision, attempt, state, retryable) VALUES "
                        "(:tenant_key, :stage_run_id, :task_id, "
                        "'dispatch_subquestions', 1, 1, 'pending', false)"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "stage_run_id": duplicate_stage_run_id,
                        "task_id": task_id,
                    },
                )
            await connection.execute(
                text(
                    "INSERT INTO research_work_items "
                    "(tenant_key, work_item_id, task_id, work_item_key, "
                    "work_kind, state, payload_hash, attempt) VALUES "
                    "(:tenant_key, :work_item_id, :task_id, "
                    "'invalid-payload-hash', 'source_query', 'pending', "
                    ":payload_hash, 1)"
                ),
                {
                    "tenant_key": first_tenant,
                    "work_item_id": invalid_payload_work_item_id,
                    "task_id": first_task,
                    "payload_hash": "Z" * 64,
                },
            )
    finally:
        await engine.dispose()

    invalid_result_work_item_id, _stage_run_id, worker_run_id = await _seed_live_runtime(
        database_url,
        first_tenant,
        first_task,
        include_stage_and_worker=True,
    )
    assert worker_run_id is not None
    terminal_at = datetime.now(UTC)
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE research_work_items SET state = 'succeeded', "
                    "lease_owner = NULL, lease_generation = NULL, "
                    "lease_expires_at = NULL, last_heartbeat_at = :terminal_at, "
                    "finished_at = :terminal_at, result_hash = :result_hash, "
                    "updated_at = :terminal_at "
                    "WHERE tenant_key = :tenant_key "
                    "AND work_item_id = :work_item_id"
                ),
                {
                    "tenant_key": first_tenant,
                    "work_item_id": invalid_result_work_item_id,
                    "result_hash": "F" * 64,
                    "terminal_at": terminal_at,
                },
            )
            await connection.execute(
                text(
                    "UPDATE research_worker_runs SET status = 'succeeded', "
                    "output_hash = :result_hash, finished_at = :terminal_at "
                    "WHERE tenant_key = :tenant_key "
                    "AND worker_run_id = :worker_run_id"
                ),
                {
                    "tenant_key": first_tenant,
                    "worker_run_id": worker_run_id,
                    "result_hash": "F" * 64,
                    "terminal_at": terminal_at,
                },
            )
    finally:
        await engine.dispose()
    return {
        "first_tenant": first_tenant,
        "second_tenant": second_tenant,
        "duplicate_work_item_id": duplicate_work_item_id,
        "duplicate_stage_run_id": duplicate_stage_run_id,
        "invalid_payload_work_item_id": invalid_payload_work_item_id,
        "invalid_result_work_item_id": invalid_result_work_item_id,
    }


async def _integrity_drift_state(
    database_url: str,
    drift: dict[str, object],
) -> tuple[str, int, int, int, int]:
    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT "
                        "(SELECT version_num FROM alembic_version), "
                        "(SELECT count(*) FROM research_work_items "
                        "WHERE work_item_id = :duplicate_work_item_id), "
                        "(SELECT count(*) FROM task_stage_runs "
                        "WHERE stage_run_id = :duplicate_stage_run_id), "
                        "(SELECT count(*) FROM research_work_items "
                        "WHERE work_item_id = :invalid_payload_work_item_id "
                        "AND payload_hash = :invalid_payload_hash), "
                        "(SELECT count(*) FROM research_work_items "
                        "WHERE work_item_id = :invalid_result_work_item_id "
                        "AND result_hash = :invalid_result_hash)"
                    ),
                    {
                        **drift,
                        "invalid_payload_hash": "Z" * 64,
                        "invalid_result_hash": "F" * 64,
                    },
                )
            ).one()
        return (
            str(row[0]),
            int(row[1]),
            int(row[2]),
            int(row[3]),
            int(row[4]),
        )
    finally:
        await engine.dispose()


async def _remove_invalid_hash_rows(
    database_url: str,
    drift: dict[str, object],
) -> None:
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "DELETE FROM research_work_items "
                    "WHERE work_item_id IN "
                    "(:invalid_payload_work_item_id, :invalid_result_work_item_id)"
                ),
                drift,
            )
    finally:
        await engine.dispose()


async def _remove_duplicate_opaque_rows(
    database_url: str,
    drift: dict[str, object],
) -> None:
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "DELETE FROM task_stage_runs WHERE tenant_key = :second_tenant "
                    "AND stage_run_id = :duplicate_stage_run_id"
                ),
                drift,
            )
            await connection.execute(
                text(
                    "DELETE FROM research_work_items "
                    "WHERE tenant_key = :second_tenant "
                    "AND work_item_id = :duplicate_work_item_id"
                ),
                drift,
            )
    finally:
        await engine.dispose()


async def _inspect_0015_integrity_objects(
    database_url: str,
) -> tuple[dict[str, tuple[str, bool, str]], dict[str, tuple[str, bool, str]]]:
    engine = create_async_engine(database_url)
    constraint_names = {
        "ck_research_work_items_research_work_item_payload_hash_sha256",
        "ck_research_work_items_research_work_item_result_hash_sha256",
    }
    unique_names = {
        "uq_research_work_items_global_id",
        "uq_task_stage_runs_global_id",
    }
    try:
        async with engine.connect() as connection:
            rows = (
                await connection.execute(
                    text(
                        "SELECT conname, contype, convalidated, "
                        "pg_get_constraintdef(oid) FROM pg_constraint "
                        "WHERE conname = ANY(:constraint_names)"
                    ),
                    {"constraint_names": list(constraint_names | unique_names)},
                )
            ).all()
        checks = {
            str(row[0]): (
                (row[1].decode("ascii") if isinstance(row[1], bytes) else str(row[1])),
                bool(row[2]),
                str(row[3]),
            )
            for row in rows
            if str(row[0]) in constraint_names
        }
        uniques = {
            str(row[0]): (
                (row[1].decode("ascii") if isinstance(row[1], bytes) else str(row[1])),
                bool(row[2]),
                str(row[3]),
            )
            for row in rows
            if str(row[0]) in unique_names
        }
        return checks, uniques
    finally:
        await engine.dispose()


async def _make_inconsistent_terminal_pair(
    database_url: str,
    tenant_key: str,
    work_item_id: UUID,
) -> None:
    terminal_at = datetime.now(UTC)
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE research_work_items SET state = 'failed_final', "
                    "lease_owner = NULL, lease_generation = NULL, "
                    "lease_expires_at = NULL, last_heartbeat_at = :terminal_at, "
                    "finished_at = :terminal_at, next_retry_at = NULL, "
                    "dispatch_ready_at = NULL, result_hash = NULL, "
                    "safe_error_code = 'MIGRATION_SPLIT_FIXTURE', "
                    "updated_at = :terminal_at "
                    "WHERE tenant_key = :tenant_key "
                    "AND work_item_id = :work_item_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "work_item_id": work_item_id,
                    "terminal_at": terminal_at,
                },
            )
    finally:
        await engine.dispose()


async def _pair_state(
    database_url: str,
    work_item_id: UUID,
) -> tuple[str, str, str]:
    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT v.version_num, w.state, r.status "
                        "FROM alembic_version v CROSS JOIN research_work_items w "
                        "JOIN research_worker_runs r "
                        "ON r.tenant_key = w.tenant_key "
                        "AND r.task_id = w.task_id "
                        "AND r.work_item_id = w.work_item_id "
                        "AND r.attempt = w.attempt "
                        "WHERE w.work_item_id = :work_item_id"
                    ),
                    {"work_item_id": work_item_id},
                )
            ).one()
        return str(row[0]), str(row[1]), str(row[2])
    finally:
        await engine.dispose()


async def _repair_inconsistent_terminal_pair(
    database_url: str,
    work_item_id: UUID,
) -> None:
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE research_worker_runs SET status = 'failed', "
                    "output_hash = NULL, finished_at = statement_timestamp() "
                    "WHERE work_item_id = :work_item_id AND status = 'running'"
                ),
                {"work_item_id": work_item_id},
            )
    finally:
        await engine.dispose()


async def _terminalize_pair_as_app(
    database_url: str,
    tenant_key: str,
    work_item_id: UUID,
    *,
    work_state: str,
    worker_status: str,
    result_hash: str | None = None,
) -> None:
    terminal_at = datetime.now(UTC)
    retry_at = terminal_at + timedelta(minutes=1) if work_state == "failed_retryable" else None
    safe_error_code = None if work_state == "succeeded" else "EXPECTED_TERMINAL"
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
            await connection.execute(
                text(
                    "UPDATE research_work_items SET state = :work_state, "
                    "lease_owner = NULL, lease_generation = NULL, "
                    "lease_expires_at = NULL, last_heartbeat_at = :terminal_at, "
                    "finished_at = :terminal_at, "
                    "next_retry_at = :retry_at, "
                    "dispatch_ready_at = :retry_at, "
                    "result_hash = :result_hash, "
                    "safe_error_code = :safe_error_code, "
                    "updated_at = :terminal_at "
                    "WHERE tenant_key = :tenant_key "
                    "AND work_item_id = :work_item_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "work_item_id": work_item_id,
                    "work_state": work_state,
                    "worker_status": worker_status,
                    "result_hash": result_hash,
                    "safe_error_code": safe_error_code,
                    "terminal_at": terminal_at,
                    "retry_at": retry_at,
                },
            )
            await connection.execute(
                text(
                    "UPDATE research_worker_runs SET status = :worker_status, "
                    "output_hash = :result_hash, finished_at = :terminal_at "
                    "WHERE tenant_key = :tenant_key "
                    "AND work_item_id = :work_item_id AND status = 'running'"
                ),
                {
                    "tenant_key": tenant_key,
                    "work_item_id": work_item_id,
                    "worker_status": worker_status,
                    "result_hash": result_hash,
                    "terminal_at": terminal_at,
                },
            )
    finally:
        await engine.dispose()


async def _advance_retry_pair_as_app(
    database_url: str,
    tenant_key: str,
    task_id: UUID,
    work_item_id: UUID,
    *,
    close_prior_worker: bool,
) -> None:
    failed_at = datetime.now(UTC)
    claimed_at = failed_at + timedelta(milliseconds=1)
    retry_worker = f"migration-retry-{uuid4()}"
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
            await connection.execute(
                text(
                    "UPDATE research_work_items "
                    "SET state = 'failed_retryable', lease_owner = NULL, "
                    "lease_generation = NULL, lease_expires_at = NULL, "
                    "last_heartbeat_at = :failed_at, finished_at = :failed_at, "
                    "next_retry_at = :failed_at, dispatch_ready_at = :failed_at, "
                    "result_hash = NULL, safe_error_code = 'LEASE_EXPIRED', "
                    "updated_at = :failed_at "
                    "WHERE tenant_key = :tenant_key "
                    "AND work_item_id = :work_item_id "
                    "AND state = 'running' AND attempt = 1"
                ),
                {
                    "tenant_key": tenant_key,
                    "work_item_id": work_item_id,
                    "failed_at": failed_at,
                },
            )
            if close_prior_worker:
                await connection.execute(
                    text(
                        "UPDATE research_worker_runs "
                        "SET status = 'failed', output_hash = NULL, "
                        "finished_at = :failed_at "
                        "WHERE tenant_key = :tenant_key "
                        "AND work_item_id = :work_item_id "
                        "AND attempt = 1 AND status = 'running'"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "work_item_id": work_item_id,
                        "failed_at": failed_at,
                    },
                )
            await connection.execute(
                text(
                    "UPDATE research_work_items "
                    "SET state = 'running', attempt = 2, "
                    "lease_owner = :retry_worker, "
                    "lease_generation = :lease_generation, "
                    "lease_expires_at = :lease_expires_at, "
                    "last_heartbeat_at = :claimed_at, started_at = :claimed_at, "
                    "finished_at = NULL, next_retry_at = NULL, "
                    "dispatch_ready_at = NULL, result_hash = NULL, "
                    "safe_error_code = NULL, updated_at = :claimed_at "
                    "WHERE tenant_key = :tenant_key "
                    "AND work_item_id = :work_item_id "
                    "AND state = 'failed_retryable' AND attempt = 1"
                ),
                {
                    "tenant_key": tenant_key,
                    "work_item_id": work_item_id,
                    "retry_worker": retry_worker,
                    "lease_generation": uuid4(),
                    "lease_expires_at": claimed_at + timedelta(minutes=10),
                    "claimed_at": claimed_at,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO research_worker_runs "
                    "(tenant_key, worker_run_id, task_id, work_item_id, "
                    "worker_name, attempt, status, input_hash, started_at) "
                    "VALUES (:tenant_key, :worker_run_id, :task_id, "
                    ":work_item_id, :retry_worker, 2, 'running', "
                    ":input_hash, :claimed_at)"
                ),
                {
                    "tenant_key": tenant_key,
                    "worker_run_id": uuid4(),
                    "task_id": task_id,
                    "work_item_id": work_item_id,
                    "retry_worker": retry_worker,
                    "input_hash": "b" * 64,
                    "claimed_at": claimed_at,
                },
            )
    finally:
        await engine.dispose()


async def _repair_prior_running_worker(
    database_url: str,
    work_item_id: UUID,
) -> None:
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE research_worker_runs r "
                    "SET status = 'failed', output_hash = NULL, "
                    "finished_at = statement_timestamp() "
                    "FROM research_work_items w "
                    "WHERE w.tenant_key = r.tenant_key "
                    "AND w.task_id = r.task_id "
                    "AND w.work_item_id = r.work_item_id "
                    "AND r.work_item_id = :work_item_id "
                    "AND r.attempt < w.attempt AND r.status = 'running'"
                ),
                {"work_item_id": work_item_id},
            )
    finally:
        await engine.dispose()


async def _work_worker_attempt_state(
    database_url: str,
    work_item_id: UUID,
) -> tuple[str, str, int, tuple[tuple[int, str], ...]]:
    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            work_row = (
                await connection.execute(
                    text(
                        "SELECT v.version_num, w.state, w.attempt "
                        "FROM alembic_version v CROSS JOIN research_work_items w "
                        "WHERE w.work_item_id = :work_item_id"
                    ),
                    {"work_item_id": work_item_id},
                )
            ).one()
            worker_rows = (
                await connection.execute(
                    text(
                        "SELECT attempt, status FROM research_worker_runs "
                        "WHERE work_item_id = :work_item_id ORDER BY attempt"
                    ),
                    {"work_item_id": work_item_id},
                )
            ).all()
        return (
            str(work_row[0]),
            str(work_row[1]),
            int(work_row[2]),
            tuple((int(row[0]), str(row[1])) for row in worker_rows),
        )
    finally:
        await engine.dispose()


async def _seed_expired_running_pair(
    database_url: str,
    tenant_key: str,
    task_id: UUID,
) -> UUID:
    work_item_id = uuid4()
    heartbeat_at = datetime.now(UTC) - timedelta(minutes=2)
    lease_expires_at = heartbeat_at + timedelta(minutes=1)
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO research_work_items "
                    "(tenant_key, work_item_id, task_id, work_item_key, "
                    "work_kind, state, payload_hash, attempt, max_attempts, "
                    "created_at, updated_at) "
                    "VALUES (:tenant_key, :work_item_id, :task_id, "
                    ":work_item_key, 'source_query', 'pending', "
                    ":payload_hash, 1, 2, :heartbeat_at, :heartbeat_at)"
                ),
                {
                    "tenant_key": tenant_key,
                    "work_item_id": work_item_id,
                    "task_id": task_id,
                    "work_item_key": f"expired-running-{work_item_id}",
                    "payload_hash": "9" * 64,
                    "heartbeat_at": heartbeat_at,
                },
            )
            await connection.execute(
                text(
                    "UPDATE research_work_items "
                    "SET state = 'running', lease_owner = 'expired-worker', "
                    "lease_generation = :lease_generation, "
                    "lease_expires_at = :lease_expires_at, "
                    "last_heartbeat_at = :heartbeat_at, "
                    "started_at = :heartbeat_at, dispatch_ready_at = NULL, "
                    "updated_at = :heartbeat_at "
                    "WHERE tenant_key = :tenant_key "
                    "AND work_item_id = :work_item_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "work_item_id": work_item_id,
                    "lease_generation": uuid4(),
                    "lease_expires_at": lease_expires_at,
                    "heartbeat_at": heartbeat_at,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO research_worker_runs "
                    "(tenant_key, worker_run_id, task_id, work_item_id, "
                    "worker_name, attempt, status, input_hash, started_at) "
                    "VALUES (:tenant_key, :worker_run_id, :task_id, "
                    ":work_item_id, 'expired-worker', 1, 'running', "
                    ":input_hash, :heartbeat_at)"
                ),
                {
                    "tenant_key": tenant_key,
                    "worker_run_id": uuid4(),
                    "task_id": task_id,
                    "work_item_id": work_item_id,
                    "input_hash": "9" * 64,
                    "heartbeat_at": heartbeat_at,
                },
            )
        return work_item_id
    finally:
        await engine.dispose()


async def _claim_expired_pair_through_repository(
    database_url: str,
    work_item_id: UUID,
) -> tuple[WorkItemClaimStatus, int]:
    engine = create_database_engine(database_url)
    try:
        session_factory = create_session_factory(engine)
        repository = WorkItemRepository(
            session_factory,
            AuditService(session_factory),
        )
        claim = await repository.claim(
            work_item_id=work_item_id,
            worker_id="replacement-worker",
            now=datetime.now(UTC),
            lease_duration=timedelta(minutes=5),
        )
        return claim.status, claim.attempt
    finally:
        await engine.dispose()


async def _assert_split_pair_rejected(
    database_url: str,
    tenant_key: str,
    work_item_id: UUID,
    *,
    split_side: str,
) -> None:
    terminal_at = datetime.now(UTC)
    engine = create_async_engine(database_url)
    try:
        with pytest.raises(
            DBAPIError,
            match="work item and worker run attempt are inconsistent",
        ):
            async with engine.begin() as connection:
                await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
                if split_side == "work_item":
                    await connection.execute(
                        text(
                            "UPDATE research_work_items "
                            "SET state = 'failed_final', lease_owner = NULL, "
                            "lease_generation = NULL, lease_expires_at = NULL, "
                            "last_heartbeat_at = :terminal_at, "
                            "finished_at = :terminal_at, next_retry_at = NULL, "
                            "dispatch_ready_at = NULL, result_hash = NULL, "
                            "safe_error_code = 'RAW_SPLIT', "
                            "updated_at = :terminal_at "
                            "WHERE tenant_key = :tenant_key "
                            "AND work_item_id = :work_item_id"
                        ),
                        {
                            "tenant_key": tenant_key,
                            "work_item_id": work_item_id,
                            "terminal_at": terminal_at,
                        },
                    )
                else:
                    await connection.execute(
                        text(
                            "UPDATE research_worker_runs "
                            "SET status = 'failed', output_hash = NULL, "
                            "finished_at = :terminal_at "
                            "WHERE tenant_key = :tenant_key "
                            "AND work_item_id = :work_item_id"
                        ),
                        {
                            "tenant_key": tenant_key,
                            "work_item_id": work_item_id,
                            "terminal_at": terminal_at,
                        },
                    )
    finally:
        await engine.dispose()


async def _seed_pending_item(
    database_url: str,
    tenant_key: str,
    task_id: UUID,
) -> UUID:
    work_item_id = uuid4()
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO research_work_items "
                    "(tenant_key, work_item_id, task_id, work_item_key, "
                    "work_kind, state, payload_hash, attempt) VALUES "
                    "(:tenant_key, :work_item_id, :task_id, :work_item_key, "
                    "'source_query', 'pending', :payload_hash, 1)"
                ),
                {
                    "tenant_key": tenant_key,
                    "work_item_id": work_item_id,
                    "task_id": task_id,
                    "work_item_key": f"direct-terminal-{work_item_id}",
                    "payload_hash": "e" * 64,
                },
            )
        return work_item_id
    finally:
        await engine.dispose()


async def _terminalize_pending_without_worker(
    database_url: str,
    tenant_key: str,
    work_item_id: UUID,
    *,
    state: str,
) -> None:
    terminal_at = datetime.now(UTC)
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
            await connection.execute(
                text(
                    "UPDATE research_work_items SET state = :state, "
                    "finished_at = :terminal_at, safe_error_code = :error_code, "
                    "updated_at = :terminal_at "
                    "WHERE tenant_key = :tenant_key "
                    "AND work_item_id = :work_item_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "work_item_id": work_item_id,
                    "state": state,
                    "error_code": (
                        "TASK_CANCELLED" if state == "skipped_cancelled" else "DIRECT_FINAL"
                    ),
                    "terminal_at": terminal_at,
                },
            )
    finally:
        await engine.dispose()


async def _seed_clock_guard_outbox(
    database_url: str,
    tenant_key: str,
) -> UUID:
    outbox_event_id = uuid4()
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO outbox_events "
                    "(tenant_key, outbox_event_id, correlation_id, "
                    "aggregate_type, aggregate_id, event_type, "
                    "idempotency_key, payload) VALUES "
                    "(:tenant_key, :outbox_event_id, :correlation_id, "
                    "'migration_clock_guard', :aggregate_id, "
                    "'migration.clock.guard', :idempotency_key, "
                    "CAST('{}' AS jsonb))"
                ),
                {
                    "tenant_key": tenant_key,
                    "outbox_event_id": outbox_event_id,
                    "correlation_id": uuid4(),
                    "aggregate_id": str(uuid4()),
                    "idempotency_key": f"migration-clock-{outbox_event_id}",
                },
            )
        return outbox_event_id
    finally:
        await engine.dispose()


async def _claim_clock_guard_outbox_as_app(
    database_url: str,
    outbox_event_id: UUID,
    *,
    lease_seconds: int,
) -> None:
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
            await connection.execute(
                text(
                    "UPDATE outbox_events "
                    "SET lease_owner = 'migration-clock-publisher', "
                    "lease_generation = :lease_generation, "
                    "lease_expires_at = statement_timestamp() "
                    "+ make_interval(secs => :lease_seconds) "
                    "WHERE outbox_event_id = :outbox_event_id"
                ),
                {
                    "outbox_event_id": outbox_event_id,
                    "lease_generation": uuid4(),
                    "lease_seconds": lease_seconds,
                },
            )
    finally:
        await engine.dispose()


async def _expire_clock_guard_outbox_as_owner(
    database_url: str,
    outbox_event_id: UUID,
) -> None:
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE outbox_events "
                    "SET lease_expires_at = statement_timestamp() "
                    "- interval '1 second' "
                    "WHERE outbox_event_id = :outbox_event_id"
                ),
                {"outbox_event_id": outbox_event_id},
            )
    finally:
        await engine.dispose()


async def _complete_clock_guard_outbox_as_app(
    database_url: str,
    outbox_event_id: UUID,
    *,
    outcome: str,
) -> None:
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
            if outcome == "published":
                await connection.execute(
                    text(
                        "UPDATE outbox_events "
                        "SET published_at = statement_timestamp(), "
                        "publish_attempts = publish_attempts + 1, "
                        "lease_owner = NULL, lease_generation = NULL, "
                        "lease_expires_at = NULL, last_error_code = NULL "
                        "WHERE outbox_event_id = :outbox_event_id"
                    ),
                    {"outbox_event_id": outbox_event_id},
                )
            else:
                await connection.execute(
                    text(
                        "UPDATE outbox_events "
                        "SET available_at = statement_timestamp() "
                        "+ interval '1 minute', "
                        "publish_attempts = publish_attempts + 1, "
                        "lease_owner = NULL, lease_generation = NULL, "
                        "lease_expires_at = NULL, "
                        "last_error_code = 'EXPECTED_RETRY' "
                        "WHERE outbox_event_id = :outbox_event_id"
                    ),
                    {"outbox_event_id": outbox_event_id},
                )
    finally:
        await engine.dispose()


async def _clock_guard_outbox_state(
    database_url: str,
    outbox_event_id: UUID,
) -> tuple[int, bool, bool, str | None]:
    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT publish_attempts, published_at IS NOT NULL, "
                        "lease_generation IS NOT NULL, last_error_code "
                        "FROM outbox_events "
                        "WHERE outbox_event_id = :outbox_event_id"
                    ),
                    {"outbox_event_id": outbox_event_id},
                )
            ).one()
        return (
            int(row[0]),
            bool(row[1]),
            bool(row[2]),
            str(row[3]) if row[3] is not None else None,
        )
    finally:
        await engine.dispose()


async def _install_runtime_acl_drift(database_url: str) -> None:
    engine = create_async_engine(database_url)
    runtime_tables = ", ".join(EXPECTED_RUNTIME_UPDATE_COLUMNS)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    f"GRANT ALL PRIVILEGES ON TABLE {runtime_tables} "
                    "TO gtm_agent_app WITH GRANT OPTION"
                )
            )
            await connection.execute(
                text(
                    "REVOKE SELECT, INSERT ON TABLE research_worker_runs FROM gtm_agent_app CASCADE"
                )
            )
            for table_name, identity_column in (
                ("research_tasks", "task_id"),
                ("task_stage_runs", "stage_run_id"),
                ("outbox_events", "outbox_event_id"),
                ("research_work_items", "work_item_id"),
                ("research_worker_runs", "worker_name"),
            ):
                await connection.execute(
                    text(
                        f"GRANT SELECT ({identity_column}), "
                        f"INSERT ({identity_column}), "
                        f"UPDATE ({identity_column}), "
                        f"REFERENCES ({identity_column}) "
                        f"ON TABLE {table_name} TO gtm_agent_app "
                        "WITH GRANT OPTION"
                    )
                )
    finally:
        await engine.dispose()


async def _inspect_exact_runtime_acl(
    database_url: str,
) -> tuple[
    dict[str, set[tuple[str, bool]]],
    dict[str, set[tuple[str, str, bool]]],
    dict[str, tuple[bool, ...]],
]:
    engine = create_async_engine(database_url)
    tables = list(EXPECTED_RUNTIME_UPDATE_COLUMNS)
    try:
        async with engine.connect() as connection:
            table_rows = (
                await connection.execute(
                    text(
                        "SELECT c.relname, acl.privilege_type, acl.is_grantable "
                        "FROM pg_class c "
                        "JOIN pg_namespace n ON n.oid = c.relnamespace "
                        "CROSS JOIN LATERAL aclexplode(c.relacl) acl "
                        "JOIN pg_roles r ON r.oid = acl.grantee "
                        "WHERE n.nspname = 'public' "
                        "AND c.relname = ANY(:table_names) "
                        "AND r.rolname = 'gtm_agent_app'"
                    ),
                    {"table_names": tables},
                )
            ).all()
            column_rows = (
                await connection.execute(
                    text(
                        "SELECT c.relname, a.attname, acl.privilege_type, "
                        "acl.is_grantable FROM pg_class c "
                        "JOIN pg_namespace n ON n.oid = c.relnamespace "
                        "JOIN pg_attribute a ON a.attrelid = c.oid "
                        "AND a.attnum > 0 AND NOT a.attisdropped "
                        "CROSS JOIN LATERAL aclexplode(a.attacl) acl "
                        "JOIN pg_roles r ON r.oid = acl.grantee "
                        "WHERE n.nspname = 'public' "
                        "AND c.relname = ANY(:table_names) "
                        "AND r.rolname = 'gtm_agent_app'"
                    ),
                    {"table_names": tables},
                )
            ).all()
            effective: dict[str, tuple[bool, ...]] = {}
            for table_name in tables:
                effective[table_name] = tuple(
                    bool(value)
                    for value in (
                        await connection.execute(
                            text(
                                "SELECT "
                                "has_table_privilege("
                                "'gtm_agent_app', :table_name, 'SELECT'), "
                                "has_table_privilege("
                                "'gtm_agent_app', :table_name, 'INSERT'), "
                                "has_table_privilege("
                                "'gtm_agent_app', :table_name, 'UPDATE'), "
                                "has_table_privilege("
                                "'gtm_agent_app', :table_name, 'DELETE'), "
                                "has_table_privilege("
                                "'gtm_agent_app', :table_name, 'TRUNCATE'), "
                                "has_table_privilege("
                                "'gtm_agent_app', :table_name, 'REFERENCES'), "
                                "has_table_privilege("
                                "'gtm_agent_app', :table_name, 'TRIGGER')"
                            ),
                            {"table_name": table_name},
                        )
                    ).one()
                )
        table_acl = {table_name: set() for table_name in tables}
        for table_name, privilege, grantable in table_rows:
            table_acl[str(table_name)].add((str(privilege), bool(grantable)))
        column_acl = {table_name: set() for table_name in tables}
        for table_name, column_name, privilege, grantable in column_rows:
            column_acl[str(table_name)].add((str(column_name), str(privilege), bool(grantable)))
        return table_acl, column_acl, effective
    finally:
        await engine.dispose()


async def _assert_app_role_cannot_truncate_outbox(database_url: str) -> None:
    engine = create_async_engine(database_url)
    try:
        with pytest.raises(DBAPIError) as caught:
            async with engine.begin() as connection:
                await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
                await connection.execute(text("TRUNCATE TABLE outbox_events"))
        original = caught.value.orig
        sqlstate = getattr(original, "sqlstate", None)
        assert sqlstate == "42501"
    finally:
        await engine.dispose()


async def _inspect_pair_constraint_guards(
    database_url: str,
) -> tuple[dict[str, tuple[bool, bool, str]], set[str]]:
    engine = create_async_engine(database_url)
    trigger_names = {
        "research_work_items_worker_pair_guard",
        "research_worker_runs_work_item_pair_guard",
    }
    try:
        async with engine.connect() as connection:
            rows = (
                await connection.execute(
                    text(
                        "SELECT t.tgname, t.tgdeferrable, t.tginitdeferred, "
                        "pg_get_triggerdef(t.oid) FROM pg_trigger t "
                        "WHERE NOT t.tgisinternal "
                        "AND t.tgname = ANY(:trigger_names)"
                    ),
                    {"trigger_names": list(trigger_names)},
                )
            ).all()
            public_execute = set(
                await connection.scalars(
                    text(
                        "SELECT p.proname FROM pg_proc p "
                        "WHERE p.proname = "
                        "'enforce_research_work_worker_pair_consistency' "
                        "AND EXISTS ("
                        "SELECT 1 FROM aclexplode(COALESCE("
                        "p.proacl, acldefault('f', p.proowner))) acl "
                        "WHERE acl.grantee = 0 "
                        "AND acl.privilege_type = 'EXECUTE')"
                    )
                )
            )
        return (
            {str(row[0]): (bool(row[1]), bool(row[2]), str(row[3])) for row in rows},
            public_execute,
        )
    finally:
        await engine.dispose()


async def _pending_terminal_state(
    database_url: str,
    work_item_ids: list[UUID],
) -> dict[UUID, tuple[str, int]]:
    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            rows = (
                await connection.execute(
                    text(
                        "SELECT w.work_item_id, w.state, count(r.worker_run_id) "
                        "FROM research_work_items w "
                        "LEFT JOIN research_worker_runs r "
                        "ON r.tenant_key = w.tenant_key "
                        "AND r.task_id = w.task_id "
                        "AND r.work_item_id = w.work_item_id "
                        "WHERE w.work_item_id = ANY(:work_item_ids) "
                        "GROUP BY w.work_item_id, w.state"
                    ),
                    {"work_item_ids": work_item_ids},
                )
            ).all()
        return {UUID(str(row[0])): (str(row[1]), int(row[2])) for row in rows}
    finally:
        await engine.dispose()


def test_task3_replay_hardens_existing_0009_and_rejects_unfenced_legacy_runtime() -> None:
    with temporary_test_database_url(
        _base_database_url(),
        "gtm_task3_replay",
    ) as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        config = Config("alembic.ini")
        try:
            command.upgrade(config, "0009_recoverable_work_items")
            command.upgrade(config, "head")
            command.downgrade(config, "0008_research_approval_actions")
            command.upgrade(config, "head")
            command.downgrade(config, "0008_research_approval_actions")

            tenant_key, task_id = asyncio.run(_seed_0008_task(database_url))
            asyncio.run(_insert_legacy_work_item(database_url, tenant_key, task_id))
            with pytest.raises(DBAPIError, match="explicit resolution of legacy work items"):
                command.upgrade(config, "head")
            asyncio.run(_delete_legacy_work_items(database_url, tenant_key))

            asyncio.run(_insert_legacy_running_stage(database_url, tenant_key, task_id))
            with pytest.raises(DBAPIError, match="resolution of legacy stages"):
                command.upgrade(config, "head")
            asyncio.run(_delete_legacy_stages(database_url, tenant_key))

            command.upgrade(config, "head")
            command.check(config)
            triggers, constraints, permissions = asyncio.run(_inspect_0009_guards(database_url))
            assert len(triggers) == 5
            assert len(constraints) == 6
            assert permissions == (False, True, False)
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_0011_replays_fences_over_weak_historical_0010_functions() -> None:
    with temporary_test_database_url(
        _base_database_url(),
        "gtm_task3_weak_0010",
    ) as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        config = Config("alembic.ini")
        try:
            command.upgrade(config, "0010_task3_runtime_hardening")
            tenant_key, task_id = asyncio.run(_seed_0008_task(database_url))
            work_item_id, _stage_run_id, _worker_run_id = asyncio.run(
                _seed_live_runtime(
                    database_url,
                    tenant_key,
                    task_id,
                    include_stage_and_worker=True,
                )
            )
            asyncio.run(_install_weak_0010_functions(database_url))

            command.upgrade(config, "0011_task3_stamp_hardening")
            asyncio.run(
                _assert_0011_rejects_weak_fence_bypasses(
                    database_url,
                    tenant_key,
                    work_item_id,
                )
            )

            command.upgrade(config, "head")
            command.check(config)
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_0012_duplicate_dispatch_preflight_preserves_rows_for_manual_resolution() -> None:
    with temporary_test_database_url(
        _base_database_url(),
        "gtm_task3_duplicate_dispatch",
    ) as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        config = Config("alembic.ini")
        try:
            command.upgrade(config, "0011_task3_stamp_hardening")
            tenant_key, _aggregate_id = asyncio.run(
                _insert_duplicate_logical_dispatches(database_url)
            )

            with pytest.raises(
                DBAPIError,
                match="manual resolution of duplicate logical dispatches",
            ):
                command.upgrade(config, "0012_unique_runtime_dispatch")
            assert asyncio.run(_duplicate_state(database_url, tenant_key)) == (
                "0011_task3_stamp_hardening",
                2,
            )

            asyncio.run(_remove_one_duplicate(database_url, tenant_key))
            command.upgrade(config, "head")
            command.check(config)
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_forward_replay_repairs_stamped_0012_without_deleting_incompatible_rows() -> None:
    with temporary_test_database_url(
        _base_database_url(),
        "gtm_task3_stamped_0012",
    ) as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        config = Config("alembic.ini")
        try:
            command.upgrade(config, "0012_unique_runtime_dispatch")
            drift_tenant, drift_task_id = asyncio.run(_seed_0008_task(database_url))
            asyncio.run(
                _weaken_stamped_0012(
                    database_url,
                    drift_tenant,
                    drift_task_id,
                )
            )

            with pytest.raises(DBAPIError, match="research_task_retry_bounds"):
                command.upgrade(config, "head")
            assert asyncio.run(
                _read_drift_row(
                    database_url,
                    drift_tenant,
                    drift_task_id,
                )
            ) == ("0012_unique_runtime_dispatch", 3)

            asyncio.run(
                _repair_drift_row(
                    database_url,
                    drift_tenant,
                    drift_task_id,
                )
            )
            command.upgrade(config, "head")
            command.check(config)

            triggers, constraints, permissions, public_execute = asyncio.run(
                _inspect_forward_replay(database_url)
            )
            trigger_tables = {
                "research_work_items_transition_guard": "research_work_items",
                "task_stage_runs_transition_guard": "task_stage_runs",
                "outbox_events_transition_guard": "outbox_events",
                "research_worker_runs_transition_guard": "research_worker_runs",
                "research_tasks_transition_guard": "research_tasks",
            }
            assert set(triggers) == set(EXPECTED_TRIGGER_FUNCTIONS)
            for trigger_name, function_name in EXPECTED_TRIGGER_FUNCTIONS.items():
                assert triggers[trigger_name] == (
                    trigger_tables[trigger_name],
                    function_name,
                    "O",
                    True,
                    True,
                    True,
                    True,
                    False,
                    False,
                )
            assert set(constraints) == EXPECTED_RUNTIME_CONSTRAINTS
            assert all(validated for validated, _definition in constraints.values())
            assert all(
                "check (true)" not in definition.lower()
                for _validated, definition in constraints.values()
            )
            assert permissions == {
                table_name: (False, False, True, False)
                for table_name in (
                    "research_tasks",
                    "task_stage_runs",
                    "outbox_events",
                    "research_work_items",
                    "research_worker_runs",
                )
            }
            assert public_execute == set()

            guard_tenant, guard_task_id = asyncio.run(_seed_0008_task(database_url))
            work_item_id, stage_run_id, worker_run_id = asyncio.run(
                _seed_live_runtime(
                    database_url,
                    guard_tenant,
                    guard_task_id,
                    include_stage_and_worker=True,
                )
            )
            assert worker_run_id is not None
            asyncio.run(
                _assert_forward_replay_guards(
                    database_url,
                    guard_tenant,
                    guard_task_id,
                    work_item_id,
                    stage_run_id,
                    worker_run_id,
                )
            )

            new_deadline = datetime.now(UTC) + timedelta(hours=2)
            approval_tenant, approval_task_id = asyncio.run(
                _seed_0008_task(
                    database_url,
                    state="AWAITING_APPROVAL",
                    deadline_at=new_deadline - timedelta(hours=1),
                )
            )
            assert asyncio.run(
                _approve_through_repository(
                    database_url,
                    approval_tenant,
                    approval_task_id,
                    new_deadline,
                )
            ) == (TaskState.QUEUED, new_deadline, 2)
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_0014_replays_stage_result_hash_for_database_already_stamped_at_0013() -> None:
    with temporary_test_database_url(
        _base_database_url(),
        "gtm_task3_stamped_0013",
    ) as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        config = Config("alembic.ini")
        try:
            command.upgrade(config, "0013_task3_guard_replay")
            asyncio.run(_drop_stage_result_hash_constraint(database_url))
            assert asyncio.run(_stage_result_hash_constraint_state(database_url)) == (
                "0013_task3_guard_replay",
                None,
                None,
            )

            command.upgrade(config, "0014_stage_hash_replay")
            revision, validated, definition = asyncio.run(
                _stage_result_hash_constraint_state(database_url)
            )
            assert revision == "0014_stage_hash_replay"
            assert validated is True
            assert definition is not None
            assert "result_hash" in definition
            assert "[0-9a-f]{64}" in definition
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_0014_preserves_invalid_stage_hash_for_manual_resolution() -> None:
    with temporary_test_database_url(
        _base_database_url(),
        "gtm_task3_stamped_0013_invalid_hash",
    ) as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        config = Config("alembic.ini")
        try:
            command.upgrade(config, "0013_task3_guard_replay")
            asyncio.run(_drop_stage_result_hash_constraint(database_url))
            tenant_key, task_id = asyncio.run(_seed_0008_task(database_url))
            stage_run_id = asyncio.run(
                _insert_invalid_stage_result_hash(
                    database_url,
                    tenant_key,
                    task_id,
                )
            )

            with pytest.raises(
                DBAPIError,
                match="task_stage_result_hash_sha256",
            ):
                command.upgrade(config, "head")
            assert asyncio.run(_invalid_stage_result_hash_state(database_url, stage_run_id)) == (
                "0013_task3_guard_replay",
                "not-a-sha256",
            )
            assert asyncio.run(_stage_result_hash_constraint_state(database_url)) == (
                "0013_task3_guard_replay",
                None,
                None,
            )

            asyncio.run(_delete_stage_run(database_url, stage_run_id))
            command.upgrade(config, "head")
            command.check(config)
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_0015_restores_missing_logical_dispatch_index_after_duplicate_preflight() -> None:
    with temporary_test_database_url(
        _base_database_url(),
        "gtm_task3_0015_dispatch_index",
    ) as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        config = Config("alembic.ini")
        try:
            command.upgrade(config, "0014_stage_hash_replay")
            asyncio.run(_drop_logical_dispatch_index(database_url))
            tenant_key, _aggregate_id = asyncio.run(
                _insert_duplicate_logical_dispatches(database_url)
            )
            assert asyncio.run(_logical_dispatch_index_state(database_url)) == (
                "0014_stage_hash_replay",
                None,
                None,
                None,
            )

            with pytest.raises(
                DBAPIError,
                match="manual resolution of duplicate logical dispatches",
            ):
                command.upgrade(config, "head")
            assert asyncio.run(_duplicate_state(database_url, tenant_key)) == (
                "0014_stage_hash_replay",
                2,
            )
            assert asyncio.run(_logical_dispatch_index_state(database_url)) == (
                "0014_stage_hash_replay",
                None,
                None,
                None,
            )

            asyncio.run(_remove_one_duplicate(database_url, tenant_key))
            command.upgrade(config, "head")
            command.check(config)
            revision, unique, predicate, definition = asyncio.run(
                _logical_dispatch_index_state(database_url)
            )
            assert revision == _current_migration_head()
            assert unique is True
            assert predicate is not None
            assert "task.stage.dispatch" in predicate
            assert "research.work_item.dispatch" in predicate
            assert definition is not None
            assert "(tenant_key, aggregate_type, aggregate_id, event_type)" in definition
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_0015_replays_hash_and_global_id_guards_without_mutating_bad_rows() -> None:
    with temporary_test_database_url(
        _base_database_url(),
        "gtm_task3_0015_integrity_guards",
    ) as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        config = Config("alembic.ini")
        try:
            command.upgrade(config, "0014_stage_hash_replay")
            asyncio.run(_drop_0015_integrity_constraints(database_url))
            drift = asyncio.run(_seed_0015_integrity_drift(database_url))

            with pytest.raises(
                DBAPIError,
                match="manual resolution of invalid work-item SHA-256 hashes",
            ):
                command.upgrade(config, "head")
            assert asyncio.run(_integrity_drift_state(database_url, drift)) == (
                "0014_stage_hash_replay",
                2,
                2,
                1,
                1,
            )

            asyncio.run(_remove_invalid_hash_rows(database_url, drift))
            with pytest.raises(
                DBAPIError,
                match="manual resolution of duplicate opaque runtime IDs",
            ):
                command.upgrade(config, "head")
            assert asyncio.run(_integrity_drift_state(database_url, drift)) == (
                "0014_stage_hash_replay",
                2,
                2,
                0,
                0,
            )

            asyncio.run(_remove_duplicate_opaque_rows(database_url, drift))
            command.upgrade(config, "head")
            command.check(config)
            checks, uniques = asyncio.run(_inspect_0015_integrity_objects(database_url))
            assert set(checks) == {
                "ck_research_work_items_research_work_item_payload_hash_sha256",
                "ck_research_work_items_research_work_item_result_hash_sha256",
            }
            assert all(
                kind == "c" and validated and "[0-9a-f]{64}" in definition
                for kind, validated, definition in checks.values()
            ), checks
            assert set(uniques) == {
                "uq_research_work_items_global_id",
                "uq_task_stage_runs_global_id",
            }
            assert all(
                kind == "u" and validated for kind, validated, _definition in uniques.values()
            )
            assert "UNIQUE (work_item_id)" in uniques["uq_research_work_items_global_id"][2]
            assert "UNIQUE (stage_run_id)" in uniques["uq_task_stage_runs_global_id"][2]
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_0015_defers_work_item_worker_pair_consistency_until_commit() -> None:
    with temporary_test_database_url(
        _base_database_url(),
        "gtm_task3_0015_worker_pair",
    ) as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        config = Config("alembic.ini")
        try:
            command.upgrade(config, "0014_stage_hash_replay")
            drift_tenant, drift_task = asyncio.run(_seed_0008_task(database_url))
            drift_work_item, _stage_run, drift_worker_run = asyncio.run(
                _seed_live_runtime(
                    database_url,
                    drift_tenant,
                    drift_task,
                    include_stage_and_worker=True,
                )
            )
            assert drift_worker_run is not None
            asyncio.run(
                _make_inconsistent_terminal_pair(
                    database_url,
                    drift_tenant,
                    drift_work_item,
                )
            )

            with pytest.raises(
                DBAPIError,
                match="manual resolution of inconsistent work-item worker pairs",
            ):
                command.upgrade(config, "head")
            assert asyncio.run(_pair_state(database_url, drift_work_item)) == (
                "0014_stage_hash_replay",
                "failed_final",
                "running",
            )

            asyncio.run(
                _repair_inconsistent_terminal_pair(
                    database_url,
                    drift_work_item,
                )
            )
            command.upgrade(config, "head")
            command.check(config)

            triggers, public_execute = asyncio.run(_inspect_pair_constraint_guards(database_url))
            assert set(triggers) == {
                "research_work_items_worker_pair_guard",
                "research_worker_runs_work_item_pair_guard",
            }
            assert all(
                deferrable and initially_deferred and "DEFERRABLE INITIALLY DEFERRED" in definition
                for deferrable, initially_deferred, definition in triggers.values()
            )
            assert public_execute == set()

            for split_side in ("work_item", "worker_run"):
                tenant_key, task_id = asyncio.run(_seed_0008_task(database_url))
                work_item_id, _stage_run_id, worker_run_id = asyncio.run(
                    _seed_live_runtime(
                        database_url,
                        tenant_key,
                        task_id,
                        include_stage_and_worker=True,
                    )
                )
                assert worker_run_id is not None
                asyncio.run(
                    _assert_split_pair_rejected(
                        database_url,
                        tenant_key,
                        work_item_id,
                        split_side=split_side,
                    )
                )
                assert asyncio.run(_pair_state(database_url, work_item_id)) == (
                    _current_migration_head(),
                    "running",
                    "running",
                )

            for work_state, worker_status, result_hash in (
                ("succeeded", "succeeded", "7" * 64),
                ("failed_retryable", "failed", None),
                ("failed_final", "failed", None),
                ("skipped_cancelled", "cancelled", None),
            ):
                tenant_key, task_id = asyncio.run(_seed_0008_task(database_url))
                work_item_id, _stage_run_id, worker_run_id = asyncio.run(
                    _seed_live_runtime(
                        database_url,
                        tenant_key,
                        task_id,
                        include_stage_and_worker=True,
                    )
                )
                assert worker_run_id is not None
                asyncio.run(
                    _terminalize_pair_as_app(
                        database_url,
                        tenant_key,
                        work_item_id,
                        work_state=work_state,
                        worker_status=worker_status,
                        result_hash=result_hash,
                    )
                )
                assert asyncio.run(_pair_state(database_url, work_item_id)) == (
                    _current_migration_head(),
                    work_state,
                    worker_status,
                )

            pending_tenant, pending_task = asyncio.run(_seed_0008_task(database_url))
            direct_final = asyncio.run(
                _seed_pending_item(
                    database_url,
                    pending_tenant,
                    pending_task,
                )
            )
            direct_cancel = asyncio.run(
                _seed_pending_item(
                    database_url,
                    pending_tenant,
                    pending_task,
                )
            )
            asyncio.run(
                _terminalize_pending_without_worker(
                    database_url,
                    pending_tenant,
                    direct_final,
                    state="failed_final",
                )
            )
            asyncio.run(
                _terminalize_pending_without_worker(
                    database_url,
                    pending_tenant,
                    direct_cancel,
                    state="skipped_cancelled",
                )
            )
            assert asyncio.run(
                _pending_terminal_state(
                    database_url,
                    [direct_final, direct_cancel],
                )
            ) == {
                direct_final: ("failed_final", 0),
                direct_cancel: ("skipped_cancelled", 0),
            }
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_0015_preflight_rejects_running_worker_from_prior_attempt() -> None:
    with temporary_test_database_url(
        _base_database_url(),
        "gtm_task3_0015_prior_running_preflight",
    ) as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        config = Config("alembic.ini")
        try:
            command.upgrade(config, "0014_stage_hash_replay")
            tenant_key, task_id = asyncio.run(_seed_0008_task(database_url))
            work_item_id, _stage_run_id, worker_run_id = asyncio.run(
                _seed_live_runtime(
                    database_url,
                    tenant_key,
                    task_id,
                    include_stage_and_worker=True,
                )
            )
            assert worker_run_id is not None
            asyncio.run(
                _advance_retry_pair_as_app(
                    database_url,
                    tenant_key,
                    task_id,
                    work_item_id,
                    close_prior_worker=False,
                )
            )

            with pytest.raises(
                DBAPIError,
                match="manual resolution of inconsistent work-item worker pairs",
            ):
                command.upgrade(config, "head")
            assert asyncio.run(_work_worker_attempt_state(database_url, work_item_id)) == (
                "0014_stage_hash_replay",
                "running",
                2,
                ((1, "running"), (2, "running")),
            )

            asyncio.run(_repair_prior_running_worker(database_url, work_item_id))
            command.upgrade(config, "head")
            assert asyncio.run(_work_worker_attempt_state(database_url, work_item_id)) == (
                _current_migration_head(),
                "running",
                2,
                ((1, "failed"), (2, "running")),
            )
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_0015_rejects_attempt_advance_while_prior_worker_is_running() -> None:
    with temporary_test_database_url(
        _base_database_url(),
        "gtm_task3_0015_prior_running_commit",
    ) as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        config = Config("alembic.ini")
        try:
            command.upgrade(config, "head")
            tenant_key, task_id = asyncio.run(_seed_0008_task(database_url))
            work_item_id, _stage_run_id, worker_run_id = asyncio.run(
                _seed_live_runtime(
                    database_url,
                    tenant_key,
                    task_id,
                    include_stage_and_worker=True,
                )
            )
            assert worker_run_id is not None

            with pytest.raises(
                DBAPIError,
                match="work item and worker run attempt are inconsistent",
            ):
                asyncio.run(
                    _advance_retry_pair_as_app(
                        database_url,
                        tenant_key,
                        task_id,
                        work_item_id,
                        close_prior_worker=False,
                    )
                )
            assert asyncio.run(_work_worker_attempt_state(database_url, work_item_id)) == (
                _current_migration_head(),
                "running",
                1,
                ((1, "running"),),
            )
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_0015_allows_repository_reclaim_after_expired_worker_is_closed() -> None:
    with temporary_test_database_url(
        _base_database_url(),
        "gtm_task3_0015_expired_reclaim",
    ) as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        config = Config("alembic.ini")
        try:
            command.upgrade(config, "head")
            tenant_key, task_id = asyncio.run(_seed_0008_task(database_url))
            work_item_id = asyncio.run(
                _seed_expired_running_pair(
                    database_url,
                    tenant_key,
                    task_id,
                )
            )

            status, attempt = asyncio.run(
                _claim_expired_pair_through_repository(
                    database_url,
                    work_item_id,
                )
            )
            assert (status, attempt) == (WorkItemClaimStatus.ACQUIRED, 2)
            assert asyncio.run(_work_worker_attempt_state(database_url, work_item_id)) == (
                _current_migration_head(),
                "running",
                2,
                ((1, "failed"), (2, "running")),
            )
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_0015_replays_database_clock_fences_for_outbox_claim_and_completion() -> None:
    with temporary_test_database_url(
        _base_database_url(),
        "gtm_task3_0015_outbox_clock",
    ) as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        config = Config("alembic.ini")
        try:
            command.upgrade(config, "0014_stage_hash_replay")
            command.upgrade(config, "head")
            tenant_key, _task_id = asyncio.run(_seed_0008_task(database_url))

            stale_claim = asyncio.run(_seed_clock_guard_outbox(database_url, tenant_key))
            with pytest.raises(
                DBAPIError,
                match="outbox claim requires a live database-time lease",
            ):
                asyncio.run(
                    _claim_clock_guard_outbox_as_app(
                        database_url,
                        stale_claim,
                        lease_seconds=-1,
                    )
                )
            assert asyncio.run(_clock_guard_outbox_state(database_url, stale_claim)) == (
                0,
                False,
                False,
                None,
            )

            for outcome in ("published", "failed"):
                expired_completion = asyncio.run(_seed_clock_guard_outbox(database_url, tenant_key))
                asyncio.run(
                    _claim_clock_guard_outbox_as_app(
                        database_url,
                        expired_completion,
                        lease_seconds=300,
                    )
                )
                asyncio.run(
                    _expire_clock_guard_outbox_as_owner(
                        database_url,
                        expired_completion,
                    )
                )
                with pytest.raises(
                    DBAPIError,
                    match=("outbox completion requires a live database-time lease"),
                ):
                    asyncio.run(
                        _complete_clock_guard_outbox_as_app(
                            database_url,
                            expired_completion,
                            outcome=outcome,
                        )
                    )
                assert asyncio.run(
                    _clock_guard_outbox_state(
                        database_url,
                        expired_completion,
                    )
                ) == (0, False, True, None)

                live_completion = asyncio.run(_seed_clock_guard_outbox(database_url, tenant_key))
                asyncio.run(
                    _claim_clock_guard_outbox_as_app(
                        database_url,
                        live_completion,
                        lease_seconds=300,
                    )
                )
                asyncio.run(
                    _complete_clock_guard_outbox_as_app(
                        database_url,
                        live_completion,
                        outcome=outcome,
                    )
                )
                expected = (
                    (1, True, False, None)
                    if outcome == "published"
                    else (1, False, False, "EXPECTED_RETRY")
                )
                assert (
                    asyncio.run(
                        _clock_guard_outbox_state(
                            database_url,
                            live_completion,
                        )
                    )
                    == expected
                )
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_0015_canonicalizes_exact_runtime_acl_and_removes_grant_options() -> None:
    with temporary_test_database_url(
        _base_database_url(),
        "gtm_task3_0015_exact_acl",
    ) as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        config = Config("alembic.ini")
        try:
            command.upgrade(config, "0014_stage_hash_replay")
            asyncio.run(_install_runtime_acl_drift(database_url))
            command.upgrade(config, "head")
            command.check(config)

            table_acl, column_acl, effective = asyncio.run(_inspect_exact_runtime_acl(database_url))
            assert table_acl == {
                table_name: {
                    ("SELECT", False),
                    ("INSERT", False),
                }
                for table_name in EXPECTED_RUNTIME_UPDATE_COLUMNS
            }
            assert column_acl == {
                table_name: {(column_name, "UPDATE", False) for column_name in update_columns}
                for table_name, update_columns in EXPECTED_RUNTIME_UPDATE_COLUMNS.items()
            }
            assert effective == {
                table_name: (
                    True,
                    True,
                    False,
                    False,
                    False,
                    False,
                    False,
                )
                for table_name in EXPECTED_RUNTIME_UPDATE_COLUMNS
            }
            asyncio.run(_assert_app_role_cannot_truncate_outbox(database_url))

            new_deadline = datetime.now(UTC) + timedelta(hours=2)
            tenant_key, task_id = asyncio.run(
                _seed_0008_task(
                    database_url,
                    state="AWAITING_APPROVAL",
                    deadline_at=new_deadline - timedelta(hours=1),
                )
            )
            assert asyncio.run(
                _approve_through_repository(
                    database_url,
                    tenant_key,
                    task_id,
                    new_deadline,
                )
            ) == (TaskState.QUEUED, new_deadline, 2)
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous
