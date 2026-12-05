import asyncio
import os
import re
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import inspect, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import create_async_engine

from app.db.session import require_test_database_url

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)
EXPECTED_TABLES = {
    "sources",
    "source_revisions",
    "source_sync_state",
    "acl_check_runs",
    "acl_check_entries",
    "chunks",
}


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


@pytest.fixture(scope="module", autouse=True)
def migration_environment() -> Iterator[None]:
    from tests.integration.database_utils import temporary_test_database_url

    with temporary_test_database_url(LOCAL_TEST_DATABASE_URL, "kq_schema") as database_url:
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


async def _schema_snapshot() -> dict[str, Any]:
    engine = create_async_engine(_test_database_url())
    try:
        async with engine.connect() as connection:
            def inspect_schema(sync_connection: Any) -> dict[str, Any]:
                inspector = inspect(sync_connection)
                tables = set(inspector.get_table_names())
                present = EXPECTED_TABLES & tables
                return {
                    "tables": tables,
                    "columns": {
                        table: {
                            column["name"]: column
                            for column in inspector.get_columns(table)
                        }
                        for table in present
                    },
                    "checks": {
                        table: inspector.get_check_constraints(table)
                        for table in present
                    },
                    "foreign_keys": {
                        table: inspector.get_foreign_keys(table)
                        for table in present
                    },
                    "uniques": {
                        table: inspector.get_unique_constraints(table)
                        for table in present
                    },
                    "indexes": {
                        table: inspector.get_indexes(table) for table in present
                    },
                }

            snapshot = await connection.run_sync(inspect_schema)
            snapshot["vector_version"] = await connection.scalar(
                text("SELECT extversion FROM pg_extension WHERE extname = 'vector'")
            )
            index_rows = await connection.execute(
                text(
                    "SELECT tablename, indexname, indexdef FROM pg_indexes "
                    "WHERE schemaname = current_schema()"
                )
            )
            snapshot["index_definitions"] = index_rows.tuples().all()
            trigger_rows = await connection.execute(
                text(
                    "SELECT event_object_table, trigger_name "
                    "FROM information_schema.triggers "
                    "WHERE trigger_schema = current_schema()"
                )
            )
            snapshot["triggers"] = set(trigger_rows.tuples().all())
            return snapshot
    finally:
        await engine.dispose()


def _column_sets(constraints: list[dict[str, Any]]) -> set[tuple[str, ...]]:
    return {
        tuple(constraint["column_names"])
        for constraint in constraints
        if constraint.get("column_names")
    }


def test_knowledge_qa_schema_has_revision_sync_and_acl_snapshot_tables() -> None:
    schema = asyncio.run(_schema_snapshot())

    assert EXPECTED_TABLES <= schema["tables"]
    assert {"modified_at", "revision_fingerprint", "status"} <= schema["columns"][
        "source_revisions"
    ].keys()
    assert {
        "source_id",
        "current_source_revision_id",
        "sync_status",
        "revision_cursor",
        "last_attempt_at",
        "last_succeeded_at",
        "next_retry_at",
        "last_error_code",
        "row_version",
    } <= schema["columns"]["source_sync_state"].keys()
    assert {
        "acl_check_run_id",
        "user_id",
        "credential_id",
        "acl_epoch",
        "status",
        "fingerprint",
        "started_at",
        "completed_at",
        "safe_error_code",
    } <= schema["columns"]["acl_check_runs"].keys()
    assert {
        "acl_check_run_id",
        "resource_id",
        "permission",
        "allowed",
        "decision_code",
        "safe_error_code",
        "checked_at",
    } <= schema["columns"]["acl_check_entries"].keys()

    assert ("tenant_key", "acl_check_run_id", "resource_id") in _column_sets(
        schema["uniques"]["acl_check_entries"]
    )
    assert ("tenant_key", "source_id") in {
        tuple(foreign_key["constrained_columns"])
        for foreign_key in schema["foreign_keys"]["source_sync_state"]
    }
    assert ("tenant_key", "acl_check_run_id") in {
        tuple(foreign_key["constrained_columns"])
        for foreign_key in schema["foreign_keys"]["acl_check_entries"]
    }
    assert ("tenant_key", "resource_id") in {
        tuple(foreign_key["constrained_columns"])
        for foreign_key in schema["foreign_keys"]["acl_check_entries"]
    }
    assert ("tenant_key", "connector_name", "external_id") in _column_sets(
        schema["uniques"]["sources"]
    )
    assert ("tenant_key", "source_id", "revision_fingerprint") in _column_sets(
        schema["uniques"]["source_revisions"]
    )
    assert schema["columns"]["acl_check_runs"]["fingerprint"]["nullable"] is True

    resource_fk = next(
        foreign_key
        for foreign_key in schema["foreign_keys"]["acl_check_entries"]
        if tuple(foreign_key["constrained_columns"]) == ("tenant_key", "resource_id")
    )
    assert resource_fk["options"].get("ondelete") in {"RESTRICT", "NO ACTION", None}


def test_chunk_schema_has_citable_status_and_weighted_generated_fts() -> None:
    schema = asyncio.run(_schema_snapshot())
    chunk_columns = schema["columns"]["chunks"]

    assert {
        "status",
        "heading",
        "spans",
        "title_lexemes",
        "body_lexemes",
        "untrusted_content",
        "fts_document",
    } <= chunk_columns.keys()
    computed = chunk_columns["fts_document"].get("computed")
    assert computed is not None
    expression = str(computed["sqltext"]).lower()
    assert computed["persisted"] is True
    assert "setweight" in expression
    assert "title_lexemes" in expression
    assert "body_lexemes" in expression

    chunk_check_sql = " ".join(
        check["sqltext"] for check in schema["checks"]["chunks"]
    ).lower()
    for required in ("active", "stale", "deleted", "forbidden", "untrusted_content"):
        assert required in chunk_check_sql

    chunk_indexes = {
        index_name: index_def
        for table_name, index_name, index_def in schema["index_definitions"]
        if table_name == "chunks"
    }
    assert "ix_chunks_fts_document" in chunk_indexes
    assert "using gin" in chunk_indexes["ix_chunks_fts_document"].lower()
    assert "ix_chunks_tenant_status_revision" in chunk_indexes
    assert ("source_revisions", "source_revisions_immutable_evidence") in schema[
        "triggers"
    ]
    assert ("chunks", "chunks_immutable_evidence") in schema["triggers"]
    assert ("sources", "sources_stable_identity") in schema["triggers"]
    assert ("acl_check_runs", "acl_check_runs_snapshot_lifecycle") in schema[
        "triggers"
    ]
    assert ("acl_check_entries", "acl_check_entries_append_only") in schema[
        "triggers"
    ]


def test_knowledge_qa_schema_keeps_pgvector_exact_without_ann_indexes() -> None:
    schema = asyncio.run(_schema_snapshot())

    assert schema["vector_version"] is not None
    assert tuple(int(part) for part in schema["vector_version"].split(".")[:2]) >= (0, 8)
    ann_indexes = [
        index_def
        for _, _, index_def in schema["index_definitions"]
        if re.search(r"\b(?:hnsw|ivfflat)\b", index_def, flags=re.IGNORECASE)
    ]
    assert ann_indexes == []


def test_sync_and_acl_checks_are_tenant_scoped_and_fail_closed() -> None:
    schema = asyncio.run(_schema_snapshot())

    sync_checks = " ".join(
        check["sqltext"] for check in schema["checks"]["source_sync_state"]
    ).lower()
    run_checks = " ".join(
        check["sqltext"] for check in schema["checks"]["acl_check_runs"]
    ).lower()
    entry_checks = " ".join(
        check["sqltext"] for check in schema["checks"]["acl_check_entries"]
    ).lower()

    for required in ("pending", "running", "succeeded", "retryable_failed", "blocked"):
        assert required in sync_checks
    for required in ("running", "succeeded", "failed", "completed_at"):
        assert required in run_checks
    assert "permission" in entry_checks
    assert "view" in entry_checks
    assert "next_retry_at" in sync_checks
    assert "fingerprint" in run_checks
    assert "safe_error_code" in entry_checks


async def _seed_head_evidence() -> dict[str, UUID | str]:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"kq-invariant-{uuid4()}"
    principal_id = uuid4()
    resource_id = uuid4()
    second_resource_id = uuid4()
    source_id = uuid4()
    source_revision_id = uuid4()
    chunk_id = uuid4()
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO tenants (tenant_key, display_name) "
                    "VALUES (:tenant_key, 'Knowledge QA invariant')"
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
                    "external_key": f"user-{principal_id}",
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO resources "
                    "(tenant_key, resource_id, connector_name, external_id, "
                    "resource_type, status) VALUES "
                    "(:tenant_key, :resource_id, 'feishu_docx', :external_id, "
                    "'document', 'active')"
                ),
                {
                    "tenant_key": tenant_key,
                    "resource_id": second_resource_id,
                    "external_id": f"doc-{second_resource_id}",
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO resources "
                    "(tenant_key, resource_id, connector_name, external_id, "
                    "resource_type, status) VALUES "
                    "(:tenant_key, :resource_id, 'feishu_docx', :external_id, "
                    "'document', 'active')"
                ),
                {
                    "tenant_key": tenant_key,
                    "resource_id": resource_id,
                    "external_id": f"doc-{resource_id}",
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO sources "
                    "(tenant_key, source_id, connector_name, external_id, "
                    "source_locator, source_tier, resource_id, status) VALUES "
                    "(:tenant_key, :source_id, 'feishu_docx', :external_id, "
                    "'docx://doc-1', 'T1', :resource_id, 'active')"
                ),
                {
                    "tenant_key": tenant_key,
                    "source_id": source_id,
                    "external_id": f"doc-{source_id}",
                    "resource_id": resource_id,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO source_revisions "
                    "(tenant_key, source_revision_id, source_id, revision_fingerprint, "
                    "source_hash, native_revision, modified_at, captured_at, status, "
                    "media_type) VALUES (:tenant_key, :revision_id, :source_id, "
                    ":fingerprint, :source_hash, 'rev-1', :captured_at, :captured_at, "
                    "'active', 'text/plain')"
                ),
                {
                    "tenant_key": tenant_key,
                    "revision_id": source_revision_id,
                    "source_id": source_id,
                    "fingerprint": "1" * 64,
                    "source_hash": "2" * 64,
                    "captured_at": datetime(2026, 7, 30, tzinfo=UTC),
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO chunks "
                    "(tenant_key, chunk_id, source_revision_id, status, locator, "
                    "heading, spans, locator_hash, content_hash, content_text, "
                    "title_lexemes, body_lexemes, untrusted_content) VALUES "
                    "(:tenant_key, :chunk_id, :revision_id, 'active', "
                    "'{\"block_id\": \"block-1\"}'::jsonb, 'Heading', "
                    "'[{\"span_kind\": \"docx\", \"document_id\": \"doc-1\", "
                    "\"block_id\": \"block-1\", \"char_start\": 0, "
                    "\"char_end\": 12}]'::jsonb, :locator_hash, :content_hash, "
                    "'Grounded text', 'grounded', 'grounded text', true)"
                ),
                {
                    "tenant_key": tenant_key,
                    "chunk_id": chunk_id,
                    "revision_id": source_revision_id,
                    "locator_hash": "3" * 64,
                    "content_hash": "4" * 64,
                },
            )
        return {
            "tenant_key": tenant_key,
            "principal_id": principal_id,
            "resource_id": resource_id,
            "second_resource_id": second_resource_id,
            "source_id": source_id,
            "source_revision_id": source_revision_id,
            "chunk_id": chunk_id,
        }
    finally:
        await engine.dispose()


async def _execute_rejected(sql: str, parameters: dict[str, object]) -> None:
    engine = create_async_engine(_test_database_url())
    try:
        with pytest.raises(DBAPIError):
            async with engine.begin() as connection:
                await connection.execute(text(sql), parameters)
    finally:
        await engine.dispose()


def test_active_chunks_sync_and_acl_state_machines_reject_incomplete_rows() -> None:
    seeded = asyncio.run(_seed_head_evidence())
    common = {
        "tenant_key": seeded["tenant_key"],
        "source_id": seeded["source_id"],
        "revision_id": seeded["source_revision_id"],
        "principal_id": seeded["principal_id"],
        "resource_id": seeded["resource_id"],
    }

    asyncio.run(
        _execute_rejected(
            "INSERT INTO chunks "
            "(tenant_key, source_revision_id, status, locator, spans, locator_hash, "
            "content_hash, content_text, title_lexemes, body_lexemes, untrusted_content) "
            "VALUES (:tenant_key, :revision_id, 'active', '{}'::jsonb, '[]'::jsonb, "
            ":locator_hash, :content_hash, 'text', '', 'text', true)",
            {
                **common,
                "locator_hash": "5" * 64,
                "content_hash": "6" * 64,
            },
        )
    )
    asyncio.run(
        _execute_rejected(
            "INSERT INTO source_sync_state "
            "(tenant_key, source_id, sync_status, revision_cursor) VALUES "
            "(:tenant_key, :source_id, 'pending', '[]'::jsonb)",
            common,
        )
    )
    asyncio.run(
        _execute_rejected(
            "INSERT INTO source_sync_state "
            "(tenant_key, source_id, sync_status, next_retry_at, last_error_code) "
            "VALUES (:tenant_key, :source_id, 'retryable_failed', now() + interval "
            "'1 minute', 'SOURCE_UNAVAILABLE')",
            common,
        )
    )
    asyncio.run(
        _execute_rejected(
            "INSERT INTO source_sync_state "
            "(tenant_key, source_id, sync_status, last_error_code) VALUES "
            "(:tenant_key, :source_id, 'retryable_failed', 'SOURCE_UNAVAILABLE')",
            common,
        )
    )
    asyncio.run(
        _execute_rejected(
            "INSERT INTO acl_check_runs "
            "(tenant_key, user_id, acl_epoch, status, completed_at) VALUES "
            "(:tenant_key, :principal_id, 3, 'succeeded', now())",
            common,
        )
    )

    async def exercise_acl_error_entry() -> None:
        engine = create_async_engine(_test_database_url())
        try:
            async with engine.begin() as connection:
                run_id = await connection.scalar(
                    text(
                        "INSERT INTO acl_check_runs "
                        "(tenant_key, user_id, credential_id, acl_epoch, status) "
                        "VALUES (:tenant_key, :principal_id, :credential_id, 3, "
                        "'running') RETURNING acl_check_run_id"
                    ),
                    {**common, "credential_id": uuid4()},
                )
            await _execute_rejected(
                "INSERT INTO acl_check_entries "
                "(tenant_key, acl_check_run_id, resource_id, allowed, decision_code) "
                "VALUES (:tenant_key, :run_id, :resource_id, false, 'error')",
                {**common, "run_id": run_id},
            )
        finally:
            await engine.dispose()

    asyncio.run(exercise_acl_error_entry())


def test_evidence_lineage_is_immutable_but_allows_stale_and_embedding_fill() -> None:
    seeded = asyncio.run(_seed_head_evidence())
    common = {
        "tenant_key": seeded["tenant_key"],
        "revision_id": seeded["source_revision_id"],
        "chunk_id": seeded["chunk_id"],
        "resource_id": seeded["resource_id"],
        "second_resource_id": seeded["second_resource_id"],
    }
    asyncio.run(
        _execute_rejected(
            "UPDATE source_revisions SET source_hash = :source_hash "
            "WHERE tenant_key = :tenant_key AND source_revision_id = :revision_id",
            {**common, "source_hash": "8" * 64},
        )
    )
    asyncio.run(
        _execute_rejected(
            "UPDATE sources SET resource_id = :second_resource_id "
            "WHERE tenant_key = :tenant_key AND resource_id = :resource_id",
            common,
        )
    )
    asyncio.run(
        _execute_rejected(
            "UPDATE chunks SET locator = '{\"block_id\": \"tampered\"}'::jsonb "
            "WHERE tenant_key = :tenant_key AND chunk_id = :chunk_id",
            common,
        )
    )
    asyncio.run(
        _execute_rejected(
            "DELETE FROM chunks "
            "WHERE tenant_key = :tenant_key AND chunk_id = :chunk_id",
            common,
        )
    )

    async def exercise_legal_transitions() -> None:
        engine = create_async_engine(_test_database_url())
        try:
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE source_revisions SET status = 'stale' "
                        "WHERE tenant_key = :tenant_key "
                        "AND source_revision_id = :revision_id"
                    ),
                    common,
                )
                await connection.execute(
                    text(
                        "UPDATE chunks SET embedding = '[0.1,0.2]'::vector, "
                        "embedding_model = 'fixture-2d', embedding_dimensions = 2 "
                        "WHERE tenant_key = :tenant_key AND chunk_id = :chunk_id"
                    ),
                    common,
                )
            await _execute_rejected(
                "UPDATE source_revisions SET status = 'active' "
                "WHERE tenant_key = :tenant_key AND source_revision_id = :revision_id",
                common,
            )
            await _execute_rejected(
                "UPDATE chunks SET embedding = '[0.2,0.3]'::vector "
                "WHERE tenant_key = :tenant_key AND chunk_id = :chunk_id",
                common,
            )
        finally:
            await engine.dispose()

    asyncio.run(exercise_legal_transitions())


def test_acl_snapshot_lifecycle_binds_fingerprint_and_is_append_only() -> None:
    from app.retrieval.contracts import access_snapshot_fingerprint

    seeded = asyncio.run(_seed_head_evidence())
    resource_id = seeded["resource_id"]
    assert isinstance(resource_id, UUID)
    run_id = uuid4()
    credential_id = uuid4()
    common = {
        "tenant_key": seeded["tenant_key"],
        "principal_id": seeded["principal_id"],
        "resource_id": seeded["resource_id"],
        "second_resource_id": seeded["second_resource_id"],
        "run_id": run_id,
        "credential_id": credential_id,
    }

    async def create_running_snapshot() -> None:
        engine = create_async_engine(_test_database_url())
        try:
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "INSERT INTO acl_check_runs "
                        "(tenant_key, acl_check_run_id, user_id, credential_id, "
                        "acl_epoch, status) VALUES (:tenant_key, :run_id, "
                        ":principal_id, :credential_id, 5, 'running')"
                    ),
                    common,
                )
                await connection.execute(
                    text(
                        "INSERT INTO acl_check_entries "
                        "(tenant_key, acl_check_run_id, resource_id, allowed, "
                        "decision_code) VALUES (:tenant_key, :run_id, :resource_id, "
                        "true, 'allowed')"
                    ),
                    common,
                )
        finally:
            await engine.dispose()

    asyncio.run(create_running_snapshot())
    asyncio.run(
        _execute_rejected(
            "UPDATE acl_check_runs SET status = 'succeeded', fingerprint = :fingerprint, "
            "completed_at = now() WHERE tenant_key = :tenant_key "
            "AND acl_check_run_id = :run_id",
            {**common, "fingerprint": "7" * 64},
        )
    )

    async def complete_snapshot() -> None:
        engine = create_async_engine(_test_database_url())
        try:
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE acl_check_runs SET status = 'succeeded', "
                        "fingerprint = :fingerprint, completed_at = now() "
                        "WHERE tenant_key = :tenant_key "
                        "AND acl_check_run_id = :run_id"
                    ),
                    {
                        **common,
                        "fingerprint": access_snapshot_fingerprint((resource_id,)),
                    },
                )
        finally:
            await engine.dispose()

    asyncio.run(complete_snapshot())
    asyncio.run(
        _execute_rejected(
            "INSERT INTO acl_check_entries "
            "(tenant_key, acl_check_run_id, resource_id, allowed, decision_code) "
            "VALUES (:tenant_key, :run_id, :second_resource_id, true, 'allowed')",
            common,
        )
    )
    asyncio.run(
        _execute_rejected(
            "UPDATE acl_check_entries SET allowed = false, decision_code = 'denied' "
            "WHERE tenant_key = :tenant_key AND acl_check_run_id = :run_id",
            common,
        )
    )
    asyncio.run(
        _execute_rejected(
            "DELETE FROM acl_check_entries WHERE tenant_key = :tenant_key "
            "AND acl_check_run_id = :run_id",
            common,
        )
    )
    asyncio.run(
        _execute_rejected(
            "UPDATE acl_check_runs SET completed_at = now() + interval '1 second' "
            "WHERE tenant_key = :tenant_key AND acl_check_run_id = :run_id",
            common,
        )
    )

    missing_credential_run_id = uuid4()

    async def create_missing_credential_run() -> None:
        engine = create_async_engine(_test_database_url())
        try:
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "INSERT INTO acl_check_runs "
                        "(tenant_key, acl_check_run_id, user_id, acl_epoch, status) "
                        "VALUES (:tenant_key, :missing_run_id, :principal_id, 5, "
                        "'running')"
                    ),
                    {**common, "missing_run_id": missing_credential_run_id},
                )
        finally:
            await engine.dispose()

    asyncio.run(create_missing_credential_run())
    asyncio.run(
        _execute_rejected(
            "UPDATE acl_check_runs SET status = 'succeeded', fingerprint = :fingerprint, "
            "completed_at = now() WHERE tenant_key = :tenant_key "
            "AND acl_check_run_id = :missing_run_id",
            {
                **common,
                "missing_run_id": missing_credential_run_id,
                "fingerprint": access_snapshot_fingerprint(()),
            },
        )
    )


def test_application_role_can_read_and_write_new_knowledge_qa_tables() -> None:
    seeded = asyncio.run(_seed_head_evidence())

    async def exercise_role() -> None:
        engine = create_async_engine(_test_database_url())
        try:
            async with engine.begin() as connection:
                assert await connection.scalar(
                    text(
                        "SELECT has_table_privilege("
                        "'gtm_agent_app', 'acl_check_entries', 'DELETE')"
                    )
                ) is False
                await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
                for table_name in (
                    "source_sync_state",
                    "acl_check_runs",
                    "acl_check_entries",
                ):
                    await connection.execute(text(f"SELECT 1 FROM {table_name} LIMIT 1"))
                await connection.execute(
                    text(
                        "INSERT INTO source_sync_state "
                        "(tenant_key, source_id, sync_status) "
                        "VALUES (:tenant_key, :source_id, 'pending')"
                    ),
                    {
                        "tenant_key": seeded["tenant_key"],
                        "source_id": seeded["source_id"],
                    },
                )
        finally:
            await engine.dispose()

    asyncio.run(exercise_role())


async def _seed_legacy_duplicate_and_chunk() -> dict[str, UUID | str]:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"kq-legacy-{uuid4()}"
    source_id = uuid4()
    duplicate_source_id = uuid4()
    revision_id = uuid4()
    chunk_id = uuid4()
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO tenants (tenant_key, display_name) "
                    "VALUES (:tenant_key, 'Knowledge QA legacy')"
                ),
                {"tenant_key": tenant_key},
            )
            for current_source_id, locator in (
                (source_id, "wiki://space/node-old"),
                (duplicate_source_id, "wiki://space/node-moved"),
            ):
                await connection.execute(
                    text(
                        "INSERT INTO sources "
                        "(tenant_key, source_id, connector_name, external_id, "
                        "source_locator, source_tier, status) VALUES "
                        "(:tenant_key, :source_id, 'feishu_wiki', 'node-1', "
                        ":locator, 'T1', 'active')"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "source_id": current_source_id,
                        "locator": locator,
                    },
                )
            await connection.execute(
                text(
                    "INSERT INTO source_revisions "
                    "(tenant_key, source_revision_id, source_id, source_hash, "
                    "native_revision, captured_at, status, media_type) VALUES "
                    "(:tenant_key, :revision_id, :source_id, :source_hash, "
                    "'legacy-rev', :captured_at, 'active', 'text/plain')"
                ),
                {
                    "tenant_key": tenant_key,
                    "revision_id": revision_id,
                    "source_id": source_id,
                    "source_hash": "9" * 64,
                    "captured_at": datetime(2026, 7, 29, tzinfo=UTC),
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO chunks "
                    "(tenant_key, chunk_id, source_revision_id, locator, locator_hash, "
                    "content_hash, content_text) VALUES "
                    "(:tenant_key, :chunk_id, :revision_id, '{}'::jsonb, "
                    ":locator_hash, :content_hash, 'legacy text')"
                ),
                {
                    "tenant_key": tenant_key,
                    "chunk_id": chunk_id,
                    "revision_id": revision_id,
                    "locator_hash": "a" * 64,
                    "content_hash": "b" * 64,
                },
            )
        return {
            "tenant_key": tenant_key,
            "duplicate_source_id": duplicate_source_id,
            "revision_id": revision_id,
            "chunk_id": chunk_id,
        }
    finally:
        await engine.dispose()


def test_migration_preflights_duplicate_identity_and_quarantines_legacy_chunks() -> None:
    config = Config("alembic.ini")

    async def clear_revision_lineage() -> None:
        engine = create_async_engine(_test_database_url())
        try:
            async with engine.begin() as connection:
                await connection.execute(
                    text("TRUNCATE TABLE source_revisions CASCADE")
                )
        finally:
            await engine.dispose()

    asyncio.run(clear_revision_lineage())
    command.downgrade(config, "0004_runtime_correlation")
    seeded = asyncio.run(_seed_legacy_duplicate_and_chunk())
    try:
        with pytest.raises(DBAPIError, match="duplicate source identity"):
            command.upgrade(config, "head")
    finally:
        command.downgrade(config, "0004_runtime_correlation")

        async def remove_duplicate() -> None:
            engine = create_async_engine(_test_database_url())
            try:
                async with engine.begin() as connection:
                    await connection.execute(
                        text(
                            "DELETE FROM sources WHERE tenant_key = :tenant_key "
                            "AND source_id = :source_id"
                        ),
                        {
                            "tenant_key": seeded["tenant_key"],
                            "source_id": seeded["duplicate_source_id"],
                        },
                    )
            finally:
                await engine.dispose()

        asyncio.run(remove_duplicate())
        command.upgrade(config, "head")

    async def assert_legacy_state() -> None:
        engine = create_async_engine(_test_database_url())
        try:
            async with engine.connect() as connection:
                chunk_status = await connection.scalar(
                    text(
                        "SELECT status FROM chunks WHERE tenant_key = :tenant_key "
                        "AND chunk_id = :chunk_id"
                    ),
                    seeded,
                )
                fingerprint = await connection.scalar(
                    text(
                        "SELECT revision_fingerprint FROM source_revisions "
                        "WHERE tenant_key = :tenant_key "
                        "AND source_revision_id = :revision_id"
                    ),
                    seeded,
                )
            assert chunk_status == "stale"
            assert fingerprint == "9" * 64
        finally:
            await engine.dispose()

    asyncio.run(assert_legacy_state())
