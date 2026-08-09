import asyncio
import os
from collections.abc import Iterator
from typing import Any

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import inspect, text
from sqlalchemy.ext.asyncio import create_async_engine

from app.db.session import require_test_database_url

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)
EXPECTED_TABLES = {
    "sources",
    "source_revisions",
    "chunks",
    "metric_definitions",
    "observations",
    "claims",
    "claim_evidence",
    "model_runs",
    "reports",
    "report_versions",
    "report_grants",
    "report_access_tokens",
    "audit_chain_heads",
    "audit_events",
}


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


@pytest.fixture(scope="module", autouse=True)
def migration_environment() -> Iterator[None]:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    command.upgrade(Config("alembic.ini"), "head")
    try:
        yield
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous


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
                            column["name"]: column for column in inspector.get_columns(table)
                        }
                        for table in present
                    },
                    "uniques": {
                        table: inspector.get_unique_constraints(table) for table in present
                    },
                    "foreign_keys": {
                        table: inspector.get_foreign_keys(table) for table in present
                    },
                    "checks": {
                        table: inspector.get_check_constraints(table) for table in present
                    },
                }

            snapshot = await connection.run_sync(inspect_schema)
            snapshot["vector_version"] = await connection.scalar(
                text("SELECT extversion FROM pg_extension WHERE extname = 'vector'")
            )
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


def test_evidence_schema_preserves_source_lineage_and_time_semantics() -> None:
    schema = asyncio.run(_schema_snapshot())

    assert EXPECTED_TABLES <= schema["tables"]
    assert {
        "source_hash",
        "native_revision",
        "event_time",
        "captured_at",
        "status",
    } <= schema["columns"]["source_revisions"].keys()
    assert {"root_source_id", "source_tier", "acl_lineage"} <= schema["columns"][
        "sources"
    ].keys()
    assert ("tenant_key", "source_id", "revision_fingerprint") in _column_sets(
        schema["uniques"]["source_revisions"]
    )
    assert ("tenant_key", "connector_name", "external_id") in _column_sets(
        schema["uniques"]["sources"]
    )
    source_foreign_keys = {
        tuple(foreign_key["constrained_columns"])
        for foreign_key in schema["foreign_keys"]["sources"]
    }
    assert ("tenant_key", "root_source_id") in source_foreign_keys


def test_chunk_metric_claim_and_evidence_constraints_are_explicit() -> None:
    schema = asyncio.run(_schema_snapshot())
    chunk_columns = schema["columns"]["chunks"]

    assert {"locator", "embedding", "embedding_model", "embedding_dimensions"} <= (
        chunk_columns.keys()
    )
    assert "VECTOR" in str(chunk_columns["embedding"]["type"]).upper()
    assert schema["vector_version"] is not None
    assert tuple(int(part) for part in schema["vector_version"].split(".")[:2]) >= (0, 8)
    assert {"unit", "grain", "window", "formula"} <= schema["columns"][
        "metric_definitions"
    ].keys()
    assert {
        "claim_type",
        "statement",
        "confidence_level",
        "validation_state",
        "model_run_id",
    } <= schema["columns"]["claims"].keys()

    check_sql = " ".join(
        check["sqltext"]
        for table in ("sources", "chunks", "claims", "claim_evidence")
        for check in schema["checks"][table]
    )
    for required in ("T0", "T4", "vector_dims", "forecast", "contested", "contradicts"):
        assert required in check_sql


def test_report_versions_tokens_and_audit_chain_are_tamper_resistant() -> None:
    schema = asyncio.run(_schema_snapshot())

    assert ("tenant_key", "report_id", "version") in _column_sets(
        schema["uniques"]["report_versions"]
    )
    assert {
        "token_digest",
        "pepper_key_id",
        "report_id",
        "report_version",
        "scope",
        "grant_id",
        "issued_at",
        "expires_at",
        "revoked_at",
    } <= schema["columns"]["report_access_tokens"].keys()
    assert "raw_token" not in schema["columns"]["report_access_tokens"]
    assert ("tenant_key", "report_id", "report_version") in {
        tuple(foreign_key["constrained_columns"])
        for foreign_key in schema["foreign_keys"]["report_access_tokens"]
    }
    assert {
        "tenant_sequence",
        "prior_event_hash",
        "event_hash",
        "audit_event_id",
    } <= schema["columns"]["audit_events"].keys()
    assert ("tenant_key", "tenant_sequence") in _column_sets(
        schema["uniques"]["audit_events"]
    )
    assert ("audit_events", "audit_events_append_only") in schema["triggers"]
    assert ("report_versions", "report_versions_append_only") in schema["triggers"]
    report_check_sql = " ".join(
        check["sqltext"]
        for table in ("report_grants", "report_access_tokens")
        for check in schema["checks"][table]
    )
    assert "metadata" in report_check_sql
    assert "content" in report_check_sql
