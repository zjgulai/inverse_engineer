"""Schema and privilege contract for the 0019 report lineage tables."""

from __future__ import annotations

import asyncio
import importlib.util
import re
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType
from uuid import UUID, uuid4

from sqlalchemy import Boolean, Integer, PrimaryKeyConstraint, Text, UniqueConstraint, text
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine

import app.db.models as model_registry
from app.db.base import Base
from tests.integration.db.test_m1a_evidence_integrity_schema import (
    HASH_A,
    HASH_B,
    SeededEvidence,
    _database_at,
    _expect_db_error,
    _seed_evidence,
)

MIGRATION_PATH = Path("migrations/versions/0019_m1a_report_integrity.py")
REPORT_REVISION = "0019_m1a_report_integrity"
LINEAGE_TABLES = (
    "report_version_manifests",
    "report_version_claims",
    "report_version_evidence",
    "report_version_state_events",
)
EXPECTED_LINEAGE_COLUMNS = {
    "report_version_manifests": {
        "tenant_key",
        "report_id",
        "report_version",
        "bundle_hash",
        "rendered_manifest_hash",
        "executive_summary",
        "dossier_id",
        "dossier_revision",
        "contract_revision",
        "generated_at",
    },
    "report_version_claims": {
        "tenant_key",
        "report_id",
        "report_version",
        "claim_id",
        "section",
        "claim_order",
        "is_executive",
    },
    "report_version_evidence": {
        "tenant_key",
        "report_id",
        "report_version",
        "claim_evidence_id",
        "claim_id",
        "chunk_id",
        "source_id",
        "source_revision_id",
        "resource_id",
        "root_source_id",
    },
    "report_version_state_events": {
        "tenant_key",
        "state_event_id",
        "report_id",
        "report_version",
        "state",
        "reason_code",
        "source_id",
        "source_revision_id",
        "superseding_report_id",
        "superseding_report_version",
        "idempotency_key",
        "correlation_id",
        "occurred_at",
    },
}


@dataclass(frozen=True)
class SeededReport:
    tenant_key: str
    task_id: UUID
    report_id: UUID
    report_version: int
    report_version_id: UUID
    claim_evidence_id: UUID
    claim_id: UUID
    chunk_id: UUID
    source_id: UUID
    other_source_id: UUID
    source_revision_id: UUID
    model_run_id: UUID


def _load_migration() -> ModuleType:
    assert MIGRATION_PATH.is_file(), "0019 report integrity migration is absent"
    spec = importlib.util.spec_from_file_location("m1a_report_integrity", MIGRATION_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _foreign_keys_include_tenant(table_name: str) -> None:
    for constraint in Base.metadata.tables[table_name].foreign_key_constraints:
        constrained = tuple(element.parent.name for element in constraint.elements)
        referred = tuple(element.target_fullname for element in constraint.elements)
        assert "tenant_key" in constrained, (table_name, constraint.name)
        assert referred[0].endswith(".tenant_key"), (table_name, constraint.name)


async def _seed_report(
    database_url: str,
    *,
    legacy_summary: str | None = None,
) -> SeededReport:
    evidence: SeededEvidence = await _seed_evidence(database_url)
    report_id = uuid4()
    report_version_id = uuid4()
    claim_evidence_id = uuid4()
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO reports "
                    "(tenant_key, report_id, task_id, title, status, current_version, "
                    "row_version) VALUES "
                    "(:tenant_key, :report_id, :task_id, 'R2 lineage', 'ready', 1, 1)"
                ),
                {
                    "tenant_key": evidence.tenant_key,
                    "report_id": report_id,
                    "task_id": evidence.task_id,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO report_versions "
                    "(tenant_key, report_version_id, report_id, version, content_hash, "
                    "artifact_key, media_type, status, summary) VALUES "
                    "(:tenant_key, :report_version_id, :report_id, 1, :content_hash, "
                    "'reports/legacy-v1.html', 'text/html', 'ready', :summary)"
                ),
                {
                    "tenant_key": evidence.tenant_key,
                    "report_version_id": report_version_id,
                    "report_id": report_id,
                    "content_hash": HASH_A,
                    "summary": legacy_summary,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO claim_evidence "
                    "(tenant_key, claim_evidence_id, claim_id, chunk_id, relation, "
                    "root_source_id) VALUES "
                    "(:tenant_key, :claim_evidence_id, :claim_id, :chunk_id, 'supports', "
                    ":root_source_id)"
                ),
                {
                    "tenant_key": evidence.tenant_key,
                    "claim_evidence_id": claim_evidence_id,
                    "claim_id": evidence.claim_id,
                    "chunk_id": evidence.chunk_id,
                    "root_source_id": evidence.source_id,
                },
            )
    finally:
        await engine.dispose()
    return SeededReport(
        tenant_key=evidence.tenant_key,
        task_id=evidence.task_id,
        report_id=report_id,
        report_version=1,
        report_version_id=report_version_id,
        claim_evidence_id=claim_evidence_id,
        claim_id=evidence.claim_id,
        chunk_id=evidence.chunk_id,
        source_id=evidence.source_id,
        other_source_id=evidence.other_source_id,
        source_revision_id=evidence.source_revision_id,
        model_run_id=evidence.model_run_id,
    )


async def _insert_report_version(
    connection: AsyncConnection,
    fixture: SeededReport,
    *,
    version: int,
) -> None:
    await connection.execute(
        text(
            "INSERT INTO report_versions "
            "(tenant_key, report_version_id, report_id, version, content_hash, "
            "artifact_key, media_type, status) VALUES "
            "(:tenant_key, :report_version_id, :report_id, :version, :content_hash, "
            ":artifact_key, 'text/html', 'ready')"
        ),
        {
            "tenant_key": fixture.tenant_key,
            "report_version_id": uuid4(),
            "report_id": fixture.report_id,
            "version": version,
            "content_hash": HASH_B,
            "artifact_key": f"reports/v{version}.html",
        },
    )


async def _insert_manifest(
    connection: AsyncConnection,
    fixture: SeededReport,
    *,
    tenant_key: str | None = None,
    report_id: UUID | None = None,
    report_version: int | None = None,
) -> None:
    await connection.execute(
        text(
            "INSERT INTO report_version_manifests "
            "(tenant_key, report_id, report_version, bundle_hash, "
            "rendered_manifest_hash, executive_summary, dossier_id, dossier_revision, "
            "contract_revision) VALUES "
            "(:tenant_key, :report_id, :report_version, :bundle_hash, :manifest_hash, "
            "'Executive summary grounded in validated claims.', :dossier_id, 3, 2)"
        ),
        {
            "tenant_key": tenant_key or fixture.tenant_key,
            "report_id": report_id or fixture.report_id,
            "report_version": report_version or fixture.report_version,
            "bundle_hash": HASH_A,
            "manifest_hash": HASH_B,
            "dossier_id": uuid4(),
        },
    )


async def _insert_published_claim(
    connection: AsyncConnection,
    fixture: SeededReport,
    *,
    claim_id: UUID | None = None,
    section: str = "findings",
    claim_order: int = 0,
    report_version: int | None = None,
) -> UUID:
    published_claim_id = claim_id or fixture.claim_id
    await connection.execute(
        text(
            "INSERT INTO report_version_claims "
            "(tenant_key, report_id, report_version, claim_id, section, claim_order, "
            "is_executive) VALUES "
            "(:tenant_key, :report_id, :report_version, :claim_id, :section, "
            ":claim_order, false)"
        ),
        {
            "tenant_key": fixture.tenant_key,
            "report_id": fixture.report_id,
            "report_version": report_version or fixture.report_version,
            "claim_id": published_claim_id,
            "section": section,
            "claim_order": claim_order,
        },
    )
    return published_claim_id


async def _insert_evidence(
    connection: AsyncConnection,
    fixture: SeededReport,
    *,
    claim_evidence_id: UUID | None = None,
    claim_id: UUID | None = None,
    chunk_id: UUID | None = None,
    source_id: UUID | None = None,
    source_revision_id: UUID | None = None,
    root_source_id: UUID | None = None,
) -> None:
    await connection.execute(
        text(
            "INSERT INTO report_version_evidence "
            "(tenant_key, report_id, report_version, claim_evidence_id, claim_id, "
            "chunk_id, source_id, source_revision_id, resource_id, root_source_id) "
            "VALUES "
            "(:tenant_key, :report_id, :report_version, :claim_evidence_id, :claim_id, "
            ":chunk_id, :source_id, :source_revision_id, NULL, :root_source_id)"
        ),
        {
            "tenant_key": fixture.tenant_key,
            "report_id": fixture.report_id,
            "report_version": fixture.report_version,
            "claim_evidence_id": claim_evidence_id or fixture.claim_evidence_id,
            "claim_id": claim_id or fixture.claim_id,
            "chunk_id": chunk_id or fixture.chunk_id,
            "source_id": source_id or fixture.source_id,
            "source_revision_id": source_revision_id or fixture.source_revision_id,
            "root_source_id": root_source_id or fixture.source_id,
        },
    )


async def _insert_state_event(
    connection: AsyncConnection,
    fixture: SeededReport,
    *,
    state: str = "stale",
    superseding_report_id: UUID | None = None,
    superseding_report_version: int | None = None,
    report_version: int | None = None,
) -> UUID:
    state_event_id = uuid4()
    await connection.execute(
        text(
            "INSERT INTO report_version_state_events "
            "(tenant_key, state_event_id, report_id, report_version, state, "
            "reason_code, source_id, source_revision_id, superseding_report_id, "
            "superseding_report_version, idempotency_key, correlation_id) VALUES "
            "(:tenant_key, :state_event_id, :report_id, :report_version, :state, "
            "'content_changed', :source_id, :source_revision_id, "
            ":superseding_report_id, :superseding_report_version, :idempotency_key, "
            ":correlation_id)"
        ),
        {
            "tenant_key": fixture.tenant_key,
            "state_event_id": state_event_id,
            "report_id": fixture.report_id,
            "report_version": report_version or fixture.report_version,
            "state": state,
            "source_id": fixture.source_id,
            "source_revision_id": fixture.source_revision_id,
            "superseding_report_id": superseding_report_id,
            "superseding_report_version": superseding_report_version,
            "idempotency_key": f"state-{state_event_id}",
            "correlation_id": uuid4(),
        },
    )
    return state_event_id


def test_offline_contract_registers_exact_report_lineage_tables() -> None:
    assert model_registry is not None
    for table_name, expected_columns in EXPECTED_LINEAGE_COLUMNS.items():
        assert table_name in Base.metadata.tables
        assert set(Base.metadata.tables[table_name].columns.keys()) == expected_columns

    manifest_table = Base.metadata.tables["report_version_manifests"]
    assert manifest_table.c.report_version.type.__class__ is Integer
    claims_table = Base.metadata.tables["report_version_claims"]
    assert claims_table.c.is_executive.type.__class__ is Boolean
    assert claims_table.c.section.type.__class__ is Text
    assert claims_table.c.section.nullable is False


def test_offline_contract_binds_every_lineage_foreign_key_inside_tenant() -> None:
    for table_name in LINEAGE_TABLES:
        _foreign_keys_include_tenant(table_name)

    evidence_fks = {
        tuple(element.target_fullname for element in constraint.elements)
        for constraint in Base.metadata.tables["report_version_evidence"].foreign_key_constraints
    }
    assert (
        "report_version_claims.tenant_key",
        "report_version_claims.report_id",
        "report_version_claims.report_version",
        "report_version_claims.claim_id",
    ) in evidence_fks
    assert (
        "claim_evidence.tenant_key",
        "claim_evidence.claim_evidence_id",
    ) in evidence_fks


def test_offline_migration_is_exact_0019_with_append_only_and_preflight() -> None:
    module = _load_migration()
    assert module.revision == REPORT_REVISION
    assert module.down_revision == "0018_m1a_worker_execution"

    source = MIGRATION_PATH.read_text(encoding="utf-8")
    for table_name in LINEAGE_TABLES:
        assert f"{table_name}_append_only" in source
    assert "BEFORE UPDATE OR DELETE ON public." in source
    assert "FOR EACH ROW " in source
    assert (
        "EXECUTE FUNCTION public.reject_m1a_append_only_mutation()" in source
    )
    assert "CREATE FUNCTION public.enforce_report_version_evidence_exact_binding()" in source
    assert "SECURITY INVOKER" in source
    assert "SET search_path = pg_catalog, public, pg_temp" in source
    assert (
        "public.enforce_report_version_evidence_exact_binding() FROM PUBLIC, gtm_agent_app"
        in source
    )
    assert (
        "GRANT SELECT, INSERT ON TABLE public.report_version_manifests, " in source
    )
    assert (
        "public.report_version_state_events TO gtm_agent_app" in source
    )
    assert "GRANT UPDATE" not in source
    assert "GRANT DELETE" not in source
    assert "downgrade is allowed only for a database ending with _test" in source
    assert "forward fix" in source
    assert "LEGACY_NOT_REVALIDATED" in source
    assert "manual resolution" in source
    assert hasattr(module, "_REPORT_LINEAGE_BINDING_GUARD_SQL")


def test_offline_migration_has_no_backfill_or_legacy_mutation() -> None:
    source = MIGRATION_PATH.read_text(encoding="utf-8")
    assert "INSERT INTO public.report_versions" not in source
    assert "UPDATE public.report_versions" not in source
    assert "INSERT INTO report_versions" not in source
    assert "UPDATE report_versions" not in source
    assert "op.add_column" not in source
    assert "op.drop_column" not in source


def test_offline_manifest_identity_is_one_row_per_report_version() -> None:
    manifest_table = Base.metadata.tables["report_version_manifests"]
    primary_key = next(
        constraint
        for constraint in manifest_table.constraints
        if isinstance(constraint, PrimaryKeyConstraint)
    )
    assert tuple(column.name for column in primary_key.columns) == (
        "tenant_key",
        "report_id",
        "report_version",
    )

    claims_table = Base.metadata.tables["report_version_claims"]
    ordered_uniqueness = next(
        constraint
        for constraint in claims_table.constraints
        if isinstance(constraint, UniqueConstraint)
        and tuple(column.name for column in constraint.columns)
        == ("tenant_key", "report_id", "report_version", "section", "claim_order")
    )
    assert ordered_uniqueness.name is not None

    state_events = Base.metadata.tables["report_version_state_events"]
    idempotency = next(
        constraint
        for constraint in state_events.constraints
        if isinstance(constraint, UniqueConstraint)
        and tuple(column.name for column in constraint.columns)
        == ("tenant_key", "idempotency_key")
    )
    assert idempotency.name is not None


def test_postgresql_cross_tenant_lineage_references_are_rejected() -> None:
    with _database_at(REPORT_REVISION) as (database_url, _config):
        fixture = asyncio.run(_seed_report(database_url))
        other = asyncio.run(_seed_report(database_url))

        async def scenario() -> None:
            engine = create_async_engine(database_url)
            manifest_insert = (
                "INSERT INTO report_version_manifests "
                "(tenant_key, report_id, report_version, bundle_hash, "
                "rendered_manifest_hash, executive_summary, dossier_id, "
                "dossier_revision, contract_revision) VALUES "
                "(:tenant_key, :report_id, :report_version, :bundle_hash, "
                ":rendered_manifest_hash, 'cross tenant', :dossier_id, 1, 1)"
            )
            claims_insert = (
                "INSERT INTO report_version_claims "
                "(tenant_key, report_id, report_version, claim_id, section, "
                "claim_order, is_executive) VALUES "
                "(:tenant_key, :report_id, :report_version, :claim_id, 'findings', 0, "
                "false)"
            )
            evidence_insert = (
                "INSERT INTO report_version_evidence "
                "(tenant_key, report_id, report_version, claim_evidence_id, claim_id, "
                "chunk_id, source_id, source_revision_id, resource_id, root_source_id) "
                "VALUES "
                "(:tenant_key, :report_id, :report_version, :claim_evidence_id, "
                ":claim_id, :chunk_id, :source_id, :source_revision_id, NULL, "
                ":root_source_id)"
            )
            state_event_insert = (
                "INSERT INTO report_version_state_events "
                "(tenant_key, state_event_id, report_id, report_version, state, "
                "reason_code, idempotency_key, correlation_id) VALUES "
                "(:tenant_key, :state_event_id, :report_id, :report_version, 'stale', "
                "'content_changed', :idempotency_key, :correlation_id)"
            )
            cases: tuple[tuple[str, str, str, dict[str, object]], ...] = (
                (
                    "report_version_manifests",
                    manifest_insert,
                    "23503",
                    {
                        "tenant_key": other.tenant_key,
                        "report_id": fixture.report_id,
                        "report_version": 1,
                        "bundle_hash": HASH_A,
                        "rendered_manifest_hash": HASH_B,
                        "dossier_id": uuid4(),
                    },
                ),
                (
                    "report_version_claims",
                    claims_insert,
                    "23503",
                    {
                        "tenant_key": other.tenant_key,
                        "report_id": fixture.report_id,
                        "report_version": 1,
                        "claim_id": fixture.claim_id,
                    },
                ),
                (
                    "report_version_evidence",
                    evidence_insert,
                    # The binding trigger fires before FK checks and rejects the
                    # cross-tenant row because no report row exists in that tenant.
                    "55000",
                    {
                        "tenant_key": other.tenant_key,
                        "report_id": fixture.report_id,
                        "report_version": 1,
                        "claim_evidence_id": fixture.claim_evidence_id,
                        "claim_id": fixture.claim_id,
                        "chunk_id": fixture.chunk_id,
                        "source_id": fixture.source_id,
                        "source_revision_id": fixture.source_revision_id,
                        "root_source_id": fixture.source_id,
                    },
                ),
                (
                    "report_version_state_events",
                    state_event_insert,
                    "23503",
                    {
                        "tenant_key": other.tenant_key,
                        "state_event_id": uuid4(),
                        "report_id": fixture.report_id,
                        "report_version": 1,
                        "idempotency_key": f"cross-{uuid4()}",
                        "correlation_id": uuid4(),
                    },
                ),
            )
            try:
                for table_name, statement, sqlstate, parameters in cases:
                    error = await _expect_db_error(database_url, statement, parameters)
                    assert getattr(error.orig, "sqlstate", None) == sqlstate, table_name
            finally:
                await engine.dispose()

        asyncio.run(scenario())


def test_postgresql_manifest_is_unique_per_report_version() -> None:
    with _database_at(REPORT_REVISION) as (database_url, _config):
        fixture = asyncio.run(_seed_report(database_url))

        async def scenario() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_report_version(connection, fixture, version=2)
                    await _insert_manifest(connection, fixture)
                    await _insert_manifest(connection, fixture, report_version=2)
                error = await _expect_db_error(
                    database_url,
                    "INSERT INTO report_version_manifests "
                    "(tenant_key, report_id, report_version, bundle_hash, "
                    "rendered_manifest_hash, executive_summary, dossier_id, "
                    "dossier_revision, contract_revision) VALUES "
                    "(:tenant_key, :report_id, :report_version, :bundle_hash, "
                    ":manifest_hash, 'duplicate', :dossier_id, 3, 2)",
                    {
                        "tenant_key": fixture.tenant_key,
                        "report_id": fixture.report_id,
                        "report_version": 1,
                        "bundle_hash": HASH_B,
                        "manifest_hash": HASH_A,
                        "dossier_id": uuid4(),
                    },
                )
                assert getattr(error.orig, "sqlstate", None) == "23505"
            finally:
                await engine.dispose()

        asyncio.run(scenario())


def test_postgresql_claim_order_uniqueness_is_enforced() -> None:
    with _database_at(REPORT_REVISION) as (database_url, _config):
        fixture = asyncio.run(_seed_report(database_url))
        second_claim_id = uuid4()

        async def seed_claims() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_report_version(connection, fixture, version=2)
                    await connection.execute(
                        text(
                            "INSERT INTO claims "
                            "(tenant_key, claim_id, task_id, claim_type, statement, "
                            "confidence_level, validation_state, created_by_worker, "
                            "model_run_id) VALUES "
                            "(:tenant_key, :claim_id, :task_id, 'fact', 'second claim', "
                            "'low', 'draft', 'channel_radar', :model_run_id)"
                        ),
                        {
                            "tenant_key": fixture.tenant_key,
                            "claim_id": second_claim_id,
                            "task_id": fixture.task_id,
                            "model_run_id": fixture.model_run_id,
                        },
                    )
            finally:
                await engine.dispose()

        asyncio.run(seed_claims())

        async def scenario() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_published_claim(connection, fixture, claim_order=0)
                duplicate_claim = await _expect_db_error(
                    database_url,
                    "INSERT INTO report_version_claims "
                    "(tenant_key, report_id, report_version, claim_id, section, "
                    "claim_order, is_executive) VALUES "
                    "(:tenant_key, :report_id, :report_version, :claim_id, 'findings', "
                    "1, false)",
                    {
                        "tenant_key": fixture.tenant_key,
                        "report_id": fixture.report_id,
                        "report_version": 1,
                        "claim_id": fixture.claim_id,
                    },
                )
                assert getattr(duplicate_claim.orig, "sqlstate", None) == "23505"
                duplicate_order = await _expect_db_error(
                    database_url,
                    "INSERT INTO report_version_claims "
                    "(tenant_key, report_id, report_version, claim_id, section, "
                    "claim_order, is_executive) VALUES "
                    "(:tenant_key, :report_id, :report_version, :claim_id, 'findings', "
                    ":claim_order, false)",
                    {
                        "tenant_key": fixture.tenant_key,
                        "report_id": fixture.report_id,
                        "report_version": 1,
                        "claim_id": second_claim_id,
                        "claim_order": 0,
                    },
                )
                assert getattr(duplicate_order.orig, "sqlstate", None) == "23505"
                async with engine.begin() as connection:
                    await _insert_published_claim(
                        connection,
                        fixture,
                        claim_id=second_claim_id,
                        section="findings",
                        claim_order=1,
                    )
                    await _insert_published_claim(
                        connection,
                        fixture,
                        claim_order=0,
                        report_version=2,
                    )
            finally:
                await engine.dispose()

        asyncio.run(scenario())


def test_postgresql_evidence_must_bind_exact_published_claim_material() -> None:
    with _database_at(REPORT_REVISION) as (database_url, _config):
        fixture = asyncio.run(_seed_report(database_url))
        other_task_claim_id = uuid4()
        other_task_claim_evidence_id = uuid4()
        unpublished_claim_id = uuid4()
        unpublished_claim_evidence_id = uuid4()

        async def seed_cases() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_published_claim(connection, fixture)
                    session_id = await connection.scalar(
                        text(
                            "SELECT session_id FROM sessions "
                            "WHERE tenant_key = :tenant_key LIMIT 1"
                        ),
                        {"tenant_key": fixture.tenant_key},
                    )
                    other_task_id = uuid4()
                    await connection.execute(
                        text(
                            "INSERT INTO research_tasks "
                            "(tenant_key, task_id, session_id, ingress_event_key, "
                            "task_kind, state, max_retries) VALUES "
                            "(:tenant_key, :task_id, :session_id, :event_key, "
                            "'deep_research', 'RUNNING', 3)"
                        ),
                        {
                            "tenant_key": fixture.tenant_key,
                            "task_id": other_task_id,
                            "session_id": session_id,
                            "event_key": f"r2-other-{uuid4()}",
                        },
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO claims "
                            "(tenant_key, claim_id, task_id, claim_type, statement, "
                            "confidence_level, validation_state, created_by_worker, "
                            "model_run_id) VALUES "
                            "(:tenant_key, :claim_id, :task_id, 'fact', 'other task', "
                            "'low', 'draft', 'channel_radar', :model_run_id)"
                        ),
                        {
                            "tenant_key": fixture.tenant_key,
                            "claim_id": other_task_claim_id,
                            "task_id": other_task_id,
                            "model_run_id": fixture.model_run_id,
                        },
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO claim_evidence "
                            "(tenant_key, claim_evidence_id, claim_id, chunk_id, "
                            "relation, root_source_id) VALUES "
                            "(:tenant_key, :claim_evidence_id, :claim_id, :chunk_id, "
                            "'supports', :root_source_id)"
                        ),
                        {
                            "tenant_key": fixture.tenant_key,
                            "claim_evidence_id": other_task_claim_evidence_id,
                            "claim_id": other_task_claim_id,
                            "chunk_id": fixture.chunk_id,
                            "root_source_id": fixture.source_id,
                        },
                    )
                    await _insert_published_claim(
                        connection,
                        fixture,
                        claim_id=other_task_claim_id,
                        claim_order=1,
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO claims "
                            "(tenant_key, claim_id, task_id, claim_type, statement, "
                            "confidence_level, validation_state, created_by_worker, "
                            "model_run_id) VALUES "
                            "(:tenant_key, :claim_id, :task_id, 'fact', 'unpublished', "
                            "'low', 'draft', 'channel_radar', :model_run_id)"
                        ),
                        {
                            "tenant_key": fixture.tenant_key,
                            "claim_id": unpublished_claim_id,
                            "task_id": fixture.task_id,
                            "model_run_id": fixture.model_run_id,
                        },
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO claim_evidence "
                            "(tenant_key, claim_evidence_id, claim_id, chunk_id, "
                            "relation, root_source_id) VALUES "
                            "(:tenant_key, :claim_evidence_id, :claim_id, :chunk_id, "
                            "'supports', :root_source_id)"
                        ),
                        {
                            "tenant_key": fixture.tenant_key,
                            "claim_evidence_id": unpublished_claim_evidence_id,
                            "claim_id": unpublished_claim_id,
                            "chunk_id": fixture.chunk_id,
                            "root_source_id": fixture.source_id,
                        },
                    )
            finally:
                await engine.dispose()

        asyncio.run(seed_cases())

        async def scenario() -> None:
            engine = create_async_engine(database_url)
            evidence_insert = (
                "INSERT INTO report_version_evidence "
                "(tenant_key, report_id, report_version, claim_evidence_id, claim_id, "
                "chunk_id, source_id, source_revision_id, resource_id, root_source_id) "
                "VALUES "
                "(:tenant_key, :report_id, :report_version, :claim_evidence_id, "
                ":claim_id, :chunk_id, :source_id, :source_revision_id, NULL, "
                ":root_source_id)"
            )
            base_row: dict[str, object] = {
                "tenant_key": fixture.tenant_key,
                "report_id": fixture.report_id,
                "report_version": fixture.report_version,
                "claim_evidence_id": fixture.claim_evidence_id,
                "claim_id": fixture.claim_id,
                "chunk_id": fixture.chunk_id,
                "source_id": fixture.source_id,
                "source_revision_id": fixture.source_revision_id,
                "root_source_id": fixture.source_id,
            }
            try:
                async with engine.begin() as connection:
                    await _insert_evidence(connection, fixture)
                not_published = await _expect_db_error(
                    database_url,
                    evidence_insert,
                    {
                        **base_row,
                        "claim_evidence_id": unpublished_claim_evidence_id,
                        "claim_id": unpublished_claim_id,
                    },
                )
                assert getattr(not_published.orig, "sqlstate", None) == "23503"
                unknown_claim = await _expect_db_error(
                    database_url,
                    evidence_insert,
                    {**base_row, "claim_id": uuid4()},
                )
                assert getattr(unknown_claim.orig, "sqlstate", None) == "55000"
                dangling_link = await _expect_db_error(
                    database_url,
                    evidence_insert,
                    {**base_row, "claim_evidence_id": uuid4()},
                )
                # The binding trigger rejects before the claim_evidence FK fires.
                assert getattr(dangling_link.orig, "sqlstate", None) == "55000"
                wrong_chunk = await _expect_db_error(
                    database_url,
                    evidence_insert,
                    {**base_row, "chunk_id": uuid4()},
                )
                # The trigger rejects before the chunk FK fires.
                assert getattr(wrong_chunk.orig, "sqlstate", None) == "55000"
                wrong_root = await _expect_db_error(
                    database_url,
                    evidence_insert,
                    {**base_row, "root_source_id": fixture.other_source_id},
                )
                assert getattr(wrong_root.orig, "sqlstate", None) == "55000"
                cross_task = await _expect_db_error(
                    database_url,
                    evidence_insert,
                    {
                        **base_row,
                        "claim_evidence_id": other_task_claim_evidence_id,
                        "claim_id": other_task_claim_id,
                    },
                )
                assert getattr(cross_task.orig, "sqlstate", None) == "55000"
            finally:
                await engine.dispose()

        asyncio.run(scenario())


def test_postgresql_state_events_are_idempotent_with_validated_coordinates() -> None:
    with _database_at(REPORT_REVISION) as (database_url, _config):
        fixture = asyncio.run(_seed_report(database_url))

        async def seed_next_version() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_report_version(connection, fixture, version=2)
            finally:
                await engine.dispose()

        asyncio.run(seed_next_version())

        async def happy_path() -> tuple[UUID, str]:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    state_event_id = await _insert_state_event(connection, fixture)
                    row = (
                        await connection.execute(
                            text(
                                "SELECT state, reason_code, occurred_at "
                                "FROM report_version_state_events "
                                "WHERE tenant_key = :tenant_key "
                                "AND state_event_id = :state_event_id"
                            ),
                            {
                                "tenant_key": fixture.tenant_key,
                                "state_event_id": state_event_id,
                            },
                        )
                    ).one()
                    assert str(row.state) == "stale"
                    assert str(row.reason_code) == "content_changed"
                    in_past = await connection.scalar(
                        text(
                            "SELECT occurred_at < statement_timestamp() "
                            "FROM report_version_state_events "
                            "WHERE state_event_id = :state_event_id"
                        ),
                        {"state_event_id": state_event_id},
                    )
                    assert in_past is True
                    stored_key = str(
                        await connection.scalar(
                            text(
                                "SELECT idempotency_key FROM report_version_state_events "
                                "WHERE state_event_id = :state_event_id"
                            ),
                            {"state_event_id": state_event_id},
                        )
                    )
                    return stored_key, str(row.occurred_at)
            finally:
                await engine.dispose()

        stored_idempotency_key, _occurred_at = asyncio.run(happy_path())

        async def duplicate_idempotency() -> None:
            error = await _expect_db_error(
                database_url,
                "INSERT INTO report_version_state_events "
                "(tenant_key, state_event_id, report_id, report_version, state, "
                "reason_code, idempotency_key, correlation_id) VALUES "
                "(:tenant_key, :state_event_id, :report_id, :report_version, "
                "'stale', 'content_changed', :idempotency_key, :correlation_id)",
                {
                    "tenant_key": fixture.tenant_key,
                    "state_event_id": uuid4(),
                    "report_id": fixture.report_id,
                    "report_version": 1,
                    "idempotency_key": stored_idempotency_key,
                    "correlation_id": uuid4(),
                },
            )
            assert getattr(error.orig, "sqlstate", None) == "23505"

        asyncio.run(duplicate_idempotency())

        async def coordinate_rejections() -> None:
            superseded_without_coordinates = await _expect_db_error(
                database_url,
                "INSERT INTO report_version_state_events "
                "(tenant_key, state_event_id, report_id, report_version, state, "
                "reason_code, idempotency_key, correlation_id) VALUES "
                "(:tenant_key, :state_event_id, :report_id, :report_version, "
                "'superseded', 'superseded_by_new_version', :idempotency_key, "
                ":correlation_id)",
                {
                    "tenant_key": fixture.tenant_key,
                    "state_event_id": uuid4(),
                    "report_id": fixture.report_id,
                    "report_version": 1,
                    "idempotency_key": f"supersede-missing-{uuid4()}",
                    "correlation_id": uuid4(),
                },
            )
            assert getattr(superseded_without_coordinates.orig, "sqlstate", None) == "23514"
            stale_with_coordinates = await _expect_db_error(
                database_url,
                "INSERT INTO report_version_state_events "
                "(tenant_key, state_event_id, report_id, report_version, state, "
                "reason_code, superseding_report_id, superseding_report_version, "
                "idempotency_key, correlation_id) VALUES "
                "(:tenant_key, :state_event_id, :report_id, :report_version, 'stale', "
                "'content_changed', :superseding_report_id, :superseding_report_version, "
                ":idempotency_key, :correlation_id)",
                {
                    "tenant_key": fixture.tenant_key,
                    "state_event_id": uuid4(),
                    "report_id": fixture.report_id,
                    "report_version": 1,
                    "superseding_report_id": fixture.report_id,
                    "superseding_report_version": 2,
                    "idempotency_key": f"stale-with-{uuid4()}",
                    "correlation_id": uuid4(),
                },
            )
            assert getattr(stale_with_coordinates.orig, "sqlstate", None) == "23514"
            backward_supersede = await _expect_db_error(
                database_url,
                "INSERT INTO report_version_state_events "
                "(tenant_key, state_event_id, report_id, report_version, state, "
                "reason_code, superseding_report_id, superseding_report_version, "
                "idempotency_key, correlation_id) VALUES "
                "(:tenant_key, :state_event_id, :report_id, :report_version, "
                "'superseded', 'superseded_by_new_version', :superseding_report_id, "
                ":superseding_report_version, :idempotency_key, :correlation_id)",
                {
                    "tenant_key": fixture.tenant_key,
                    "state_event_id": uuid4(),
                    "report_id": fixture.report_id,
                    "report_version": 2,
                    "superseding_report_id": fixture.report_id,
                    "superseding_report_version": 1,
                    "idempotency_key": f"supersede-backward-{uuid4()}",
                    "correlation_id": uuid4(),
                },
            )
            assert getattr(backward_supersede.orig, "sqlstate", None) == "23514"
            dangling_supersede = await _expect_db_error(
                database_url,
                "INSERT INTO report_version_state_events "
                "(tenant_key, state_event_id, report_id, report_version, state, "
                "reason_code, superseding_report_id, superseding_report_version, "
                "idempotency_key, correlation_id) VALUES "
                "(:tenant_key, :state_event_id, :report_id, :report_version, "
                "'superseded', 'superseded_by_new_version', :superseding_report_id, "
                ":superseding_report_version, :idempotency_key, :correlation_id)",
                {
                    "tenant_key": fixture.tenant_key,
                    "state_event_id": uuid4(),
                    "report_id": fixture.report_id,
                    "report_version": 1,
                    "superseding_report_id": uuid4(),
                    "superseding_report_version": 5,
                    "idempotency_key": f"supersede-dangling-{uuid4()}",
                    "correlation_id": uuid4(),
                },
            )
            assert getattr(dangling_supersede.orig, "sqlstate", None) == "23503"

        asyncio.run(coordinate_rejections())

        async def valid_supersede() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_state_event(
                        connection,
                        fixture,
                        state="superseded",
                        superseding_report_id=fixture.report_id,
                        superseding_report_version=2,
                    )
            finally:
                await engine.dispose()

        asyncio.run(valid_supersede())


def _mutable_column(table_name: str) -> str:
    return {
        "report_version_manifests": "executive_summary",
        "report_version_claims": "section",
        "report_version_evidence": "claim_id",
        "report_version_state_events": "reason_code",
    }[table_name]


def _mutation_value(table_name: str) -> str:
    return {
        "report_version_manifests": "tampered summary",
        "report_version_claims": "tampered section",
        "report_version_evidence": str(uuid4()),
        "report_version_state_events": "tampered reason",
    }[table_name]


def test_postgresql_application_role_has_select_insert_only_on_lineage() -> None:
    with _database_at(REPORT_REVISION) as (database_url, _config):
        fixture = asyncio.run(_seed_report(database_url))

        async def scenario() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    for table_name in LINEAGE_TABLES:
                        privileges = (
                            await connection.execute(
                                text(
                                    "SELECT "
                                    "has_table_privilege('gtm_agent_app', :table_name, "
                                    "'SELECT'), "
                                    "has_table_privilege('gtm_agent_app', :table_name, "
                                    "'INSERT'), "
                                    "has_table_privilege('gtm_agent_app', :table_name, "
                                    "'UPDATE'), "
                                    "has_table_privilege('gtm_agent_app', :table_name, "
                                    "'DELETE'), "
                                    "has_table_privilege('gtm_agent_app', :table_name, "
                                    "'TRUNCATE'), "
                                    "has_table_privilege('gtm_agent_app', :table_name, "
                                    "'REFERENCES'), "
                                    "has_table_privilege('gtm_agent_app', :table_name, "
                                    "'TRIGGER')"
                                ),
                                {"table_name": table_name},
                            )
                        ).one()
                        assert tuple(privileges) == (
                            True,
                            True,
                            False,
                            False,
                            False,
                            False,
                            False,
                        ), table_name
                    update_columns = (
                        await connection.execute(
                            text(
                                "SELECT table_name, column_name "
                                "FROM information_schema.column_privileges "
                                "WHERE table_schema = 'public' "
                                "AND grantee = 'gtm_agent_app' "
                                "AND privilege_type = 'UPDATE' "
                                "AND table_name = ANY(CAST(:table_names AS text[]))"
                            ),
                            {"table_names": list(LINEAGE_TABLES)},
                        )
                    ).all()
                    assert update_columns == []
                for table_name in LINEAGE_TABLES:
                    update_error = await _expect_db_error(
                        database_url,
                        f"UPDATE {table_name} SET {_mutable_column(table_name)} = :mutated "
                        "WHERE tenant_key = :tenant_key",
                        {
                            "mutated": _mutation_value(table_name),
                            "tenant_key": fixture.tenant_key,
                        },
                        as_app_role=True,
                    )
                    assert getattr(update_error.orig, "sqlstate", None) == "42501", table_name
                    delete_error = await _expect_db_error(
                        database_url,
                        f"DELETE FROM {table_name} WHERE tenant_key = :tenant_key",
                        {"tenant_key": fixture.tenant_key},
                        as_app_role=True,
                    )
                    assert getattr(delete_error.orig, "sqlstate", None) == "42501", table_name
                async with engine.begin() as connection:
                    await _insert_report_version(connection, fixture, version=3)
                    await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
                    await _insert_manifest(connection, fixture, report_version=3)
                    stored = await connection.scalar(
                        text(
                            "SELECT bundle_hash FROM report_version_manifests "
                            "WHERE tenant_key = :tenant_key AND report_id = :report_id "
                            "AND report_version = 3"
                        ),
                        {
                            "tenant_key": fixture.tenant_key,
                            "report_id": fixture.report_id,
                        },
                    )
                    assert stored == HASH_A
            finally:
                await engine.dispose()

        asyncio.run(scenario())


def test_postgresql_append_only_triggers_reject_owner_mutations() -> None:
    with _database_at(REPORT_REVISION) as (database_url, _config):
        fixture = asyncio.run(_seed_report(database_url))

        async def seed_rows() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_manifest(connection, fixture)
                    await _insert_published_claim(connection, fixture)
                    await _insert_evidence(connection, fixture)
                    await _insert_state_event(connection, fixture)
            finally:
                await engine.dispose()

        asyncio.run(seed_rows())

        async def scenario() -> None:
            for table_name in LINEAGE_TABLES:
                update_error = await _expect_db_error(
                    database_url,
                    f"UPDATE {table_name} SET {_mutable_column(table_name)} = :mutated "
                    "WHERE tenant_key = :tenant_key",
                    {
                        "mutated": _mutation_value(table_name),
                        "tenant_key": fixture.tenant_key,
                    },
                )
                assert getattr(update_error.orig, "sqlstate", None) == "55000", table_name
                delete_error = await _expect_db_error(
                    database_url,
                    f"DELETE FROM {table_name} WHERE tenant_key = :tenant_key",
                    {"tenant_key": fixture.tenant_key},
                )
                assert getattr(delete_error.orig, "sqlstate", None) == "55000", table_name

        asyncio.run(scenario())


def test_postgresql_lineage_trigger_metadata_is_invoker_with_safe_search_path() -> None:
    with _database_at(REPORT_REVISION) as (database_url, _config):
        function_name = "enforce_report_version_evidence_exact_binding"

        async def scenario() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    function_row = (
                        await connection.execute(
                            text(
                                "SELECT namespace.nspname, procedure.prosecdef, "
                                "procedure.proconfig "
                                "FROM pg_proc AS procedure "
                                "JOIN pg_namespace AS namespace "
                                "ON namespace.oid = procedure.pronamespace "
                                "WHERE procedure.proname = :function_name"
                            ),
                            {"function_name": function_name},
                        )
                    ).one()
                    assert str(function_row[0]) == "public"
                    assert function_row[1] is False
                    assert "search_path=pg_catalog, public, pg_temp" in str(function_row[2])
                    public_execute = await connection.scalar(
                        text(
                            "SELECT count(*) FROM pg_proc AS procedure "
                            "JOIN pg_namespace AS namespace "
                            "ON namespace.oid = procedure.pronamespace "
                            "CROSS JOIN LATERAL aclexplode(COALESCE("
                            "procedure.proacl, acldefault('f', procedure.proowner))) acl "
                            "WHERE procedure.proname = :function_name "
                            "AND namespace.nspname = 'public' "
                            "AND acl.grantee = 0 "
                            "AND acl.privilege_type = 'EXECUTE'"
                        ),
                        {"function_name": function_name},
                    )
                    assert public_execute == 0
                    triggers = (
                        await connection.execute(
                            text(
                                "SELECT trigger.tgname, class.relname, "
                                "(trigger.tgtype & 1) <> 0, "
                                "(trigger.tgtype & 2) <> 0, "
                                "(trigger.tgtype & 4) <> 0, "
                                "(trigger.tgtype & 8) <> 0, "
                                "(trigger.tgtype & 16) <> 0, "
                                "(trigger.tgtype & 32) <> 0 "
                                "FROM pg_trigger AS trigger "
                                "JOIN pg_class AS class ON class.oid = trigger.tgrelid "
                                "WHERE NOT trigger.tgisinternal "
                                "AND class.relname = ANY(CAST(:table_names AS text[])) "
                                "AND trigger.tgname LIKE '%_append_only' "
                                "ORDER BY trigger.tgname"
                            ),
                            {"table_names": list(LINEAGE_TABLES)},
                        )
                    ).all()
                    assert {str(row[0]) for row in triggers} == {
                        f"{table_name}_append_only" for table_name in LINEAGE_TABLES
                    }
                    for row in triggers:
                        assert str(row[1]) in LINEAGE_TABLES
                        assert row[2] is True
                        assert row[3] is True
                        assert row[4] is False
                        assert row[5] is True
                        assert row[6] is True
                        assert row[7] is False
            finally:
                await engine.dispose()

        asyncio.run(scenario())


def test_postgresql_legacy_report_version_without_manifest_is_not_backfilled() -> None:
    with _database_at(REPORT_REVISION) as (database_url, _config):
        fixture = asyncio.run(
            _seed_report(database_url, legacy_summary="legacy display summary")
        )

        async def scenario() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    manifest_count = await connection.scalar(
                        text(
                            "SELECT count(*) FROM report_version_manifests "
                            "WHERE tenant_key = :tenant_key AND report_id = :report_id"
                        ),
                        {"tenant_key": fixture.tenant_key, "report_id": fixture.report_id},
                    )
                    assert manifest_count == 0
                    legacy_row = (
                        await connection.execute(
                            text(
                                "SELECT version, content_hash, summary, status "
                                "FROM report_versions "
                                "WHERE tenant_key = :tenant_key "
                                "AND report_version_id = :report_version_id"
                            ),
                            {
                                "tenant_key": fixture.tenant_key,
                                "report_version_id": fixture.report_version_id,
                            },
                        )
                    ).one()
                    assert tuple(legacy_row) == (1, HASH_A, "legacy display summary", "ready")
                async with engine.begin() as connection:
                    await _insert_manifest(connection, fixture)
            finally:
                await engine.dispose()

        asyncio.run(scenario())


def test_postgresql_report_lineage_hash_shapes_are_enforced() -> None:
    with _database_at(REPORT_REVISION) as (database_url, _config):
        fixture = asyncio.run(_seed_report(database_url))
        error = asyncio.run(
            _expect_db_error(
                database_url,
                "INSERT INTO report_version_manifests "
                "(tenant_key, report_id, report_version, bundle_hash, "
                "rendered_manifest_hash, executive_summary, dossier_id, dossier_revision, "
                "contract_revision) VALUES "
                "(:tenant_key, :report_id, :report_version, :bundle_hash, "
                ":manifest_hash, 'summary', :dossier_id, 3, 2)",
                {
                    "tenant_key": fixture.tenant_key,
                    "report_id": fixture.report_id,
                    "report_version": 1,
                    "bundle_hash": "not-a-sha256",
                    "manifest_hash": HASH_B,
                    "dossier_id": uuid4(),
                },
            )
        )
        assert getattr(error.orig, "sqlstate", None) == "23514"


def test_offline_migration_creates_only_new_objects() -> None:
    source = MIGRATION_PATH.read_text(encoding="utf-8")
    assert not re.search(r"\bDROP TABLE\b", source)
    assert not re.search(r"\bALTER TABLE\b", source)
