"""Migration-path tests for the 0019 report lineage upgrade and downgrade."""

from __future__ import annotations

import asyncio
from uuid import uuid4

import pytest
from alembic import command
from alembic.script import ScriptDirectory
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import create_async_engine

from tests.integration.db.test_m1a_evidence_integrity_schema import (
    HASH_A,
    HASH_B,
    _database_at,
)
from tests.integration.db.test_report_integrity_schema import (
    LINEAGE_TABLES,
    REPORT_REVISION,
    _insert_manifest,
    _load_migration,
    _seed_report,
)

WORKER_REVISION = "0018_m1a_worker_execution"


def _current_migration_head(config) -> str:
    current_head = ScriptDirectory.from_config(config).get_current_head()
    assert current_head is not None
    return current_head


def _stamp(database_url: str) -> str:
    engine = create_async_engine(database_url)

    async def read_stamp() -> str:
        async with engine.connect() as connection:
            return str(
                await connection.scalar(text("SELECT version_num FROM alembic_version"))
            )

    try:
        return asyncio.run(read_stamp())
    finally:
        asyncio.run(engine.dispose())


def _table_exists(database_url: str, table_name: str) -> bool:
    engine = create_async_engine(database_url)

    async def read_presence() -> bool:
        async with engine.connect() as connection:
            present = await connection.scalar(
                text("SELECT to_regclass(:relation)"),
                {"relation": f"public.{table_name}"},
            )
            return present is not None

    try:
        return asyncio.run(read_presence())
    finally:
        asyncio.run(engine.dispose())


def _lineage_row_counts(database_url: str) -> dict[str, int]:
    engine = create_async_engine(database_url)

    async def read_counts() -> dict[str, int]:
        async with engine.connect() as connection:
            counts: dict[str, int] = {}
            for table_name in LINEAGE_TABLES:
                counts[table_name] = int(
                    await connection.scalar(text(f"SELECT count(*) FROM {table_name}"))
                )
            return counts

    try:
        return asyncio.run(read_counts())
    finally:
        asyncio.run(engine.dispose())


def _legacy_version_row(database_url: str, fixture) -> tuple[object, ...]:
    engine = create_async_engine(database_url)

    async def read_row() -> tuple[object, ...]:
        async with engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT version, content_hash, summary, status, artifact_key, "
                        "media_type FROM report_versions "
                        "WHERE tenant_key = :tenant_key "
                        "AND report_version_id = :report_version_id"
                    ),
                    {
                        "tenant_key": fixture.tenant_key,
                        "report_version_id": fixture.report_version_id,
                    },
                )
            ).one()
            return tuple(row)

    try:
        return asyncio.run(read_row())
    finally:
        asyncio.run(engine.dispose())


def test_postgresql_0018_to_0019_upgrade_preserves_legacy_and_fabricates_nothing() -> None:
    with _database_at(WORKER_REVISION) as (database_url, config):
        fixture = asyncio.run(
            _seed_report(database_url, legacy_summary="legacy display summary")
        )
        before = _legacy_version_row(database_url, fixture)
        assert before == (
            1,
            HASH_A,
            "legacy display summary",
            "ready",
            "reports/legacy-v1.html",
            "text/html",
        )

        command.upgrade(config, REPORT_REVISION)

        assert _stamp(database_url) == REPORT_REVISION
        assert _legacy_version_row(database_url, fixture) == before
        assert _lineage_row_counts(database_url) == {
            table_name: 0 for table_name in LINEAGE_TABLES
        }


def test_postgresql_empty_database_replay_reaches_report_integrity_head() -> None:
    with _database_at("head") as (database_url, config):
        head = _current_migration_head(config)
        # Later milestones append after 0019; the report tables must exist at any
        # current head, so assert the reachable head matches the live script head.
        assert _stamp(database_url) == head
        for table_name in LINEAGE_TABLES:
            assert _table_exists(database_url, table_name) is True


def test_postgresql_empty_downgrade_removes_exactly_0019_objects() -> None:
    with _database_at(REPORT_REVISION) as (database_url, config):
        command.downgrade(config, WORKER_REVISION)

        assert _stamp(database_url) == WORKER_REVISION
        for table_name in LINEAGE_TABLES:
            assert _table_exists(database_url, table_name) is False

        async def assert_0018_objects_intact() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    binding_function = await connection.scalar(
                        text(
                            "SELECT to_regprocedure("
                            "'public.enforce_report_version_evidence_exact_binding()')"
                        )
                    )
                    assert binding_function is None
                    assert await connection.scalar(
                        text("SELECT to_regclass('public.worker_model_outputs')")
                    ) is not None
                    assert await connection.scalar(
                        text("SELECT to_regclass('public.report_versions')")
                    ) is not None
                    assert await connection.scalar(
                        text("SELECT to_regprocedure('public.reject_m1a_append_only_mutation()')")
                    ) is not None
            finally:
                await engine.dispose()

        asyncio.run(assert_0018_objects_intact())


def test_postgresql_nonempty_lineage_downgrade_refuses_forward_fix() -> None:
    with _database_at(REPORT_REVISION) as (database_url, config):
        fixture = asyncio.run(_seed_report(database_url))

        async def insert_manifest_fact() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_manifest(connection, fixture)
            finally:
                await engine.dispose()

        asyncio.run(insert_manifest_fact())

        with pytest.raises(RuntimeError, match="forward fix"):
            command.downgrade(config, WORKER_REVISION)

        assert _stamp(database_url) == REPORT_REVISION
        counts = _lineage_row_counts(database_url)
        assert counts["report_version_manifests"] == 1
        assert _legacy_version_row(database_url, fixture)[0] == 1


def test_postgresql_preflight_aborts_on_preexisting_lineage_objects() -> None:
    with _database_at(WORKER_REVISION) as (database_url, config):
        fixture = asyncio.run(
            _seed_report(database_url, legacy_summary="legacy display summary")
        )

        async def seed_residue() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await connection.execute(
                        text(
                            "CREATE TABLE public.report_version_manifests ("
                            "tenant_key text, stub numeric)"
                        )
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO public.report_version_manifests "
                            "(tenant_key, stub) VALUES (:tenant_key, 1)"
                        ),
                        {"tenant_key": fixture.tenant_key},
                    )
            finally:
                await engine.dispose()

        asyncio.run(seed_residue())

        with pytest.raises(DBAPIError, match="manual resolution"):
            command.upgrade(config, REPORT_REVISION)

        assert _stamp(database_url) == WORKER_REVISION
        assert _table_exists(database_url, "report_version_manifests") is True
        assert _legacy_version_row(database_url, fixture)[0] == 1


def test_postgresql_binding_guard_aborts_on_lineage_without_version() -> None:
    with _database_at(REPORT_REVISION) as (database_url, _config):
        fixture = asyncio.run(_seed_report(database_url))
        module = _load_migration()
        guard_sql = module._REPORT_LINEAGE_BINDING_GUARD_SQL

        async def scenario() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    transaction = await connection.begin()
                    try:
                        foreign_key = await connection.scalar(
                            text(
                                "SELECT conname FROM pg_constraint "
                                "WHERE conrelid = 'report_version_manifests'::regclass "
                                "AND contype = 'f' LIMIT 1"
                            )
                        )
                        assert foreign_key is not None
                        await connection.execute(
                            text(
                                f"ALTER TABLE report_version_manifests "
                                f"DROP CONSTRAINT {foreign_key}"
                            )
                        )
                        await connection.execute(
                            text(
                                "INSERT INTO report_version_manifests "
                                "(tenant_key, report_id, report_version, bundle_hash, "
                                "rendered_manifest_hash, executive_summary, dossier_id, "
                                "dossier_revision, contract_revision) VALUES "
                                "(:tenant_key, :report_id, 9, :bundle_hash, "
                                ":manifest_hash, 'orphan', :dossier_id, 1, 1)"
                            ),
                            {
                                "tenant_key": fixture.tenant_key,
                                "report_id": uuid4(),
                                "bundle_hash": HASH_A,
                                "manifest_hash": HASH_B,
                                "dossier_id": uuid4(),
                            },
                        )
                        with pytest.raises(DBAPIError) as error:
                            await connection.execute(text(guard_sql))
                        assert getattr(error.value.orig, "sqlstate", None) == "55000"
                        assert "manual resolution" in str(error.value.orig)
                    finally:
                        await transaction.rollback()
            finally:
                await engine.dispose()

        asyncio.run(scenario())


def test_postgresql_preflight_counts_legacy_rows_without_aborting() -> None:
    with _database_at(WORKER_REVISION) as (database_url, config):
        for _index in range(3):
            asyncio.run(
                _seed_report(database_url, legacy_summary="unrevalidated legacy report")
            )
        command.upgrade(config, REPORT_REVISION)

        assert _stamp(database_url) == REPORT_REVISION
        assert _lineage_row_counts(database_url) == {
            table_name: 0 for table_name in LINEAGE_TABLES
        }
