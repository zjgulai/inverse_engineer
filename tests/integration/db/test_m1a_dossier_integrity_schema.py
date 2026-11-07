from __future__ import annotations

import asyncio
import importlib.util
import json
from pathlib import Path
from types import ModuleType
from uuid import UUID, uuid4

import pytest
from alembic import command
from sqlalchemy import CheckConstraint, UniqueConstraint, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import app.db.models as model_registry
from app.db.base import Base
from app.evidence.ledger import (
    LedgerOutputMembershipConflict,
    verify_worker_output_commit_membership,
)
from tests.integration.db.test_m1a_evidence_integrity_schema import (
    SeededEvidence,
    _database_at,
    _seed_evidence,
)

MIGRATION_PATH = Path("migrations/versions/0017_m1a_dossier_integrity.py")
TABLE_NAME = "research_source_failures"
MANIFEST_TABLE_NAME = "worker_output_commit_manifests"
HASH_A = "a" * 64

EXPECTED_COLUMNS = {
    "tenant_key",
    "source_failure_id",
    "task_id",
    "evidence_bundle_version",
    "source_id",
    "source_locator",
    "connector_name",
    "code",
    "detail",
    "failed_at",
    "created_at",
}

EXPECTED_FOREIGN_KEYS = {
    (
        ("tenant_key", "task_id"),
        ("research_tasks.tenant_key", "research_tasks.task_id"),
    ),
    (
        ("tenant_key", "task_id", "evidence_bundle_version"),
        (
            "research_evidence_bundle_versions.tenant_key",
            "research_evidence_bundle_versions.task_id",
            "research_evidence_bundle_versions.evidence_bundle_version",
        ),
    ),
    (
        ("tenant_key", "source_id"),
        ("sources.tenant_key", "sources.source_id"),
    ),
}

EXPECTED_MANIFEST_COLUMNS = {
    "tenant_key",
    "task_id",
    "worker_run_id",
    "schema_version",
    "membership_payload",
    "manifest_hash",
    "created_at",
}
EXPECTED_MEMBERSHIP_KEYS = {
    "observation_ids",
    "claim_ids",
    "claim_evidence_ids",
    "metric_request_ids",
    "metric_operand_keys",
    "gap_ids",
    "contradiction_ids",
}


def _load_migration() -> ModuleType:
    assert MIGRATION_PATH.is_file(), "0017 dossier migration is absent"
    spec = importlib.util.spec_from_file_location("m1a_dossier_integrity", MIGRATION_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _foreign_key_shapes() -> set[tuple[tuple[str, ...], tuple[str, ...]]]:
    table = Base.metadata.tables[TABLE_NAME]
    return {
        (
            tuple(element.parent.name for element in constraint.elements),
            tuple(element.target_fullname for element in constraint.elements),
        )
        for constraint in table.foreign_key_constraints
    }


def test_offline_contract_registers_exact_source_failure_table() -> None:
    assert model_registry is not None
    table = Base.metadata.tables[TABLE_NAME]

    assert set(table.c.keys()) == EXPECTED_COLUMNS
    assert table.c.source_id.nullable is False
    assert table.c.source_locator.nullable is False
    assert table.c.connector_name.nullable is False
    assert table.c.code.nullable is False
    assert table.c.detail.nullable is False
    assert table.c.failed_at.nullable is False


def test_offline_contract_has_exact_foreign_keys_and_business_uniqueness() -> None:
    table = Base.metadata.tables[TABLE_NAME]

    assert EXPECTED_FOREIGN_KEYS <= _foreign_key_shapes()
    assert any(
        isinstance(constraint, UniqueConstraint)
        and tuple(column.name for column in constraint.columns)
        == ("tenant_key", "task_id", "evidence_bundle_version", "source_id")
        for constraint in table.constraints
    )


def test_offline_dossier_contract_binds_exact_evidence_bundle() -> None:
    dossier = Base.metadata.tables["research_dossier_versions"]
    exact_constraint = next(
        constraint
        for constraint in dossier.foreign_key_constraints
        if tuple(element.parent.name for element in constraint.elements)
        == ("tenant_key", "task_id", "evidence_bundle_version")
    )

    assert tuple(
        element.target_fullname for element in exact_constraint.elements
    ) == (
        "research_evidence_bundle_versions.tenant_key",
        "research_evidence_bundle_versions.task_id",
        "research_evidence_bundle_versions.evidence_bundle_version",
    )
    assert exact_constraint.dialect_options["postgresql"]["not_valid"] is False


def test_offline_source_failure_identity_is_caller_supplied() -> None:
    table = Base.metadata.tables[TABLE_NAME]

    assert table.c.source_failure_id.server_default is None


def test_offline_contract_registers_exact_worker_output_manifest_table() -> None:
    assert model_registry is not None
    table = Base.metadata.tables[MANIFEST_TABLE_NAME]

    assert set(table.c.keys()) == EXPECTED_MANIFEST_COLUMNS
    assert tuple(column.name for column in table.primary_key.columns) == (
        "tenant_key",
        "task_id",
        "worker_run_id",
    )
    assert str(table.c.membership_payload.type) == "JSONB"
    assert table.c.schema_version.nullable is False
    assert table.c.membership_payload.nullable is False
    assert table.c.manifest_hash.nullable is False

    exact_commit_fk = next(iter(table.foreign_key_constraints))
    assert tuple(
        element.parent.name for element in exact_commit_fk.elements
    ) == ("tenant_key", "task_id", "worker_run_id")
    assert tuple(
        element.target_fullname for element in exact_commit_fk.elements
    ) == (
        "worker_output_commits.tenant_key",
        "worker_output_commits.task_id",
        "worker_output_commits.worker_run_id",
    )
    assert exact_commit_fk.ondelete == "RESTRICT"
    assert exact_commit_fk.deferrable is True
    assert exact_commit_fk.initially == "DEFERRED"

    check_sql = "\n".join(
        str(constraint.sqltext)
        for constraint in table.constraints
        if isinstance(constraint, CheckConstraint)
    )
    assert "schema_version = 'worker-output-membership-v1'" in check_sql
    assert "jsonb_typeof(membership_payload) = 'object'" in check_sql
    assert "manifest_hash ~ '^[0-9a-f]{64}$'" in check_sql
    for key in EXPECTED_MEMBERSHIP_KEYS:
        assert key in check_sql


def test_offline_contract_rejects_blank_fact_text_and_unknown_code() -> None:
    table = Base.metadata.tables[TABLE_NAME]
    check_sql = "\n".join(
        str(constraint.sqltext)
        for constraint in table.constraints
        if isinstance(constraint, CheckConstraint)
    )

    for column_name in ("source_locator", "connector_name", "code", "detail"):
        assert f"btrim({column_name}) <> ''" in check_sql
    for code in ("SOURCE_UNAVAILABLE", "FORBIDDEN", "EMPTY", "NETWORK"):
        assert code in check_sql


def test_migration_is_exact_0017_and_preserves_0016() -> None:
    migration = _load_migration()

    assert migration.revision == "0017_m1a_dossier_integrity"
    assert migration.down_revision == "0016_m1a_evidence_integrity"


def test_migration_enforces_owner_effective_append_only_and_exact_acl() -> None:
    source = MIGRATION_PATH.read_text(encoding="utf-8")

    assert "BEFORE UPDATE OR DELETE ON public.research_source_failures" in source
    assert "BEFORE UPDATE OR DELETE ON public.research_dossier_versions" in source
    assert "current_user" not in source
    assert "REVOKE ALL" in source
    assert "FROM PUBLIC" in source
    assert (
        "GRANT SELECT, INSERT ON TABLE public.research_source_failures "
        "TO gtm_agent_app"
    ) in source
    assert "GRANT UPDATE" not in source
    assert "GRANT DELETE" not in source
    assert "fk_research_dossier_exact_evidence_bundle" in source
    assert "CREATE FUNCTION public.enforce_m1a_source_failure_snapshot()" in source
    assert "FROM public.sources AS source" in source
    assert "source.source_locator IS NOT DISTINCT FROM NEW.source_locator" in source
    assert "source.connector_name IS NOT DISTINCT FROM NEW.connector_name" in source
    assert "SECURITY INVOKER" in source
    assert "SET search_path = pg_catalog, public, pg_temp" in source
    assert (
        "REVOKE ALL PRIVILEGES ON FUNCTION "
        "public.enforce_m1a_source_failure_snapshot() FROM PUBLIC"
    ) in source


def test_migration_enforces_manifest_acl_append_only_and_deferred_completeness() -> None:
    source = MIGRATION_PATH.read_text(encoding="utf-8")

    assert '"worker_output_commit_manifests"' in source
    assert "DEFERRABLE INITIALLY DEFERRED" in source
    assert "CREATE CONSTRAINT TRIGGER worker_output_commit_manifest_required" in source
    assert "AFTER INSERT ON public.worker_output_commits" in source
    assert "DEFERRABLE INITIALLY DEFERRED" in source
    assert "BEFORE UPDATE OR DELETE ON public.worker_output_commit_manifests" in source
    assert "GRANT SELECT, INSERT ON TABLE public.worker_output_commit_manifests" in source
    assert '"TO gtm_agent_app"' in source
    assert "CREATE FUNCTION public.enforce_worker_output_commit_manifest()" in source
    assert "SECURITY INVOKER" in source
    assert "SET search_path = pg_catalog, public, pg_temp" in source
    assert "REVOKE ALL PRIVILEGES ON FUNCTION" in source
    assert '"public.enforce_worker_output_commit_manifest() FROM PUBLIC"' in source
    assert "CREATE FUNCTION public.reject_late_worker_output_manifest()" in source
    assert "CREATE TRIGGER worker_output_commit_manifests_no_late_binding " in source
    assert "BEFORE INSERT ON public.worker_output_commit_manifests" in source
    assert "FROM public.worker_output_commits AS output_commit" in source
    assert '"public.reject_late_worker_output_manifest() FROM PUBLIC"' in source


def test_migration_downgrade_refuses_any_t6_or_dossier_facts() -> None:
    source = MIGRATION_PATH.read_text(encoding="utf-8")

    assert "EXISTS (SELECT 1 FROM public.research_source_failures)" in source
    assert "EXISTS (SELECT 1 FROM public.worker_output_commit_manifests)" in source
    assert "OR EXISTS (SELECT 1 FROM public.research_dossier_versions)" in source
    assert "0017 downgrade refused" in source
    assert "DROP TABLE research_source_failures" in source
    assert "DROP TABLE worker_output_commit_manifests" in source


def _manifest_payload() -> dict[str, object]:
    return {
        "observation_ids": [],
        "claim_ids": [],
        "claim_evidence_ids": [],
        "metric_request_ids": [],
        "metric_operand_keys": [],
        "gap_ids": [],
        "contradiction_ids": [],
    }


async def _insert_manifest(connection: object, seed: SeededEvidence) -> None:
    await connection.execute(  # type: ignore[attr-defined]
        text(
            "INSERT INTO worker_output_commit_manifests "
            "(tenant_key, task_id, worker_run_id, schema_version, "
            "membership_payload, manifest_hash) VALUES "
            "(:tenant_key, :task_id, :worker_run_id, "
            "'worker-output-membership-v1', CAST(:membership_payload AS jsonb), "
            ":manifest_hash)"
        ),
        {
            "tenant_key": seed.tenant_key,
            "task_id": seed.task_id,
            "worker_run_id": seed.worker_run_id,
            "membership_payload": json.dumps(_manifest_payload()),
            "manifest_hash": HASH_A,
        },
    )


async def _insert_output_commit(connection: object, seed: SeededEvidence) -> None:
    await connection.execute(  # type: ignore[attr-defined]
        text(
            "INSERT INTO worker_output_commits "
            "(tenant_key, task_id, worker_run_id, output_hash, model_run_id, "
            "evidence_bundle_version) VALUES "
            "(:tenant_key, :task_id, :worker_run_id, :output_hash, "
            ":model_run_id, 1)"
        ),
        {
            "tenant_key": seed.tenant_key,
            "task_id": seed.task_id,
            "worker_run_id": seed.worker_run_id,
            "output_hash": "b" * 64,
            "model_run_id": seed.model_run_id,
        },
    )


async def _insert_bundle(connection: object, seed: SeededEvidence) -> None:
    await connection.execute(  # type: ignore[attr-defined]
        text(
            "INSERT INTO research_evidence_bundle_versions "
            "(tenant_key, task_id, evidence_bundle_version, bundle_hash, "
            "acl_snapshot_id, index_generation) VALUES "
            "(:tenant_key, :task_id, 1, :bundle_hash, :acl_snapshot_id, 0)"
        ),
        {
            "tenant_key": seed.tenant_key,
            "task_id": seed.task_id,
            "bundle_hash": HASH_A,
            "acl_snapshot_id": seed.acl_snapshot_id,
        },
    )


async def _insert_source_failure(
    connection: object,
    seed: SeededEvidence,
    *,
    source_failure_id: UUID | None = None,
    source_id: UUID | None = None,
    as_app_role: bool = False,
) -> UUID:
    source_failure_id = source_failure_id or uuid4()
    if as_app_role:
        await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))  # type: ignore[attr-defined]
    await connection.execute(  # type: ignore[attr-defined]
        text(
            "INSERT INTO research_source_failures "
            "(tenant_key, source_failure_id, task_id, evidence_bundle_version, "
            "source_id, source_locator, connector_name, code, detail, failed_at) "
            "SELECT :insert_tenant_key, :source_failure_id, :task_id, 1, source.source_id, "
            "source.source_locator, source.connector_name, 'NETWORK', "
            "'timed out', '2026-08-13T10:00:00Z' FROM sources AS source "
            "WHERE source.tenant_key = :source_tenant_key "
            "AND source.source_id = :source_id"
        ),
        {
            "insert_tenant_key": seed.tenant_key,
            "source_tenant_key": seed.tenant_key,
            "source_failure_id": source_failure_id,
            "task_id": seed.task_id,
            "source_id": source_id or seed.source_id,
        },
    )
    return source_failure_id


async def _insert_dossier(connection: object, seed: SeededEvidence) -> UUID:
    contract_id = uuid4()
    dossier_id = uuid4()
    await connection.execute(  # type: ignore[attr-defined]
        text("SET CONSTRAINTS ALL DEFERRED")
    )
    await connection.execute(  # type: ignore[attr-defined]
        text(
            "INSERT INTO research_contracts "
            "(tenant_key, contract_id, task_id, current_revision) "
            "VALUES (:tenant_key, :contract_id, :task_id, 1)"
        ),
        {
            "tenant_key": seed.tenant_key,
            "contract_id": contract_id,
            "task_id": seed.task_id,
        },
    )
    await connection.execute(  # type: ignore[attr-defined]
        text(
            "INSERT INTO research_contract_revisions "
            "(tenant_key, contract_revision_id, task_id, contract_id, revision, "
            "contract_hash, contract_payload) VALUES "
            "(:tenant_key, :contract_revision_id, :task_id, :contract_id, 1, "
            ":contract_hash, '{}'::jsonb)"
        ),
        {
            "tenant_key": seed.tenant_key,
            "contract_revision_id": uuid4(),
            "task_id": seed.task_id,
            "contract_id": contract_id,
            "contract_hash": HASH_A,
        },
    )
    await connection.execute(  # type: ignore[attr-defined]
        text(
            "INSERT INTO research_dossier_versions "
            "(tenant_key, dossier_version_id, dossier_id, task_id, version, "
            "contract_id, contract_revision, evidence_bundle_version, task_status, "
            "dossier_payload, dossier_hash, data_cutoff_at) VALUES "
            "(:tenant_key, :dossier_version_id, :dossier_id, :task_id, 1, "
            ":contract_id, 1, 1, 'COMPLETED', '{}'::jsonb, :dossier_hash, "
            "'2026-08-13T10:00:00Z')"
        ),
        {
            "tenant_key": seed.tenant_key,
            "dossier_version_id": uuid4(),
            "dossier_id": dossier_id,
            "task_id": seed.task_id,
            "contract_id": contract_id,
            "dossier_hash": HASH_A,
        },
    )
    return dossier_id


async def _expect_db_error(
    database_url: str,
    statement: str,
    parameters: dict[str, object],
    *,
    as_app_role: bool = False,
) -> DBAPIError:
    engine = create_async_engine(database_url)
    try:
        with pytest.raises(DBAPIError) as raised:
            async with engine.begin() as connection:
                if as_app_role:
                    await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
                await connection.execute(text(statement), parameters)
        return raised.value
    finally:
        await engine.dispose()


def test_postgresql_0016_to_0017_and_empty_downgrade() -> None:
    with _database_at("0016_m1a_evidence_integrity") as (database_url, config):
        command.upgrade(config, "0017_m1a_dossier_integrity")

        async def assert_upgraded() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    assert await connection.scalar(
                        text("SELECT version_num FROM alembic_version")
                    ) == "0017_m1a_dossier_integrity"
                    assert await connection.scalar(
                        text("SELECT to_regclass('public.research_source_failures')")
                    ) == "research_source_failures"
                    assert await connection.scalar(
                        text(
                            "SELECT to_regclass("
                            "'public.worker_output_commit_manifests')"
                        )
                    ) == "worker_output_commit_manifests"
                    assert await connection.scalar(
                        text(
                            "SELECT constraint_row.convalidated "
                            "FROM pg_constraint AS constraint_row "
                            "WHERE constraint_row.conname = "
                            "'fk_research_dossier_exact_evidence_bundle'"
                        )
                    ) is True
            finally:
                await engine.dispose()

        asyncio.run(assert_upgraded())
        command.downgrade(config, "0016_m1a_evidence_integrity")

        async def assert_downgraded() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    assert await connection.scalar(
                        text("SELECT version_num FROM alembic_version")
                    ) == "0016_m1a_evidence_integrity"
                    assert await connection.scalar(
                        text("SELECT to_regclass('public.research_source_failures')")
                    ) is None
                    assert await connection.scalar(
                        text(
                            "SELECT to_regclass("
                            "'public.worker_output_commit_manifests')"
                        )
                    ) is None
                    assert await connection.scalar(
                        text(
                            "SELECT to_regprocedure("
                            "'public.enforce_worker_output_commit_manifest()')"
                        )
                    ) is None
            finally:
                await engine.dispose()

        asyncio.run(assert_downgraded())


def test_postgresql_upgrade_rejects_legacy_dangling_dossier_atomically() -> None:
    with _database_at("0016_m1a_evidence_integrity") as (database_url, config):
        seed = asyncio.run(_seed_evidence(database_url))

        async def seed_dangling_dossier() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_dossier(connection, seed)
            finally:
                await engine.dispose()

        asyncio.run(seed_dangling_dossier())
        with pytest.raises(DBAPIError) as raised:
            command.upgrade(config, "0017_m1a_dossier_integrity")
        assert getattr(raised.value.orig, "sqlstate", None) == "23503"

        async def assert_upgrade_rolled_back() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    assert await connection.scalar(
                        text("SELECT version_num FROM alembic_version")
                    ) == "0016_m1a_evidence_integrity"
                    assert await connection.scalar(
                        text("SELECT count(*) FROM research_dossier_versions")
                    ) == 1
                    assert await connection.scalar(
                        text("SELECT to_regclass('public.research_source_failures')")
                    ) is None
                    assert await connection.scalar(
                        text(
                            "SELECT to_regprocedure("
                            "'public.enforce_m1a_source_failure_snapshot()')"
                        )
                    ) is None
                    assert await connection.scalar(
                        text(
                            "SELECT count(*) FROM pg_constraint "
                            "WHERE conname = "
                            "'fk_research_dossier_exact_evidence_bundle'"
                        )
                    ) == 0
            finally:
                await engine.dispose()

        asyncio.run(assert_upgrade_rolled_back())


def test_postgresql_application_and_public_privileges_are_exact() -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, _config):

        async def assert_exact_privileges() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    for table_name in (
                        "research_source_failures",
                        "research_dossier_versions",
                        "worker_output_commit_manifests",
                    ):
                        app_privileges = set(
                            (
                                await connection.execute(
                                    text(
                                        "SELECT privilege_type "
                                        "FROM information_schema.table_privileges "
                                        "WHERE table_schema = 'public' "
                                        "AND table_name = :table_name "
                                        "AND grantee = 'gtm_agent_app'"
                                    ),
                                    {"table_name": table_name},
                                )
                            ).scalars()
                        )
                        assert app_privileges == {"SELECT", "INSERT"}
                        direct_app_grants = set(
                            (
                                await connection.execute(
                                    text(
                                        "SELECT privilege.privilege_type, "
                                        "privilege.is_grantable "
                                        "FROM pg_class AS relation "
                                        "CROSS JOIN LATERAL aclexplode(COALESCE("
                                        "relation.relacl, "
                                        "acldefault('r', relation.relowner))) "
                                        "AS privilege "
                                        "JOIN pg_roles AS grantee "
                                        "ON grantee.oid = privilege.grantee "
                                        "WHERE relation.oid = "
                                        "CAST(:table_name AS regclass) "
                                        "AND grantee.rolname = 'gtm_agent_app'"
                                    ),
                                    {"table_name": f"public.{table_name}"},
                                )
                            ).all()
                        )
                        assert direct_app_grants == {
                            ("INSERT", False),
                            ("SELECT", False),
                        }
                        assert await connection.scalar(
                            text(
                                "SELECT count(*) FROM pg_class AS relation "
                                "CROSS JOIN LATERAL aclexplode(COALESCE("
                                "relation.relacl, "
                                "acldefault('r', relation.relowner))) "
                                "AS privilege "
                                "WHERE relation.oid = "
                                "CAST(:table_name AS regclass) "
                                "AND privilege.grantee = 0"
                            ),
                            {"table_name": f"public.{table_name}"},
                        ) == 0
                        assert await connection.scalar(
                            text(
                                "SELECT count(*) FROM "
                                "information_schema.table_privileges "
                                "WHERE table_schema = 'public' "
                                "AND table_name = :table_name "
                                "AND grantee = 'PUBLIC'"
                            ),
                            {"table_name": table_name},
                        ) == 0
                        column_privileges = set(
                            (
                                await connection.execute(
                                    text(
                                        "SELECT privilege_type "
                                        "FROM information_schema.column_privileges "
                                        "WHERE table_schema = 'public' "
                                        "AND table_name = :table_name "
                                        "AND grantee IN ('gtm_agent_app', 'PUBLIC')"
                                    ),
                                    {"table_name": table_name},
                                )
                            ).scalars()
                        )
                        assert column_privileges <= {"SELECT", "INSERT"}
                        assert await connection.scalar(
                            text(
                                "SELECT count(*) FROM pg_attribute AS attribute "
                                "CROSS JOIN LATERAL aclexplode(attribute.attacl) "
                                "AS privilege "
                                "WHERE attribute.attrelid = "
                                "CAST(:table_name AS regclass) "
                                "AND attribute.attnum > 0 "
                                "AND NOT attribute.attisdropped "
                                "AND (privilege.grantee = 0 OR privilege.grantee = "
                                "(SELECT oid FROM pg_roles "
                                "WHERE rolname = 'gtm_agent_app'))"
                            ),
                            {"table_name": f"public.{table_name}"},
                        ) == 0
                        assert await connection.scalar(
                            text(
                                "SELECT owner.rolname FROM pg_class AS relation "
                                "JOIN pg_roles AS owner ON owner.oid = relation.relowner "
                                "WHERE relation.oid = "
                                "CAST(:table_name AS regclass)"
                            ),
                            {"table_name": f"public.{table_name}"},
                        ) != "gtm_agent_app"
                        columns = tuple(
                            (
                                await connection.execute(
                                    text(
                                        "SELECT attribute.attname "
                                        "FROM pg_attribute AS attribute "
                                        "WHERE attribute.attrelid = "
                                        "CAST(:table_name AS regclass) "
                                        "AND attribute.attnum > 0 "
                                        "AND NOT attribute.attisdropped "
                                        "ORDER BY attribute.attnum"
                                    ),
                                    {"table_name": f"public.{table_name}"},
                                )
                            ).scalars()
                        )
                        for column_name in columns:
                            for allowed in ("SELECT", "INSERT"):
                                assert await connection.scalar(
                                    text(
                                        "SELECT has_column_privilege("
                                        "'gtm_agent_app', "
                                        "CAST(:table_name AS regclass), "
                                        ":column_name, :privilege)"
                                    ),
                                    {
                                        "table_name": f"public.{table_name}",
                                        "column_name": column_name,
                                        "privilege": allowed,
                                    },
                                ) is True
                            for prohibited in ("UPDATE", "REFERENCES"):
                                assert await connection.scalar(
                                    text(
                                        "SELECT has_column_privilege("
                                        "'gtm_agent_app', "
                                        "CAST(:table_name AS regclass), "
                                        ":column_name, :privilege)"
                                    ),
                                    {
                                        "table_name": f"public.{table_name}",
                                        "column_name": column_name,
                                        "privilege": prohibited,
                                    },
                                ) is False
                        denied = {
                            "UPDATE",
                            "DELETE",
                            "TRUNCATE",
                            "REFERENCES",
                            "TRIGGER",
                        }
                        server_version = int(
                            await connection.scalar(
                                text("SELECT current_setting('server_version_num')")
                            )
                        )
                        if server_version >= 170000:
                            denied.add("MAINTAIN")
                        for privilege in denied:
                            assert await connection.scalar(
                                text(
                                    "SELECT has_table_privilege("
                                    "'gtm_agent_app', "
                                    "CAST(:table_name AS regclass), :privilege)"
                                ),
                                {
                                    "table_name": f"public.{table_name}",
                                    "privilege": privilege,
                                },
                            ) is False
                    assert await connection.scalar(
                        text(
                            "SELECT count(*) FROM information_schema.routine_privileges "
                            "WHERE routine_schema = 'public' "
                            "AND routine_name = "
                            "'enforce_m1a_source_failure_snapshot' "
                            "AND grantee = 'PUBLIC' AND privilege_type = 'EXECUTE'"
                        )
                    ) == 0
                    function_metadata = (
                        await connection.execute(
                            text(
                                "SELECT function_row.prosecdef, "
                                "function_row.proconfig, "
                                "has_function_privilege("
                                "'gtm_agent_app', function_row.oid, 'EXECUTE'), "
                                "EXISTS (SELECT 1 FROM aclexplode(COALESCE("
                                "function_row.proacl, "
                                "acldefault('f', function_row.proowner))) "
                                "AS privilege WHERE privilege.grantee = 0 "
                                "AND privilege.privilege_type = 'EXECUTE') "
                                "FROM pg_proc AS function_row "
                                "WHERE function_row.oid = to_regprocedure("
                                "'public.enforce_m1a_source_failure_snapshot()')"
                            )
                        )
                    ).one()
                    assert function_metadata == (
                        False,
                        ["search_path=pg_catalog, public, pg_temp"],
                        False,
                        False,
                    )
                    manifest_function_metadata = (
                        await connection.execute(
                            text(
                                "SELECT function_row.prosecdef, "
                                "function_row.proconfig, "
                                "has_function_privilege("
                                "'gtm_agent_app', function_row.oid, 'EXECUTE'), "
                                "EXISTS (SELECT 1 FROM aclexplode(COALESCE("
                                "function_row.proacl, "
                                "acldefault('f', function_row.proowner))) "
                                "AS privilege WHERE privilege.grantee = 0 "
                                "AND privilege.privilege_type = 'EXECUTE') "
                                "FROM pg_proc AS function_row "
                                "WHERE function_row.oid = to_regprocedure("
                                "'public.enforce_worker_output_commit_manifest()')"
                            )
                        )
                    ).one()
                    assert manifest_function_metadata == (
                        False,
                        ["search_path=pg_catalog, public, pg_temp"],
                        False,
                        False,
                    )
                    late_guard_metadata = (
                        await connection.execute(
                            text(
                                "SELECT function_row.prosecdef, "
                                "function_row.proconfig, "
                                "has_function_privilege("
                                "'gtm_agent_app', function_row.oid, 'EXECUTE'), "
                                "EXISTS (SELECT 1 FROM aclexplode(COALESCE("
                                "function_row.proacl, "
                                "acldefault('f', function_row.proowner))) "
                                "AS privilege WHERE privilege.grantee = 0 "
                                "AND privilege.privilege_type = 'EXECUTE') "
                                "FROM pg_proc AS function_row "
                                "WHERE function_row.oid = to_regprocedure("
                                "'public.reject_late_worker_output_manifest()')"
                            )
                        )
                    ).one()
                    assert late_guard_metadata == (
                        False,
                        ["search_path=pg_catalog, public, pg_temp"],
                        False,
                        False,
                    )
            finally:
                await engine.dispose()

        asyncio.run(assert_exact_privileges())


def test_postgresql_dossier_requires_exact_evidence_bundle() -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, _config):
        seed = asyncio.run(_seed_evidence(database_url))

        async def insert_without_bundle() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_dossier(connection, seed)
            finally:
                await engine.dispose()

        with pytest.raises(DBAPIError) as raised:
            asyncio.run(insert_without_bundle())
        assert getattr(raised.value.orig, "sqlstate", None) == "23503"


def test_postgresql_manifest_first_deferred_insert_order_succeeds() -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, _config):
        seed = asyncio.run(_seed_evidence(database_url))

        async def insert_complete_pair() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_bundle(connection, seed)
                    await _insert_manifest(connection, seed)
                    await _insert_output_commit(connection, seed)
            finally:
                await engine.dispose()

        asyncio.run(insert_complete_pair())


def test_postgresql_commit_first_manifest_insert_is_rejected_atomically() -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, _config):
        seed = asyncio.run(_seed_evidence(database_url))

        async def insert_commit_first() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_bundle(connection, seed)
                    await _insert_output_commit(connection, seed)
                    await _insert_manifest(connection, seed)
            finally:
                await engine.dispose()

        with pytest.raises(DBAPIError) as raised:
            asyncio.run(insert_commit_first())
        assert getattr(raised.value.orig, "sqlstate", None) == "55000"

        async def assert_rolled_back() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    assert await connection.scalar(
                        text("SELECT count(*) FROM worker_output_commits")
                    ) == 0
                    assert await connection.scalar(
                        text("SELECT count(*) FROM worker_output_commit_manifests")
                    ) == 0
            finally:
                await engine.dispose()

        asyncio.run(assert_rolled_back())


def test_postgresql_new_commit_without_manifest_fails_atomically() -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, _config):
        seed = asyncio.run(_seed_evidence(database_url))

        async def insert_incomplete_commit() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_bundle(connection, seed)
                    await _insert_output_commit(connection, seed)
            finally:
                await engine.dispose()

        with pytest.raises(DBAPIError) as raised:
            asyncio.run(insert_incomplete_commit())
        assert getattr(raised.value.orig, "sqlstate", None) == "55000"

        async def assert_rolled_back() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    assert await connection.scalar(
                        text("SELECT count(*) FROM worker_output_commits")
                    ) == 0
                    assert await connection.scalar(
                        text("SELECT count(*) FROM worker_output_commit_manifests")
                    ) == 0
            finally:
                await engine.dispose()

        asyncio.run(assert_rolled_back())


def test_postgresql_upgrade_preserves_legacy_commit_without_backfill() -> None:
    with _database_at("0016_m1a_evidence_integrity") as (database_url, config):
        seed = asyncio.run(_seed_evidence(database_url))

        async def insert_legacy_commit() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_bundle(connection, seed)
                    await _insert_output_commit(connection, seed)
            finally:
                await engine.dispose()

        asyncio.run(insert_legacy_commit())
        command.upgrade(config, "0017_m1a_dossier_integrity")

        async def late_bind_as_application() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
                    await _insert_manifest(connection, seed)
            finally:
                await engine.dispose()

        with pytest.raises(DBAPIError) as raised:
            asyncio.run(late_bind_as_application())
        assert getattr(raised.value.orig, "sqlstate", None) == "55000"

        async def assert_preserved_without_backfill() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    assert await connection.scalar(
                        text("SELECT count(*) FROM worker_output_commits")
                    ) == 1
                    assert await connection.scalar(
                        text("SELECT count(*) FROM worker_output_commit_manifests")
                    ) == 0
            finally:
                await engine.dispose()

        asyncio.run(assert_preserved_without_backfill())

        async def assert_verifier_still_fails_closed() -> None:
            engine = create_async_engine(database_url)
            session_factory = async_sessionmaker(engine, expire_on_commit=False)
            try:
                async with session_factory() as session:
                    with pytest.raises(
                        LedgerOutputMembershipConflict,
                        match="LEDGER_OUTPUT_MEMBERSHIP_CONFLICT",
                    ):
                        await verify_worker_output_commit_membership(
                            session,
                            tenant_key=seed.tenant_key,
                            task_id=seed.task_id,
                            worker_run_id=seed.worker_run_id,
                            expected_evidence_bundle_version=1,
                        )
            finally:
                await engine.dispose()

        asyncio.run(assert_verifier_still_fails_closed())


def test_postgresql_manifest_is_owner_and_application_append_only() -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, _config):
        seed = asyncio.run(_seed_evidence(database_url))

        async def seed_manifest_as_application() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_bundle(connection, seed)
                    await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
                    await _insert_manifest(connection, seed)
                    await connection.execute(text("RESET ROLE"))
                    await _insert_output_commit(connection, seed)
            finally:
                await engine.dispose()

        asyncio.run(seed_manifest_as_application())
        for as_app_role in (False, True):
            for statement in (
                "UPDATE worker_output_commit_manifests SET manifest_hash = :new_hash "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                "AND worker_run_id = :worker_run_id",
                "DELETE FROM worker_output_commit_manifests "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                "AND worker_run_id = :worker_run_id",
            ):
                error = asyncio.run(
                    _expect_db_error(
                        database_url,
                        statement,
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "worker_run_id": seed.worker_run_id,
                            "new_hash": "c" * 64,
                        },
                        as_app_role=as_app_role,
                    )
                )
                expected = {"42501", "55000"} if as_app_role else {"55000"}
                assert getattr(error.orig, "sqlstate", None) in expected


def test_postgresql_fk_unique_and_app_acl() -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, _config):
        seed = asyncio.run(_seed_evidence(database_url))

        async def insert_valid_fact() -> UUID:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_bundle(connection, seed)
                    return await _insert_source_failure(
                        connection, seed, as_app_role=True
                    )
            finally:
                await engine.dispose()

        source_failure_id = asyncio.run(insert_valid_fact())
        duplicate = asyncio.run(
            _expect_db_error(
                database_url,
                "INSERT INTO research_source_failures "
                "(tenant_key, source_failure_id, task_id, evidence_bundle_version, "
                "source_id, source_locator, connector_name, code, detail, failed_at) "
                "SELECT :insert_tenant_key, :source_failure_id, :task_id, 1, "
                "source.source_id, source.source_locator, source.connector_name, "
                "'NETWORK', 'duplicate', '2026-08-13T10:01:00Z' "
                "FROM sources AS source "
                "WHERE source.tenant_key = :source_tenant_key "
                "AND source.source_id = :source_id",
                {
                    "insert_tenant_key": seed.tenant_key,
                    "source_tenant_key": seed.tenant_key,
                    "source_failure_id": uuid4(),
                    "task_id": seed.task_id,
                    "source_id": seed.source_id,
                },
                as_app_role=True,
            )
        )
        assert getattr(duplicate.orig, "sqlstate", None) == "23505"

        update_error = asyncio.run(
            _expect_db_error(
                database_url,
                "UPDATE research_source_failures SET detail = 'rewritten' "
                "WHERE tenant_key = :tenant_key AND source_failure_id = :failure_id",
                {"tenant_key": seed.tenant_key, "failure_id": source_failure_id},
                as_app_role=True,
            )
        )
        assert getattr(update_error.orig, "sqlstate", None) in {"42501", "55000"}

        delete_error = asyncio.run(
            _expect_db_error(
                database_url,
                "DELETE FROM research_source_failures "
                "WHERE tenant_key = :tenant_key AND source_failure_id = :failure_id",
                {"tenant_key": seed.tenant_key, "failure_id": source_failure_id},
            )
        )
        assert getattr(delete_error.orig, "sqlstate", None) == "55000"

        snapshot_error = asyncio.run(
            _expect_db_error(
                database_url,
                "INSERT INTO research_source_failures "
                "(tenant_key, source_failure_id, task_id, evidence_bundle_version, "
                "source_id, source_locator, connector_name, code, detail, failed_at) "
                "VALUES (:tenant_key, :source_failure_id, :task_id, 1, :source_id, "
                "'https://wrong.invalid/source', 'instagram', 'NETWORK', "
                "'mismatched snapshot', '2026-08-13T10:02:00Z')",
                {
                    "tenant_key": seed.tenant_key,
                    "source_failure_id": uuid4(),
                    "task_id": seed.task_id,
                    "source_id": seed.other_source_id,
                },
                as_app_role=True,
            )
        )
        assert getattr(snapshot_error.orig, "sqlstate", None) == "55000"


def test_postgresql_owner_cannot_mutate_existing_dossier() -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, _config):
        seed = asyncio.run(_seed_evidence(database_url))

        async def seed_dossier() -> UUID:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_bundle(connection, seed)
                    return await _insert_dossier(connection, seed)
            finally:
                await engine.dispose()

        dossier_id = asyncio.run(seed_dossier())
        for statement in (
            "UPDATE research_dossier_versions SET task_status = 'PARTIAL' "
            "WHERE tenant_key = :tenant_key AND dossier_id = :dossier_id",
            "DELETE FROM research_dossier_versions "
            "WHERE tenant_key = :tenant_key AND dossier_id = :dossier_id",
        ):
            error = asyncio.run(
                _expect_db_error(
                    database_url,
                    statement,
                    {"tenant_key": seed.tenant_key, "dossier_id": dossier_id},
                )
            )
            assert getattr(error.orig, "sqlstate", None) == "55000"


@pytest.mark.parametrize("fact_kind", ["source_failure", "dossier", "manifest"])
def test_postgresql_nonempty_downgrade_refuses_and_preserves_facts(
    fact_kind: str,
) -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, config):
        seed = asyncio.run(_seed_evidence(database_url))

        async def seed_fact() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_bundle(connection, seed)
                    if fact_kind == "source_failure":
                        await _insert_source_failure(connection, seed)
                    elif fact_kind == "dossier":
                        await _insert_dossier(connection, seed)
                    else:
                        await _insert_manifest(connection, seed)
                        await _insert_output_commit(connection, seed)
            finally:
                await engine.dispose()

        asyncio.run(seed_fact())
        with pytest.raises(DBAPIError, match="0017 downgrade refused"):
            command.downgrade(config, "0016_m1a_evidence_integrity")

        async def assert_preserved() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    assert await connection.scalar(
                        text("SELECT version_num FROM alembic_version")
                    ) == "0017_m1a_dossier_integrity"
                    table_name = (
                        "research_source_failures"
                        if fact_kind == "source_failure"
                        else (
                            "research_dossier_versions"
                            if fact_kind == "dossier"
                            else "worker_output_commit_manifests"
                        )
                    )
                    assert await connection.scalar(
                        text(f"SELECT count(*) FROM {table_name}")
                    ) == 1
            finally:
                await engine.dispose()

        asyncio.run(assert_preserved())
