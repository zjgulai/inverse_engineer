from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import json
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from types import ModuleType
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.script import ScriptDirectory
from sqlalchemy import CheckConstraint, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import create_async_engine

import app.db.models as model_registry
from app.db.base import Base
from app.evidence.contracts import (
    CounterevidenceCategory,
    CounterevidenceRecord,
)
from app.evidence.ledger import (
    _compute_membership_manifest_hash,
    _logical_hash,
)
from app.models.contracts import ModelBudget, canonical_typed_model_output
from app.workers.contracts import (
    CounterreviewAttestation,
    WorkerExecutionContextSeed,
    WorkerExecutionSpec,
    WorkerInput,
    canonical_worker_execution_spec_hash,
    canonical_worker_execution_spec_json,
)
from app.workers.red_team import RedTeamDraft
from tests.integration.db.test_m1a_evidence_integrity_schema import (
    HASH_A,
    HASH_B,
    SeededEvidence,
    _database_at,
    _seed_evidence,
)

MIGRATION_PATH = Path("migrations/versions/0018_m1a_worker_execution_integrity.py")


def _load_migration() -> ModuleType:
    assert MIGRATION_PATH.is_file(), "0018 worker-execution migration is absent"
    spec = importlib.util.spec_from_file_location("m1a_worker_execution_integrity", MIGRATION_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_offline_migration_is_exact_0018_after_frozen_0017() -> None:
    migration = _load_migration()

    assert migration.revision == "0018_m1a_worker_execution"
    assert migration.down_revision == "0017_m1a_dossier_integrity"


def test_offline_metadata_registers_bundle_members_and_typed_model_outputs() -> None:
    assert model_registry is not None
    assert "research_evidence_bundle_members" in Base.metadata.tables
    assert "worker_model_outputs" in Base.metadata.tables


def test_offline_counterevidence_table_has_v2_integrity_columns() -> None:
    table = Base.metadata.tables["counterevidence_reviews"]

    assert {
        "evidence_bundle_version",
        "schema_version",
        "result_hash",
    } <= set(table.c.keys())


def test_offline_bundle_members_bind_exact_material_coordinates() -> None:
    table = Base.metadata.tables["research_evidence_bundle_members"]

    assert tuple(column.name for column in table.primary_key.columns) == (
        "tenant_key",
        "task_id",
        "evidence_bundle_version",
        "chunk_id",
    )
    assert {
        "source_id",
        "root_source_id",
        "source_revision_id",
        "resource_id",
        "source_locator",
        "content_hash",
        "locator_hash",
        "event_time",
        "captured_at",
    } <= set(table.c.keys())
    foreign_keys = {
        (
            tuple(element.parent.name for element in constraint.elements),
            tuple(element.target_fullname for element in constraint.elements),
        )
        for constraint in table.foreign_key_constraints
    }
    assert (
        ("tenant_key", "task_id", "evidence_bundle_version"),
        (
            "research_evidence_bundle_versions.tenant_key",
            "research_evidence_bundle_versions.task_id",
            "research_evidence_bundle_versions.evidence_bundle_version",
        ),
    ) in foreign_keys
    assert (
        ("tenant_key", "source_id", "source_revision_id"),
        (
            "source_revisions.tenant_key",
            "source_revisions.source_id",
            "source_revisions.source_revision_id",
        ),
    ) in foreign_keys
    assert (
        ("tenant_key", "chunk_id", "source_revision_id"),
        ("chunks.tenant_key", "chunks.chunk_id", "chunks.source_revision_id"),
    ) in foreign_keys


def test_offline_typed_model_output_has_exact_replay_identity_and_hashes() -> None:
    table = Base.metadata.tables["worker_model_outputs"]

    assert tuple(column.name for column in table.primary_key.columns) == (
        "tenant_key",
        "task_id",
        "typed_output_id",
    )
    assert {
        "origin_worker_run_id",
        "model_run_id",
        "request_id",
        "input_hash",
        "prompt_hash",
        "prompt_template_version",
        "output_schema_name",
        "output_schema_version",
        "output_payload",
        "output_hash",
    } <= set(table.c.keys())
    checks = "\n".join(
        str(constraint.sqltext)
        for constraint in table.constraints
        if isinstance(constraint, CheckConstraint)
    )
    assert "input_hash ~ '^[0-9a-f]{64}$'" in checks
    assert "prompt_hash ~ '^[0-9a-f]{64}$'" in checks
    assert "output_hash ~ '^[0-9a-f]{64}$'" in checks
    assert "jsonb_typeof(output_payload) = 'object'" in checks


def test_offline_typed_model_output_identity_survives_worker_retry() -> None:
    table = Base.metadata.tables["worker_model_outputs"]

    assert {
        "typed_output_id",
        "work_item_id",
        "origin_worker_run_id",
        "model_run_id",
        "request_id",
        "input_hash",
        "output_hash",
    } <= set(table.c.keys())
    assert "worker_run_id" not in table.c
    unique_columns = {
        tuple(column.name for column in constraint.columns)
        for constraint in table.constraints
        if constraint.__class__.__name__ == "UniqueConstraint"
    }
    assert (
        "tenant_key",
        "task_id",
        "work_item_id",
        "execution_spec_hash",
    ) in unique_columns
    assert ("tenant_key", "task_id", "origin_worker_run_id") in unique_columns
    assert ("tenant_key", "task_id", "model_run_id") in unique_columns

    uses = Base.metadata.tables["worker_model_output_uses"]
    assert tuple(column.name for column in uses.primary_key.columns) == (
        "tenant_key",
        "task_id",
        "worker_run_id",
    )
    assert {"typed_output_id", "work_item_id", "execution_spec_hash"} <= set(uses.c.keys())


def test_offline_worker_model_budget_authority_is_exact_and_source_once() -> None:
    reservations = Base.metadata.tables["budget_reservations"]
    assert {
        "work_item_id",
        "worker_run_id",
        "attempt",
        "execution_spec_hash",
        "worker_model_policy_hash",
        "evidence_bundle_version",
    } <= set(reservations.c.keys())

    model_runs = Base.metadata.tables["model_runs"]
    assert {
        "work_item_id",
        "execution_spec_hash",
        "budget_reservation_id",
    } <= set(model_runs.c.keys())

    binding = Base.metadata.tables["research_bundle_budget_reservations"]
    assert tuple(column.name for column in binding.primary_key.columns) == (
        "tenant_key",
        "task_id",
        "evidence_bundle_version",
    )
    assert {"reservation_id", "distinct_source_count"} <= set(binding.c.keys())


def test_offline_0018_contains_worker_budget_and_retry_guards() -> None:
    source = MIGRATION_PATH.read_text(encoding="utf-8")

    for token in (
        "origin_worker_run_id",
        "worker_model_output_uses",
        "budget_reservation_id",
        "research_bundle_budget_reservations",
        "enforce_worker_budget_reservation_binding",
        "enforce_worker_model_run_budget_binding",
        "enforce_bundle_budget_reservation_binding",
        "worker_model_outputs_retry_stable_identity",
        "item.lease_expires_at > statement_timestamp()",
        "Bundle membership is frozen after budget binding",
        "FROM public.research_evidence_bundle_versions AS frozen_bundle",
        "NEW.cost_usd <= reservation.estimated_cost_usd",
        "NEW.input_source_ids = ARRAY(",
        "enforce_worker_model_run_typed_output_required",
        "budget_reservations_worker_update_guard",
        "frozen Bundle source set",
        "Legacy budget reservation cannot become Worker authority",
    ):
        assert token in source
    assert source.count("FROM public.research_evidence_bundle_versions AS frozen_bundle") == 2


def test_offline_worker_budget_guard_parenthesizes_case_expression() -> None:
    source = MIGRATION_PATH.read_text(encoding="utf-8")
    function_source = source.split(
        "CREATE FUNCTION public.enforce_worker_budget_reservation_binding()",
        maxsplit=1,
    )[1].split("CREATE TRIGGER budget_reservations_worker_binding", maxsplit=1)[0]
    compact = "".join(function_source.split())

    assert "NEW.source_slots<>(CASEWHENalready_boundTHEN0ELSErequired_sourcesEND)" in compact


def test_offline_worker_bound_model_run_cannot_use_unknown_request_id() -> None:
    source = MIGRATION_PATH.read_text(encoding="utf-8")
    function_source = source.split(
        "CREATE FUNCTION public.enforce_worker_model_run_budget_binding()",
        maxsplit=1,
    )[1].split("CREATE TRIGGER model_runs_worker_budget_binding", maxsplit=1)[0]
    legacy_branch = function_source.split("IF NOT EXISTS (", maxsplit=1)[1].split(
        "IF EXISTS (", maxsplit=1
    )[0]

    assert "NEW.work_item_id IS NOT NULL" in legacy_branch
    assert "Worker ModelRun request does not bind an execution WorkerRun" in legacy_branch


def test_offline_worker_dependencies_are_immutable_after_dispatch() -> None:
    source = MIGRATION_PATH.read_text(encoding="utf-8")

    assert "enforce_worker_dependency_target_pending" in source
    assert "Worker dependency target is no longer pending" in source
    assert "research_work_item_dependencies_target_pending" in source


def test_offline_v2_manifest_is_parallel_and_contains_counterreviews() -> None:
    table = Base.metadata.tables["worker_output_commit_manifests_v2"]

    assert tuple(column.name for column in table.primary_key.columns) == (
        "tenant_key",
        "task_id",
        "worker_run_id",
    )
    checks = "\n".join(
        str(constraint.sqltext)
        for constraint in table.constraints
        if isinstance(constraint, CheckConstraint)
    )
    assert "schema_version = 'worker-output-membership-v2'" in checks
    assert "counterevidence_review_ids" in checks


def test_offline_r6_execution_spec_and_model_output_binding_are_registered() -> None:
    assert "research_worker_execution_specs" in Base.metadata.tables
    spec_table = Base.metadata.tables["research_worker_execution_specs"]
    assert tuple(column.name for column in spec_table.primary_key.columns) == (
        "tenant_key",
        "task_id",
        "work_item_id",
    )
    assert {
        "schema_version",
        "work_kind",
        "approved_subquestion_id",
        "evidence_bundle_version",
        "spec_payload_json",
        "spec_hash",
    } <= set(spec_table.c.keys())
    assert "execution_spec_hash" in Base.metadata.tables["worker_model_outputs"].c


def test_offline_r6_worker_model_policy_is_exact_and_spec_bound() -> None:
    assert "research_worker_model_policies" in Base.metadata.tables
    policy = Base.metadata.tables["research_worker_model_policies"]
    assert tuple(column.name for column in policy.primary_key.columns) == (
        "tenant_key",
        "policy_id",
    )
    assert {
        "schema_version",
        "work_kind",
        "max_input_tokens",
        "max_output_tokens",
        "single_call_cost_cap_usd",
        "wall_time_cap_seconds",
        "policy_payload_json",
        "policy_hash",
    } <= set(policy.c.keys())
    checks = "\n".join(
        str(constraint.sqltext)
        for constraint in policy.constraints
        if isinstance(constraint, CheckConstraint)
    )
    assert "max_input_tokens > 0" in checks
    assert "max_output_tokens > 0" in checks
    assert "single_call_cost_cap_usd > 0" in checks
    assert "wall_time_cap_seconds > 0" in checks
    assert "policy_hash ~ '^[0-9a-f]{64}$'" in checks

    spec = Base.metadata.tables["research_worker_execution_specs"]
    assert {"worker_model_policy_id", "worker_model_policy_hash"} <= set(spec.c.keys())
    foreign_keys = {
        (
            tuple(element.parent.name for element in constraint.elements),
            tuple(element.target_fullname for element in constraint.elements),
        )
        for constraint in spec.foreign_key_constraints
    }
    assert (
        ("tenant_key", "worker_model_policy_id"),
        (
            "research_worker_model_policies.tenant_key",
            "research_worker_model_policies.policy_id",
        ),
    ) in foreign_keys


def test_offline_r6_policy_source_has_no_default_or_backfill_and_is_guarded() -> None:
    source = MIGRATION_PATH.read_text(encoding="utf-8")

    assert '"research_worker_model_policies"' in source
    assert "m1a-worker-model-policy-v1" in source
    assert "research_worker_model_policies_append_only" in source
    assert "enforce_worker_model_policy_binding" in source
    assert "worker_model_policy_id" in source
    assert "worker_model_policy_hash" in source
    assert "GRANT SELECT ON TABLE public.research_worker_model_policies" in source
    assert "INSERT INTO public.research_worker_model_policies" not in source
    assert "0018 facts are nonempty; forward fix is required" in source


def test_offline_r6_attestation_is_append_only_v2_membership() -> None:
    assert "worker_counterreview_attestations" in Base.metadata.tables
    attestation = Base.metadata.tables["worker_counterreview_attestations"]
    assert {
        "attestation_id",
        "worker_run_id",
        "execution_spec_hash",
        "schema_version",
        "result_payload",
        "result_hash",
    } <= set(attestation.c.keys())
    manifest = Base.metadata.tables["worker_output_commit_manifests_v2"]
    checks = "\n".join(
        str(constraint.sqltext)
        for constraint in manifest.constraints
        if isinstance(constraint, CheckConstraint)
    )
    assert "counterreview_attestation_ids" in checks


def test_offline_r6_migration_has_fixed_search_path_spec_and_domain_guards() -> None:
    source = MIGRATION_PATH.read_text(encoding="utf-8")

    assert '"research_worker_execution_specs"' in source
    assert '"worker_counterreview_attestations"' in source
    assert "execution_spec_hash" in source
    assert "counterreview_attestation_ids" in source
    assert "CREATE FUNCTION public.enforce_worker_execution_spec_binding()" in source
    assert "CREATE FUNCTION public.enforce_worker_model_execution_spec_binding()" in source
    assert "CREATE FUNCTION public.enforce_red_team_counterreview_owner()" in source
    assert "research_worker_execution_specs_append_only" in source
    assert "worker_counterreview_attestations_append_only" in source
    assert "SET search_path = pg_catalog, public, pg_temp" in source
    assert "GRANT SELECT, INSERT" in source


def test_offline_migration_enforces_append_only_acl_and_v2_commit_gate() -> None:
    source = MIGRATION_PATH.read_text(encoding="utf-8")

    for table_name in (
        "research_evidence_bundle_members",
        "worker_model_outputs",
        "worker_output_commit_manifests_v2",
        "counterevidence_reviews",
    ):
        assert f'"{table_name}",' in source
    assert 'f"CREATE TRIGGER {table_name}_append_only "' in source
    assert "CREATE CONSTRAINT TRIGGER worker_output_commit_manifest_v2_required" in source
    assert "AFTER INSERT ON public.worker_output_commits" in source
    assert "CREATE TRIGGER worker_output_commit_manifests_v2_no_late_binding" in source
    assert "BEFORE INSERT ON public.worker_output_commit_manifests_v2" in source
    assert "CREATE TRIGGER counterevidence_reviews_v2_insert_guard" in source
    assert "GRANT SELECT, INSERT" in source
    assert "REVOKE ALL" in source
    assert "FROM PUBLIC" in source
    assert "SECURITY INVOKER" in source
    assert "SET search_path = pg_catalog, public, pg_temp" in source


def test_offline_migration_has_snapshot_guards_and_safe_downgrade() -> None:
    source = MIGRATION_PATH.read_text(encoding="utf-8")

    assert "CREATE FUNCTION public.enforce_m1a_bundle_member_snapshot()" in source
    assert "JOIN public.chunks AS chunk" in source
    assert "JOIN public.source_revisions AS revision" in source
    assert "JOIN public.sources AS source" in source
    assert "JOIN public.source_sync_state AS sync" in source
    assert "CREATE FUNCTION public.enforce_worker_model_output_binding()" in source
    assert "FROM public.model_runs AS model_run" in source
    assert "0018 facts are nonempty; forward fix is required" in source
    assert 'endswith("_test")' in source


def test_postgresql_0017_to_0018_empty_upgrade_and_downgrade() -> None:
    with _database_at("0017_m1a_dossier_integrity") as (database_url, config):
        command.upgrade(config, "0018_m1a_worker_execution")

        async def assert_upgraded() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    assert (
                        await connection.scalar(text("SELECT version_num FROM alembic_version"))
                        == "0018_m1a_worker_execution"
                    )
                    for table_name in (
                        "research_evidence_bundle_members",
                        "worker_model_outputs",
                        "worker_output_commit_manifests_v2",
                    ):
                        assert (
                            await connection.scalar(
                                text("SELECT to_regclass(:table_name)"),
                                {"table_name": f"public.{table_name}"},
                            )
                            == table_name
                        )
            finally:
                await engine.dispose()

        asyncio.run(assert_upgraded())
        command.downgrade(config, "0017_m1a_dossier_integrity")


def test_postgresql_0015_to_head_preserves_baseline_fact_and_catalog() -> None:
    with _database_at("0015_runtime_integrity_replay") as (database_url, config):
        tenant_key = f"m1a-whole-chain-{uuid4()}"

        async def seed_baseline_fact() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await connection.execute(
                        text(
                            "INSERT INTO tenants (tenant_key, display_name) "
                            "VALUES (:tenant_key, 'M1-A whole-chain replay')"
                        ),
                        {"tenant_key": tenant_key},
                    )
            finally:
                await engine.dispose()

        asyncio.run(seed_baseline_fact())
        command.upgrade(config, "head")

        async def assert_head_and_preserved_fact() -> None:
            current_head = ScriptDirectory.from_config(config).get_current_head()
            assert current_head is not None
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    assert await connection.scalar(
                        text("SELECT version_num FROM alembic_version")
                    ) == current_head
                    assert await connection.scalar(
                        text(
                            "SELECT display_name FROM tenants "
                            "WHERE tenant_key = :tenant_key"
                        ),
                        {"tenant_key": tenant_key},
                    ) == "M1-A whole-chain replay"
                    for table_name in (
                        "metric_requests",
                        "research_source_failures",
                        "research_evidence_bundle_members",
                    ):
                        assert await connection.scalar(
                            text("SELECT to_regclass(:table_name)"),
                            {"table_name": f"public.{table_name}"},
                        ) == table_name
            finally:
                await engine.dispose()

        asyncio.run(assert_head_and_preserved_fact())
        command.check(config)


def test_postgresql_0018_application_acl_is_exact() -> None:
    with _database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def assert_acl() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    for table_name in (
                        "research_evidence_bundle_members",
                        "worker_model_outputs",
                        "worker_output_commit_manifests_v2",
                        "counterevidence_reviews",
                    ):
                        privileges = set(
                            (
                                await connection.execute(
                                    text(
                                        "SELECT privilege_type FROM "
                                        "information_schema.table_privileges "
                                        "WHERE table_schema = 'public' "
                                        "AND table_name = :table_name "
                                        "AND grantee = 'gtm_agent_app'"
                                    ),
                                    {"table_name": table_name},
                                )
                            ).scalars()
                        )
                        assert privileges == {"SELECT", "INSERT"}
                        assert (
                            await connection.scalar(
                                text(
                                    "SELECT has_table_privilege('gtm_agent_app', "
                                    "CAST(:table_name AS regclass), 'UPDATE, DELETE')"
                                ),
                                {"table_name": f"public.{table_name}"},
                            )
                            is False
                        )
            finally:
                await engine.dispose()

        asyncio.run(assert_acl())


def test_postgresql_dependency_edges_freeze_before_dispatch() -> None:
    with _database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):
        seed = asyncio.run(_seed_bundle(database_url))

        async def assert_dependency_fence() -> None:
            engine = create_async_engine(database_url)
            predecessor_id = uuid4()
            pending_target_id = uuid4()
            dispatched_target_id = uuid4()
            try:
                async with engine.begin() as connection:
                    for work_item_id, work_kind, dispatch_ready in (
                        (predecessor_id, "channel_radar", False),
                        (pending_target_id, "opportunity_scoring", False),
                        (dispatched_target_id, "opportunity_scoring", True),
                    ):
                        await connection.execute(
                            text(
                                "INSERT INTO research_work_items "
                                "(tenant_key, work_item_id, task_id, work_item_key, "
                                "work_kind, state, payload_hash, attempt, max_attempts, "
                                "dispatch_ready_at) VALUES "
                                "(:tenant_key, :work_item_id, :task_id, :work_item_key, "
                                ":work_kind, 'pending', :payload_hash, 1, 3, "
                                "CASE WHEN :dispatch_ready THEN statement_timestamp() "
                                "ELSE NULL END)"
                            ),
                            {
                                "tenant_key": seed.tenant_key,
                                "work_item_id": work_item_id,
                                "task_id": seed.task_id,
                                "work_item_key": f"dependency-fence-{work_item_id}",
                                "work_kind": work_kind,
                                "payload_hash": f"{work_item_id.int:064x}"[-64:],
                                "dispatch_ready": dispatch_ready,
                            },
                        )

                async with engine.begin() as connection:
                    await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
                    await connection.execute(
                        text(
                            "INSERT INTO research_work_item_dependencies "
                            "(tenant_key, task_id, work_item_id, "
                            "depends_on_work_item_id) VALUES "
                            "(:tenant_key, :task_id, :target_id, :predecessor_id)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "target_id": pending_target_id,
                            "predecessor_id": predecessor_id,
                        },
                    )

                with pytest.raises(DBAPIError) as rejected:
                    async with engine.begin() as connection:
                        await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
                        await connection.execute(
                            text(
                                "INSERT INTO research_work_item_dependencies "
                                "(tenant_key, task_id, work_item_id, "
                                "depends_on_work_item_id) VALUES "
                                "(:tenant_key, :task_id, :target_id, :predecessor_id)"
                            ),
                            {
                                "tenant_key": seed.tenant_key,
                                "task_id": seed.task_id,
                                "target_id": dispatched_target_id,
                                "predecessor_id": predecessor_id,
                            },
                        )
                assert getattr(rejected.value.orig, "sqlstate", None) == "55000"
            finally:
                await engine.dispose()

        asyncio.run(assert_dependency_fence())


def test_postgresql_r6_schema_and_application_acl_are_exact() -> None:
    with _database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def assert_schema_and_acl() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    assert (
                        await connection.scalar(
                            text("SELECT to_regclass('public.research_worker_execution_specs')")
                        )
                        == "research_worker_execution_specs"
                    )
                    assert (
                        await connection.scalar(
                            text("SELECT to_regclass('public.worker_counterreview_attestations')")
                        )
                        == "worker_counterreview_attestations"
                    )
                    model_output_columns = set(
                        (
                            await connection.execute(
                                text(
                                    "SELECT column_name FROM "
                                    "information_schema.columns WHERE "
                                    "table_schema = 'public' AND "
                                    "table_name = 'worker_model_outputs'"
                                )
                            )
                        ).scalars()
                    )
                    assert "execution_spec_hash" in model_output_columns
                    for table_name in (
                        "research_worker_execution_specs",
                        "worker_counterreview_attestations",
                    ):
                        privileges = set(
                            (
                                await connection.execute(
                                    text(
                                        "SELECT privilege_type FROM "
                                        "information_schema.table_privileges "
                                        "WHERE table_schema = 'public' "
                                        "AND table_name = :table_name "
                                        "AND grantee = 'gtm_agent_app'"
                                    ),
                                    {"table_name": table_name},
                                )
                            ).scalars()
                        )
                        assert privileges == {"SELECT", "INSERT"}
            finally:
                await engine.dispose()

        asyncio.run(assert_schema_and_acl())


def _r6_worker_model_policy_payload(
    policy_id: UUID,
    *,
    work_kind: str = "channel_radar",
) -> str:
    payload = {
        "schema_version": "m1a-worker-model-policy-v1",
        "policy_id": str(policy_id),
        "work_kind": work_kind,
        "max_input_tokens": 4096,
        "max_output_tokens": 1024,
        "single_call_cost_cap_usd": "1.25",
        "wall_time_cap_seconds": 90,
    }
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def _r6_worker_model_policy_hash(payload_json: str) -> str:
    return hashlib.sha256(
        b"m1a-worker-model-policy-v1\0" + payload_json.encode("utf-8")
    ).hexdigest()


async def _insert_r6_worker_model_policy(
    database_url: str,
    *,
    tenant_key: str,
    work_kind: str = "channel_radar",
) -> tuple[UUID, str]:
    policy_id = uuid4()
    payload_json = _r6_worker_model_policy_payload(policy_id, work_kind=work_kind)
    policy_hash = _r6_worker_model_policy_hash(payload_json)
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO research_worker_model_policies "
                    "(tenant_key, policy_id, schema_version, work_kind, "
                    "max_input_tokens, max_output_tokens, "
                    "single_call_cost_cap_usd, wall_time_cap_seconds, "
                    "policy_payload_json, policy_hash) VALUES "
                    "(:tenant_key, :policy_id, 'm1a-worker-model-policy-v1', "
                    ":work_kind, 4096, 1024, 1.25, 90, :payload_json, :policy_hash)"
                ),
                {
                    "tenant_key": tenant_key,
                    "policy_id": policy_id,
                    "work_kind": work_kind,
                    "payload_json": payload_json,
                    "policy_hash": policy_hash,
                },
            )
    finally:
        await engine.dispose()
    return policy_id, policy_hash


async def _seed_r6_channel_model_run(
    database_url: str,
    seed: SeededEvidence,
) -> tuple[UUID, UUID, UUID, str]:
    from tests.integration.workers.test_red_team_ledger_binding import (
        _reserve_exact_worker_model,
        _seed_approved_budget,
    )

    policy_id, policy_hash = await _insert_r6_worker_model_policy(
        database_url,
        tenant_key=seed.tenant_key,
    )
    work_item_id = uuid4()
    worker_run_id = uuid4()
    lease_generation = uuid4()
    spec = WorkerExecutionSpec.model_validate_json(
        _r6_execution_spec_payload(
            seed,
            work_item_id,
            policy_id=policy_id,
            policy_hash=policy_hash,
        )
    )
    spec_payload = canonical_worker_execution_spec_json(spec)
    spec_hash = canonical_worker_execution_spec_hash(spec)
    engine = create_async_engine(database_url)
    try:
        await _seed_approved_budget(engine, seed)
        async with engine.begin() as connection:
            await _insert_bundle_member(connection, seed)
            await connection.execute(
                text(
                    "INSERT INTO research_work_items "
                    "(tenant_key, work_item_id, task_id, work_item_key, work_kind, "
                    "state, payload_hash, attempt, max_attempts) VALUES "
                    "(:tenant_key, :work_item_id, :task_id, :work_item_key, "
                    "'channel_radar', 'pending', :spec_hash, 1, 3)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "work_item_id": work_item_id,
                    "task_id": seed.task_id,
                    "work_item_key": f"r6-typed-{work_item_id}",
                    "spec_hash": spec_hash,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO research_worker_execution_specs "
                    "(tenant_key, task_id, work_item_id, schema_version, work_kind, "
                    "approved_subquestion_id, evidence_bundle_version, "
                    "worker_model_policy_id, worker_model_policy_hash, "
                    "spec_payload_json, spec_hash) VALUES "
                    "(:tenant_key, :task_id, :work_item_id, "
                    "'m1a-worker-execution-spec-v1', 'channel_radar', "
                    ":subquestion_id, 1, :policy_id, :policy_hash, "
                    ":spec_payload, :spec_hash)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "work_item_id": work_item_id,
                    "subquestion_id": seed.subquestion_id,
                    "policy_id": policy_id,
                    "policy_hash": policy_hash,
                    "spec_payload": spec_payload,
                    "spec_hash": spec_hash,
                },
            )
            await connection.execute(
                text(
                    "UPDATE research_work_items SET state = 'running', "
                    "lease_owner = 'channel_radar', "
                    "lease_generation = :lease_generation, "
                    "lease_expires_at = statement_timestamp() + interval '5 minutes', "
                    "last_heartbeat_at = statement_timestamp(), "
                    "started_at = statement_timestamp(), dispatch_ready_at = NULL "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND work_item_id = :work_item_id"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "work_item_id": work_item_id,
                    "lease_generation": lease_generation,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO research_worker_runs "
                    "(tenant_key, worker_run_id, task_id, work_item_id, worker_name, "
                    "attempt, status, input_hash) VALUES "
                    "(:tenant_key, :worker_run_id, :task_id, :work_item_id, "
                    "'channel_radar', 1, 'running', :spec_hash)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "worker_run_id": worker_run_id,
                    "task_id": seed.task_id,
                    "work_item_id": work_item_id,
                    "spec_hash": spec_hash,
                },
            )
        reservation_id = await _reserve_exact_worker_model(
            engine,
            seed=seed,
            worker_run_id=worker_run_id,
            spec=spec,
            input_hash=HASH_A,
        )
    finally:
        await engine.dispose()
    return work_item_id, worker_run_id, reservation_id, spec_hash


def test_postgresql_r6_worker_model_policy_has_no_backfill_exact_acl_and_append_only() -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):
        seed = asyncio.run(_seed_bundle(database_url))

        async def exercise() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    assert (
                        await connection.scalar(
                            text("SELECT count(*) FROM research_worker_model_policies")
                        )
                        == 0
                    )
                    privileges = set(
                        (
                            await connection.execute(
                                text(
                                    "SELECT privilege_type FROM "
                                    "information_schema.table_privileges "
                                    "WHERE table_schema = 'public' "
                                    "AND table_name = 'research_worker_model_policies' "
                                    "AND grantee = 'gtm_agent_app'"
                                )
                            )
                        ).scalars()
                    )
                    assert privileges == {"SELECT"}

                policy_id, _policy_hash = await _insert_r6_worker_model_policy(
                    database_url,
                    tenant_key=seed.tenant_key,
                )
                with pytest.raises(DBAPIError) as mutation:
                    async with engine.begin() as connection:
                        await connection.execute(
                            text(
                                "UPDATE research_worker_model_policies "
                                "SET max_input_tokens = 8192 "
                                "WHERE tenant_key = :tenant_key AND policy_id = :policy_id"
                            ),
                            {"tenant_key": seed.tenant_key, "policy_id": policy_id},
                        )
                assert getattr(mutation.value.orig, "sqlstate", None) == "55000"

                denied_id = uuid4()
                denied_payload = _r6_worker_model_policy_payload(denied_id, work_kind="voc_jtbd")
                with pytest.raises(DBAPIError) as denied:
                    async with engine.begin() as connection:
                        await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
                        await connection.execute(
                            text(
                                "INSERT INTO research_worker_model_policies "
                                "(tenant_key, policy_id, schema_version, work_kind, "
                                "max_input_tokens, max_output_tokens, "
                                "single_call_cost_cap_usd, wall_time_cap_seconds, "
                                "policy_payload_json, policy_hash) VALUES "
                                "(:tenant_key, :policy_id, "
                                "'m1a-worker-model-policy-v1', 'voc_jtbd', "
                                "4096, 1024, 1.25, 90, :payload_json, :policy_hash)"
                            ),
                            {
                                "tenant_key": seed.tenant_key,
                                "policy_id": denied_id,
                                "payload_json": denied_payload,
                                "policy_hash": _r6_worker_model_policy_hash(denied_payload),
                            },
                        )
                assert getattr(denied.value.orig, "sqlstate", None) == "42501"
            finally:
                await engine.dispose()

        asyncio.run(exercise())


def _r6_execution_spec_payload(
    seed: SeededEvidence,
    work_item_id: UUID,
    *,
    policy_id: UUID,
    policy_hash: str,
    source_id: UUID | None = None,
) -> str:
    source_id = source_id or seed.source_id
    payload = {
        "schema_version": "m1a-worker-execution-spec-v1",
        "task_id": str(seed.task_id),
        "work_item_id": str(work_item_id),
        "work_kind": "channel_radar",
        "approved_subquestion_id": str(seed.subquestion_id),
        "worker_model_policy_id": str(policy_id),
        "worker_model_policy_hash": policy_hash,
        "worker_input": {
            "task_id": str(seed.task_id),
            "subquestion_id": str(seed.subquestion_id),
            "objective": "Analyze the approved subquestion.",
            "allowed_source_ids": [str(source_id)],
            "source_budget": 1,
            "model_budget": {
                "max_input_tokens": 100,
                "max_output_tokens": 100,
                "max_cost_usd": "1",
                "max_wall_seconds": 30,
            },
            "required_output_claim_types": ["fact"],
        },
        "context_seed": {
            "market_country": "US",
            "market_locale": "en-US",
            "market_currency": "USD",
            "market_timezone": "UTC",
            "time_start": "2026-01-01T00:00:00+00:00",
            "time_end": "2026-02-01T00:00:00+00:00",
            "allowed_connectors": ["web"],
            "evidence_bundle_version": 1,
            "deadline": None,
            "prior_claim_ids": [],
            "high_impact_claim_ids": [],
        },
    }
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def _r6_execution_spec_hash(payload_json: str) -> str:
    return hashlib.sha256(
        b"m1a-worker-execution-spec-v1\0" + payload_json.encode("utf-8")
    ).hexdigest()


@dataclass(frozen=True)
class _RedTeamCommitSeed:
    worker_run_id: UUID
    model_run_id: UUID
    review_id: UUID
    attestation_id: UUID
    spec_hash: str


async def _insert_r6_red_team_v2_commit(
    database_url: str,
    seed: SeededEvidence,
    *,
    review_id: UUID | None = None,
) -> _RedTeamCommitSeed:
    from app.db.session import create_session_factory
    from app.research.budget import settle_worker_model_reservation_in_session
    from tests.integration.workers.test_red_team_ledger_binding import (
        _reserve_exact_worker_model,
        _seed_approved_budget,
    )

    policy_id, policy_hash = await _insert_r6_worker_model_policy(
        database_url,
        tenant_key=seed.tenant_key,
        work_kind="red_team",
    )
    work_item_id = uuid4()
    worker_run_id = uuid4()
    model_run_id = uuid4()
    lease_generation = uuid4()
    review_id = review_id or uuid4()
    attestation_id = uuid4()
    spec = WorkerExecutionSpec(
        schema_version="m1a-worker-execution-spec-v1",
        task_id=seed.task_id,
        work_item_id=work_item_id,
        work_kind="red_team",
        approved_subquestion_id=seed.subquestion_id,
        worker_model_policy_id=policy_id,
        worker_model_policy_hash=policy_hash,
        worker_input=WorkerInput(
            task_id=seed.task_id,
            subquestion_id=seed.subquestion_id,
            objective="Counter-search the exact high-impact Claim.",
            allowed_source_ids=(seed.source_id,),
            source_budget=1,
            model_budget=ModelBudget(
                max_input_tokens=1_000,
                max_output_tokens=500,
                max_cost_usd=Decimal("1"),
                max_wall_seconds=60,
            ),
            required_output_claim_types=(),
        ),
        context_seed=WorkerExecutionContextSeed(
            market_country="US",
            market_locale="en-US",
            market_currency="USD",
            market_timezone="UTC",
            time_start=datetime(2026, 7, 1, tzinfo=UTC),
            time_end=datetime(2026, 8, 1, tzinfo=UTC),
            allowed_connectors=("web",),
            evidence_bundle_version=1,
            deadline=None,
            prior_claim_ids=(seed.claim_id,),
            high_impact_claim_ids=(seed.claim_id,),
        ),
    )
    spec_hash = canonical_worker_execution_spec_hash(spec)
    evidence_reference = json.dumps(
        {
            "case_id": f"schema-red-team-{seed.claim_id}",
            "finding_code": "causal_overreach",
            "disposition": "contested",
            "reason_code": "COUNTER_SEARCH_CAUSAL_OVERREACH",
            "epistemic_limitation": "Causality remains unverified.",
            "required_fields": {"support_count": "1"},
        },
        sort_keys=True,
    )
    review = CounterevidenceRecord(
        counterevidence_id=review_id,
        task_id=seed.task_id,
        target_claim_id=seed.claim_id,
        category="causal_leap",
        description="The high-impact Claim needs an independent check.",
        severity="high",
        evidence_reference=evidence_reference,
        evidence_chunk_ids=(seed.chunk_id,),
    )
    draft = RedTeamDraft.model_validate(
        {
            "review_mode": "counter_search",
            "counter_search_completed": True,
            "categories_checked": [category.value for category in CounterevidenceCategory],
            "observations": [
                {
                    "chunk_id": str(seed.chunk_id),
                    "statement": "Exact counter-search evidence.",
                }
            ],
            "proposed_claims": [],
            "missing_evidence": [],
            "counterevidence_reviews": [
                {
                    "target_claim_id": str(seed.claim_id),
                    "category": review.category.value,
                    "description": review.description,
                    "severity": review.severity,
                    "evidence_reference": review.evidence_reference,
                    "evidence_chunk_ids": [str(seed.chunk_id)],
                }
            ],
        }
    )
    typed = canonical_typed_model_output(
        draft,
        schema_version="m1a-red-team-draft-v1",
    )
    attestation = CounterreviewAttestation(
        attestation_id=attestation_id,
        execution_spec_hash=spec_hash,
        expected_target_claim_ids=(seed.claim_id,),
        reviewed_target_claim_ids=(seed.claim_id,),
        counter_search_completed=True,
        categories_checked=tuple(CounterevidenceCategory),
    )
    review_payload = review.model_dump(mode="json")
    attestation_payload = attestation.model_dump(mode="json")
    membership_payload = {
        "observation_ids": [],
        "claim_ids": [],
        "claim_evidence_ids": [],
        "metric_request_ids": [],
        "metric_operand_keys": [],
        "gap_ids": [],
        "contradiction_ids": [],
        "counterevidence_review_ids": [str(review_id)],
        "counterreview_attestation_ids": [str(attestation_id)],
    }
    output_hash = HASH_A
    manifest_hash = _compute_membership_manifest_hash(
        tenant_key=seed.tenant_key,
        task_id=seed.task_id,
        worker_run_id=worker_run_id,
        output_hash=output_hash,
        model_run_id=model_run_id,
        evidence_bundle_version=1,
        membership_payload=membership_payload,
        schema_version="worker-output-membership-v2",
    )
    engine = create_async_engine(database_url)
    try:
        await _seed_approved_budget(engine, seed)
        async with engine.begin() as connection:
            member_exists = await connection.scalar(
                text(
                    "SELECT 1 FROM research_evidence_bundle_members "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND evidence_bundle_version = 1 AND chunk_id = :chunk_id"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "chunk_id": seed.chunk_id,
                },
            )
            if member_exists is None:
                await _insert_bundle_member(connection, seed)
            await connection.execute(
                text(
                    "INSERT INTO research_work_items "
                    "(tenant_key, work_item_id, task_id, work_item_key, work_kind, "
                    "state, payload_hash, attempt, max_attempts) VALUES "
                    "(:tenant_key, :work_item_id, :task_id, :work_item_key, "
                    "'red_team', 'pending', :spec_hash, 1, 3)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "work_item_id": work_item_id,
                    "task_id": seed.task_id,
                    "work_item_key": f"r6-red-team-{work_item_id}",
                    "spec_hash": spec_hash,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO research_worker_execution_specs "
                    "(tenant_key, task_id, work_item_id, schema_version, work_kind, "
                    "approved_subquestion_id, worker_model_policy_id, "
                    "worker_model_policy_hash, evidence_bundle_version, "
                    "spec_payload_json, spec_hash) VALUES "
                    "(:tenant_key, :task_id, :work_item_id, "
                    "'m1a-worker-execution-spec-v1', 'red_team', :subquestion_id, "
                    ":policy_id, :policy_hash, 1, :spec_payload, :spec_hash)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "work_item_id": work_item_id,
                    "subquestion_id": seed.subquestion_id,
                    "policy_id": policy_id,
                    "policy_hash": policy_hash,
                    "spec_payload": canonical_worker_execution_spec_json(spec),
                    "spec_hash": spec_hash,
                },
            )
            await connection.execute(
                text(
                    "UPDATE research_work_items SET state = 'running', "
                    "lease_owner = 'red-team-fixture', "
                    "lease_generation = :lease_generation, "
                    "lease_expires_at = statement_timestamp() + interval '5 minutes', "
                    "last_heartbeat_at = statement_timestamp(), "
                    "started_at = statement_timestamp(), dispatch_ready_at = NULL "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND work_item_id = :work_item_id"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "work_item_id": work_item_id,
                    "lease_generation": lease_generation,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO research_worker_runs "
                    "(tenant_key, worker_run_id, task_id, work_item_id, worker_name, "
                    "attempt, status, input_hash) VALUES "
                    "(:tenant_key, :worker_run_id, :task_id, :work_item_id, "
                    "'red-team-fixture', 1, 'running', :spec_hash)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "worker_run_id": worker_run_id,
                    "task_id": seed.task_id,
                    "work_item_id": work_item_id,
                    "spec_hash": spec_hash,
                },
            )
        reservation_id = await _reserve_exact_worker_model(
            engine,
            seed=seed,
            worker_run_id=worker_run_id,
            spec=spec,
            input_hash=HASH_A,
        )
        session_factory = create_session_factory(engine)
        async with session_factory() as session, session.begin():
            connection = session
            await connection.execute(
                text(
                    "INSERT INTO model_runs "
                    "(tenant_key, model_run_id, request_id, task_id, work_item_id, "
                    "execution_spec_hash, budget_reservation_id, provider, "
                    "model_name, model_revision, status, prompt_template_version, "
                    "input_source_ids, input_hash, output_hash, latency_ms, "
                    "input_tokens, output_tokens, cost_usd, structured_output_valid, "
                    "started_at, finished_at) VALUES "
                    "(:tenant_key, :model_run_id, :worker_run_id, :task_id, "
                    ":work_item_id, :spec_hash, :reservation_id, 'test', "
                    "'m1a-worker-structured', 'test-revision', 'succeeded', "
                    "'m1a-red-team-prompt-v1', ARRAY[:source_id]::uuid[], "
                    ":input_hash, :typed_hash, 1, 1, 1, 0.01, true, "
                    "statement_timestamp(), statement_timestamp())"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "model_run_id": model_run_id,
                    "worker_run_id": worker_run_id,
                    "task_id": seed.task_id,
                    "work_item_id": work_item_id,
                    "spec_hash": spec_hash,
                    "reservation_id": reservation_id,
                    "source_id": seed.source_id,
                    "input_hash": HASH_A,
                    "typed_hash": typed.output_hash,
                },
            )
            typed_output_id = await connection.scalar(
                text(
                    "INSERT INTO worker_model_outputs "
                    "(tenant_key, task_id, work_item_id, origin_worker_run_id, "
                    "model_run_id, request_id, input_hash, prompt_hash, "
                    "execution_spec_hash, prompt_template_version, "
                    "output_schema_name, output_schema_version, output_payload, "
                    "output_hash) VALUES "
                    "(:tenant_key, :task_id, :work_item_id, :worker_run_id, "
                    ":model_run_id, :worker_run_id, :input_hash, :prompt_hash, "
                    ":spec_hash, "
                    "'m1a-red-team-prompt-v1', 'RedTeamDraft', "
                    "'m1a-red-team-draft-v1', CAST(:typed_payload AS jsonb), "
                    ":typed_hash) RETURNING typed_output_id"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "work_item_id": work_item_id,
                    "worker_run_id": worker_run_id,
                    "model_run_id": model_run_id,
                    "input_hash": HASH_A,
                    "prompt_hash": HASH_B,
                    "spec_hash": spec_hash,
                    "typed_payload": json.dumps(typed.output_payload, sort_keys=True),
                    "typed_hash": typed.output_hash,
                },
            )
            assert isinstance(typed_output_id, UUID)
            await connection.execute(
                text(
                    "INSERT INTO worker_model_output_uses "
                    "(tenant_key, task_id, worker_run_id, typed_output_id, "
                    "work_item_id, execution_spec_hash) VALUES "
                    "(:tenant_key, :task_id, :worker_run_id, :typed_output_id, "
                    ":work_item_id, :spec_hash)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "worker_run_id": worker_run_id,
                    "typed_output_id": typed_output_id,
                    "work_item_id": work_item_id,
                    "spec_hash": spec_hash,
                },
            )
            await settle_worker_model_reservation_in_session(
                session,
                tenant_key=seed.tenant_key,
                task_id=seed.task_id,
                reservation_id=reservation_id,
                actual_cost_usd=Decimal("0.01"),
            )
            await connection.execute(
                text(
                    "UPDATE research_work_items SET state = 'succeeded', "
                    "lease_owner = NULL, lease_generation = NULL, "
                    "lease_expires_at = NULL, finished_at = statement_timestamp(), "
                    "result_hash = :output_hash "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND work_item_id = :work_item_id"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "work_item_id": work_item_id,
                    "output_hash": output_hash,
                },
            )
            await connection.execute(
                text(
                    "UPDATE research_worker_runs SET status = 'succeeded', "
                    "output_hash = :output_hash, finished_at = statement_timestamp() "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND worker_run_id = :worker_run_id"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "worker_run_id": worker_run_id,
                    "output_hash": output_hash,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO counterevidence_reviews "
                    "(tenant_key, counterevidence_review_id, task_id, claim_id, "
                    "worker_run_id, evidence_bundle_version, schema_version, "
                    "result_hash, status, query_hash, result_payload, completed_at) "
                    "VALUES (:tenant_key, :review_id, :task_id, :claim_id, "
                    ":worker_run_id, 1, 'counterevidence-v1', :result_hash, "
                    "'completed', :query_hash, CAST(:result_payload AS jsonb), "
                    "statement_timestamp())"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "review_id": review_id,
                    "task_id": seed.task_id,
                    "claim_id": seed.claim_id,
                    "worker_run_id": worker_run_id,
                    "result_hash": _logical_hash(review_payload),
                    "query_hash": _logical_hash(
                        {
                            "target_claim_id": seed.claim_id,
                            "category": review.category,
                            "evidence_reference": review.evidence_reference,
                        }
                    ),
                    "result_payload": json.dumps(review_payload, sort_keys=True),
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO worker_counterreview_attestations "
                    "(tenant_key, task_id, attestation_id, worker_run_id, "
                    "execution_spec_hash, schema_version, result_payload, "
                    "result_hash) VALUES "
                    "(:tenant_key, :task_id, :attestation_id, :worker_run_id, "
                    ":spec_hash, 'counterreview-attestation-v1', "
                    "CAST(:result_payload AS jsonb), :result_hash)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "attestation_id": attestation_id,
                    "worker_run_id": worker_run_id,
                    "spec_hash": spec_hash,
                    "result_payload": json.dumps(
                        attestation_payload,
                        sort_keys=True,
                    ),
                    "result_hash": _logical_hash(attestation_payload),
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO worker_output_commit_manifests_v2 "
                    "(tenant_key, task_id, worker_run_id, schema_version, "
                    "membership_payload, manifest_hash) VALUES "
                    "(:tenant_key, :task_id, :worker_run_id, "
                    "'worker-output-membership-v2', "
                    "CAST(:membership_payload AS jsonb), :manifest_hash)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "worker_run_id": worker_run_id,
                    "membership_payload": json.dumps(
                        membership_payload,
                        sort_keys=True,
                    ),
                    "manifest_hash": manifest_hash,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO worker_output_commits "
                    "(tenant_key, task_id, worker_run_id, output_hash, "
                    "model_run_id, evidence_bundle_version) VALUES "
                    "(:tenant_key, :task_id, :worker_run_id, :output_hash, "
                    ":model_run_id, 1)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "worker_run_id": worker_run_id,
                    "output_hash": output_hash,
                    "model_run_id": model_run_id,
                },
            )
    finally:
        await engine.dispose()
    return _RedTeamCommitSeed(
        worker_run_id=worker_run_id,
        model_run_id=model_run_id,
        review_id=review_id,
        attestation_id=attestation_id,
        spec_hash=spec_hash,
    )


def test_postgresql_execution_spec_binds_exact_work_item_payload_hash() -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):
        seed = asyncio.run(_seed_bundle(database_url))

        async def insert_nominal_bundle_member() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_bundle_member(connection, seed)
            finally:
                await engine.dispose()

        asyncio.run(insert_nominal_bundle_member())
        policy_id, policy_hash = asyncio.run(
            _insert_r6_worker_model_policy(database_url, tenant_key=seed.tenant_key)
        )

        async def insert_spec(
            *,
            mutate_work_hash: bool,
            policy_id_override: UUID | None = None,
            policy_hash_override: str | None = None,
            source_id_override: UUID | None = None,
        ) -> UUID:
            work_item_id = uuid4()
            bound_policy_id = policy_id_override or policy_id
            bound_policy_hash = policy_hash_override or policy_hash
            payload_json = _r6_execution_spec_payload(
                seed,
                work_item_id,
                policy_id=bound_policy_id,
                policy_hash=bound_policy_hash,
                source_id=source_id_override,
            )
            spec_hash = _r6_execution_spec_hash(payload_json)
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
                    await connection.execute(
                        text(
                            "INSERT INTO research_work_items "
                            "(tenant_key, work_item_id, task_id, work_item_key, "
                            "work_kind, state, payload_hash, attempt, max_attempts) "
                            "VALUES (:tenant_key, :work_item_id, :task_id, "
                            ":work_item_key, 'channel_radar', 'pending', "
                            ":payload_hash, 1, 3)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "work_item_id": work_item_id,
                            "task_id": seed.task_id,
                            "work_item_key": f"r6-channel-{work_item_id}",
                            "payload_hash": "f" * 64 if mutate_work_hash else spec_hash,
                        },
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO research_worker_execution_specs "
                            "(tenant_key, task_id, work_item_id, schema_version, "
                            "work_kind, approved_subquestion_id, "
                            "worker_model_policy_id, worker_model_policy_hash, "
                            "spec_payload_json, evidence_bundle_version, spec_hash) VALUES "
                            "(:tenant_key, :task_id, :work_item_id, "
                            "'m1a-worker-execution-spec-v1', 'channel_radar', "
                            ":subquestion_id, :policy_id, :policy_hash, "
                            ":payload_json, 1, :spec_hash)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "work_item_id": work_item_id,
                            "subquestion_id": seed.subquestion_id,
                            "policy_id": bound_policy_id,
                            "policy_hash": bound_policy_hash,
                            "payload_json": payload_json,
                            "spec_hash": spec_hash,
                        },
                    )
                return work_item_id
            finally:
                await engine.dispose()

        with pytest.raises(DBAPIError) as mismatch:
            asyncio.run(insert_spec(mutate_work_hash=True))
        assert getattr(mismatch.value.orig, "sqlstate", None) == "55000"

        work_item_id = asyncio.run(insert_spec(mutate_work_hash=False))

        with pytest.raises(DBAPIError) as missing_policy:
            asyncio.run(
                insert_spec(
                    mutate_work_hash=False,
                    policy_id_override=uuid4(),
                )
            )
        assert getattr(missing_policy.value.orig, "sqlstate", None) in {"23503", "55000"}

        with pytest.raises(DBAPIError) as wrong_policy_hash:
            asyncio.run(
                insert_spec(
                    mutate_work_hash=False,
                    policy_hash_override="f" * 64,
                )
            )
        assert getattr(wrong_policy_hash.value.orig, "sqlstate", None) == "55000"

        with pytest.raises(DBAPIError) as wrong_source_set:
            asyncio.run(
                insert_spec(
                    mutate_work_hash=False,
                    source_id_override=seed.other_source_id,
                )
            )
        assert getattr(wrong_source_set.value.orig, "sqlstate", None) == "55000"

        async def assert_bound() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    assert (
                        await connection.scalar(
                            text(
                                "SELECT count(*) FROM research_worker_execution_specs "
                                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                                "AND work_item_id = :work_item_id"
                            ),
                            {
                                "tenant_key": seed.tenant_key,
                                "task_id": seed.task_id,
                                "work_item_id": work_item_id,
                            },
                        )
                        == 1
                    )
            finally:
                await engine.dispose()

        asyncio.run(assert_bound())


def test_postgresql_r6_worker_model_policy_fact_refuses_downgrade() -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, config):
        seed = asyncio.run(_seed_bundle(database_url))
        asyncio.run(_insert_r6_worker_model_policy(database_url, tenant_key=seed.tenant_key))

        with pytest.raises(RuntimeError, match="0018 facts are nonempty"):
            command.downgrade(config, "0017_m1a_dossier_integrity")


async def _seed_bundle(
    database_url: str,
    *,
    acl_mode: str = "allowed",
) -> SeededEvidence:
    seed = await _seed_evidence(database_url)
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            if acl_mode not in {"resource-null", "missing-entry", "denied", "allowed"}:
                raise AssertionError("unsupported ACL fixture mode")
            if acl_mode != "resource-null":
                resource_id = uuid4()
                acl_snapshot_id = uuid4()
                principal_id = await connection.scalar(
                    text(
                        "SELECT user_id FROM acl_check_runs "
                        "WHERE tenant_key = :tenant_key "
                        "AND acl_check_run_id = :acl_snapshot_id"
                    ),
                    {
                        "tenant_key": seed.tenant_key,
                        "acl_snapshot_id": seed.acl_snapshot_id,
                    },
                )
                assert principal_id is not None
                await connection.execute(
                    text(
                        "INSERT INTO resources "
                        "(tenant_key, resource_id, connector_name, external_id, "
                        "resource_type, status) VALUES "
                        "(:tenant_key, :resource_id, 'web', :external_id, "
                        "'document', 'active')"
                    ),
                    {
                        "tenant_key": seed.tenant_key,
                        "resource_id": resource_id,
                        "external_id": f"t7-acl-{resource_id}",
                    },
                )
                await connection.execute(
                    text(
                        "UPDATE sources SET resource_id = :resource_id "
                        "WHERE tenant_key = :tenant_key AND source_id = :source_id"
                    ),
                    {
                        "tenant_key": seed.tenant_key,
                        "resource_id": resource_id,
                        "source_id": seed.source_id,
                    },
                )
                await connection.execute(
                    text(
                        "INSERT INTO acl_check_runs "
                        "(tenant_key, acl_check_run_id, user_id, credential_id, "
                        "acl_epoch, status) VALUES "
                        "(:tenant_key, :acl_snapshot_id, :principal_id, "
                        ":credential_id, 0, 'running')"
                    ),
                    {
                        "tenant_key": seed.tenant_key,
                        "acl_snapshot_id": acl_snapshot_id,
                        "principal_id": principal_id,
                        "credential_id": uuid4(),
                    },
                )
                if acl_mode in {"denied", "allowed"}:
                    allowed = acl_mode == "allowed"
                    await connection.execute(
                        text(
                            "INSERT INTO acl_check_entries "
                            "(tenant_key, acl_check_run_id, resource_id, allowed, "
                            "decision_code) VALUES "
                            "(:tenant_key, :acl_snapshot_id, :resource_id, :allowed, "
                            ":decision_code)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "acl_snapshot_id": acl_snapshot_id,
                            "resource_id": resource_id,
                            "allowed": allowed,
                            "decision_code": "allowed" if allowed else "denied",
                        },
                    )
                await connection.execute(
                    text(
                        "UPDATE acl_check_runs SET status = 'succeeded', "
                        "fingerprint = acl_allowed_set_fingerprint("
                        ":tenant_key, :acl_snapshot_id), "
                        "completed_at = statement_timestamp() "
                        "WHERE tenant_key = :tenant_key "
                        "AND acl_check_run_id = :acl_snapshot_id"
                    ),
                    {
                        "tenant_key": seed.tenant_key,
                        "acl_snapshot_id": acl_snapshot_id,
                    },
                )
                seed = replace(seed, acl_snapshot_id=acl_snapshot_id)
            await connection.execute(
                text(
                    "INSERT INTO source_sync_state "
                    "(tenant_key, source_id, current_source_revision_id, "
                    "sync_status, last_attempt_at, last_succeeded_at) VALUES "
                    "(:tenant_key, :source_id, :source_revision_id, 'succeeded', "
                    "statement_timestamp(), statement_timestamp())"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "source_id": seed.source_id,
                    "source_revision_id": seed.source_revision_id,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO research_evidence_bundle_versions "
                    "(tenant_key, task_id, evidence_bundle_version, bundle_hash, "
                    "acl_snapshot_id, index_generation) VALUES "
                    "(:tenant_key, :task_id, 1, :bundle_hash, "
                    ":acl_snapshot_id, 0)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "bundle_hash": HASH_A,
                    "acl_snapshot_id": seed.acl_snapshot_id,
                },
            )
    finally:
        await engine.dispose()
    return seed


async def _insert_bundle_member(
    connection: object,
    seed: SeededEvidence,
    *,
    evidence_bundle_version: int = 1,
    locator_suffix: str = "",
) -> None:
    await connection.execute(  # type: ignore[attr-defined]
        text(
            "INSERT INTO research_evidence_bundle_members "
            "(tenant_key, task_id, evidence_bundle_version, chunk_id, source_id, "
            "root_source_id, source_revision_id, resource_id, source_locator, "
            "content_hash, locator_hash, event_time, captured_at) "
            "SELECT source.tenant_key, :task_id, :evidence_bundle_version, "
            "chunk.chunk_id, source.source_id, "
            "COALESCE(source.root_source_id, source.source_id), "
            "revision.source_revision_id, source.resource_id, "
            "source.source_locator || :locator_suffix, chunk.content_hash, "
            "chunk.locator_hash, revision.event_time, revision.captured_at "
            "FROM chunks AS chunk "
            "JOIN source_revisions AS revision "
            "ON revision.tenant_key = chunk.tenant_key "
            "AND revision.source_revision_id = chunk.source_revision_id "
            "JOIN sources AS source ON source.tenant_key = revision.tenant_key "
            "AND source.source_id = revision.source_id "
            "WHERE chunk.tenant_key = :tenant_key AND chunk.chunk_id = :chunk_id"
        ),
        {
            "tenant_key": seed.tenant_key,
            "task_id": seed.task_id,
            "evidence_bundle_version": evidence_bundle_version,
            "chunk_id": seed.chunk_id,
            "locator_suffix": locator_suffix,
        },
    )


def test_postgresql_bundle_member_requires_exact_parent_and_current_snapshot() -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):
        seed = asyncio.run(_seed_bundle(database_url))

        async def insert_member(*, version: int, suffix: str = "") -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_bundle_member(
                        connection,
                        seed,
                        evidence_bundle_version=version,
                        locator_suffix=suffix,
                    )
            finally:
                await engine.dispose()

        with pytest.raises(DBAPIError) as wrong_snapshot:
            asyncio.run(insert_member(version=1, suffix="#mutated"))
        assert getattr(wrong_snapshot.value.orig, "sqlstate", None) == "55000"

        with pytest.raises(DBAPIError) as missing_parent:
            asyncio.run(insert_member(version=2))
        assert getattr(missing_parent.value.orig, "sqlstate", None) == "23503"

        asyncio.run(insert_member(version=1))


@pytest.mark.parametrize(
    ("acl_mode", "accepted"),
    (
        ("resource-null", False),
        ("missing-entry", False),
        ("denied", False),
        ("allowed", True),
    ),
)
def test_postgresql_bundle_member_requires_allowed_snapshot_resource(
    acl_mode: str,
    accepted: bool,
) -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):
        seed = asyncio.run(_seed_bundle(database_url, acl_mode=acl_mode))

        async def insert_member() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_bundle_member(connection, seed)
            finally:
                await engine.dispose()

        if accepted:
            asyncio.run(insert_member())
        else:
            with pytest.raises(DBAPIError) as rejected:
                asyncio.run(insert_member())
            assert getattr(rejected.value.orig, "sqlstate", None) == "55000"


def test_postgresql_typed_output_requires_exact_terminal_model_run_binding() -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):
        seed = asyncio.run(_seed_bundle(database_url))
        work_item_id, worker_run_id, reservation_id, execution_spec_hash = asyncio.run(
            _seed_r6_channel_model_run(database_url, seed)
        )
        model_run_id = uuid4()

        async def insert_output(*, output_hash: str) -> None:
            from app.db.session import create_session_factory
            from app.research.budget import settle_worker_model_reservation_in_session

            engine = create_async_engine(database_url)
            try:
                session_factory = create_session_factory(engine)
                async with session_factory() as session, session.begin():
                    await session.execute(
                        text(
                            "INSERT INTO model_runs "
                            "(tenant_key, model_run_id, request_id, task_id, "
                            "work_item_id, execution_spec_hash, "
                            "budget_reservation_id, provider, model_name, "
                            "model_revision, status, prompt_template_version, "
                            "input_source_ids, input_hash, output_hash, latency_ms, "
                            "input_tokens, output_tokens, cost_usd, "
                            "structured_output_valid, started_at, finished_at) "
                            "VALUES (:tenant_key, :model_run_id, :worker_run_id, "
                            ":task_id, :work_item_id, :execution_spec_hash, "
                            ":reservation_id, 'test', 'm1a-worker-structured', "
                            "'test-revision', 'succeeded', "
                            "'m1a-channel-radar-prompt-v1', "
                            "ARRAY[:source_id]::uuid[], :input_hash, "
                            ":model_output_hash, 1, 1, 1, 0.01, true, "
                            "statement_timestamp(), statement_timestamp())"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "model_run_id": model_run_id,
                            "worker_run_id": worker_run_id,
                            "task_id": seed.task_id,
                            "work_item_id": work_item_id,
                            "execution_spec_hash": execution_spec_hash,
                            "reservation_id": reservation_id,
                            "source_id": seed.source_id,
                            "input_hash": HASH_A,
                            "model_output_hash": HASH_A,
                        },
                    )
                    typed_output_id = await session.scalar(
                        text(
                            "INSERT INTO worker_model_outputs "
                            "(tenant_key, task_id, work_item_id, "
                            "origin_worker_run_id, model_run_id, request_id, "
                            "input_hash, prompt_hash, execution_spec_hash, "
                            "prompt_template_version, "
                            "output_schema_name, output_schema_version, "
                            "output_payload, output_hash) VALUES "
                            "(:tenant_key, :task_id, :work_item_id, :worker_run_id, "
                            ":model_run_id, :worker_run_id, :input_hash, "
                            ":prompt_hash, :execution_spec_hash, "
                            "'m1a-channel-radar-prompt-v1', "
                            "'ChannelRadarOutput', 'worker-output-v1', "
                            "'{}'::jsonb, :output_hash) "
                            "RETURNING typed_output_id"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "work_item_id": work_item_id,
                            "worker_run_id": worker_run_id,
                            "model_run_id": model_run_id,
                            "input_hash": HASH_A,
                            "prompt_hash": HASH_B,
                            "output_hash": output_hash,
                            "execution_spec_hash": execution_spec_hash,
                        },
                    )
                    assert isinstance(typed_output_id, UUID)
                    await session.execute(
                        text(
                            "INSERT INTO worker_model_output_uses "
                            "(tenant_key, task_id, worker_run_id, typed_output_id, "
                            "work_item_id, execution_spec_hash) VALUES "
                            "(:tenant_key, :task_id, :worker_run_id, "
                            ":typed_output_id, :work_item_id, :execution_spec_hash)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "worker_run_id": worker_run_id,
                            "typed_output_id": typed_output_id,
                            "work_item_id": work_item_id,
                            "execution_spec_hash": execution_spec_hash,
                        },
                    )
                    await settle_worker_model_reservation_in_session(
                        session,
                        tenant_key=seed.tenant_key,
                        task_id=seed.task_id,
                        reservation_id=reservation_id,
                        actual_cost_usd=Decimal("0.01"),
                    )
            finally:
                await engine.dispose()

        async def assert_persisted(*, expected_count: int, status: str) -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    assert (
                        await connection.scalar(
                            text(
                                "SELECT count(*) FROM model_runs "
                                "WHERE tenant_key = :tenant_key "
                                "AND task_id = :task_id "
                                "AND model_run_id = :model_run_id"
                            ),
                            {
                                "tenant_key": seed.tenant_key,
                                "task_id": seed.task_id,
                                "model_run_id": model_run_id,
                            },
                        )
                        == expected_count
                    )
                    assert (
                        await connection.scalar(
                            text(
                                "SELECT count(*) FROM worker_model_outputs "
                                "WHERE tenant_key = :tenant_key "
                                "AND task_id = :task_id "
                                "AND model_run_id = :model_run_id"
                            ),
                            {
                                "tenant_key": seed.tenant_key,
                                "task_id": seed.task_id,
                                "model_run_id": model_run_id,
                            },
                        )
                        == expected_count
                    )
                    assert (
                        await connection.scalar(
                            text(
                                "SELECT count(*) FROM worker_model_output_uses "
                                "WHERE tenant_key = :tenant_key "
                                "AND task_id = :task_id "
                                "AND worker_run_id = :worker_run_id"
                            ),
                            {
                                "tenant_key": seed.tenant_key,
                                "task_id": seed.task_id,
                                "worker_run_id": worker_run_id,
                            },
                        )
                        == expected_count
                    )
                    assert (
                        await connection.scalar(
                            text(
                                "SELECT status FROM budget_reservations "
                                "WHERE tenant_key = :tenant_key "
                                "AND task_id = :task_id "
                                "AND reservation_id = :reservation_id"
                            ),
                            {
                                "tenant_key": seed.tenant_key,
                                "task_id": seed.task_id,
                                "reservation_id": reservation_id,
                            },
                        )
                        == status
                    )
            finally:
                await engine.dispose()

        with pytest.raises(DBAPIError) as mismatch:
            asyncio.run(insert_output(output_hash="b" * 64))
        assert getattr(mismatch.value.orig, "sqlstate", None) == "55000"
        asyncio.run(assert_persisted(expected_count=0, status="reserved"))

        asyncio.run(insert_output(output_hash=HASH_A))
        asyncio.run(assert_persisted(expected_count=1, status="settled"))


def test_postgresql_worker_bound_model_run_rejects_unknown_request_id() -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):
        seed = asyncio.run(_seed_bundle(database_url))
        work_item_id, _worker_run_id, reservation_id, execution_spec_hash = asyncio.run(
            _seed_r6_channel_model_run(database_url, seed)
        )

        async def insert_spoofed_bound_model_run() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await connection.execute(
                        text(
                            "INSERT INTO model_runs "
                            "(tenant_key, model_run_id, request_id, task_id, "
                            "work_item_id, execution_spec_hash, budget_reservation_id, "
                            "provider, model_name, status, prompt_template_version, "
                            "input_source_ids, input_hash, latency_ms, input_tokens, "
                            "output_tokens, cost_usd, structured_output_valid, "
                            "safe_error_code, started_at, finished_at) VALUES "
                            "(:tenant_key, :model_run_id, :request_id, :task_id, "
                            ":work_item_id, :execution_spec_hash, :reservation_id, "
                            "'test', 'm1a-worker-structured', 'failed', "
                            "'m1a-channel-radar-prompt-v1', "
                            "ARRAY[:source_id]::uuid[], :input_hash, 1, 1, 0, 0.01, "
                            "false, 'MODEL_PROVIDER_ERROR', statement_timestamp(), "
                            "statement_timestamp())"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "model_run_id": uuid4(),
                            "request_id": uuid4(),
                            "task_id": seed.task_id,
                            "work_item_id": work_item_id,
                            "execution_spec_hash": execution_spec_hash,
                            "reservation_id": reservation_id,
                            "source_id": seed.source_id,
                            "input_hash": HASH_A,
                        },
                    )
            finally:
                await engine.dispose()

        with pytest.raises(DBAPIError) as rejected:
            asyncio.run(insert_spoofed_bound_model_run())
        assert getattr(rejected.value.orig, "sqlstate", None) == "55000"

        async def assert_rejected_atomically() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    assert (
                        await connection.scalar(
                            text(
                                "SELECT count(*) FROM model_runs "
                                "WHERE tenant_key = :tenant_key "
                                "AND task_id = :task_id "
                                "AND work_item_id = :work_item_id"
                            ),
                            {
                                "tenant_key": seed.tenant_key,
                                "task_id": seed.task_id,
                                "work_item_id": work_item_id,
                            },
                        )
                        == 0
                    )
                    assert (
                        await connection.scalar(
                            text(
                                "SELECT status FROM budget_reservations "
                                "WHERE tenant_key = :tenant_key "
                                "AND task_id = :task_id "
                                "AND reservation_id = :reservation_id"
                            ),
                            {
                                "tenant_key": seed.tenant_key,
                                "task_id": seed.task_id,
                                "reservation_id": reservation_id,
                            },
                        )
                        == "reserved"
                    )
            finally:
                await engine.dispose()

        asyncio.run(assert_rejected_atomically())


def test_postgresql_generic_worker_rejects_counterreview_and_attestation() -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):
        seed = asyncio.run(_seed_bundle(database_url))

        async def insert_counterreview() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
                    await connection.execute(
                        text(
                            "INSERT INTO counterevidence_reviews "
                            "(tenant_key, counterevidence_review_id, task_id, "
                            "claim_id, worker_run_id, evidence_bundle_version, "
                            "schema_version, result_hash, status, query_hash, "
                            "result_payload, completed_at) VALUES "
                            "(:tenant_key, :review_id, :task_id, :claim_id, "
                            ":worker_run_id, 1, 'counterevidence-v1', :result_hash, "
                            "'completed', :query_hash, '{}'::jsonb, "
                            "statement_timestamp())"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "review_id": uuid4(),
                            "task_id": seed.task_id,
                            "claim_id": seed.claim_id,
                            "worker_run_id": seed.worker_run_id,
                            "result_hash": HASH_A,
                            "query_hash": HASH_A,
                        },
                    )
            finally:
                await engine.dispose()

        with pytest.raises(DBAPIError) as counterreview:
            asyncio.run(insert_counterreview())
        assert getattr(counterreview.value.orig, "sqlstate", None) == "55000"

        async def insert_attestation() -> None:
            attestation_id = uuid4()
            payload = {
                "attestation_id": str(attestation_id),
                "execution_spec_hash": HASH_A,
                "expected_target_claim_ids": [str(seed.claim_id)],
                "reviewed_target_claim_ids": [str(seed.claim_id)],
                "counter_search_completed": True,
                "categories_checked": [
                    "alternative_explanation",
                    "causal_leap",
                    "common_root",
                    "regulatory_risk",
                    "time_metric_mismatch",
                ],
            }
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
                    await connection.execute(
                        text(
                            "INSERT INTO worker_counterreview_attestations "
                            "(tenant_key, task_id, attestation_id, worker_run_id, "
                            "execution_spec_hash, schema_version, result_payload, "
                            "result_hash) VALUES (:tenant_key, :task_id, "
                            ":attestation_id, :worker_run_id, :execution_spec_hash, "
                            "'counterreview-attestation-v1', "
                            "CAST(:result_payload AS jsonb), :result_hash)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "attestation_id": attestation_id,
                            "worker_run_id": seed.worker_run_id,
                            "execution_spec_hash": HASH_A,
                            "result_payload": json.dumps(payload, sort_keys=True),
                            "result_hash": HASH_A,
                        },
                    )
            finally:
                await engine.dispose()

        with pytest.raises(DBAPIError) as attestation:
            asyncio.run(insert_attestation())
        assert getattr(attestation.value.orig, "sqlstate", None) == "55000"


def _empty_v2_membership_payload() -> dict[str, object]:
    return {
        "observation_ids": [],
        "claim_ids": [],
        "claim_evidence_ids": [],
        "metric_request_ids": [],
        "metric_operand_keys": [],
        "gap_ids": [],
        "contradiction_ids": [],
        "counterevidence_review_ids": [],
        "counterreview_attestation_ids": [],
    }


async def _insert_empty_v2_worker_commit(
    connection: object,
    seed: SeededEvidence,
) -> None:
    membership_payload = _empty_v2_membership_payload()
    await connection.execute(  # type: ignore[attr-defined]
        text(
            "INSERT INTO worker_output_commit_manifests_v2 "
            "(tenant_key, task_id, worker_run_id, schema_version, "
            "membership_payload, manifest_hash) VALUES "
            "(:tenant_key, :task_id, :worker_run_id, "
            "'worker-output-membership-v2', CAST(:membership_payload AS jsonb), "
            ":manifest_hash)"
        ),
        {
            "tenant_key": seed.tenant_key,
            "task_id": seed.task_id,
            "worker_run_id": seed.worker_run_id,
            "membership_payload": json.dumps(membership_payload),
            "manifest_hash": _compute_membership_manifest_hash(
                tenant_key=seed.tenant_key,
                task_id=seed.task_id,
                worker_run_id=seed.worker_run_id,
                output_hash=HASH_B,
                model_run_id=seed.model_run_id,
                evidence_bundle_version=1,
                membership_payload=membership_payload,
                schema_version="worker-output-membership-v2",
            ),
        },
    )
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


def test_postgresql_new_commit_requires_v2_and_atomic_counterreview() -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):
        seed = asyncio.run(_seed_bundle(database_url))

        async def insert_legacy_counterreview() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await connection.execute(
                        text(
                            "INSERT INTO counterevidence_reviews "
                            "(tenant_key, counterevidence_review_id, task_id, "
                            "claim_id, worker_run_id, status, query_hash) VALUES "
                            "(:tenant_key, :review_id, :task_id, :claim_id, "
                            ":worker_run_id, 'running', :query_hash)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "review_id": uuid4(),
                            "task_id": seed.task_id,
                            "claim_id": seed.claim_id,
                            "worker_run_id": seed.worker_run_id,
                            "query_hash": HASH_A,
                        },
                    )
            finally:
                await engine.dispose()

        with pytest.raises(DBAPIError) as legacy_review:
            asyncio.run(insert_legacy_counterreview())
        assert getattr(legacy_review.value.orig, "sqlstate", None) == "55000"

        async def insert_v1_manifest_and_new_commit() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await connection.execute(
                        text(
                            "INSERT INTO worker_output_commit_manifests "
                            "(tenant_key, task_id, worker_run_id, schema_version, "
                            "membership_payload, manifest_hash) VALUES "
                            "(:tenant_key, :task_id, :worker_run_id, "
                            "'worker-output-membership-v1', "
                            '\'{"observation_ids":[],"claim_ids":[],'
                            '"claim_evidence_ids":[],"metric_request_ids":[],'
                            '"metric_operand_keys":[],"gap_ids":[],'
                            '"contradiction_ids":[]}\'::jsonb, :manifest_hash)'
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "worker_run_id": seed.worker_run_id,
                            "manifest_hash": HASH_A,
                        },
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO worker_output_commits "
                            "(tenant_key, task_id, worker_run_id, output_hash, "
                            "model_run_id, evidence_bundle_version) VALUES "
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
            finally:
                await engine.dispose()

        with pytest.raises(DBAPIError) as v1_only:
            asyncio.run(insert_v1_manifest_and_new_commit())
        assert getattr(v1_only.value.orig, "sqlstate", None) == "55000"

        async def insert_bundle_member() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_bundle_member(connection, seed)
            finally:
                await engine.dispose()

        asyncio.run(insert_bundle_member())
        committed = asyncio.run(_insert_r6_red_team_v2_commit(database_url, seed))

        async def assert_atomic_facts() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    assert (
                        await connection.scalar(text("SELECT count(*) FROM worker_output_commits"))
                        == 1
                    )
                    assert (
                        await connection.scalar(
                            text("SELECT count(*) FROM worker_output_commit_manifests_v2")
                        )
                        == 1
                    )
                    assert (
                        await connection.scalar(
                            text("SELECT count(*) FROM counterevidence_reviews")
                        )
                        == 1
                    )
                    assert (
                        await connection.scalar(
                            text("SELECT count(*) FROM worker_counterreview_attestations")
                        )
                        == 1
                    )
                    membership = await connection.scalar(
                        text(
                            "SELECT membership_payload "
                            "FROM worker_output_commit_manifests_v2 "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                            "AND worker_run_id = :worker_run_id"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "worker_run_id": committed.worker_run_id,
                        },
                    )
                    assert membership["counterevidence_review_ids"] == [str(committed.review_id)]
                    assert membership["counterreview_attestation_ids"] == [
                        str(committed.attestation_id)
                    ]
            finally:
                await engine.dispose()

        asyncio.run(assert_atomic_facts())


def test_postgresql_app_role_rejects_dual_manifest_new_commit_atomically() -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):
        seed = asyncio.run(_seed_bundle(database_url))

        async def insert_dual_manifest_commit_as_app() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
                    await connection.execute(
                        text(
                            "INSERT INTO worker_output_commit_manifests "
                            "(tenant_key, task_id, worker_run_id, schema_version, "
                            "membership_payload, manifest_hash) VALUES "
                            "(:tenant_key, :task_id, :worker_run_id, "
                            "'worker-output-membership-v1', "
                            '\'{"observation_ids":[],"claim_ids":[],'
                            '"claim_evidence_ids":[],"metric_request_ids":[],'
                            '"metric_operand_keys":[],"gap_ids":[],'
                            '"contradiction_ids":[]}\'::jsonb, :manifest_hash)'
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "worker_run_id": seed.worker_run_id,
                            "manifest_hash": HASH_A,
                        },
                    )
                    await _insert_empty_v2_worker_commit(connection, seed)
            finally:
                await engine.dispose()

        with pytest.raises(DBAPIError) as dual_manifest:
            asyncio.run(insert_dual_manifest_commit_as_app())
        assert getattr(dual_manifest.value.orig, "sqlstate", None) == "55000"
        assert "new commit requires one v2 manifest and no v1 manifest" in str(
            dual_manifest.value.orig
        )

        async def assert_manifest_commit_rollback() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    for table_name in (
                        "worker_output_commit_manifests",
                        "worker_output_commit_manifests_v2",
                        "worker_output_commits",
                    ):
                        assert (
                            await connection.scalar(text(f"SELECT count(*) FROM {table_name}")) == 0
                        )
            finally:
                await engine.dispose()

        asyncio.run(assert_manifest_commit_rollback())


def test_postgresql_0018_facts_are_owner_and_application_immutable() -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):
        seed = asyncio.run(_seed_bundle(database_url))
        review_id = uuid4()

        async def seed_facts() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_bundle_member(connection, seed)
            finally:
                await engine.dispose()

        asyncio.run(seed_facts())
        asyncio.run(
            _insert_r6_red_team_v2_commit(
                database_url,
                seed,
                review_id=review_id,
            )
        )

        async def mutate(table_name: str, *, as_app: bool, delete: bool) -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    if as_app:
                        await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
                    statement = (
                        f"DELETE FROM public.{table_name}"
                        if delete
                        else f"UPDATE public.{table_name} SET tenant_key = tenant_key"
                    )
                    await connection.execute(text(statement))
            finally:
                await engine.dispose()

        for table_name in (
            "research_evidence_bundle_members",
            "worker_model_outputs",
            "worker_output_commit_manifests_v2",
            "counterevidence_reviews",
            "worker_counterreview_attestations",
        ):
            for as_app in (False, True):
                for delete in (False, True):
                    with pytest.raises(DBAPIError) as mutation:
                        asyncio.run(mutate(table_name, as_app=as_app, delete=delete))
                    expected = {"42501", "55000"} if as_app else {"55000"}
                    assert getattr(mutation.value.orig, "sqlstate", None) in expected


def test_postgresql_0018_nonempty_downgrade_is_refused() -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, config):
        seed = asyncio.run(_seed_bundle(database_url))

        async def insert_fact() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_bundle_member(connection, seed)
            finally:
                await engine.dispose()

        asyncio.run(insert_fact())
        with pytest.raises(RuntimeError, match="0018 facts are nonempty"):
            command.downgrade(config, "0017_m1a_dossier_integrity")
