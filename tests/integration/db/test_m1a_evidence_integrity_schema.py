from __future__ import annotations

import ast
import asyncio
import importlib.util
import os
import re
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from types import ModuleType
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import CheckConstraint, Numeric, UniqueConstraint, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine

import app.db.models as model_registry
from app.db.base import Base
from app.db.session import require_test_database_url
from app.workers.contracts import MetricRequest
from tests.integration.database_utils import temporary_test_database_url

MIGRATION_PATH = Path("migrations/versions/0016_m1a_evidence_integrity.py")
APPROVED_DATABASE_URL_ENV = "M1A_EVIDENCE_TEST_DATABASE_URL"
APPROVED_DATABASE_FLAG_ENV = "M1A_EVIDENCE_TEST_DATABASE_APPROVED"
HASH_A = "a" * 64
HASH_B = "b" * 64

DATA_READING_TRIGGER_RELATIONS = {
    "enforce_m1a_metric_request_terminal_fact": {
        "metric_requests",
        "metric_computations",
    },
    "enforce_m1a_metric_request_claim_binding": {
        "metric_requests",
        "claims",
        "worker_output_commits",
    },
    "enforce_m1a_worker_output_binding": {
        "research_worker_runs",
        "model_runs",
        "claims",
        "metric_requests",
    },
    "enforce_m1a_observation_lineage": {"chunks", "source_revisions"},
    "enforce_m1a_metric_operand_lineage": {"chunks", "source_revisions"},
    "enforce_m1a_claim_evidence_root": {
        "chunks",
        "source_revisions",
        "sources",
    },
    "enforce_m1a_metric_computation_request": {"metric_requests"},
}

EXPECTED_NEW_COLUMNS = {
    "research_evidence_bundle_versions": {
        "tenant_key",
        "task_id",
        "evidence_bundle_version",
        "bundle_hash",
        "acl_snapshot_id",
        "index_generation",
        "created_at",
    },
    "worker_output_commits": {
        "tenant_key",
        "task_id",
        "worker_run_id",
        "output_hash",
        "model_run_id",
        "evidence_bundle_version",
        "committed_at",
    },
    "metric_requests": {
        "tenant_key",
        "task_id",
        "metric_request_id",
        "worker_run_id",
        "metric_definition_id",
        "subquestion_id",
        "claim_id",
        "operation",
        "result_unit",
        "result_grain",
        "result_window",
        "timezone",
        "top_k",
        "input_hash",
        "status",
        "block_reason",
        "created_at",
    },
    "metric_request_operands": {
        "tenant_key",
        "task_id",
        "metric_request_id",
        "operand_id",
        "ordinal",
        "role",
        "value",
        "distinct_key",
        "entity_id",
        "source_id",
        "chunk_id",
        "unit",
        "grain",
        "window",
        "timezone",
    },
    "evidence_gaps": {
        "tenant_key",
        "task_id",
        "gap_id",
        "worker_run_id",
        "subquestion_id",
        "description",
        "caused_by",
        "impact",
        "created_at",
    },
    "claim_contradictions": {
        "tenant_key",
        "task_id",
        "contradiction_id",
        "worker_run_id",
        "subquestion_id",
        "claim_id_a",
        "claim_id_b",
        "dimension",
        "detail",
        "created_at",
    },
}

EXPECTED_EXISTING_COLUMNS = {
    "metric_computations": {
        "metric_request_id",
        "formula_version",
        "rounding_policy",
    },
    "research_dossier_versions": {"dossier_id"},
    "observations": {"source_id", "chunk_id", "lineage_status"},
}

EXPECTED_EXACT_PERMISSION_TABLES = (
    "research_evidence_bundle_versions",
    "worker_output_commits",
    "metric_requests",
    "metric_request_operands",
    "evidence_gaps",
    "claim_contradictions",
    "observations",
    "claims",
    "claim_evidence",
    "metric_computations",
    "research_dossier_versions",
    "model_runs",
)
EXPECTED_APP_TABLE_PRIVILEGES = {
    table_name: (True, True, False, False)
    for table_name in EXPECTED_EXACT_PERMISSION_TABLES
}
EXPECTED_APP_UPDATE_COLUMNS = {
    table_name: frozenset()
    for table_name in EXPECTED_EXACT_PERMISSION_TABLES
}
EXPECTED_APP_UPDATE_COLUMNS.update(
    {
        "claims": frozenset({"confidence_level", "validation_state"}),
        "claim_evidence": frozenset(
            {"entailment_verified", "evidence_valid", "numeric_reproduced"}
        ),
        "metric_requests": frozenset({"status", "block_reason"}),
    }
)

EXPECTED_COMPOSITE_FOREIGN_KEYS = {
    "research_evidence_bundle_versions": {
        (
            ("tenant_key", "task_id"),
            ("research_tasks.tenant_key", "research_tasks.task_id"),
        ),
        (
            ("tenant_key", "acl_snapshot_id"),
            ("acl_check_runs.tenant_key", "acl_check_runs.acl_check_run_id"),
        ),
    },
    "worker_output_commits": {
        (
            ("tenant_key", "task_id", "worker_run_id"),
            (
                "research_worker_runs.tenant_key",
                "research_worker_runs.task_id",
                "research_worker_runs.worker_run_id",
            ),
        ),
        (
            ("tenant_key", "task_id", "model_run_id"),
            ("model_runs.tenant_key", "model_runs.task_id", "model_runs.model_run_id"),
        ),
        (
            ("tenant_key", "task_id", "evidence_bundle_version"),
            (
                "research_evidence_bundle_versions.tenant_key",
                "research_evidence_bundle_versions.task_id",
                "research_evidence_bundle_versions.evidence_bundle_version",
            ),
        ),
    },
    "metric_requests": {
        (
            ("tenant_key", "task_id", "worker_run_id"),
            (
                "research_worker_runs.tenant_key",
                "research_worker_runs.task_id",
                "research_worker_runs.worker_run_id",
            ),
        ),
        (
            ("tenant_key", "metric_definition_id"),
            (
                "metric_definitions.tenant_key",
                "metric_definitions.metric_definition_id",
            ),
        ),
        (
            ("tenant_key", "task_id", "claim_id"),
            ("claims.tenant_key", "claims.task_id", "claims.claim_id"),
        ),
    },
    "metric_request_operands": {
        (
            ("tenant_key", "task_id", "metric_request_id"),
            (
                "metric_requests.tenant_key",
                "metric_requests.task_id",
                "metric_requests.metric_request_id",
            ),
        ),
        (("tenant_key", "source_id"), ("sources.tenant_key", "sources.source_id")),
        (("tenant_key", "chunk_id"), ("chunks.tenant_key", "chunks.chunk_id")),
    },
    "evidence_gaps": {
        (
            ("tenant_key", "task_id", "worker_run_id"),
            (
                "research_worker_runs.tenant_key",
                "research_worker_runs.task_id",
                "research_worker_runs.worker_run_id",
            ),
        ),
    },
    "claim_contradictions": {
        (
            ("tenant_key", "task_id", "worker_run_id"),
            (
                "research_worker_runs.tenant_key",
                "research_worker_runs.task_id",
                "research_worker_runs.worker_run_id",
            ),
        ),
        (
            ("tenant_key", "task_id", "claim_id_a"),
            ("claims.tenant_key", "claims.task_id", "claims.claim_id"),
        ),
        (
            ("tenant_key", "task_id", "claim_id_b"),
            ("claims.tenant_key", "claims.task_id", "claims.claim_id"),
        ),
    },
    "metric_computations": {
        (
            ("tenant_key", "task_id", "metric_request_id"),
            (
                "metric_requests.tenant_key",
                "metric_requests.task_id",
                "metric_requests.metric_request_id",
            ),
        ),
    },
    "observations": {
        (
            ("tenant_key", "source_id", "source_revision_id"),
            (
                "source_revisions.tenant_key",
                "source_revisions.source_id",
                "source_revisions.source_revision_id",
            ),
        ),
        (
            ("tenant_key", "chunk_id", "source_revision_id"),
            ("chunks.tenant_key", "chunks.chunk_id", "chunks.source_revision_id"),
        ),
    },
}


def _load_migration() -> ModuleType:
    assert MIGRATION_PATH.is_file(), "0016 migration is absent"
    spec = importlib.util.spec_from_file_location("m1a_evidence_integrity", MIGRATION_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _foreign_key_shapes(table_name: str) -> set[tuple[tuple[str, ...], tuple[str, ...]]]:
    table = Base.metadata.tables[table_name]
    return {
        (
            tuple(element.parent.name for element in constraint.elements),
            tuple(element.target_fullname for element in constraint.elements),
        )
        for constraint in table.foreign_key_constraints
    }


def _check_sql(table_name: str, constraint_name: str) -> str:
    table = Base.metadata.tables[table_name]
    constraint = next(
        constraint
        for constraint in table.constraints
        if isinstance(constraint, CheckConstraint)
        and constraint.name is not None
        and constraint.name.endswith(constraint_name)
    )
    return str(constraint.sqltext)


def _function_body(tree: ast.Module, name: str) -> list[ast.stmt]:
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name == name:
            return node.body
    raise AssertionError(f"missing migration function: {name}")


def _called_name(statement: ast.stmt) -> str | None:
    if not isinstance(statement, ast.Expr) or not isinstance(statement.value, ast.Call):
        return None
    function = statement.value.func
    return function.id if isinstance(function, ast.Name) else None


def _migration_trigger_function_sql(function_name: str) -> str:
    source = MIGRATION_PATH.read_text(encoding="utf-8")
    match = re.search(
        rf"CREATE FUNCTION (?:public\.)?{re.escape(function_name)}\(\)"
        rf".*?^\s*\$\$",
        source,
        flags=re.MULTILINE | re.DOTALL,
    )
    assert match is not None, f"missing trigger function SQL: {function_name}"
    return match.group(0)


def _migration_data_reading_trigger_relations() -> dict[str, set[str]]:
    source = MIGRATION_PATH.read_text(encoding="utf-8")
    function_pattern = re.compile(
        r"CREATE FUNCTION public\.(?P<name>[a-z0-9_]+)\(\)"
        r".*?^\s*\$\$",
        flags=re.MULTILINE | re.DOTALL,
    )
    data_readers: dict[str, set[str]] = {}
    for match in function_pattern.finditer(source):
        relation_names = set(
            re.findall(
                r"\b(?:FROM|JOIN)\s+public\.([a-z0-9_]+)\b",
                match.group(0),
            )
        )
        if relation_names:
            data_readers[match.group("name")] = relation_names
    return data_readers


def test_offline_contract_registers_all_additive_tables_and_columns() -> None:
    assert model_registry is not None
    for table_name, expected_columns in EXPECTED_NEW_COLUMNS.items():
        assert table_name in Base.metadata.tables
        assert set(Base.metadata.tables[table_name].columns.keys()) == expected_columns
    for table_name, expected_columns in EXPECTED_EXISTING_COLUMNS.items():
        assert expected_columns <= set(Base.metadata.tables[table_name].columns.keys())

    operand_value = Base.metadata.tables["metric_request_operands"].c.value.type
    assert isinstance(operand_value, Numeric)
    assert (operand_value.precision, operand_value.scale) == (38, 12)


def test_offline_contract_uses_exact_composite_foreign_keys() -> None:
    for table_name, expected_shapes in EXPECTED_COMPOSITE_FOREIGN_KEYS.items():
        assert expected_shapes <= _foreign_key_shapes(table_name)


def test_offline_contract_metric_request_persists_canonical_claim_link() -> None:
    module = _load_migration()
    request_table = Base.metadata.tables["metric_requests"]
    canonical_fields = set(MetricRequest.model_fields)

    assert {"subquestion_id", "claim_id"} <= canonical_fields
    assert {"subquestion_id", "claim_id"} <= set(request_table.c.keys())
    assert request_table.c.subquestion_id.nullable is False
    assert request_table.c.subquestion_id.server_default is None
    assert request_table.c.claim_id.nullable is True
    assert request_table.c.claim_id.server_default is None

    claim_foreign_key = next(
        constraint
        for constraint in request_table.foreign_key_constraints
        if tuple(element.parent.name for element in constraint.elements)
        == ("tenant_key", "task_id", "claim_id")
    )
    assert claim_foreign_key.name == "fk_metric_requests_exact_claim"
    assert claim_foreign_key.deferrable is True
    assert claim_foreign_key.initially == "DEFERRED"
    assert tuple(
        element.target_fullname for element in claim_foreign_key.elements
    ) == ("claims.tenant_key", "claims.task_id", "claims.claim_id")

    claim_uniqueness = next(
        constraint
        for constraint in request_table.constraints
        if isinstance(constraint, UniqueConstraint)
        and tuple(column.name for column in constraint.columns)
        == ("tenant_key", "task_id", "claim_id")
    )
    assert claim_uniqueness.name == "uq_metric_requests_claim"

    source = MIGRATION_PATH.read_text(encoding="utf-8")
    binding_sql = _migration_trigger_function_sql(
        "enforce_m1a_metric_request_claim_binding"
    )
    for relation_name in ("claims", "worker_output_commits"):
        assert f"public.{relation_name}" in binding_sql
    assert "SECURITY INVOKER" in binding_sql
    assert "SET search_path = pg_catalog, public, pg_temp" in binding_sql
    assert "NEW.subquestion_id IS DISTINCT FROM OLD.subquestion_id" in source
    assert "NEW.claim_id IS DISTINCT FROM OLD.claim_id" in source
    assert "claim.claim_type = 'calculation'" in binding_sql
    assert "claim.metric_definition_id = request.metric_definition_id" in binding_sql
    assert "output.worker_run_id = request.worker_run_id" in binding_sql
    assert "output.model_run_id = claim.model_run_id" in binding_sql
    assert "calculation Claim requires exactly one linked metric request" in source

    preflight_sql = "\n".join(
        constant
        for constant in module._preflight_m1a_evidence_integrity.__code__.co_consts
        if isinstance(constant, str)
    )
    assert "calculation" not in preflight_sql.lower()


def test_offline_contract_future_db_covers_metric_request_claim_binding() -> None:
    tree = ast.parse(Path(__file__).read_text(encoding="utf-8"))
    future_test_names = {
        node.name
        for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name.startswith("test_postgresql_")
    }
    required_tests = {
        "test_postgresql_legacy_calculation_claim_does_not_block_upgrade",
        "test_postgresql_metric_request_claim_link_round_trips_in_any_same_tx_order",
        "test_postgresql_metric_request_claim_link_rejects_missing_or_wrong_facts",
        "test_postgresql_metric_request_claim_link_rejects_cross_scope_and_duplicates",
    }
    source = Path(__file__).read_text(encoding="utf-8")

    assert required_tests <= future_test_names
    for marker in (
        'linked_insert_orders = ("request_claim_commit", "commit_claim_request")',
        'bad_bindings = ("missing_request", "fact_claim", "wrong_definition", "wrong_model")',
        'cross_scope_cases = ("cross_tenant", "cross_task", "duplicate_claim")',
        '== "55000"',
        '== "23503"',
        '== "23505"',
        "stored_subquestion_id == subquestion_id",
        "stored_claim_id == calculation_claim_id",
    ):
        assert marker in source


def test_offline_contract_metric_request_terminalization_is_one_way_and_atomic() -> None:
    module = _load_migration()
    request_table = Base.metadata.tables["metric_requests"]
    computation_table = Base.metadata.tables["metric_computations"]

    assert "status IN ('pending', 'succeeded', 'blocked')" == _check_sql(
        "metric_requests", "metric_request_status"
    )
    assert "status = 'pending' AND block_reason IS NULL" in _check_sql(
        "metric_requests", "metric_request_status_consistency"
    )
    assert (
        "metric_requests",
        "metric_requests_append_only",
    ) not in module._APPEND_ONLY_TRIGGERS

    source = MIGRATION_PATH.read_text(encoding="utf-8")
    assert "CREATE FUNCTION public.enforce_m1a_metric_request_transition()" in source
    assert "TG_OP = 'INSERT'" in source
    assert "current_user = 'gtm_agent_app'" in source
    assert "NEW.status <> 'pending'" in source
    assert "OLD.status <> 'pending'" in source
    assert "NEW.status NOT IN ('succeeded', 'blocked')" in source
    for payload_column in (
        "tenant_key",
        "task_id",
        "metric_request_id",
        "worker_run_id",
        "metric_definition_id",
        "subquestion_id",
        "claim_id",
        "operation",
        "result_unit",
        "result_grain",
        "result_window",
        "timezone",
        "top_k",
        "input_hash",
        "created_at",
    ):
        assert f"NEW.{payload_column} IS DISTINCT FROM OLD.{payload_column}" in source
    assert "BEFORE INSERT OR UPDATE OR DELETE ON public.metric_requests" in source

    assert (
        "CREATE FUNCTION public.enforce_m1a_metric_request_terminal_fact()" in source
    )
    assert "CREATE CONSTRAINT TRIGGER metric_requests_terminal_fact" in source
    assert "AFTER INSERT OR UPDATE ON public.metric_requests" in source
    assert "DEFERRABLE INITIALLY DEFERRED" in source
    assert "FROM public.metric_computations AS computation" in source
    assert "GRANT UPDATE (status, block_reason) ON TABLE metric_requests" in source

    for column_name in ("metric_request_id", "formula_version", "rounding_policy"):
        column = computation_table.c[column_name]
        assert not column.nullable
        assert column.default is None
        assert column.server_default is None
    assert any(
        isinstance(constraint, UniqueConstraint)
        and tuple(column.name for column in constraint.columns)
        == ("tenant_key", "task_id", "metric_request_id")
        for constraint in computation_table.constraints
    )
    assert request_table.c.metric_request_id.server_default is None


def test_offline_contract_metric_request_top_k_requires_positive_value() -> None:
    module = _load_migration()
    expected = (
        "(operation = 'top_k_share' AND top_k IS NOT NULL AND top_k > 0) OR "
        "(operation <> 'top_k_share' AND top_k IS NULL)"
    )
    migration_predicate = next(
        constant
        for constant in module._create_metric_request_tables.__code__.co_consts
        if isinstance(constant, str) and "operation = 'top_k_share'" in constant
    )

    assert {
        "migration": migration_predicate,
        "orm": _check_sql("metric_requests", "metric_request_top_k_consistency"),
    } == {"migration": expected, "orm": expected}


def test_offline_contract_blocked_metric_request_requires_nonempty_reason() -> None:
    module = _load_migration()
    expected = (
        "(status = 'pending' AND block_reason IS NULL) OR "
        "(status = 'succeeded' AND block_reason IS NULL) OR "
        "(status = 'blocked' AND block_reason IS NOT NULL "
        "AND btrim(block_reason) <> '')"
    )
    migration_predicate = next(
        constant
        for constant in module._create_metric_request_tables.__code__.co_consts
        if isinstance(constant, str) and "status = 'blocked'" in constant
    )

    assert {
        "migration": migration_predicate,
        "orm": _check_sql("metric_requests", "metric_request_status_consistency"),
    } == {"migration": expected, "orm": expected}


def test_offline_contract_metric_computation_replay_metadata_matches_migration() -> None:
    assert _check_sql(
        "metric_computations", "metric_computation_replay_metadata_nonempty"
    ) == "btrim(formula_version) <> '' AND btrim(rounding_policy) <> ''"


def test_offline_contract_text_sql_binds_json_objects_with_colons() -> None:
    tree = ast.parse(Path(__file__).read_text(encoding="utf-8"))
    unsafe_json_literals: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if (
            not isinstance(node, ast.Call)
            or not isinstance(node.func, ast.Name)
            or node.func.id != "text"
            or not node.args
        ):
            continue
        try:
            sql = ast.literal_eval(node.args[0])
        except (ValueError, TypeError):
            continue
        if not isinstance(sql, str):
            continue
        unsafe_json_literals.extend(
            (node.lineno, match.group(0))
            for match in re.finditer(r"'[^']*:[^']*'::jsonb", sql)
        )

    assert unsafe_json_literals == []


def test_offline_contract_reserved_window_identifier_is_always_quoted() -> None:
    module = _load_migration()
    expected_predicate = (
        "btrim(unit) <> '' AND btrim(grain) <> '' "
        "AND btrim(\"window\") <> '' AND btrim(timezone) <> ''"
    )
    migration_predicate = next(
        constant
        for constant in module._create_metric_request_tables.__code__.co_consts
        if isinstance(constant, str) and "btrim(unit)" in constant
    )
    assert {
        "migration": migration_predicate,
        "orm": _check_sql(
            "metric_request_operands", "metric_request_operand_scope_nonempty"
        ),
    } == {"migration": expected_predicate, "orm": expected_predicate}

    source = Path(__file__).read_text(encoding="utf-8")
    tree = ast.parse(source)
    insert_pattern = re.compile(
        r"INSERT\s+INTO\s+(?:public\.)?"
        r"(?P<table>metric_definitions|metric_request_operands)\s*"
        r"\((?P<columns>[^)]*)\)",
        flags=re.IGNORECASE | re.DOTALL,
    )
    column_lists = [
        match.groupdict()
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
        for match in insert_pattern.finditer(node.value)
    ]
    assert len(column_lists) == len(
        re.findall(
            r"INSERT INTO (?:public\.)?"
            r"(?:metric_definitions|metric_request_operands)\b",
            source,
        )
    )
    assert {entry["table"] for entry in column_lists} == {
        "metric_definitions",
        "metric_request_operands",
    }
    for entry in column_lists:
        columns = entry["columns"]
        assert '"window"' in columns, entry["table"]
        assert re.search(r'(?<!")\bwindow\b(?!")', columns) is None, entry["table"]


def test_offline_contract_extended_foreign_key_names_match_migration() -> None:
    expected_names = {
        ("observations", ("tenant_key", "source_id", "source_revision_id")): (
            "fk_observations_exact_source_revision"
        ),
        ("observations", ("tenant_key", "chunk_id", "source_revision_id")): (
            "fk_observations_exact_chunk_revision"
        ),
        (
            "metric_computations",
            ("tenant_key", "task_id", "metric_request_id"),
        ): "fk_metric_computations_exact_request",
    }

    for (table_name, local_columns), expected_name in expected_names.items():
        constraint = next(
            constraint
            for constraint in Base.metadata.tables[table_name].foreign_key_constraints
            if tuple(element.parent.name for element in constraint.elements)
            == local_columns
        )
        assert constraint.name == expected_name


def test_offline_contract_gap_and_contradiction_match_t1_shapes() -> None:
    gap_table = Base.metadata.tables["evidence_gaps"]
    contradiction_table = Base.metadata.tables["claim_contradictions"]

    assert gap_table.c.impact.nullable
    assert "impact" not in _check_sql("evidence_gaps", "evidence_gap_text_nonempty")
    assert not contradiction_table.c.subquestion_id.nullable
    assert not contradiction_table.c.detail.nullable
    contradiction_check = _check_sql(
        "claim_contradictions", "claim_contradiction_dimension_nonempty"
    )
    assert "dimension" in contradiction_check
    assert "detail" not in contradiction_check

    for table_name in EXPECTED_NEW_COLUMNS:
        for column in Base.metadata.tables[table_name].columns:
            if column.name.endswith("_id"):
                assert column.server_default is None


def test_offline_contract_migration_preflights_before_any_mutation() -> None:
    module = _load_migration()
    assert module.revision == "0016_m1a_evidence_integrity"
    assert module.down_revision == "0015_runtime_integrity_replay"

    source = MIGRATION_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source)
    upgrade_body = _function_body(tree, "upgrade")
    assert _called_name(upgrade_body[0]) == "_preflight_m1a_evidence_integrity"
    assert "ClaimEvidence root mismatch" in source
    assert "metric provenance" in source


def test_offline_contract_migration_installs_lineage_and_append_only_guards() -> None:
    _load_migration()
    source = MIGRATION_PATH.read_text(encoding="utf-8")

    for table_name in EXPECTED_NEW_COLUMNS.keys() - {"metric_requests"}:
        assert f"{table_name}_append_only" in source
    assert "metric_requests_state_guard" in source
    for function_name in (
        "reject_m1a_append_only_mutation",
        "enforce_m1a_worker_output_binding",
        "enforce_m1a_observation_lineage",
        "enforce_m1a_metric_operand_lineage",
        "enforce_m1a_claim_evidence_root",
        "enforce_m1a_metric_computation_request",
    ):
        assert function_name in source
    assert (
        "REVOKE ALL PRIVILEGES ON FUNCTION {function_name}() FROM PUBLIC" in source
    )

    assert "op.create_foreign_key" in source
    assert "COALESCE(source.root_source_id, source.source_id)" in source


def test_offline_contract_data_reading_triggers_are_search_path_safe() -> None:
    source = MIGRATION_PATH.read_text(encoding="utf-8")
    downgrade_source = source.split("def downgrade() -> None:", maxsplit=1)[1]

    for function_name, relation_names in DATA_READING_TRIGGER_RELATIONS.items():
        function_sql = _migration_trigger_function_sql(function_name)
        assert f"CREATE FUNCTION public.{function_name}()" in function_sql
        assert "SECURITY INVOKER" in function_sql
        assert "SET search_path = pg_catalog, public, pg_temp" in function_sql
        for relation_name in relation_names:
            assert re.search(
                rf"\b(?:FROM|JOIN)\s+public\.{re.escape(relation_name)}\b",
                function_sql,
            ), (function_name, relation_name)
            assert not re.search(
                rf"\b(?:FROM|JOIN)\s+{re.escape(relation_name)}\b",
                function_sql,
            ), (function_name, relation_name)
        assert f'"public.{function_name}",' in source
        assert f"EXECUTE FUNCTION public.{function_name}()" in source
        assert f'"{function_name}",' in downgrade_source

    assert (
        "REVOKE ALL PRIVILEGES ON FUNCTION {function_name}() FROM PUBLIC" in source
    )
    assert 'op.execute(f"DROP FUNCTION public.{function_name}()")' in downgrade_source


def test_offline_contract_pg_temp_matrix_covers_every_data_reading_trigger() -> None:
    derived_relations = _migration_data_reading_trigger_relations()
    tree = ast.parse(Path(__file__).read_text(encoding="utf-8"))
    future_test = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name
        == "test_postgresql_data_reading_triggers_resist_pg_temp_shadowing"
    )
    functions_assignment = next(
        node
        for node in ast.walk(future_test)
        if isinstance(node, ast.Assign)
        and any(
            isinstance(target, ast.Name) and target.id == "shadow_functions"
            for target in node.targets
        )
    )
    shadow_functions = set(ast.literal_eval(functions_assignment.value))
    metadata_test = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name
        == "test_postgresql_data_reading_trigger_function_security_metadata"
    )
    metadata_source = ast.get_source_segment(
        Path(__file__).read_text(encoding="utf-8"), metadata_test
    )

    assert DATA_READING_TRIGGER_RELATIONS == derived_relations
    assert shadow_functions == set(derived_relations)
    assert metadata_source is not None
    assert "list(DATA_READING_TRIGGER_RELATIONS)" in metadata_source


def test_offline_contract_observation_shadow_case_is_bound_and_mutation_sensitive() -> None:
    source = Path(__file__).read_text(encoding="utf-8")
    tree = ast.parse(source)
    helper = next(
        node
        for node in tree.body
        if isinstance(node, ast.AsyncFunctionDef)
        and node.name == "_exercise_pg_temp_shadow_case"
    )
    observation_branches = (
        node
        for node in ast.walk(helper)
        if isinstance(node, ast.If)
        and isinstance(node.test, ast.Compare)
        and any(
            isinstance(comparator, ast.Constant)
            and comparator.value == "enforce_m1a_observation_lineage"
            for comparator in node.test.comparators
        )
    )
    branch_lines = source.splitlines()
    branch_source = next(
        candidate_source
        for observation_branch in observation_branches
        if "public.observations"
        in (
            candidate_source := "\n".join(
                branch_lines[
                    observation_branch.body[0].lineno
                    - 1 : observation_branch.body[-1].end_lineno
                ]
            )
        )
    )
    future_test = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name
        == "test_postgresql_data_reading_triggers_resist_pg_temp_shadowing"
    )
    future_source = ast.get_source_segment(source, future_test)

    assert branch_source is not None
    for marker in (
        "lineage_status, source_id, chunk_id",
        "'bound'",
        '"source_id": seed.source_id',
        '"chunk_id": seed.chunk_id',
        '"source_id": seed.other_source_id',
        "public.observations",
    ):
        assert marker in branch_source
    assert future_source is not None
    for marker in (
        "expected_sqlstate = (",
        'if function_name == "enforce_m1a_observation_lineage"',
        'else "55000"',
        "assert result is None",
    ):
        assert marker in future_source


def test_offline_contract_future_db_covers_pg_temp_shadow_attacks() -> None:
    tree = ast.parse(Path(__file__).read_text(encoding="utf-8"))
    future_test = next(
        (
            node
            for node in tree.body
            if isinstance(node, ast.FunctionDef)
            and node.name
            == "test_postgresql_data_reading_triggers_resist_pg_temp_shadowing"
        ),
        None,
    )
    assert future_test is not None, "missing pg_temp shadow adversarial scenarios"
    functions_assignment = next(
        (
            node
            for node in ast.walk(future_test)
            if isinstance(node, ast.Assign)
            and any(
                isinstance(target, ast.Name) and target.id == "shadow_functions"
                for target in node.targets
            )
        ),
        None,
    )
    assert functions_assignment is not None, "missing table-driven shadow cases"
    shadow_functions = set(ast.literal_eval(functions_assignment.value))
    future_source = ast.get_source_segment(
        Path(__file__).read_text(encoding="utf-8"), future_test
    )

    assert shadow_functions == set(DATA_READING_TRIGGER_RELATIONS)
    assert future_source is not None
    assert "_exercise_pg_temp_shadow_case" in future_source
    assert 'else "55000"' in future_source
    assert "assert result is None" in future_source


def test_offline_contract_future_db_covers_owner_append_only_mutations() -> None:
    expected_mutations = frozenset(
        (table_name, operation)
        for table_name in (
            "research_evidence_bundle_versions",
            "worker_output_commits",
            "metric_request_operands",
            "metric_computations",
            "evidence_gaps",
            "claim_contradictions",
        )
        for operation in ("UPDATE", "DELETE")
    )
    tree = ast.parse(Path(__file__).read_text(encoding="utf-8"))
    future_test = next(
        (
            node
            for node in tree.body
            if isinstance(node, ast.FunctionDef)
            and node.name == "test_postgresql_owner_cannot_mutate_append_only_facts"
        ),
        None,
    )
    assert future_test is not None, "missing owner append-only PostgreSQL scenario"
    mutation_assignment = next(
        (
            node
            for node in ast.walk(future_test)
            if isinstance(node, ast.Assign)
            and any(
                isinstance(target, ast.Name) and target.id == "mutation_cases"
                for target in node.targets
            )
        ),
        None,
    )
    assert mutation_assignment is not None, "missing table-driven mutation cases"
    mutation_cases = ast.literal_eval(mutation_assignment.value)
    test_source = ast.get_source_segment(
        Path(__file__).read_text(encoding="utf-8"), future_test
    )

    assert {(table, operation) for table, operation, _sql in mutation_cases} == (
        expected_mutations
    )
    assert test_source is not None
    assert "as_app_role=False" in test_source
    assert '== "55000"' in test_source


def test_offline_contract_worker_commit_separates_model_and_worker_hashes() -> None:
    _load_migration()
    source = MIGRATION_PATH.read_text(encoding="utf-8")

    assert "worker_hash IS DISTINCT FROM NEW.output_hash" in source
    assert "model_hash IS NULL" in source
    assert "model_hash IS DISTINCT FROM NEW.output_hash" not in source


def test_offline_contract_grants_are_exact_and_never_broad_update() -> None:
    module = _load_migration()
    source = MIGRATION_PATH.read_text(encoding="utf-8")
    upgrade_grant_sql = "\n".join(
        constant
        for constant in module._canonicalize_evidence_permissions.__code__.co_consts
        if isinstance(constant, str)
    )

    assert "GRANT SELECT, INSERT ON TABLE" in upgrade_grant_sql
    assert "GRANT UPDATE (" in upgrade_grant_sql
    assert not re.search(
        r"GRANT\s+(?:SELECT,\s*INSERT,\s*)?UPDATE\s+ON\s+TABLE",
        upgrade_grant_sql,
    )
    assert "REVOKE ALL PRIVILEGES ON TABLE" in source
    assert "gtm_agent_app" in source


def test_offline_contract_future_db_acl_oracle_covers_every_exact_table() -> None:
    module = _load_migration()
    tree = ast.parse(Path(__file__).read_text(encoding="utf-8"))
    test_function = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name
        == "test_postgresql_append_only_tables_and_exact_application_grants"
    )
    test_source = ast.get_source_segment(
        Path(__file__).read_text(encoding="utf-8"), test_function
    )
    assert test_source is not None
    missing_oracle_facts = [
        description
        for description, marker in (
            (
                "full table privilege matrix",
                "EXPECTED_APP_TABLE_PRIVILEGES.items()",
            ),
            (
                "direct column privilege inventory",
                "information_schema.column_privileges",
            ),
            ("effective column privilege inventory", "has_column_privilege"),
            ("exact update-column comparison", "EXPECTED_APP_UPDATE_COLUMNS"),
        )
        if marker not in test_source
    ]

    assert module._EXACT_PERMISSION_TABLES == EXPECTED_EXACT_PERMISSION_TABLES
    assert set(EXPECTED_APP_TABLE_PRIVILEGES) == set(EXPECTED_APP_UPDATE_COLUMNS)
    assert missing_oracle_facts == []


def test_offline_contract_model_runs_are_exact_read_insert_provenance() -> None:
    module = _load_migration()
    assert "model_runs" in module._EXACT_PERMISSION_TABLES
    assert EXPECTED_APP_TABLE_PRIVILEGES["model_runs"] == (
        True,
        True,
        False,
        False,
    )
    assert EXPECTED_APP_UPDATE_COLUMNS["model_runs"] == frozenset()


def test_offline_contract_future_db_acl_rejects_non_dml_table_privileges() -> None:
    expected_denied = {"TRUNCATE", "REFERENCES", "TRIGGER"}
    tree = ast.parse(Path(__file__).read_text(encoding="utf-8"))
    future_test = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name
        == "test_postgresql_append_only_tables_and_exact_application_grants"
    )
    denied_assignment = next(
        (
            node
            for node in ast.walk(future_test)
            if isinstance(node, ast.Assign)
            and any(
                isinstance(target, ast.Name) and target.id == "denied_privileges"
                for target in node.targets
            )
        ),
        None,
    )
    assert denied_assignment is not None, "missing non-DML privilege matrix"
    denied_privileges = set(ast.literal_eval(denied_assignment.value))
    test_source = ast.get_source_segment(
        Path(__file__).read_text(encoding="utf-8"), future_test
    )

    assert denied_privileges == expected_denied
    assert test_source is not None
    assert "server_version_num" in test_source
    assert ">= 170000" in test_source
    assert '"MAINTAIN"' in test_source
    assert "maintain_grant is False" in test_source


def test_offline_contract_downgrade_is_test_only_and_non_destructive() -> None:
    _load_migration()
    source = MIGRATION_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source)
    downgrade_body = _function_body(tree, "downgrade")

    assert [_called_name(statement) for statement in downgrade_body[:2]] == [
        "_assert_test_database_for_downgrade",
        "_assert_m1a_downgrade_safe",
    ]
    assert "endswith(\"_test\")" in source
    assert "forward fix" in source
    for table_name in EXPECTED_NEW_COLUMNS:
        assert table_name in source


def test_offline_contract_downgrade_restores_0015_application_acl() -> None:
    module = _load_migration()
    source = MIGRATION_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source)
    downgrade_body = _function_body(tree, "downgrade")
    restore_sql = {
        constant
        for constant in module._restore_0015_application_permissions.__code__.co_consts
        if isinstance(constant, str)
    }

    assert "def _restore_0015_application_permissions()" in source
    assert (
        "GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE observations, claims, "
        "claim_evidence TO gtm_agent_app"
    ) in restore_sql
    assert (
        "GRANT SELECT, INSERT, UPDATE ON TABLE metric_computations TO gtm_agent_app"
    ) in restore_sql
    assert (
        "GRANT SELECT, INSERT ON TABLE research_dossier_versions TO gtm_agent_app"
    ) in restore_sql
    assert (
        "GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE model_runs TO gtm_agent_app"
    ) in restore_sql
    assert _called_name(downgrade_body[-1]) == "_restore_0015_application_permissions"


def test_offline_contract_alembic_commands_never_run_inside_event_loop() -> None:
    tree = ast.parse(Path(__file__).read_text(encoding="utf-8"))
    offenders = [
        f"{function.name}:command.{call.func.attr}"
        for function in ast.walk(tree)
        if isinstance(function, ast.AsyncFunctionDef)
        for call in ast.walk(function)
        if isinstance(call, ast.Call)
        and isinstance(call.func, ast.Attribute)
        and isinstance(call.func.value, ast.Name)
        and call.func.value.id == "command"
        and call.func.attr in {"upgrade", "downgrade"}
    ]

    assert offenders == []


def test_offline_contract_future_db_seed_obeys_0015_lifecycles() -> None:
    statements = [
        " ".join(constant.split())
        for constant in _seed_evidence.__code__.co_consts
        if isinstance(constant, str)
    ]

    def statement(prefix: str) -> str:
        return next((sql for sql in statements if sql.startswith(prefix)), "")

    violations: list[str] = []
    acl_insert = statement("INSERT INTO acl_check_runs")
    if not (
        "'running'" in acl_insert
        and "fingerprint" not in acl_insert
        and "completed_at" not in acl_insert
        and "safe_error_code" not in acl_insert
    ):
        violations.append("ACL run must insert running without terminal fields")
    acl_success = statement("UPDATE acl_check_runs SET status = 'succeeded'")
    if not (
        "fingerprint = acl_allowed_set_fingerprint(" in acl_success
        and "completed_at = statement_timestamp()" in acl_success
    ):
        violations.append("ACL run must terminalize with the database fingerprint")

    work_insert = statement("INSERT INTO research_work_items")
    if not (
        "'pending'" in work_insert
        and "lease_owner" not in work_insert
        and "finished_at" not in work_insert
        and "result_hash" not in work_insert
    ):
        violations.append("work item must insert pending without runtime results")
    work_running = statement("UPDATE research_work_items SET state = 'running'")
    for fragment in (
        "lease_owner = :worker_name",
        "lease_generation = :lease_generation",
        "lease_expires_at = statement_timestamp() + interval '5 minutes'",
        "last_heartbeat_at = statement_timestamp()",
        "started_at = statement_timestamp()",
    ):
        if fragment not in work_running:
            violations.append(f"work running claim is missing {fragment}")

    worker_insert = statement("INSERT INTO research_worker_runs")
    if not (
        "'running'" in worker_insert
        and "output_hash" not in worker_insert
        and "finished_at" not in worker_insert
    ):
        violations.append("worker run must insert running without terminal results")
    work_success = statement("UPDATE research_work_items SET state = 'succeeded'")
    for fragment in (
        "lease_owner = NULL",
        "lease_generation = NULL",
        "lease_expires_at = NULL",
        "finished_at = statement_timestamp()",
        "result_hash = :result_hash",
    ):
        if fragment not in work_success:
            violations.append(f"work success is missing {fragment}")
    worker_success = statement("UPDATE research_worker_runs SET status = 'succeeded'")
    if not (
        "output_hash = :output_hash" in worker_success
        and "finished_at = statement_timestamp()" in worker_success
    ):
        violations.append("worker success must persist its output and finish time")

    lifecycle_order = (
        "INSERT INTO research_work_items",
        "UPDATE research_work_items SET state = 'running'",
        "INSERT INTO research_worker_runs",
        "UPDATE research_work_items SET state = 'succeeded'",
        "UPDATE research_worker_runs SET status = 'succeeded'",
    )
    positions = [
        next(
            (index for index, sql in enumerate(statements) if sql.startswith(prefix)),
            -1,
        )
        for prefix in lifecycle_order
    ]
    if -1 in positions or positions != sorted(positions):
        violations.append("work must succeed before its worker terminalizes")

    assert violations == []


@dataclass(frozen=True)
class SeededEvidence:
    tenant_key: str
    task_id: UUID
    worker_run_id: UUID
    model_run_id: UUID
    acl_snapshot_id: UUID
    metric_definition_id: UUID
    source_id: UUID
    other_source_id: UUID
    source_revision_id: UUID
    chunk_id: UUID
    claim_id: UUID
    subquestion_id: UUID


def _approved_database_url() -> str:
    if os.environ.get(APPROVED_DATABASE_FLAG_ENV) != "approved":
        raise RuntimeError(
            f"{APPROVED_DATABASE_FLAG_ENV}=approved is required; database tests were not run"
        )
    database_url = os.environ.get(APPROVED_DATABASE_URL_ENV)
    if database_url is None:
        raise RuntimeError(
            f"{APPROVED_DATABASE_URL_ENV} is required; database tests were not run"
        )
    return require_test_database_url(database_url)


@contextmanager
def _database_at(revision: str) -> Iterator[tuple[str, Config]]:
    base_url = _approved_database_url()
    with temporary_test_database_url(base_url, "m1a_evidence") as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        config = Config("alembic.ini")
        try:
            command.upgrade(config, revision)
            yield database_url, config
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous


async def _seed_evidence(
    database_url: str,
    *,
    tenant_key: str | None = None,
) -> SeededEvidence:
    tenant_key = tenant_key or f"m1a-{uuid4()}"
    principal_id = uuid4()
    session_id = uuid4()
    task_id = uuid4()
    worker_run_id = uuid4()
    work_item_id = uuid4()
    lease_generation = uuid4()
    model_run_id = uuid4()
    acl_snapshot_id = uuid4()
    metric_definition_id = uuid4()
    source_id = uuid4()
    other_source_id = uuid4()
    source_revision_id = uuid4()
    chunk_id = uuid4()
    claim_id = uuid4()
    subquestion_id = uuid4()
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO tenants (tenant_key, display_name) "
                    "VALUES (:tenant_key, :tenant_key) "
                    "ON CONFLICT (tenant_key) DO NOTHING"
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
                    "external_key": f"m1a-{principal_id}",
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO sessions "
                    "(tenant_key, session_id, chat_id, thread_key, user_id, agent_profile) "
                    "VALUES (:tenant_key, :session_id, 'm1a', :thread_key, "
                    ":principal_id, 'default')"
                ),
                {
                    "tenant_key": tenant_key,
                    "session_id": session_id,
                    "thread_key": str(session_id),
                    "principal_id": principal_id,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO research_tasks "
                    "(tenant_key, task_id, session_id, ingress_event_key, task_kind, "
                    "state, max_retries) VALUES "
                    "(:tenant_key, :task_id, :session_id, :event_key, "
                    "'deep_research', 'RUNNING', 3)"
                ),
                {
                    "tenant_key": tenant_key,
                    "task_id": task_id,
                    "session_id": session_id,
                    "event_key": f"m1a-{task_id}",
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO acl_check_runs "
                    "(tenant_key, acl_check_run_id, user_id, credential_id, acl_epoch, "
                    "status) VALUES "
                    "(:tenant_key, :acl_snapshot_id, :principal_id, :credential_id, 0, "
                    "'running')"
                ),
                {
                    "tenant_key": tenant_key,
                    "acl_snapshot_id": acl_snapshot_id,
                    "principal_id": principal_id,
                    "credential_id": uuid4(),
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
                    "tenant_key": tenant_key,
                    "acl_snapshot_id": acl_snapshot_id,
                },
            )
            for current_source_id, source_label in (
                (source_id, "primary"),
                (other_source_id, "other"),
            ):
                external_id = f"{source_label}-{current_source_id}"
                await connection.execute(
                    text(
                        "INSERT INTO sources "
                        "(tenant_key, source_id, connector_name, external_id, "
                        "source_locator, source_tier, status) VALUES "
                        "(:tenant_key, :source_id, 'web', :external_id, "
                        ":source_locator, 'T2', 'active')"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "source_id": current_source_id,
                        "external_id": external_id,
                        "source_locator": f"https://example.invalid/{external_id}",
                    },
                )
            await connection.execute(
                text(
                    "INSERT INTO source_revisions "
                    "(tenant_key, source_revision_id, source_id, revision_fingerprint, "
                    "source_hash, captured_at, status, media_type) VALUES "
                    "(:tenant_key, :source_revision_id, :source_id, :fingerprint, "
                    ":source_hash, statement_timestamp(), 'active', 'text/html')"
                ),
                {
                    "tenant_key": tenant_key,
                    "source_revision_id": source_revision_id,
                    "source_id": source_id,
                    "fingerprint": HASH_A,
                    "source_hash": HASH_B,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO chunks "
                    "(tenant_key, chunk_id, source_revision_id, status, locator, spans, "
                    "locator_hash, content_hash, content_text, untrusted_content) VALUES "
                    "(:tenant_key, :chunk_id, :source_revision_id, 'active', "
                    "CAST(:locator AS jsonb), CAST(:spans AS jsonb), :locator_hash, "
                    ":content_hash, 'evidence', true)"
                ),
                {
                    "tenant_key": tenant_key,
                    "chunk_id": chunk_id,
                    "source_revision_id": source_revision_id,
                    "locator": '{"kind":"line"}',
                    "spans": '[{"start":1,"end":1}]',
                    "locator_hash": HASH_A,
                    "content_hash": HASH_B,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO metric_definitions "
                    "(tenant_key, metric_definition_id, name, unit, grain, \"window\", formula) "
                    "VALUES (:tenant_key, :metric_definition_id, :metric_name, 'count', "
                    "'event', 'P30D', 'count')"
                ),
                {
                    "tenant_key": tenant_key,
                    "metric_definition_id": metric_definition_id,
                    "metric_name": f"orders-{metric_definition_id}",
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO research_work_items "
                    "(tenant_key, work_item_id, task_id, work_item_key, work_kind, state, "
                    "payload_hash, attempt, max_attempts) VALUES "
                    "(:tenant_key, :work_item_id, :task_id, :work_item_key, 'worker', "
                    "'pending', :payload_hash, 1, 3)"
                ),
                {
                    "tenant_key": tenant_key,
                    "work_item_id": work_item_id,
                    "task_id": task_id,
                    "work_item_key": f"worker-{worker_run_id}",
                    "payload_hash": HASH_A,
                },
            )
            await connection.execute(
                text(
                    "UPDATE research_work_items SET state = 'running', "
                    "lease_owner = :worker_name, "
                    "lease_generation = :lease_generation, "
                    "lease_expires_at = statement_timestamp() + interval '5 minutes', "
                    "last_heartbeat_at = statement_timestamp(), "
                    "started_at = statement_timestamp(), dispatch_ready_at = NULL, "
                    "updated_at = statement_timestamp() "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND work_item_id = :work_item_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "task_id": task_id,
                    "work_item_id": work_item_id,
                    "worker_name": "channel_radar",
                    "lease_generation": lease_generation,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO research_worker_runs "
                    "(tenant_key, worker_run_id, task_id, work_item_id, worker_name, "
                    "attempt, status, input_hash) VALUES "
                    "(:tenant_key, :worker_run_id, :task_id, :work_item_id, "
                    ":worker_name, 1, 'running', :input_hash)"
                ),
                {
                    "tenant_key": tenant_key,
                    "worker_run_id": worker_run_id,
                    "task_id": task_id,
                    "work_item_id": work_item_id,
                    "worker_name": "channel_radar",
                    "input_hash": HASH_A,
                },
            )
            await connection.execute(
                text(
                    "UPDATE research_work_items SET state = 'succeeded', "
                    "lease_owner = NULL, lease_generation = NULL, "
                    "lease_expires_at = NULL, finished_at = statement_timestamp(), "
                    "result_hash = :result_hash, updated_at = statement_timestamp() "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND work_item_id = :work_item_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "task_id": task_id,
                    "work_item_id": work_item_id,
                    "result_hash": HASH_B,
                },
            )
            await connection.execute(
                text(
                    "UPDATE research_worker_runs SET status = 'succeeded', "
                    "output_hash = :output_hash, "
                    "finished_at = statement_timestamp() "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND worker_run_id = :worker_run_id"
                ),
                {
                    "tenant_key": tenant_key,
                    "task_id": task_id,
                    "worker_run_id": worker_run_id,
                    "output_hash": HASH_B,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO model_runs "
                    "(tenant_key, model_run_id, request_id, task_id, provider, model_name, "
                    "model_revision, status, prompt_template_version, input_source_ids, "
                    "input_hash, output_hash, latency_ms, structured_output_valid, "
                    "started_at, finished_at) VALUES "
                    "(:tenant_key, :model_run_id, :worker_run_id, :task_id, 'test', "
                    "'test-model', 'test-revision', 'succeeded', 'm1a-v1', "
                    "ARRAY[:source_id]::uuid[], :input_hash, :output_hash, 1, true, "
                    "statement_timestamp(), statement_timestamp())"
                ),
                {
                    "tenant_key": tenant_key,
                    "model_run_id": model_run_id,
                    "worker_run_id": worker_run_id,
                    "task_id": task_id,
                    "source_id": source_id,
                    "input_hash": HASH_A,
                    "output_hash": HASH_A,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO claims "
                    "(tenant_key, claim_id, task_id, claim_type, statement, "
                    "confidence_level, validation_state, created_by_worker, model_run_id) "
                    "VALUES (:tenant_key, :claim_id, :task_id, 'fact', 'claim', "
                    "'low', 'draft', 'channel_radar', :model_run_id)"
                ),
                {
                    "tenant_key": tenant_key,
                    "claim_id": claim_id,
                    "task_id": task_id,
                    "model_run_id": model_run_id,
                },
            )
        return SeededEvidence(
            tenant_key=tenant_key,
            task_id=task_id,
            worker_run_id=worker_run_id,
            model_run_id=model_run_id,
            acl_snapshot_id=acl_snapshot_id,
            metric_definition_id=metric_definition_id,
            source_id=source_id,
            other_source_id=other_source_id,
            source_revision_id=source_revision_id,
            chunk_id=chunk_id,
            claim_id=claim_id,
            subquestion_id=subquestion_id,
        )
    finally:
        await engine.dispose()


async def _insert_bundle_version(
    connection: AsyncConnection,
    seed: SeededEvidence,
) -> None:
    await connection.execute(
        text(
            "INSERT INTO research_evidence_bundle_versions "
            "(tenant_key, task_id, evidence_bundle_version, bundle_hash, "
            "acl_snapshot_id, index_generation) VALUES "
            "(:tenant_key, :task_id, 1, :bundle_hash, :acl_snapshot_id, 0) "
            "ON CONFLICT (tenant_key, task_id, evidence_bundle_version) DO NOTHING"
        ),
        {
            "tenant_key": seed.tenant_key,
            "task_id": seed.task_id,
            "bundle_hash": HASH_A,
            "acl_snapshot_id": seed.acl_snapshot_id,
        },
    )


async def _insert_calculation_claim(
    connection: AsyncConnection,
    seed: SeededEvidence,
    *,
    claim_id: UUID,
    metric_definition_id: UUID | None = None,
    model_run_id: UUID | None = None,
) -> None:
    await connection.execute(
        text(
            "INSERT INTO claims "
            "(tenant_key, claim_id, task_id, claim_type, statement, "
            "metric_definition_id, confidence_level, validation_state, "
            "created_by_worker, model_run_id) VALUES "
            "(:tenant_key, :claim_id, :task_id, 'calculation', "
            "'calculated claim', :metric_definition_id, 'low', 'draft', "
            "'channel_radar', :model_run_id)"
        ),
        {
            "tenant_key": seed.tenant_key,
            "claim_id": claim_id,
            "task_id": seed.task_id,
            "metric_definition_id": metric_definition_id or seed.metric_definition_id,
            "model_run_id": model_run_id or seed.model_run_id,
        },
    )


async def _insert_worker_output_commit(
    connection: AsyncConnection,
    seed: SeededEvidence,
    *,
    model_run_id: UUID | None = None,
) -> None:
    await connection.execute(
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
            "output_hash": HASH_B,
            "model_run_id": model_run_id or seed.model_run_id,
        },
    )


async def _insert_bundle_and_request(
    connection: AsyncConnection,
    seed: SeededEvidence,
    *,
    status: str = "pending",
    metric_request_id: UUID | None = None,
    subquestion_id: UUID | None = None,
    claim_id: UUID | None = None,
) -> UUID:
    metric_request_id = metric_request_id or uuid4()
    subquestion_id = subquestion_id or seed.subquestion_id
    await _insert_bundle_version(connection, seed)
    await connection.execute(
        text(
            "INSERT INTO metric_requests "
            "(tenant_key, task_id, metric_request_id, worker_run_id, "
            "metric_definition_id, subquestion_id, claim_id, operation, "
            "result_unit, result_grain, "
            "result_window, timezone, input_hash, status, block_reason) VALUES "
            "(:tenant_key, :task_id, :metric_request_id, :worker_run_id, "
            ":metric_definition_id, :subquestion_id, :claim_id, 'sum', "
            "'count', 'event', 'P30D', 'UTC', "
            ":input_hash, :status, :block_reason)"
        ),
        {
            "tenant_key": seed.tenant_key,
            "task_id": seed.task_id,
            "metric_request_id": metric_request_id,
            "worker_run_id": seed.worker_run_id,
            "metric_definition_id": seed.metric_definition_id,
            "subquestion_id": subquestion_id,
            "claim_id": claim_id,
            "input_hash": HASH_A,
            "status": status,
            "block_reason": "blocked" if status == "blocked" else None,
        },
    )
    return metric_request_id


async def _insert_metric_computation(
    connection: AsyncConnection,
    seed: SeededEvidence,
    metric_request_id: UUID,
) -> None:
    await connection.execute(
        text(
            "INSERT INTO metric_computations "
            "(tenant_key, metric_computation_id, task_id, metric_request_id, "
            "metric_definition_id, operation_key, operation, operands, result, unit, "
            "input_hash, output_hash, formula_version, rounding_policy) VALUES "
            "(:tenant_key, :metric_computation_id, :task_id, :metric_request_id, "
            ":metric_definition_id, :operation_key, 'sum', '[]'::jsonb, 1, 'count', "
            ":input_hash, :output_hash, 'formula-v1', 'half_even')"
        ),
        {
            "tenant_key": seed.tenant_key,
            "metric_computation_id": uuid4(),
            "task_id": seed.task_id,
            "metric_request_id": metric_request_id,
            "metric_definition_id": seed.metric_definition_id,
            "operation_key": f"request:{metric_request_id}",
            "input_hash": HASH_A,
            "output_hash": HASH_B,
        },
    )


async def _insert_append_only_facts(
    connection: AsyncConnection,
    seed: SeededEvidence,
) -> None:
    metric_request_id = await _insert_bundle_and_request(connection, seed)
    await connection.execute(
        text(
            "INSERT INTO worker_output_commits "
            "(tenant_key, task_id, worker_run_id, output_hash, model_run_id, "
            "evidence_bundle_version) VALUES "
            "(:tenant_key, :task_id, :worker_run_id, :output_hash, :model_run_id, 1)"
        ),
        {
            "tenant_key": seed.tenant_key,
            "task_id": seed.task_id,
            "worker_run_id": seed.worker_run_id,
            "output_hash": HASH_B,
            "model_run_id": seed.model_run_id,
        },
    )
    await connection.execute(
        text(
            "INSERT INTO metric_request_operands "
            "(tenant_key, task_id, metric_request_id, operand_id, ordinal, role, "
            "value, source_id, chunk_id, unit, grain, \"window\", timezone) VALUES "
            "(:tenant_key, :task_id, :metric_request_id, :operand_id, 0, 'value', "
            "1, :source_id, :chunk_id, 'count', 'event', 'P30D', 'UTC')"
        ),
        {
            "tenant_key": seed.tenant_key,
            "task_id": seed.task_id,
            "metric_request_id": metric_request_id,
            "operand_id": uuid4(),
            "source_id": seed.source_id,
            "chunk_id": seed.chunk_id,
        },
    )
    await _insert_metric_computation(connection, seed, metric_request_id)
    await connection.execute(
        text(
            "UPDATE metric_requests SET status = 'succeeded' "
            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
            "AND metric_request_id = :metric_request_id"
        ),
        {
            "tenant_key": seed.tenant_key,
            "task_id": seed.task_id,
            "metric_request_id": metric_request_id,
        },
    )
    second_claim_id = uuid4()
    await connection.execute(
        text(
            "INSERT INTO claims "
            "(tenant_key, claim_id, task_id, claim_type, statement, "
            "confidence_level, validation_state, created_by_worker, model_run_id) "
            "VALUES (:tenant_key, :claim_id, :task_id, 'fact', 'second claim', "
            "'low', 'draft', 'channel_radar', :model_run_id)"
        ),
        {
            "tenant_key": seed.tenant_key,
            "claim_id": second_claim_id,
            "task_id": seed.task_id,
            "model_run_id": seed.model_run_id,
        },
    )
    await connection.execute(
        text(
            "INSERT INTO evidence_gaps "
            "(tenant_key, task_id, gap_id, worker_run_id, subquestion_id, "
            "description, caused_by, impact) VALUES "
            "(:tenant_key, :task_id, :gap_id, :worker_run_id, :subquestion_id, "
            "'missing evidence', 'source unavailable', NULL)"
        ),
        {
            "tenant_key": seed.tenant_key,
            "task_id": seed.task_id,
            "gap_id": uuid4(),
            "worker_run_id": seed.worker_run_id,
            "subquestion_id": uuid4(),
        },
    )
    await connection.execute(
        text(
            "INSERT INTO claim_contradictions "
            "(tenant_key, task_id, contradiction_id, worker_run_id, subquestion_id, "
            "claim_id_a, claim_id_b, dimension, detail) VALUES "
            "(:tenant_key, :task_id, :contradiction_id, :worker_run_id, "
            ":subquestion_id, :claim_id_a, :claim_id_b, 'scope', '')"
        ),
        {
            "tenant_key": seed.tenant_key,
            "task_id": seed.task_id,
            "contradiction_id": uuid4(),
            "worker_run_id": seed.worker_run_id,
            "subquestion_id": uuid4(),
            "claim_id_a": seed.claim_id,
            "claim_id_b": second_claim_id,
        },
    )


async def _expect_db_error(
    database_url: str,
    statement: str,
    parameters: dict[str, object],
    *,
    as_app_role: bool = False,
) -> DBAPIError:
    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            transaction = await connection.begin()
            try:
                if as_app_role:
                    await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
                with pytest.raises(DBAPIError) as error:
                    await connection.execute(text(statement), parameters)
                    await connection.execute(text("SET CONSTRAINTS ALL IMMEDIATE"))
                return error.value
            finally:
                await transaction.rollback()
    finally:
        await engine.dispose()


async def _exercise_pg_temp_shadow_case(
    database_url: str,
    seed: SeededEvidence,
    function_name: str,
) -> DBAPIError | None:
    request_id: UUID | None = None
    claim_binding_claim_id: UUID | None = None
    if function_name in {
        "enforce_m1a_metric_request_terminal_fact",
        "enforce_m1a_worker_output_binding",
        "enforce_m1a_metric_operand_lineage",
        "enforce_m1a_metric_computation_request",
    }:
        setup_engine = create_async_engine(database_url)
        try:
            async with setup_engine.begin() as setup_connection:
                request_id = await _insert_bundle_and_request(setup_connection, seed)
        finally:
            await setup_engine.dispose()

    if function_name == "enforce_m1a_metric_request_claim_binding":
        claim_binding_claim_id = uuid4()
        wrong_definition_id = uuid4()
        setup_engine = create_async_engine(database_url)
        try:
            async with setup_engine.begin() as setup_connection:
                await _insert_bundle_version(setup_connection, seed)
                await _insert_worker_output_commit(setup_connection, seed)
            async with setup_engine.begin() as setup_connection:
                await setup_connection.execute(
                    text(
                        "INSERT INTO metric_definitions "
                        "(tenant_key, metric_definition_id, name, unit, grain, "
                        "\"window\", formula) VALUES "
                        "(:tenant_key, :metric_definition_id, :metric_name, "
                        "'count', 'event', 'P30D', 'count')"
                    ),
                    {
                        "tenant_key": seed.tenant_key,
                        "metric_definition_id": wrong_definition_id,
                        "metric_name": f"shadow-wrong-{wrong_definition_id}",
                    },
                )
                await _insert_calculation_claim(
                    setup_connection,
                    seed,
                    claim_id=claim_binding_claim_id,
                    metric_definition_id=wrong_definition_id,
                )
        finally:
            await setup_engine.dispose()

    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            transaction = await connection.begin()
            try:
                await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))

                if function_name == "enforce_m1a_metric_request_terminal_fact":
                    assert request_id is not None
                    await connection.execute(
                        text(
                            "CREATE TEMP TABLE metric_requests ("
                            "tenant_key text, task_id uuid, metric_request_id uuid, "
                            "status text, block_reason text) ON COMMIT DROP"
                        )
                    )
                    await connection.execute(
                        text(
                            "CREATE TEMP TABLE metric_computations ("
                            "tenant_key text, task_id uuid, metric_request_id uuid) "
                            "ON COMMIT DROP"
                        )
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO metric_requests VALUES "
                            "(:tenant_key, :task_id, :metric_request_id, "
                            "'succeeded', NULL)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "metric_request_id": request_id,
                        },
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO metric_computations VALUES "
                            "(:tenant_key, :task_id, :metric_request_id)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "metric_request_id": request_id,
                        },
                    )
                    attack_sql = (
                        "UPDATE public.metric_requests SET status = 'succeeded' "
                        "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                        "AND metric_request_id = :metric_request_id"
                    )
                    attack_parameters: dict[str, object] = {
                        "tenant_key": seed.tenant_key,
                        "task_id": seed.task_id,
                        "metric_request_id": request_id,
                    }
                elif function_name == "enforce_m1a_metric_request_claim_binding":
                    assert claim_binding_claim_id is not None
                    request_id = uuid4()
                    await connection.execute(
                        text(
                            "CREATE TEMP TABLE metric_requests ("
                            "tenant_key text, task_id uuid, metric_request_id uuid, "
                            "worker_run_id uuid, metric_definition_id uuid, "
                            "claim_id uuid) ON COMMIT DROP"
                        )
                    )
                    await connection.execute(
                        text(
                            "CREATE TEMP TABLE claims ("
                            "tenant_key text, task_id uuid, claim_id uuid, "
                            "claim_type text, metric_definition_id uuid, "
                            "model_run_id uuid) ON COMMIT DROP"
                        )
                    )
                    await connection.execute(
                        text(
                            "CREATE TEMP TABLE worker_output_commits ("
                            "tenant_key text, task_id uuid, worker_run_id uuid, "
                            "model_run_id uuid) ON COMMIT DROP"
                        )
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO metric_requests VALUES "
                            "(:tenant_key, :task_id, :metric_request_id, "
                            ":worker_run_id, :metric_definition_id, :claim_id)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "metric_request_id": request_id,
                            "worker_run_id": seed.worker_run_id,
                            "metric_definition_id": seed.metric_definition_id,
                            "claim_id": claim_binding_claim_id,
                        },
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO claims VALUES "
                            "(:tenant_key, :task_id, :claim_id, 'calculation', "
                            ":metric_definition_id, :model_run_id)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "claim_id": claim_binding_claim_id,
                            "metric_definition_id": seed.metric_definition_id,
                            "model_run_id": seed.model_run_id,
                        },
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO worker_output_commits VALUES "
                            "(:tenant_key, :task_id, :worker_run_id, :model_run_id)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "worker_run_id": seed.worker_run_id,
                            "model_run_id": seed.model_run_id,
                        },
                    )
                    attack_sql = (
                        "INSERT INTO public.metric_requests "
                        "(tenant_key, task_id, metric_request_id, worker_run_id, "
                        "metric_definition_id, subquestion_id, claim_id, operation, "
                        "result_unit, result_grain, result_window, timezone, input_hash, "
                        "status, block_reason) VALUES "
                        "(:tenant_key, :task_id, :metric_request_id, :worker_run_id, "
                        ":metric_definition_id, :subquestion_id, :claim_id, 'sum', "
                        "'count', 'event', 'P30D', 'UTC', :input_hash, 'pending', NULL)"
                    )
                    attack_parameters = {
                        "tenant_key": seed.tenant_key,
                        "task_id": seed.task_id,
                        "metric_request_id": request_id,
                        "worker_run_id": seed.worker_run_id,
                        "metric_definition_id": seed.metric_definition_id,
                        "subquestion_id": seed.subquestion_id,
                        "claim_id": claim_binding_claim_id,
                        "input_hash": HASH_A,
                    }
                elif function_name == "enforce_m1a_worker_output_binding":
                    await connection.execute(
                        text(
                            "CREATE TEMP TABLE research_worker_runs ("
                            "tenant_key text, task_id uuid, worker_run_id uuid, "
                            "status text, output_hash text) ON COMMIT DROP"
                        )
                    )
                    await connection.execute(
                        text(
                            "CREATE TEMP TABLE model_runs ("
                            "tenant_key text, task_id uuid, model_run_id uuid, "
                            "status text, request_id uuid, output_hash text) "
                            "ON COMMIT DROP"
                        )
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO research_worker_runs VALUES "
                            "(:tenant_key, :task_id, :worker_run_id, "
                            "'succeeded', :output_hash)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "worker_run_id": seed.worker_run_id,
                            "output_hash": HASH_A,
                        },
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO model_runs VALUES "
                            "(:tenant_key, :task_id, :model_run_id, "
                            "'succeeded', :worker_run_id, :output_hash)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "model_run_id": seed.model_run_id,
                            "worker_run_id": seed.worker_run_id,
                            "output_hash": HASH_A,
                        },
                    )
                    attack_sql = (
                        "INSERT INTO public.worker_output_commits "
                        "(tenant_key, task_id, worker_run_id, output_hash, "
                        "model_run_id, evidence_bundle_version) VALUES "
                        "(:tenant_key, :task_id, :worker_run_id, :output_hash, "
                        ":model_run_id, 1)"
                    )
                    attack_parameters = {
                        "tenant_key": seed.tenant_key,
                        "task_id": seed.task_id,
                        "worker_run_id": seed.worker_run_id,
                        "output_hash": HASH_A,
                        "model_run_id": seed.model_run_id,
                    }
                elif function_name == "enforce_m1a_observation_lineage":
                    await connection.execute(
                        text(
                            "CREATE TEMP TABLE chunks ("
                            "tenant_key text, chunk_id uuid, source_revision_id uuid) "
                            "ON COMMIT DROP"
                        )
                    )
                    await connection.execute(
                        text(
                            "CREATE TEMP TABLE source_revisions ("
                            "tenant_key text, source_revision_id uuid, source_id uuid) "
                            "ON COMMIT DROP"
                        )
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO chunks VALUES "
                            "(:tenant_key, :chunk_id, :source_revision_id)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "chunk_id": seed.chunk_id,
                            "source_revision_id": seed.source_revision_id,
                        },
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO source_revisions VALUES "
                            "(:tenant_key, :source_revision_id, :source_id)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "source_revision_id": seed.source_revision_id,
                            "source_id": seed.other_source_id,
                        },
                    )
                    attack_sql = (
                        "INSERT INTO public.observations "
                        "(tenant_key, observation_id, task_id, source_revision_id, "
                        "lineage_status, source_id, chunk_id, source_locator, statement, "
                        "captured_at) VALUES "
                        "(:tenant_key, :observation_id, :task_id, :source_revision_id, "
                        "'bound', :source_id, :chunk_id, 'shadow-attempt', "
                        "'shadow-attempt', statement_timestamp())"
                    )
                    attack_parameters = {
                        "tenant_key": seed.tenant_key,
                        "observation_id": uuid4(),
                        "task_id": seed.task_id,
                        "source_revision_id": seed.source_revision_id,
                        "source_id": seed.source_id,
                        "chunk_id": seed.chunk_id,
                    }
                elif function_name == "enforce_m1a_metric_operand_lineage":
                    assert request_id is not None
                    await connection.execute(
                        text(
                            "CREATE TEMP TABLE chunks ("
                            "tenant_key text, chunk_id uuid, source_revision_id uuid) "
                            "ON COMMIT DROP"
                        )
                    )
                    await connection.execute(
                        text(
                            "CREATE TEMP TABLE source_revisions ("
                            "tenant_key text, source_revision_id uuid, source_id uuid) "
                            "ON COMMIT DROP"
                        )
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO chunks VALUES "
                            "(:tenant_key, :chunk_id, :source_revision_id)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "chunk_id": seed.chunk_id,
                            "source_revision_id": seed.source_revision_id,
                        },
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO source_revisions VALUES "
                            "(:tenant_key, :source_revision_id, :source_id)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "source_revision_id": seed.source_revision_id,
                            "source_id": seed.other_source_id,
                        },
                    )
                    attack_sql = (
                        "INSERT INTO public.metric_request_operands "
                        "(tenant_key, task_id, metric_request_id, operand_id, ordinal, "
                        "role, value, source_id, chunk_id, unit, grain, \"window\", timezone) "
                        "VALUES (:tenant_key, :task_id, :metric_request_id, "
                        ":operand_id, 0, 'value', 1, :source_id, :chunk_id, "
                        "'count', 'event', 'P30D', 'UTC')"
                    )
                    attack_parameters = {
                        "tenant_key": seed.tenant_key,
                        "task_id": seed.task_id,
                        "metric_request_id": request_id,
                        "operand_id": uuid4(),
                        "source_id": seed.other_source_id,
                        "chunk_id": seed.chunk_id,
                    }
                elif function_name == "enforce_m1a_claim_evidence_root":
                    await connection.execute(
                        text(
                            "CREATE TEMP TABLE chunks ("
                            "tenant_key text, chunk_id uuid, source_revision_id uuid) "
                            "ON COMMIT DROP"
                        )
                    )
                    await connection.execute(
                        text(
                            "CREATE TEMP TABLE source_revisions ("
                            "tenant_key text, source_revision_id uuid, source_id uuid) "
                            "ON COMMIT DROP"
                        )
                    )
                    await connection.execute(
                        text(
                            "CREATE TEMP TABLE sources ("
                            "tenant_key text, source_id uuid, root_source_id uuid) "
                            "ON COMMIT DROP"
                        )
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO chunks VALUES "
                            "(:tenant_key, :chunk_id, :source_revision_id)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "chunk_id": seed.chunk_id,
                            "source_revision_id": seed.source_revision_id,
                        },
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO source_revisions VALUES "
                            "(:tenant_key, :source_revision_id, :source_id)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "source_revision_id": seed.source_revision_id,
                            "source_id": seed.other_source_id,
                        },
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO sources VALUES "
                            "(:tenant_key, :source_id, :root_source_id)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "source_id": seed.other_source_id,
                            "root_source_id": seed.other_source_id,
                        },
                    )
                    attack_sql = (
                        "INSERT INTO public.claim_evidence "
                        "(tenant_key, claim_evidence_id, claim_id, chunk_id, relation, "
                        "root_source_id) VALUES "
                        "(:tenant_key, :claim_evidence_id, :claim_id, :chunk_id, "
                        "'supports', :root_source_id)"
                    )
                    attack_parameters = {
                        "tenant_key": seed.tenant_key,
                        "claim_evidence_id": uuid4(),
                        "claim_id": seed.claim_id,
                        "chunk_id": seed.chunk_id,
                        "root_source_id": seed.other_source_id,
                    }
                elif function_name == "enforce_m1a_metric_computation_request":
                    assert request_id is not None
                    await connection.execute(
                        text(
                            "CREATE TEMP TABLE metric_requests ("
                            "tenant_key text, task_id uuid, metric_request_id uuid, "
                            "status text, metric_definition_id uuid, operation text, "
                            "input_hash text, result_unit text) ON COMMIT DROP"
                        )
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO metric_requests VALUES "
                            "(:tenant_key, :task_id, :metric_request_id, 'succeeded', "
                            ":metric_definition_id, 'sum', :input_hash, 'count')"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "metric_request_id": request_id,
                            "metric_definition_id": seed.metric_definition_id,
                            "input_hash": HASH_A,
                        },
                    )
                    attack_sql = (
                        "INSERT INTO public.metric_computations "
                        "(tenant_key, metric_computation_id, task_id, metric_request_id, "
                        "metric_definition_id, operation_key, operation, operands, "
                        "result, unit, input_hash, output_hash, formula_version, "
                        "rounding_policy) VALUES "
                        "(:tenant_key, :metric_computation_id, :task_id, "
                        ":metric_request_id, :metric_definition_id, :operation_key, "
                        "'sum', '[]'::jsonb, 1, 'count', :input_hash, :output_hash, "
                        "'formula-v1', 'half_even')"
                    )
                    attack_parameters = {
                        "tenant_key": seed.tenant_key,
                        "metric_computation_id": uuid4(),
                        "task_id": seed.task_id,
                        "metric_request_id": request_id,
                        "metric_definition_id": seed.metric_definition_id,
                        "operation_key": f"shadow:{request_id}",
                        "input_hash": HASH_A,
                        "output_hash": HASH_B,
                    }
                else:
                    raise AssertionError(f"unknown shadow case: {function_name}")

                if function_name == "enforce_m1a_observation_lineage":
                    await connection.execute(text(attack_sql), attack_parameters)
                    await connection.execute(text("SET CONSTRAINTS ALL IMMEDIATE"))
                    return None

                with pytest.raises(DBAPIError) as error:
                    await connection.execute(text(attack_sql), attack_parameters)
                    await connection.execute(text("SET CONSTRAINTS ALL IMMEDIATE"))
                return error.value
            finally:
                await transaction.rollback()
    finally:
        await engine.dispose()


def test_postgresql_head_0015_absence_and_additive_upgrade() -> None:
    with _database_at("0015_runtime_integrity_replay") as (database_url, config):
        async def assert_before() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    before = await connection.scalar(
                        text("SELECT to_regclass('research_evidence_bundle_versions')")
                    )
                    assert before is None
            finally:
                await engine.dispose()

        async def assert_after() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    revision = await connection.scalar(
                        text("SELECT version_num FROM alembic_version")
                    )
                    assert revision == "0016_m1a_evidence_integrity"
                    for table_name in EXPECTED_NEW_COLUMNS:
                        assert await connection.scalar(
                            text("SELECT to_regclass(:table_name)"),
                            {"table_name": table_name},
                        ) == table_name
            finally:
                await engine.dispose()

        asyncio.run(assert_before())
        command.upgrade(config, "0016_m1a_evidence_integrity")
        asyncio.run(assert_after())


def test_postgresql_data_reading_trigger_function_security_metadata() -> None:
    with _database_at("0016_m1a_evidence_integrity") as (database_url, _config):
        async def assert_metadata() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    rows = (
                        await connection.execute(
                            text(
                                "SELECT procedure.proname, procedure.prosecdef, "
                                "procedure.proconfig, NOT EXISTS ("
                                "SELECT 1 FROM aclexplode(COALESCE("
                                "procedure.proacl, "
                                "acldefault('f', procedure.proowner))) AS privilege "
                                "WHERE privilege.grantee = 0 "
                                "AND privilege.privilege_type = 'EXECUTE') "
                                "FROM pg_proc AS procedure "
                                "JOIN pg_namespace AS namespace "
                                "ON namespace.oid = procedure.pronamespace "
                                "WHERE namespace.nspname = 'public' "
                                "AND procedure.proname = ANY(CAST(:names AS text[]))"
                            ),
                            {"names": list(DATA_READING_TRIGGER_RELATIONS)},
                        )
                    ).all()
                    assert {row[0] for row in rows} == set(
                        DATA_READING_TRIGGER_RELATIONS
                    )
                    for _name, prosecdef, proconfig, public_execute_revoked in rows:
                        assert prosecdef is False
                        assert set(proconfig or ()) == {
                            "search_path=pg_catalog, public, pg_temp"
                        }
                        assert public_execute_revoked is True
            finally:
                await engine.dispose()

        asyncio.run(assert_metadata())


def test_postgresql_data_reading_triggers_resist_pg_temp_shadowing() -> None:
    shadow_functions = (
        "enforce_m1a_metric_request_terminal_fact",
        "enforce_m1a_metric_request_claim_binding",
        "enforce_m1a_worker_output_binding",
        "enforce_m1a_observation_lineage",
        "enforce_m1a_metric_operand_lineage",
        "enforce_m1a_claim_evidence_root",
        "enforce_m1a_metric_computation_request",
    )
    with _database_at("0016_m1a_evidence_integrity") as (database_url, _config):
        for function_name in shadow_functions:
            seed = asyncio.run(_seed_evidence(database_url))
            result = asyncio.run(
                _exercise_pg_temp_shadow_case(
                    database_url,
                    seed,
                    function_name,
                )
            )
            expected_sqlstate = (
                None
                if function_name == "enforce_m1a_observation_lineage"
                else "55000"
            )
            if expected_sqlstate is None:
                assert result is None
            else:
                assert result is not None
                assert getattr(result.orig, "sqlstate", None) == expected_sqlstate


def test_postgresql_legacy_calculation_claim_does_not_block_upgrade() -> None:
    with _database_at("0015_runtime_integrity_replay") as (database_url, config):
        seed = asyncio.run(_seed_evidence(database_url))

        async def insert_legacy_claim() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_calculation_claim(
                        connection,
                        seed,
                        claim_id=uuid4(),
                    )
            finally:
                await engine.dispose()

        asyncio.run(insert_legacy_claim())
        command.upgrade(config, "0016_m1a_evidence_integrity")

        async def assert_upgraded() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    assert await connection.scalar(
                        text("SELECT version_num FROM alembic_version")
                    ) == "0016_m1a_evidence_integrity"
                    assert await connection.scalar(
                        text(
                            "SELECT count(*) FROM claims "
                            "WHERE tenant_key = :tenant_key "
                            "AND task_id = :task_id "
                            "AND claim_type = 'calculation'"
                        ),
                        {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
                    ) == 1
            finally:
                await engine.dispose()

        asyncio.run(assert_upgraded())


def test_postgresql_metric_request_claim_link_round_trips_in_any_same_tx_order() -> None:
    linked_insert_orders = ("request_claim_commit", "commit_claim_request")
    with _database_at("0016_m1a_evidence_integrity") as (database_url, _config):
        for insert_order in linked_insert_orders:
            seed = asyncio.run(_seed_evidence(database_url))
            metric_request_id = uuid4()
            calculation_claim_id = uuid4()
            subquestion_id = uuid4()

            async def scenario(
                seed: SeededEvidence = seed,
                metric_request_id: UUID = metric_request_id,
                calculation_claim_id: UUID = calculation_claim_id,
                subquestion_id: UUID = subquestion_id,
                insert_order: str = insert_order,
            ) -> None:
                engine = create_async_engine(database_url)
                try:
                    async with engine.begin() as connection:
                        await _insert_bundle_version(connection, seed)

                        async def insert_request() -> None:
                            await _insert_bundle_and_request(
                                connection,
                                seed,
                                metric_request_id=metric_request_id,
                                subquestion_id=subquestion_id,
                                claim_id=calculation_claim_id,
                            )

                        async def insert_claim() -> None:
                            await _insert_calculation_claim(
                                connection,
                                seed,
                                claim_id=calculation_claim_id,
                            )

                        async def insert_commit() -> None:
                            await _insert_worker_output_commit(connection, seed)

                        actions = {
                            "request": insert_request,
                            "claim": insert_claim,
                            "commit": insert_commit,
                        }
                        for action_name in insert_order.split("_"):
                            await actions[action_name]()

                    async with engine.begin() as connection:
                        stored_subquestion_id, stored_claim_id = (
                            await connection.execute(
                                text(
                                    "SELECT subquestion_id, claim_id "
                                    "FROM metric_requests "
                                    "WHERE tenant_key = :tenant_key "
                                    "AND task_id = :task_id "
                                    "AND metric_request_id = :metric_request_id"
                                ),
                                {
                                    "tenant_key": seed.tenant_key,
                                    "task_id": seed.task_id,
                                    "metric_request_id": metric_request_id,
                                },
                            )
                        ).one()
                        assert stored_subquestion_id == subquestion_id
                        assert stored_claim_id == calculation_claim_id

                        await connection.execute(
                            text(
                                "UPDATE metric_requests SET status = 'succeeded' "
                                "WHERE tenant_key = :tenant_key "
                                "AND task_id = :task_id "
                                "AND metric_request_id = :metric_request_id"
                            ),
                            {
                                "tenant_key": seed.tenant_key,
                                "task_id": seed.task_id,
                                "metric_request_id": metric_request_id,
                            },
                        )
                        await _insert_metric_computation(
                            connection,
                            seed,
                            metric_request_id,
                        )

                    async with engine.connect() as connection:
                        exact_link_count = await connection.scalar(
                            text(
                                "SELECT count(*) FROM claims AS claim "
                                "JOIN metric_requests AS request "
                                "ON request.tenant_key = claim.tenant_key "
                                "AND request.task_id = claim.task_id "
                                "AND request.claim_id = claim.claim_id "
                                "JOIN metric_computations AS computation "
                                "ON computation.tenant_key = request.tenant_key "
                                "AND computation.task_id = request.task_id "
                                "AND computation.metric_request_id = "
                                "request.metric_request_id "
                                "WHERE claim.tenant_key = :tenant_key "
                                "AND claim.task_id = :task_id "
                                "AND claim.claim_id = :claim_id"
                            ),
                            {
                                "tenant_key": seed.tenant_key,
                                "task_id": seed.task_id,
                                "claim_id": calculation_claim_id,
                            },
                        )
                        assert exact_link_count == 1
                finally:
                    await engine.dispose()

            asyncio.run(scenario())


def test_postgresql_metric_request_claim_link_rejects_missing_or_wrong_facts() -> None:
    bad_bindings = ("missing_request", "fact_claim", "wrong_definition", "wrong_model")
    with _database_at("0016_m1a_evidence_integrity") as (database_url, _config):
        for bad_binding in bad_bindings:
            seed = asyncio.run(_seed_evidence(database_url))

            async def scenario(
                seed: SeededEvidence = seed,
                bad_binding: str = bad_binding,
            ) -> DBAPIError:
                engine = create_async_engine(database_url)
                try:
                    with pytest.raises(DBAPIError) as error:
                        async with engine.begin() as connection:
                            await _insert_bundle_version(connection, seed)
                            if bad_binding == "missing_request":
                                await _insert_calculation_claim(
                                    connection,
                                    seed,
                                    claim_id=uuid4(),
                                )
                            elif bad_binding == "fact_claim":
                                await _insert_bundle_and_request(
                                    connection,
                                    seed,
                                    claim_id=seed.claim_id,
                                )
                            elif bad_binding == "wrong_definition":
                                wrong_definition_id = uuid4()
                                calculation_claim_id = uuid4()
                                await connection.execute(
                                    text(
                                        "INSERT INTO metric_definitions "
                                        "(tenant_key, metric_definition_id, name, "
                                        "unit, grain, \"window\", formula) VALUES "
                                        "(:tenant_key, :metric_definition_id, "
                                        "'wrong', 'count', 'event', 'P30D', 'count')"
                                    ),
                                    {
                                        "tenant_key": seed.tenant_key,
                                        "metric_definition_id": wrong_definition_id,
                                    },
                                )
                                await _insert_calculation_claim(
                                    connection,
                                    seed,
                                    claim_id=calculation_claim_id,
                                    metric_definition_id=wrong_definition_id,
                                )
                                await _insert_bundle_and_request(
                                    connection,
                                    seed,
                                    claim_id=calculation_claim_id,
                                )
                            else:
                                wrong_model_run_id = uuid4()
                                calculation_claim_id = uuid4()
                                await connection.execute(
                                    text(
                                        "INSERT INTO model_runs "
                                        "(tenant_key, model_run_id, request_id, task_id, "
                                        "provider, model_name, model_revision, status, "
                                        "prompt_template_version, input_source_ids, "
                                        "input_hash, output_hash, latency_ms, "
                                        "structured_output_valid, started_at, finished_at) "
                                        "VALUES (:tenant_key, :model_run_id, "
                                        ":wrong_request_id, :task_id, 'test', "
                                        "'test-model', 'wrong-model', 'succeeded', "
                                        "'m1a-v1', ARRAY[:source_id]::uuid[], "
                                        ":input_hash, :output_hash, 1, true, "
                                        "statement_timestamp(), statement_timestamp())"
                                    ),
                                    {
                                        "tenant_key": seed.tenant_key,
                                        "model_run_id": wrong_model_run_id,
                                        "wrong_request_id": uuid4(),
                                        "task_id": seed.task_id,
                                        "source_id": seed.source_id,
                                        "input_hash": HASH_A,
                                        "output_hash": HASH_A,
                                    },
                                )
                                await _insert_calculation_claim(
                                    connection,
                                    seed,
                                    claim_id=calculation_claim_id,
                                    model_run_id=wrong_model_run_id,
                                )
                                await _insert_bundle_and_request(
                                    connection,
                                    seed,
                                    claim_id=calculation_claim_id,
                                )
                            await _insert_worker_output_commit(connection, seed)
                    return error.value
                finally:
                    await engine.dispose()

            error = asyncio.run(scenario())
            assert getattr(error.orig, "sqlstate", None) == "55000"


def test_postgresql_metric_request_claim_link_rejects_cross_scope_and_duplicates() -> None:
    cross_scope_cases = ("cross_tenant", "cross_task", "duplicate_claim")
    with _database_at("0016_m1a_evidence_integrity") as (database_url, _config):
        nullable_seed = asyncio.run(_seed_evidence(database_url))

        async def insert_multiple_unlinked_requests() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_bundle_and_request(connection, nullable_seed)
                    await _insert_bundle_and_request(connection, nullable_seed)
            finally:
                await engine.dispose()

        asyncio.run(insert_multiple_unlinked_requests())

        for cross_scope_case in cross_scope_cases:
            first = asyncio.run(_seed_evidence(database_url))
            second = asyncio.run(
                _seed_evidence(
                    database_url,
                    tenant_key=(
                        first.tenant_key
                        if cross_scope_case == "cross_task"
                        else None
                    ),
                )
            )

            async def scenario(
                first: SeededEvidence = first,
                second: SeededEvidence = second,
                cross_scope_case: str = cross_scope_case,
            ) -> DBAPIError:
                engine = create_async_engine(database_url)
                try:
                    with pytest.raises(DBAPIError) as error:
                        async with engine.begin() as connection:
                            if cross_scope_case == "duplicate_claim":
                                calculation_claim_id = uuid4()
                                await _insert_calculation_claim(
                                    connection,
                                    first,
                                    claim_id=calculation_claim_id,
                                )
                                await _insert_bundle_and_request(
                                    connection,
                                    first,
                                    claim_id=calculation_claim_id,
                                )
                                await _insert_bundle_and_request(
                                    connection,
                                    first,
                                    claim_id=calculation_claim_id,
                                )
                            else:
                                await _insert_bundle_and_request(
                                    connection,
                                    first,
                                    claim_id=second.claim_id,
                                )
                                await connection.execute(
                                    text(
                                        "SET CONSTRAINTS "
                                        "fk_metric_requests_exact_claim IMMEDIATE"
                                    )
                                )
                    return error.value
                finally:
                    await engine.dispose()

            error = asyncio.run(scenario())
            expected_sqlstate = (
                "23505" if cross_scope_case == "duplicate_claim" else "23503"
            )
            assert getattr(error.orig, "sqlstate", None) == expected_sqlstate


def test_postgresql_cross_tenant_and_lineage_references_fail_closed() -> None:
    with _database_at("0016_m1a_evidence_integrity") as (database_url, _config):
        first = asyncio.run(_seed_evidence(database_url))
        second = asyncio.run(_seed_evidence(database_url))

        async def seed_first_bundle() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_bundle_and_request(connection, first)
            finally:
                await engine.dispose()

        asyncio.run(seed_first_bundle())

        cross_tenant = asyncio.run(
            _expect_db_error(
                database_url,
                "INSERT INTO worker_output_commits "
                "(tenant_key, task_id, worker_run_id, output_hash, model_run_id, "
                "evidence_bundle_version) VALUES "
                "(:tenant_key, :task_id, :worker_run_id, :output_hash, "
                ":model_run_id, 1)",
                {
                    "tenant_key": first.tenant_key,
                    "task_id": second.task_id,
                    "worker_run_id": second.worker_run_id,
                    "output_hash": HASH_B,
                    "model_run_id": second.model_run_id,
                },
            )
        )
        assert getattr(cross_tenant.orig, "sqlstate", None) == "23503"

        async def mismatches() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    request_id = await _insert_bundle_and_request(connection, first)
                source_error = await _expect_db_error(
                    database_url,
                    "INSERT INTO metric_request_operands "
                    "(tenant_key, task_id, metric_request_id, operand_id, ordinal, "
                    "role, value, source_id, chunk_id, unit, grain, \"window\", timezone) "
                    "VALUES (:tenant_key, :task_id, :metric_request_id, :operand_id, 0, "
                    "'value', 1, :source_id, :chunk_id, 'count', 'event', 'P30D', 'UTC')",
                    {
                        "tenant_key": first.tenant_key,
                        "task_id": first.task_id,
                        "metric_request_id": request_id,
                        "operand_id": uuid4(),
                        "source_id": first.other_source_id,
                        "chunk_id": first.chunk_id,
                    },
                )
                assert getattr(source_error.orig, "sqlstate", None) == "55000"
                root_error = await _expect_db_error(
                    database_url,
                    "INSERT INTO claim_evidence "
                    "(tenant_key, claim_evidence_id, claim_id, chunk_id, relation, "
                    "root_source_id) VALUES "
                    "(:tenant_key, :claim_evidence_id, :claim_id, :chunk_id, "
                    "'supports', :root_source_id)",
                    {
                        "tenant_key": first.tenant_key,
                        "claim_evidence_id": uuid4(),
                        "claim_id": first.claim_id,
                        "chunk_id": first.chunk_id,
                        "root_source_id": first.other_source_id,
                    },
                )
                assert getattr(root_error.orig, "sqlstate", None) == "55000"
            finally:
                await engine.dispose()

        asyncio.run(mismatches())


def test_postgresql_worker_output_replay_and_changed_hash_conflict() -> None:
    with _database_at("0016_m1a_evidence_integrity") as (database_url, _config):
        seed = asyncio.run(_seed_evidence(database_url))

        async def scenario() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_bundle_and_request(connection, seed)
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
                            "output_hash": HASH_B,
                            "model_run_id": seed.model_run_id,
                        },
                    )
                async with engine.connect() as connection:
                    worker_hash, model_hash = (
                        await connection.execute(
                            text(
                                "SELECT output.output_hash, model.output_hash "
                                "FROM worker_output_commits AS output "
                                "JOIN model_runs AS model "
                                "ON model.tenant_key = output.tenant_key "
                                "AND model.task_id = output.task_id "
                                "AND model.model_run_id = output.model_run_id "
                                "WHERE output.tenant_key = :tenant_key "
                                "AND output.task_id = :task_id "
                                "AND output.worker_run_id = :worker_run_id"
                            ),
                            {
                                "tenant_key": seed.tenant_key,
                                "task_id": seed.task_id,
                                "worker_run_id": seed.worker_run_id,
                            },
                        )
                    ).one()
                    assert (worker_hash, model_hash) == (HASH_B, HASH_A)
                error = await _expect_db_error(
                    database_url,
                    "INSERT INTO worker_output_commits "
                    "(tenant_key, task_id, worker_run_id, output_hash, model_run_id, "
                    "evidence_bundle_version) VALUES "
                    "(:tenant_key, :task_id, :worker_run_id, :output_hash, "
                    ":model_run_id, 1)",
                    {
                        "tenant_key": seed.tenant_key,
                        "task_id": seed.task_id,
                        "worker_run_id": seed.worker_run_id,
                        "output_hash": HASH_A,
                        "model_run_id": seed.model_run_id,
                    },
                )
                assert getattr(error.orig, "sqlstate", None) == "23505"
            finally:
                await engine.dispose()

        asyncio.run(scenario())


def test_postgresql_owner_cannot_mutate_append_only_facts() -> None:
    mutation_cases = (
        (
            "research_evidence_bundle_versions",
            "UPDATE",
            "UPDATE research_evidence_bundle_versions "
            "SET index_generation = index_generation + 1 "
            "WHERE tenant_key = :tenant_key AND task_id = :task_id",
        ),
        (
            "research_evidence_bundle_versions",
            "DELETE",
            "DELETE FROM research_evidence_bundle_versions "
            "WHERE tenant_key = :tenant_key AND task_id = :task_id",
        ),
        (
            "worker_output_commits",
            "UPDATE",
            "UPDATE worker_output_commits "
            "SET committed_at = committed_at + interval '1 second' "
            "WHERE tenant_key = :tenant_key AND task_id = :task_id",
        ),
        (
            "worker_output_commits",
            "DELETE",
            "DELETE FROM worker_output_commits "
            "WHERE tenant_key = :tenant_key AND task_id = :task_id",
        ),
        (
            "metric_request_operands",
            "UPDATE",
            "UPDATE metric_request_operands SET value = value + 1 "
            "WHERE tenant_key = :tenant_key AND task_id = :task_id",
        ),
        (
            "metric_request_operands",
            "DELETE",
            "DELETE FROM metric_request_operands "
            "WHERE tenant_key = :tenant_key AND task_id = :task_id",
        ),
        (
            "metric_computations",
            "UPDATE",
            "UPDATE metric_computations SET operands = '[]'::jsonb, result = 2, "
            "output_hash = repeat('c', 64), formula_version = 'forged', "
            "rounding_policy = 'forged' "
            "WHERE tenant_key = :tenant_key AND task_id = :task_id",
        ),
        (
            "metric_computations",
            "DELETE",
            "DELETE FROM metric_computations "
            "WHERE tenant_key = :tenant_key AND task_id = :task_id",
        ),
        (
            "evidence_gaps",
            "UPDATE",
            "UPDATE evidence_gaps SET impact = 'changed' "
            "WHERE tenant_key = :tenant_key AND task_id = :task_id",
        ),
        (
            "evidence_gaps",
            "DELETE",
            "DELETE FROM evidence_gaps "
            "WHERE tenant_key = :tenant_key AND task_id = :task_id",
        ),
        (
            "claim_contradictions",
            "UPDATE",
            "UPDATE claim_contradictions SET detail = 'changed' "
            "WHERE tenant_key = :tenant_key AND task_id = :task_id",
        ),
        (
            "claim_contradictions",
            "DELETE",
            "DELETE FROM claim_contradictions "
            "WHERE tenant_key = :tenant_key AND task_id = :task_id",
        ),
    )
    with _database_at("0016_m1a_evidence_integrity") as (database_url, _config):
        seed = asyncio.run(_seed_evidence(database_url))

        async def seed_facts() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_append_only_facts(connection, seed)
            finally:
                await engine.dispose()

        asyncio.run(seed_facts())
        for table_name, operation, statement in mutation_cases:
            error = asyncio.run(
                _expect_db_error(
                    database_url,
                    statement,
                    {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
                    as_app_role=False,
                )
            )
            assert getattr(error.orig, "sqlstate", None) == "55000", (
                table_name,
                operation,
            )


def test_postgresql_append_only_tables_and_exact_application_grants() -> None:
    denied_privileges = ("TRUNCATE", "REFERENCES", "TRIGGER")
    with _database_at("0016_m1a_evidence_integrity") as (database_url, _config):
        seed = asyncio.run(_seed_evidence(database_url))

        async def scenario() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_bundle_and_request(connection, seed)
                async with engine.connect() as connection:
                    server_version_num = int(
                        str(
                            await connection.scalar(
                                text("SELECT current_setting('server_version_num')")
                            )
                        )
                    )
                    for (
                        table_name,
                        expected_privileges,
                    ) in EXPECTED_APP_TABLE_PRIVILEGES.items():
                        select_grant, insert_grant, update_grant, delete_grant = (
                            await connection.execute(
                                text(
                                    "SELECT "
                                    "has_table_privilege('gtm_agent_app', :table_name, 'SELECT'), "
                                    "has_table_privilege('gtm_agent_app', :table_name, 'INSERT'), "
                                    "has_table_privilege('gtm_agent_app', :table_name, 'UPDATE'), "
                                    "has_table_privilege('gtm_agent_app', :table_name, 'DELETE')"
                                ),
                                {"table_name": table_name},
                            )
                        ).one()
                        assert (
                            select_grant,
                            insert_grant,
                            update_grant,
                            delete_grant,
                        ) == expected_privileges
                        for privilege in denied_privileges:
                            denied_grant = await connection.scalar(
                                text(
                                    "SELECT has_table_privilege("
                                    "'gtm_agent_app', :table_name, :privilege)"
                                ),
                                {"table_name": table_name, "privilege": privilege},
                            )
                            assert denied_grant is False
                        if server_version_num >= 170000:
                            maintain_grant = await connection.scalar(
                                text(
                                    "SELECT has_table_privilege("
                                    "'gtm_agent_app', :table_name, :privilege)"
                                ),
                                {"table_name": table_name, "privilege": "MAINTAIN"},
                            )
                            assert maintain_grant is False

                    table_names = list(EXPECTED_EXACT_PERMISSION_TABLES)
                    direct_update_rows = (
                        await connection.execute(
                            text(
                                "SELECT table_name, column_name "
                                "FROM information_schema.column_privileges "
                                "WHERE table_schema = 'public' "
                                "AND grantee = 'gtm_agent_app' "
                                "AND privilege_type = 'UPDATE' "
                                "AND table_name = ANY(CAST(:table_names AS text[]))"
                            ),
                            {"table_names": table_names},
                        )
                    ).all()
                    effective_update_rows = (
                        await connection.execute(
                            text(
                                "SELECT table_name, column_name "
                                "FROM information_schema.columns "
                                "WHERE table_schema = 'public' "
                                "AND table_name = ANY(CAST(:table_names AS text[])) "
                                "AND has_column_privilege("
                                "'gtm_agent_app', "
                                "format('%I.%I', table_schema, table_name), "
                                "column_name, 'UPDATE')"
                            ),
                            {"table_names": table_names},
                        )
                    ).all()

                    def update_columns(
                        rows: list[tuple[str, str]],
                    ) -> dict[str, frozenset[str]]:
                        columns = {
                            table_name: set()
                            for table_name in EXPECTED_EXACT_PERMISSION_TABLES
                        }
                        for table_name, column_name in rows:
                            columns[table_name].add(column_name)
                        return {
                            table_name: frozenset(column_names)
                            for table_name, column_names in columns.items()
                        }

                    assert update_columns(direct_update_rows) == (
                        EXPECTED_APP_UPDATE_COLUMNS
                    )
                    assert update_columns(effective_update_rows) == (
                        EXPECTED_APP_UPDATE_COLUMNS
                    )
                for statement in (
                    "UPDATE metric_requests SET input_hash = :hash "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id",
                    "DELETE FROM metric_requests "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id",
                ):
                    error = await _expect_db_error(
                        database_url,
                        statement,
                        {
                            "hash": HASH_B,
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                        },
                        as_app_role=True,
                    )
                    assert getattr(error.orig, "sqlstate", None) == "42501"
            finally:
                await engine.dispose()

        asyncio.run(scenario())


def test_postgresql_top_k_share_requires_positive_top_k() -> None:
    with _database_at("0016_m1a_evidence_integrity") as (database_url, _config):
        seed = asyncio.run(_seed_evidence(database_url))
        error = asyncio.run(
            _expect_db_error(
                database_url,
                "INSERT INTO metric_requests "
                "(tenant_key, task_id, metric_request_id, worker_run_id, "
                "metric_definition_id, subquestion_id, operation, result_unit, result_grain, "
                "result_window, timezone, top_k, input_hash, status, block_reason) "
                "VALUES (:tenant_key, :task_id, :metric_request_id, :worker_run_id, "
                ":metric_definition_id, :subquestion_id, 'top_k_share', "
                "'count', 'event', 'P30D', "
                "'UTC', NULL, :input_hash, 'pending', NULL)",
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "metric_request_id": uuid4(),
                    "worker_run_id": seed.worker_run_id,
                    "metric_definition_id": seed.metric_definition_id,
                    "subquestion_id": seed.subquestion_id,
                    "input_hash": HASH_A,
                },
            )
        )

        assert getattr(error.orig, "sqlstate", None) == "23514"


def test_postgresql_blocked_metric_request_requires_nonempty_reason() -> None:
    with _database_at("0016_m1a_evidence_integrity") as (database_url, _config):
        seed = asyncio.run(_seed_evidence(database_url))
        error = asyncio.run(
            _expect_db_error(
                database_url,
                "INSERT INTO metric_requests "
                "(tenant_key, task_id, metric_request_id, worker_run_id, "
                "metric_definition_id, subquestion_id, operation, result_unit, result_grain, "
                "result_window, timezone, top_k, input_hash, status, block_reason) "
                "VALUES (:tenant_key, :task_id, :metric_request_id, :worker_run_id, "
                ":metric_definition_id, :subquestion_id, 'sum', 'count', "
                "'event', 'P30D', 'UTC', "
                "NULL, :input_hash, 'blocked', NULL)",
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "metric_request_id": uuid4(),
                    "worker_run_id": seed.worker_run_id,
                    "metric_definition_id": seed.metric_definition_id,
                    "subquestion_id": seed.subquestion_id,
                    "input_hash": HASH_A,
                },
            )
        )

        assert getattr(error.orig, "sqlstate", None) == "23514"


def test_postgresql_metric_request_terminalization_is_one_way_and_atomic() -> None:
    with _database_at("0016_m1a_evidence_integrity") as (database_url, _config):
        seed = asyncio.run(_seed_evidence(database_url))

        async def scenario() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await connection.execute(text("SET LOCAL ROLE gtm_agent_app"))
                    succeeded_request_id = await _insert_bundle_and_request(
                        connection, seed
                    )
                    await connection.execute(
                        text(
                            "UPDATE metric_requests SET status = 'succeeded' "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                            "AND metric_request_id = :metric_request_id"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "metric_request_id": succeeded_request_id,
                        },
                    )
                    await _insert_metric_computation(
                        connection, seed, succeeded_request_id
                    )

                async with engine.begin() as connection:
                    reverse_order_request_id = await _insert_bundle_and_request(
                        connection, seed
                    )
                    await _insert_metric_computation(
                        connection, seed, reverse_order_request_id
                    )
                    await connection.execute(
                        text(
                            "UPDATE metric_requests SET status = 'succeeded' "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                            "AND metric_request_id = :metric_request_id"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "metric_request_id": reverse_order_request_id,
                        },
                    )

                async with engine.begin() as connection:
                    bare_request_id = await _insert_bundle_and_request(connection, seed)
                missing_computation = await _expect_db_error(
                    database_url,
                    "UPDATE metric_requests SET status = 'succeeded' "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND metric_request_id = :metric_request_id",
                    {
                        "tenant_key": seed.tenant_key,
                        "task_id": seed.task_id,
                        "metric_request_id": bare_request_id,
                    },
                )
                assert getattr(missing_computation.orig, "sqlstate", None) == "55000"

                direct_terminal = await _expect_db_error(
                    database_url,
                    "INSERT INTO metric_requests "
                    "(tenant_key, task_id, metric_request_id, worker_run_id, "
                    "metric_definition_id, subquestion_id, operation, "
                    "result_unit, result_grain, "
                    "result_window, timezone, input_hash, status) VALUES "
                    "(:tenant_key, :task_id, :metric_request_id, :worker_run_id, "
                    ":metric_definition_id, :subquestion_id, 'sum', "
                    "'count', 'event', 'P30D', 'UTC', "
                    ":input_hash, 'succeeded')",
                    {
                        "tenant_key": seed.tenant_key,
                        "task_id": seed.task_id,
                        "metric_request_id": uuid4(),
                        "worker_run_id": seed.worker_run_id,
                        "metric_definition_id": seed.metric_definition_id,
                        "subquestion_id": seed.subquestion_id,
                        "input_hash": HASH_A,
                    },
                    as_app_role=True,
                )
                assert getattr(direct_terminal.orig, "sqlstate", None) == "55000"

                pending_computation = await _expect_db_error(
                    database_url,
                    "INSERT INTO metric_computations "
                    "(tenant_key, metric_computation_id, task_id, metric_request_id, "
                    "metric_definition_id, operation_key, operation, operands, result, "
                    "unit, input_hash, output_hash, formula_version, rounding_policy) "
                    "VALUES (:tenant_key, :metric_computation_id, :task_id, "
                    ":metric_request_id, :metric_definition_id, :operation_key, 'sum', "
                    "'[]'::jsonb, 1, 'count', :input_hash, :output_hash, "
                    "'formula-v1', 'half_even')",
                    {
                        "tenant_key": seed.tenant_key,
                        "metric_computation_id": uuid4(),
                        "task_id": seed.task_id,
                        "metric_request_id": bare_request_id,
                        "metric_definition_id": seed.metric_definition_id,
                        "operation_key": f"pending:{bare_request_id}",
                        "input_hash": HASH_A,
                        "output_hash": HASH_B,
                    },
                )
                assert getattr(pending_computation.orig, "sqlstate", None) == "55000"

                async with engine.begin() as connection:
                    blocked_request_id = await _insert_bundle_and_request(
                        connection, seed
                    )
                    await connection.execute(
                        text(
                            "UPDATE metric_requests "
                            "SET status = 'blocked', block_reason = 'unit mismatch' "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                            "AND metric_request_id = :metric_request_id"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "metric_request_id": blocked_request_id,
                        },
                    )

                blocked_computation = await _expect_db_error(
                    database_url,
                    "INSERT INTO metric_computations "
                    "(tenant_key, metric_computation_id, task_id, metric_request_id, "
                    "metric_definition_id, operation_key, operation, operands, result, "
                    "unit, input_hash, output_hash, formula_version, rounding_policy) "
                    "VALUES (:tenant_key, :metric_computation_id, :task_id, "
                    ":metric_request_id, :metric_definition_id, :operation_key, 'sum', "
                    "'[]'::jsonb, 1, 'count', :input_hash, :output_hash, "
                    "'formula-v1', 'half_even')",
                    {
                        "tenant_key": seed.tenant_key,
                        "metric_computation_id": uuid4(),
                        "task_id": seed.task_id,
                        "metric_request_id": blocked_request_id,
                        "metric_definition_id": seed.metric_definition_id,
                        "operation_key": f"blocked:{blocked_request_id}",
                        "input_hash": HASH_A,
                        "output_hash": HASH_B,
                    },
                )
                assert getattr(blocked_computation.orig, "sqlstate", None) == "55000"

                for statement, parameters in (
                    (
                        "UPDATE metric_requests SET status = 'blocked', "
                        "block_reason = 'rewrite' WHERE tenant_key = :tenant_key "
                        "AND task_id = :task_id AND metric_request_id = :metric_request_id",
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "metric_request_id": succeeded_request_id,
                        },
                    ),
                    (
                        "UPDATE metric_requests SET input_hash = :input_hash "
                        "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                        "AND metric_request_id = :metric_request_id",
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "metric_request_id": blocked_request_id,
                            "input_hash": HASH_B,
                        },
                    ),
                    (
                        "DELETE FROM metric_requests WHERE tenant_key = :tenant_key "
                        "AND task_id = :task_id AND metric_request_id = :metric_request_id",
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "metric_request_id": blocked_request_id,
                        },
                    ),
                ):
                    error = await _expect_db_error(
                        database_url, statement, parameters
                    )
                    assert getattr(error.orig, "sqlstate", None) == "55000"
            finally:
                await engine.dispose()

        asyncio.run(scenario())


def test_postgresql_numeric_precision_rounding_and_integer_bounds() -> None:
    with _database_at("0016_m1a_evidence_integrity") as (database_url, _config):
        seed = asyncio.run(_seed_evidence(database_url))

        async def scenario() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    request_id = await _insert_bundle_and_request(connection, seed)
                    await connection.execute(
                        text(
                            "INSERT INTO metric_request_operands "
                            "(tenant_key, task_id, metric_request_id, operand_id, ordinal, "
                            "role, value, source_id, chunk_id, unit, grain, \"window\", timezone) "
                            "VALUES (:tenant_key, :task_id, :metric_request_id, "
                            ":operand_id, 0, 'value', :value, :source_id, :chunk_id, "
                            "'count', 'event', 'P30D', 'UTC')"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "metric_request_id": request_id,
                            "operand_id": uuid4(),
                            "value": Decimal("1.1234567890125"),
                            "source_id": seed.source_id,
                            "chunk_id": seed.chunk_id,
                        },
                    )
                    stored = await connection.scalar(
                        text(
                            "SELECT value FROM metric_request_operands "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                            "AND metric_request_id = :metric_request_id"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "metric_request_id": request_id,
                        },
                    )
                    assert stored == Decimal("1.123456789013")
                error = await _expect_db_error(
                    database_url,
                    "INSERT INTO metric_request_operands "
                    "(tenant_key, task_id, metric_request_id, operand_id, ordinal, "
                    "role, value, source_id, chunk_id, unit, grain, \"window\", timezone) "
                    "VALUES (:tenant_key, :task_id, :metric_request_id, :operand_id, 1, "
                    "'value', :value, :source_id, :chunk_id, 'count', 'event', "
                    "'P30D', 'UTC')",
                    {
                        "tenant_key": seed.tenant_key,
                        "task_id": seed.task_id,
                        "metric_request_id": request_id,
                        "operand_id": uuid4(),
                        "value": Decimal("100000000000000000000000000"),
                        "source_id": seed.source_id,
                        "chunk_id": seed.chunk_id,
                    },
                )
                assert getattr(error.orig, "sqlstate", None) == "22003"
            finally:
                await engine.dispose()

        asyncio.run(scenario())


@pytest.mark.parametrize("bad_existing_fact", ["claim_root", "metric_provenance"])
def test_postgresql_migration_preflight_is_atomic(bad_existing_fact: str) -> None:
    with _database_at("0015_runtime_integrity_replay") as (database_url, config):
        seed = asyncio.run(_seed_evidence(database_url))

        async def seed_bad_fact() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    if bad_existing_fact == "claim_root":
                        await connection.execute(
                            text(
                                "INSERT INTO claim_evidence "
                                "(tenant_key, claim_evidence_id, claim_id, chunk_id, "
                                "relation, root_source_id) VALUES "
                                "(:tenant_key, :claim_evidence_id, :claim_id, :chunk_id, "
                                "'supports', :root_source_id)"
                            ),
                            {
                                "tenant_key": seed.tenant_key,
                                "claim_evidence_id": uuid4(),
                                "claim_id": seed.claim_id,
                                "chunk_id": seed.chunk_id,
                                "root_source_id": seed.other_source_id,
                            },
                        )
                    else:
                        await connection.execute(
                            text(
                                "INSERT INTO metric_computations "
                                "(tenant_key, metric_computation_id, task_id, "
                                "metric_definition_id, operation_key, operation, operands, "
                                "result, unit, input_hash, output_hash) VALUES "
                                "(:tenant_key, :metric_computation_id, :task_id, "
                                ":metric_definition_id, 'legacy', 'sum', '[]'::jsonb, "
                                "1, 'count', :input_hash, :output_hash)"
                            ),
                            {
                                "tenant_key": seed.tenant_key,
                                "metric_computation_id": uuid4(),
                                "task_id": seed.task_id,
                                "metric_definition_id": seed.metric_definition_id,
                                "input_hash": HASH_A,
                                "output_hash": HASH_B,
                            },
                        )
            finally:
                await engine.dispose()

        asyncio.run(seed_bad_fact())
        with pytest.raises(DBAPIError, match="manual resolution"):
            command.upgrade(config, "0016_m1a_evidence_integrity")

        async def assert_unchanged() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    assert await connection.scalar(
                        text("SELECT version_num FROM alembic_version")
                    ) == "0015_runtime_integrity_replay"
                    assert await connection.scalar(
                        text("SELECT to_regclass('metric_requests')")
                    ) is None
            finally:
                await engine.dispose()

        asyncio.run(assert_unchanged())


def test_postgresql_empty_downgrade_restores_0015_application_acl() -> None:
    with _database_at("0016_m1a_evidence_integrity") as (database_url, config):
        command.downgrade(config, "0015_runtime_integrity_replay")

        async def assert_acl() -> None:
            expected = {
                "observations": (True, True, True, True),
                "claims": (True, True, True, True),
                "claim_evidence": (True, True, True, True),
                "metric_computations": (True, True, True, False),
                "research_dossier_versions": (True, True, False, False),
                "model_runs": (True, True, True, True),
            }
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    for table_name, expected_privileges in expected.items():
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
                                    "'DELETE')"
                                ),
                                {"table_name": table_name},
                            )
                        ).one()
                        assert privileges == expected_privileges
                    public_grants = await connection.scalar(
                        text(
                            "SELECT count(*) FROM information_schema.table_privileges "
                            "WHERE grantee = 'PUBLIC' AND table_schema = 'public' "
                            "AND table_name = ANY(CAST(:table_names AS text[]))"
                        ),
                        {"table_names": list(expected)},
                    )
                    assert public_grants == 0
            finally:
                await engine.dispose()

        asyncio.run(assert_acl())


def test_postgresql_nonempty_downgrade_refuses_and_preserves_head() -> None:
    with _database_at("0016_m1a_evidence_integrity") as (database_url, config):
        seed = asyncio.run(_seed_evidence(database_url))

        async def insert_new_fact() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await _insert_bundle_and_request(connection, seed)
            finally:
                await engine.dispose()

        asyncio.run(insert_new_fact())
        with pytest.raises(DBAPIError, match="forward fix"):
            command.downgrade(config, "0015_runtime_integrity_replay")

        async def assert_preserved() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.connect() as connection:
                    assert await connection.scalar(
                        text("SELECT version_num FROM alembic_version")
                    ) == "0016_m1a_evidence_integrity"
                    assert await connection.scalar(
                        text("SELECT count(*) FROM metric_requests")
                    ) == 1
            finally:
                await engine.dispose()

        asyncio.run(assert_preserved())
