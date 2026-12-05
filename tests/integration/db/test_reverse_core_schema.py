"""Schema and privilege contract for the 0020 reverse core tables."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from tests.integration.db.test_m1a_evidence_integrity_schema import (
    _database_at,
    _expect_db_error,
)

REVERSE_REVISION = "0020_m1b_reverse_core"

REVERSE_TABLES = (
    "reverse_cases",
    "reverse_contract_revisions",
    "reverse_artifact_snapshots",
    "reverse_evidence_units",
    "reverse_capability_graph_revisions",
    "reverse_capability_nodes",
    "reverse_capability_edges",
    "reverse_methodology_revisions",
    "reverse_workflow_revisions",
    "reverse_evaluation_runs",
    "reverse_expert_lessons",
    "reverse_skill_releases",
)

REVERSE_INSERTS = (
    (
        "reverse_cases",
        "tenant_key, case_id, title, created_at",
        "(:t, :case_id, 'PBK teardown case', :now)",
    ),
    (
        "reverse_contract_revisions",
        "tenant_key, case_id, contract_revision, payload, payload_sha256, "
        "approved_at, expert_approver_user_id",
        "(:t, :case_id, 1, CAST(:payload AS jsonb), :hash, :now, :approver)",
    ),
    (
        "reverse_artifact_snapshots",
        "tenant_key, case_id, artifact_snapshot_id, content_sha256, artifact_format, "
        "size_bytes, native_revision, captured_at, source_locator, "
        "license_classification, retention_class, sharing_level, trust_level, "
        "sensitivity_level, untrusted_content, object_storage_key, parser_name, "
        "parser_version, parser_schema_version",
        "(:t, :case_id, :snapshot_id, :content_hash, 'html', 1024, 'r1', :now, "
        "'file://pbk-report.html', 'private_case', 'tenant_default', 'private', "
        "'untrusted', 'confidential', true, 'snapshots/pbk/r1', 'pbk_html_parser', "
        "'1.0.0', '1')",
    ),
    (
        "reverse_evidence_units",
        "tenant_key, case_id, evidence_unit_id, artifact_snapshot_id, span_kind, "
        "span_payload, span_content_sha256, normalized_content, controlled_reference, "
        "evidence_kind, epistemic_status, trust_level, lineage",
        "(:t, :case_id, :evidence_id, :snapshot_id, 'file_line', "
        "CAST(:span AS jsonb), :content_hash, 'observed content', NULL, 'structure', "
        "'observed', 'unverified', ARRAY[]::uuid[])",
    ),
    (
        "reverse_capability_graph_revisions",
        "tenant_key, case_id, graph_revision, lineage_kind, projection, projection_sha256",
        "(:t, :case_id, 1, 'as_is', CAST(:payload AS jsonb), :hash)",
    ),
    (
        "reverse_capability_nodes",
        "tenant_key, case_id, graph_revision, node_id, payload",
        "(:t, :case_id, 1, :node_id, CAST(:payload AS jsonb))",
    ),
    (
        "reverse_capability_edges",
        "tenant_key, case_id, graph_revision, edge_ordinal, source_node_id, "
        "target_node_id, edge_type, payload",
        "(:t, :case_id, 1, 0, :node_id, :node_id, 'produces', CAST(:payload AS jsonb))",
    ),
    (
        "reverse_methodology_revisions",
        "tenant_key, case_id, methodology_id, revision, status, payload, payload_sha256",
        "(:t, :case_id, :methodology_id, 1, 'candidate', CAST(:payload AS jsonb), :hash)",
    ),
    (
        "reverse_workflow_revisions",
        "tenant_key, case_id, workflow_id, revision, payload, payload_sha256",
        "(:t, :case_id, :workflow_id, 1, CAST(:payload AS jsonb), :hash)",
    ),
    (
        "reverse_evaluation_runs",
        "tenant_key, case_id, evaluation_run_id, evaluation_type, release_allowed, "
        "weighted_total, payload, payload_sha256",
        "(:t, :case_id, :evaluation_id, 'original_differential', false, NULL, "
        "CAST(:payload AS jsonb), :hash)",
    ),
    (
        "reverse_expert_lessons",
        "tenant_key, case_id, lesson_id, status_seq, status, payload, payload_sha256",
        "(:t, :case_id, :lesson_id, 0, 'candidate', CAST(:payload AS jsonb), :hash)",
    ),
    (
        "reverse_skill_releases",
        "tenant_key, case_id, release_id, version, payload, payload_sha256",
        "(:t, :case_id, :release_id, '0.1.0', CAST(:payload AS jsonb), :hash)",
    ),
)


def _seed_params() -> dict[str, object]:
    import hashlib
    import json

    content_hash = hashlib.sha256(b"observed content").hexdigest()
    payload_hash = hashlib.sha256(b"payload").hexdigest()
    span = json.dumps(
        {
            "kind": "file_line",
            "path": "report.html",
            "line_start": 12,
            "line_end": 18,
            "content_sha256": content_hash,
        }
    )
    return {
        "t": f"reverse-schema-{uuid4().hex[:12]}",
        "case_id": uuid4(),
        "approver": uuid4(),
        "snapshot_id": uuid4(),
        "content_hash": content_hash,
        "evidence_id": uuid4(),
        "node_id": uuid4(),
        "methodology_id": uuid4(),
        "workflow_id": uuid4(),
        "evaluation_id": uuid4(),
        "lesson_id": uuid4(),
        "release_id": uuid4(),
        "now": datetime(2026, 12, 5, tzinfo=UTC),
        "hash": payload_hash,
        "payload": json.dumps({"sealed": True}),
        "span": span,
    }


@pytest.fixture
def database_url_with_reverse_core() -> tuple[str, Config]:
    with _database_at(REVERSE_REVISION) as (database_url, config):
        yield database_url, config


def _expect_error(
    database_url: str, statement: str, params: dict[str, object], *, as_app_role: bool = False
):
    import asyncio

    return asyncio.run(
        _expect_db_error(database_url, statement, params, as_app_role=as_app_role)
    )


def _run(database_url: str, statement: str, params: dict[str, object]) -> None:
    engine = create_async_engine(database_url)

    async def execute() -> None:
        async with engine.begin() as connection:
            await connection.execute(text(statement), params)

    try:
        asyncio.run(execute())
    finally:
        asyncio.run(engine.dispose())


@pytest.mark.parametrize("table_name", REVERSE_TABLES)
def test_reverse_core_tables_exist_at_head(
    database_url_with_reverse_core, table_name: str
) -> None:
    database_url, _config = database_url_with_reverse_core
    engine = create_async_engine(database_url)

    async def read_presence() -> bool:
        async with engine.connect() as connection:
            present = await connection.scalar(
                text("SELECT to_regclass(:relation)"),
                {"relation": f"public.{table_name}"},
            )
            return present is not None

    try:
        assert asyncio.run(read_presence()) is True
    finally:
        asyncio.run(engine.dispose())


@pytest.mark.parametrize("statement_kind", ["UPDATE", "DELETE"])
def test_owner_cannot_mutate_append_only_reverse_tables(
    database_url_with_reverse_core, statement_kind: str
) -> None:
    database_url, _config = database_url_with_reverse_core
    params = _seed_params()
    for table_name, columns, values in REVERSE_INSERTS:
        resolved = {
            key: value
            for key, value in params.items()
            if key in columns or f":{key}" in values
        }
        _run(
            database_url,
            f"INSERT INTO public.{table_name} ({columns}) VALUES {values}",
            resolved,
        )
    error = _expect_error(
        database_url,
        "UPDATE public.reverse_cases SET title = 'mutated' "
        "WHERE tenant_key = :t AND case_id = :case_id"
        if statement_kind == "UPDATE"
        else "DELETE FROM public.reverse_cases WHERE tenant_key = :t AND case_id = :case_id",
        {"t": params["t"], "case_id": params["case_id"]},
    )
    assert "append-only" in str(error)


def test_app_role_cannot_update_or_delete_reverse_tables(
    database_url_with_reverse_core,
) -> None:
    database_url, _config = database_url_with_reverse_core
    params = _seed_params()
    table_name, columns, values = REVERSE_INSERTS[0]
    _run(
        database_url,
        f"INSERT INTO public.{table_name} ({columns}) VALUES {values}",
        {key: value for key, value in params.items() if key in columns or f":{key}" in values},
    )
    update_error = _expect_error(
        database_url,
        "UPDATE public.reverse_cases SET title = 'mutated' "
        "WHERE tenant_key = :t AND case_id = :case_id",
        {"t": params["t"], "case_id": params["case_id"]},
        as_app_role=True,
    )
    assert "42501" in str(update_error.orig) or "permission denied" in str(update_error)
    delete_error = _expect_error(
        database_url,
        "DELETE FROM public.reverse_cases WHERE tenant_key = :t AND case_id = :case_id",
        {"t": params["t"], "case_id": params["case_id"]},
        as_app_role=True,
    )
    assert "42501" in str(delete_error.orig) or "permission denied" in str(delete_error)


def test_snapshot_identity_binds_content_and_native_revision(
    database_url_with_reverse_core,
) -> None:
    database_url, _config = database_url_with_reverse_core
    params = _seed_params()
    case_name, case_columns, case_values = REVERSE_INSERTS[0]
    _run(
        database_url,
        f"INSERT INTO public.{case_name} ({case_columns}) VALUES {case_values}",
        {
            key: value
            for key, value in params.items()
            if key in case_columns or f":{key}" in case_values
        },
    )
    table_name, columns, values = REVERSE_INSERTS[2]
    statement = f"INSERT INTO public.{table_name} ({columns}) VALUES {values}"
    _run(database_url, statement, params)
    second_revision = dict(params)
    second_revision["snapshot_id"] = uuid4()
    second_revision["native_revision"] = "r2"

    async def _insert_r2() -> None:
        engine = create_async_engine(database_url)
        async with engine.begin() as connection:
            await connection.execute(
                text(statement.replace("'r1'", ":native_revision")),
                {
                    **{
                        key: value
                        for key, value in second_revision.items()
                        if key in columns or f":{key}" in values
                    },
                    "native_revision": "r2",
                },
            )
        await engine.dispose()

    asyncio.run(_insert_r2())
    duplicate = dict(params)
    duplicate["snapshot_id"] = uuid4()
    duplicate["native_revision"] = "r1"
    with pytest.raises(Exception, match="duplicate key"):
        _run(database_url, statement, duplicate)


def test_reverse_core_full_lineage_roundtrip(database_url_with_reverse_core) -> None:
    database_url, _config = database_url_with_reverse_core
    params = _seed_params()
    resolved = dict(params)
    for table_name, columns, values in REVERSE_INSERTS:
        row_params = {
            key: value
            for key, value in resolved.items()
            if key in columns or f":{key}" in values
        }
        _run(
            database_url,
            f"INSERT INTO public.{table_name} ({columns}) VALUES {values}",
            row_params,
        )
    engine = create_async_engine(database_url)

    async def read_counts() -> dict[str, int]:
        async with engine.connect() as connection:
            counts = {}
            for table_name, _columns, _values in REVERSE_INSERTS:
                counts[table_name] = int(
                    await connection.scalar(text(f"SELECT count(*) FROM public.{table_name}"))
                )
            return counts

    try:
        counts = asyncio.run(read_counts())
    finally:
        asyncio.run(engine.dispose())
    assert all(count == 1 for count in counts.values())
