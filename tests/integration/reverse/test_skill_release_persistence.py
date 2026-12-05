"""B8 GREEN: compile with the real improved methodology and persist the release."""

from __future__ import annotations

import asyncio
import json
import os
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.db.session import create_session_factory
from app.reverse_adapters.postgres.repositories import ReverseCaseRepository
from app.reverse_adapters.report.pbk_parser import PBKReportParser
from app.reverse_core.capability.graph import DefectBinding, build_as_is_graph
from app.reverse_core.methodology.builder import build_improved_methodology
from app.reverse_core.skill_release.compiler import (
    compile_skill_release,
    validate_skill_package,
)
from app.reverse_core.workflow.ir import build_pbk_workflow_ir
from tests.integration.db.test_m1a_evidence_integrity_schema import _database_at
from tests.integration.db.test_reverse_core_schema import REVERSE_REVISION

PROJECT_ROOT = Path(__file__).parents[3]
PBK_HTML_PATH = PROJECT_ROOT / "PurComfy_PotteryBarnKids_全渠道营销拆解_2026-07.html"
EXPECTATIONS_PATH = PROJECT_ROOT / "tests/golden/fixtures/pbk_audit_expectations.json"


def _golden_bindings() -> tuple[DefectBinding, ...]:
    from tests.golden.pbk_fixture_adapter import extract_case_spans, load_manifest

    manifest = load_manifest(EXPECTATIONS_PATH)
    html = PBK_HTML_PATH.read_text(encoding="utf-8")
    return tuple(
        DefectBinding(
            defect_id=case.claim.claim_id,
            description=case.epistemic_limitation,
            span_texts=tuple(span.text for span in extract_case_spans(case, html)),
        )
        for case in manifest.cases
    )


def test_compile_with_methodology_and_persist_release() -> None:
    with _database_at(REVERSE_REVISION) as (database_url, _config):
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        try:
            command.upgrade(Config("alembic.ini"), "head")
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous

        async def exercise() -> tuple[int, int]:
            engine = create_async_engine(database_url)
            parsed = PBKReportParser().parse(
                PBK_HTML_PATH.read_text(encoding="utf-8"), path="pbk.html"
            )
            bindings = _golden_bindings()
            result = build_as_is_graph(
                parsed,
                tenant_key="case-tenant",
                case_id=uuid4(),
                artifact_snapshot_id=uuid4(),
                defect_bindings=bindings,
            )
            improved = build_improved_methodology(
                as_is_graph=result.graph,
                defect_sections=result.defect_sections,
                defect_bindings=bindings,
                tenant_key="case-tenant",
                case_id=result.graph.case_id,
            )
            workflow = build_pbk_workflow_ir(
                tenant_key="case-tenant",
                case_id=result.graph.case_id,
                contract_revision=1,
            )
            compiled = compile_skill_release(
                workflow=workflow,
                contract_revision=1,
                artifact_snapshot_ids=(uuid4(),),
                evaluation_run_ids=(uuid4(),),
                skill_name="pbk-report-reverse",
                version="0.1.0",
                compiler_revision="compiler-1.0.0",
                methodology=improved.methodology,
            )
            assert validate_skill_package(dict(compiled.files), compiled.release) == ()
            assert "As-Is → Improved 映射" in compiled.files["references/methodology.md"]
            manifest = json.loads(compiled.files["manifest.json"])
            assert manifest["methodology"]["revision"] == 1

            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "INSERT INTO public.reverse_cases "
                        "(tenant_key, case_id, title, created_at) "
                        "VALUES ('case-tenant', :case_id, 'Release case', :now)"
                    ),
                    {
                        "case_id": result.graph.case_id,
                        "now": datetime(2026, 12, 5, tzinfo=UTC),
                    },
                )
            repository = ReverseCaseRepository(create_session_factory(engine))
            await repository.save_skill_release(
                tenant_key="case-tenant",
                case_id=result.graph.case_id,
                release=compiled.release,
                payload={
                    "manifest": json.loads(compiled.files["manifest.json"]),
                    "package_sha256": compiled.package_sha256,
                },
            )
            async with engine.connect() as connection:
                releases = int(
                    await connection.scalar(
                        text("SELECT count(*) FROM public.reverse_skill_releases")
                    )
                )
            await engine.dispose()
            return releases, len(compiled.files)

        releases, file_count = asyncio.run(exercise())

    assert releases == 1
    assert file_count >= 20
