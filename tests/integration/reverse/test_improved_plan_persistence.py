"""B5 GREEN: persist the improved methodology revision and compiled workflow IR."""

from __future__ import annotations

import asyncio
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
from app.reverse_core.evaluation.contracts import (
    Dimension,
    DimensionScore,
    EvaluationRun,
    EvaluationType,
)
from app.reverse_core.methodology.builder import build_improved_methodology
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


def test_persist_improved_plan() -> None:
    case_id = uuid4()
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

        async def exercise() -> tuple[int, int, int, int]:
            engine = create_async_engine(database_url)
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "INSERT INTO public.reverse_cases "
                        "(tenant_key, case_id, title, created_at) "
                        "VALUES ('case-tenant', :case_id, 'Improved plan case', :now)"
                    ),
                    {"case_id": case_id, "now": datetime(2026, 12, 5, tzinfo=UTC)},
                )
            parsed = PBKReportParser().parse(
                PBK_HTML_PATH.read_text(encoding="utf-8"), path="pbk.html"
            )
            bindings = _golden_bindings()
            result = build_as_is_graph(
                parsed,
                tenant_key="case-tenant",
                case_id=case_id,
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
            repository = ReverseCaseRepository(create_session_factory(engine))
            await repository.save_improved_plan(
                tenant_key="case-tenant",
                case_id=result.graph.case_id,
                methodology=improved.methodology,
                workflow=workflow,
            )
            async with engine.connect() as connection:
                methodologies = int(
                    await connection.scalar(
                        text("SELECT count(*) FROM public.reverse_methodology_revisions")
                    )
                )
                workflows = int(
                    await connection.scalar(
                        text("SELECT count(*) FROM public.reverse_workflow_revisions")
                    )
                )
                mappings = int(
                    await connection.scalar(
                        text(
                            "SELECT jsonb_array_length(payload->'node_mappings') "
                            "FROM public.reverse_methodology_revisions"
                        )
                    )
                )
                steps = int(
                    await connection.scalar(
                        text(
                            "SELECT jsonb_array_length(payload->'steps') "
                            "FROM public.reverse_workflow_revisions"
                        )
                    )
                )
            await engine.dispose()
            return methodologies, workflows, mappings, steps

        methodologies, workflows, mappings, steps = asyncio.run(exercise())

    assert methodologies == 1
    assert workflows == 1
    assert mappings == 11
    assert steps == 10


def test_persist_evaluation_runs() -> None:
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

        async def exercise() -> int:
            engine = create_async_engine(database_url)
            case_id = uuid4()
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "INSERT INTO public.reverse_cases "
                        "(tenant_key, case_id, title, created_at) "
                        "VALUES ('case-tenant', :case_id, 'Eval case', :now)"
                    ),
                    {
                        "case_id": case_id,
                        "now": datetime(2026, 12, 5, tzinfo=UTC),
                    },
                )
            run = EvaluationRun(
                tenant_key="case-tenant",
                case_id=case_id,
                evaluation_run_id=uuid4(),
                evaluation_type=EvaluationType.ORIGINAL_DIFFERENTIAL,
                dimension_scores=(
                    DimensionScore(
                        dimension=Dimension.CAPABILITY, status="PASS", score=100.0
                    ),
                    DimensionScore(
                        dimension=Dimension.EVIDENCE, status="PASS", score=100.0
                    ),
                    DimensionScore(
                        dimension=Dimension.GENERALIZATION,
                        status="NOT_EVALUATED",
                        score=None,
                    ),
                    DimensionScore(
                        dimension=Dimension.EXECUTABILITY,
                        status="NOT_EVALUATED",
                        score=None,
                    ),
                    DimensionScore(
                        dimension=Dimension.FIDELITY, status="PASS", score=100.0
                    ),
                ),
            )
            repository = ReverseCaseRepository(create_session_factory(engine))
            await repository.save_evaluation_runs(
                tenant_key="case-tenant",
                case_id=case_id,
                runs=(run,),
            )
            async with engine.connect() as connection:
                rows = int(
                    await connection.scalar(
                        text("SELECT count(*) FROM public.reverse_evaluation_runs")
                    )
                )
            await engine.dispose()
            return rows

        rows = asyncio.run(exercise())

    assert rows == 1
