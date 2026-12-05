"""B10 GREEN: persist the expert-lesson candidate→verified status timeline."""

from __future__ import annotations

import asyncio
import os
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
from app.reverse_core.expert_lesson.builder import (
    build_expert_lessons,
    counterexample_probe_id,
    verify_lesson,
)
from app.reverse_core.methodology.builder import build_improved_methodology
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


def test_persist_lesson_status_timeline() -> None:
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

        async def exercise() -> tuple[int, int, str]:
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
            differential_run_id = uuid4()
            lessons = build_expert_lessons(
                as_is=result,
                bindings=bindings,
                improved=improved,
                differential_run_id=differential_run_id,
                tenant_key="case-tenant",
                case_id=result.graph.case_id,
                artifact_context="PBK 全渠道营销拆解报告",
            )
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "INSERT INTO public.reverse_cases "
                        "(tenant_key, case_id, title, created_at) "
                        "VALUES ('case-tenant', :case_id, 'Lesson case', now())"
                    ),
                    {"case_id": result.graph.case_id},
                )
            repository = ReverseCaseRepository(create_session_factory(engine))
            candidate_entries = tuple((lesson, 0) for lesson in lessons)
            await repository.save_expert_lesson_timeline(
                tenant_key="case-tenant",
                case_id=result.graph.case_id,
                entries=candidate_entries,
            )
            probe = counterexample_probe_id(
                case_id=result.graph.case_id,
                validator_kind="counterevidence",
                mutation_path="payload.required_fields.evidence_numeric_quotes",
            )
            verified_first = verify_lesson(
                lessons[0],
                counterexample_ids=(probe,),
                regression_run_ids=(uuid4(),),
            )
            await repository.save_expert_lesson_timeline(
                tenant_key="case-tenant",
                case_id=result.graph.case_id,
                entries=((verified_first, 1),),
            )
            async with engine.connect() as connection:
                total = int(
                    await connection.scalar(
                        text("SELECT count(*) FROM public.reverse_expert_lessons")
                    )
                )
                verified_rows = int(
                    await connection.scalar(
                        text(
                            "SELECT count(*) FROM public.reverse_expert_lessons "
                            "WHERE status = 'verified'"
                        )
                    )
                )
                latest = str(
                    await connection.scalar(
                        text(
                            "SELECT status FROM public.reverse_expert_lessons "
                            "WHERE lesson_id = :lesson_id ORDER BY status_seq DESC LIMIT 1"
                        ),
                        {"lesson_id": lessons[0].lesson_id},
                    )
                )
            await engine.dispose()
            return total, verified_rows, latest

        total, verified_rows, latest = asyncio.run(exercise())

    assert total == 9
    assert verified_rows == 1
    assert latest == "verified"
