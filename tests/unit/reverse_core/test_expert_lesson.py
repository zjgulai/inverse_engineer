"""B10 RED/GREEN: expert lessons built from golden defects; candidate→verified gated."""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import pytest

from app.reverse_adapters.report.pbk_parser import PBKReportParser
from app.reverse_core.capability.graph import DefectBinding, build_as_is_graph
from app.reverse_core.expert_lesson.builder import (
    build_expert_lessons,
    counterexample_probe_id,
    verify_lesson,
)
from app.reverse_core.expert_lesson.contracts import LessonStatus
from app.reverse_core.methodology.builder import build_improved_methodology

PROJECT_ROOT = Path(__file__).parents[3]
PBK_HTML_PATH = PROJECT_ROOT / "PurComfy_PotteryBarnKids_全渠道营销拆解_2026-07.html"
EXPECTATIONS_PATH = PROJECT_ROOT / "tests/golden/fixtures/pbk_audit_expectations.json"

TENANT = "case-tenant"


def _pipeline():
    from tests.golden.pbk_fixture_adapter import extract_case_spans, load_manifest

    parsed = PBKReportParser().parse(
        PBK_HTML_PATH.read_text(encoding="utf-8"), path=PBK_HTML_PATH.name
    )
    manifest = load_manifest(EXPECTATIONS_PATH)
    html = PBK_HTML_PATH.read_text(encoding="utf-8")
    bindings = tuple(
        DefectBinding(
            defect_id=case.claim.claim_id,
            description=case.epistemic_limitation,
            span_texts=tuple(span.text for span in extract_case_spans(case, html)),
        )
        for case in manifest.cases
    )
    result = build_as_is_graph(
        parsed,
        tenant_key=TENANT,
        case_id=uuid4(),
        artifact_snapshot_id=uuid4(),
        defect_bindings=bindings,
    )
    improved = build_improved_methodology(
        as_is_graph=result.graph,
        defect_sections=result.defect_sections,
        defect_bindings=bindings,
        tenant_key=TENANT,
        case_id=result.graph.case_id,
    )
    return bindings, result, improved


def test_builder_emits_one_candidate_lesson_per_golden_defect() -> None:
    bindings, result, improved = _pipeline()
    differential_run_id = uuid4()
    lessons = build_expert_lessons(
        as_is=result,
        bindings=bindings,
        improved=improved,
        differential_run_id=differential_run_id,
        tenant_key=TENANT,
        case_id=result.graph.case_id,
        artifact_context="PBK 全渠道营销拆解报告",
    )
    assert len(lessons) == len(bindings) == 8
    for lesson in lessons:
        assert lesson.status is LessonStatus.CANDIDATE
        assert lesson.problem_signature
        assert lesson.symptom
        assert lesson.root_cause
        assert lesson.decision
        assert lesson.successful_action
        assert lesson.applicability
        assert lesson.owner
        assert lesson.evidence_refs
        assert differential_run_id in lesson.evaluation_run_ids
    symptoms = {lesson.symptom for lesson in lessons}
    assert len(symptoms) == 8, "each lesson carries its own defect description"


def test_lesson_evidence_refs_come_from_defect_evidence_units() -> None:
    bindings, result, improved = _pipeline()
    lessons = build_expert_lessons(
        as_is=result,
        bindings=bindings,
        improved=improved,
        differential_run_id=uuid4(),
        tenant_key=TENANT,
        case_id=result.graph.case_id,
        artifact_context="PBK",
    )
    defect_unit_ids = {
        unit.evidence_unit_id for unit in result.defect_evidence_units
    }
    unit_texts = {
        unit.evidence_unit_id: unit.normalized_content
        for unit in result.defect_evidence_units
    }
    for lesson, binding in zip(lessons, bindings, strict=True):
        assert set(lesson.evidence_refs) <= defect_unit_ids
        bound_texts = {unit_texts[ref] for ref in lesson.evidence_refs if ref in unit_texts}
        assert bound_texts == set(binding.span_texts)


def test_verify_lesson_gates_and_single_case_promotion_block() -> None:
    bindings, result, improved = _pipeline()
    differential_run_id = uuid4()
    lessons = build_expert_lessons(
        as_is=result,
        bindings=bindings,
        improved=improved,
        differential_run_id=differential_run_id,
        tenant_key=TENANT,
        case_id=result.graph.case_id,
        artifact_context="PBK",
    )
    lesson = lessons[0]
    regression_run_id = uuid4()
    counterexample_id = counterexample_probe_id(
        case_id=result.graph.case_id,
        validator_kind="counterevidence",
        mutation_path="payload.required_fields.evidence_numeric_quotes",
    )
    verified = verify_lesson(
        lesson,
        counterexample_ids=(counterexample_id,),
        regression_run_ids=(regression_run_id,),
    )
    assert verified.status is LessonStatus.VERIFIED
    assert counterexample_id in verified.counterexamples
    assert regression_run_id in verified.evaluation_run_ids
    assert differential_run_id in verified.evaluation_run_ids

    with pytest.raises(ValueError, match="counterexample"):
        verify_lesson(lesson, counterexample_ids=(), regression_run_ids=(regression_run_id,))
    with pytest.raises(ValueError, match="regression"):
        verify_lesson(lesson, counterexample_ids=(counterexample_id,), regression_run_ids=())
    with pytest.raises(ValueError, match="candidate"):
        verify_lesson(
            verified,
            counterexample_ids=(counterexample_id,),
            regression_run_ids=(regression_run_id,),
        )

    from pydantic import ValidationError

    from app.reverse_core.expert_lesson.contracts import ExpertLesson

    with pytest.raises(ValidationError):
        ExpertLesson(
            **{
                **verified.model_dump(mode="json"),
                "status": "promoted",
                "expert_approval_receipt_id": uuid4(),
                "independent_case_ids": (result.graph.case_id,),
            }
        )


def test_counterexample_probe_ids_are_deterministic() -> None:
    case_id = uuid4()
    first = counterexample_probe_id(
        case_id=case_id, validator_kind="metric", mutation_path="operands.1.value"
    )
    second = counterexample_probe_id(
        case_id=case_id, validator_kind="metric", mutation_path="operands.1.value"
    )
    assert first == second
    other = counterexample_probe_id(
        case_id=case_id, validator_kind="metric", mutation_path="operands.0.value"
    )
    assert other != first
