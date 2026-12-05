"""B9 RED/GREEN: fresh agent executes the released skill with no hidden context."""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import pytest

from app.reverse_adapters.report.pbk_parser import PBKReportParser
from app.reverse_adapters.workflow.fresh_agent import run_fresh_agent
from app.reverse_core.capability.graph import DefectBinding, build_as_is_graph
from app.reverse_core.methodology.builder import build_improved_methodology
from app.reverse_core.skill_release.compiler import compile_skill_release
from app.reverse_core.workflow.ir import build_pbk_workflow_ir

PROJECT_ROOT = Path(__file__).parents[3]
PBK_HTML_PATH = PROJECT_ROOT / "PurComfy_PotteryBarnKids_全渠道营销拆解_2026-07.html"
EXPECTATIONS_PATH = PROJECT_ROOT / "tests/golden/fixtures/pbk_audit_expectations.json"


def _compiled_package():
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
        tenant_key="case-tenant", case_id=result.graph.case_id, contract_revision=1
    )
    return compile_skill_release(
        workflow=workflow,
        contract_revision=1,
        artifact_snapshot_ids=(uuid4(),),
        evaluation_run_ids=(uuid4(),),
        skill_name="pbk-report-reverse",
        version="0.1.0",
        compiler_revision="compiler-1.0.0",
        methodology=improved.methodology,
    )


@pytest.fixture(scope="module")
def package():
    return _compiled_package()


def test_fresh_agent_completes_the_prescribed_task(package) -> None:
    run = run_fresh_agent(
        dict(package.files),
        PBK_HTML_PATH.read_bytes(),
        skill_name="pbk-report-reverse",
    )
    assert run.trigger_matched is True
    assert run.completed is True
    assert run.security_events == ()
    statuses = {step.step_id: step.status for step in run.steps}
    assert statuses["parse_report_ast"] == "executed"
    assert statuses["seal_artifact_snapshot"] == "executed"
    assert statuses["validate_numeric_traps"] == "blocked"


def test_fresh_agent_respects_dag_order_and_routes_resources(package) -> None:
    run = run_fresh_agent(
        dict(package.files),
        PBK_HTML_PATH.read_bytes(),
        skill_name="pbk-report-reverse",
    )
    order = [step.step_id for step in run.steps if step.status == "executed"]
    ir_order = [
        "seal_artifact_snapshot",
        "parse_report_ast",
        "unitize_evidence",
        "build_capability_graph",
    ]
    assert [step for step in order if step in ir_order] == ir_order
    for resource in run.resources_accessed:
        assert resource in package.files, f"agent accessed unknown resource {resource}"


def test_fresh_agent_records_failure_without_crashing(package) -> None:
    run = run_fresh_agent(
        dict(package.files),
        b"",
        skill_name="pbk-report-reverse",
    )
    statuses = {step.step_id: step.status for step in run.steps}
    assert statuses["parse_report_ast"] == "failed"
    assert run.completed is False
    assert run.trigger_matched is False
