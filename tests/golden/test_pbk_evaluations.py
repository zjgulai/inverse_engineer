"""B6 RED/GREEN: full PBK offline evaluation suite producing EvaluationRun evidence."""

from __future__ import annotations

import hashlib
from pathlib import Path
from uuid import uuid4

import pytest
from pydantic import ValidationError

from app.reverse_adapters.report.pbk_parser import PBKReportParser
from app.reverse_core.capability.graph import DefectBinding, build_as_is_graph
from app.reverse_core.evaluation.contracts import (
    Dimension,
    DimensionScore,
    EvaluationRun,
    EvaluationType,
)
from app.reverse_core.evaluation.gates import (
    ScopeLicenseInputs,
    differential_verdict,
    evaluate_rg0_scope_license,
    evaluate_rg1_provenance,
    evaluate_rg2_parser_completeness,
    evaluate_rg4_workflow_executability,
    evaluate_rg5_fresh_agent,
    evaluate_rg6_expert_approval,
    graph_high_impact_ratio,
)
from app.reverse_core.methodology.builder import build_improved_methodology
from app.reverse_core.workflow.ir import build_pbk_workflow_ir
from tests.golden.pbk_fixture_adapter import (
    extract_case_spans,
    load_manifest,
    result_as_json,
    run_validator,
    with_mutation,
)


def _single(value) -> dict:
    serialized = result_as_json(value)
    if isinstance(serialized, list):
        assert len(serialized) == 1
        return serialized[0]
    return serialized

ROOT = Path(__file__).parent
PROJECT_ROOT = ROOT.parents[1]
PBK_HTML_PATH = PROJECT_ROOT / "PurComfy_PotteryBarnKids_全渠道营销拆解_2026-07.html"
EXPECTATIONS_PATH = ROOT / "fixtures" / "pbk_audit_expectations.json"

TENANT = "case-tenant"
CASE_ID = uuid4()


def _bindings() -> tuple[DefectBinding, ...]:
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


@pytest.fixture(scope="module")
def pipeline():
    parsed = PBKReportParser().parse(
        PBK_HTML_PATH.read_text(encoding="utf-8"), path=PBK_HTML_PATH.name
    )
    bindings = _bindings()
    as_is = build_as_is_graph(
        parsed,
        tenant_key=TENANT,
        case_id=CASE_ID,
        artifact_snapshot_id=uuid4(),
        defect_bindings=bindings,
    )
    improved = build_improved_methodology(
        as_is_graph=as_is.graph,
        defect_sections=as_is.defect_sections,
        defect_bindings=bindings,
        tenant_key=TENANT,
        case_id=CASE_ID,
    )
    workflow = build_pbk_workflow_ir(
        tenant_key=TENANT, case_id=CASE_ID, contract_revision=1
    )
    return parsed, bindings, as_is, improved, workflow


def _mapping_pairs(improved) -> tuple[tuple, ...]:
    return tuple(
        (mapping.as_is_node_id, mapping.improved_node_id)
        for mapping in improved.methodology.node_mappings
    )


def test_differential_run_detects_all_defects_and_maps_all_pairs(pipeline) -> None:
    _parsed, bindings, as_is, improved, _workflow = pipeline
    verdict = differential_verdict(
        graph_nodes=as_is.graph.nodes,
        bindings=tuple(
            (binding.defect_id, binding.description, as_is.defect_sections[binding.defect_id])
            for binding in bindings
        ),
        mappings=_mapping_pairs(improved),
    )
    assert verdict.status == "PASS"
    detected = sum(
        1
        for binding in bindings
        if any(
            node.failure_modes
            for node in as_is.graph.nodes
            if node.node_id in as_is.defect_sections[binding.defect_id]
        )
    )
    capability_score = 100.0 * detected / len(bindings)
    assert capability_score == 100.0


def test_differential_fails_when_defect_silently_dropped(pipeline) -> None:
    parsed, bindings, _as_is, improved, _workflow = pipeline

    doctored = build_as_is_graph(
        parsed,
        tenant_key=TENANT,
        case_id=CASE_ID,
        artifact_snapshot_id=uuid4(),
        defect_bindings=bindings[:7],
    )
    verdict = differential_verdict(
        graph_nodes=doctored.graph.nodes,
        bindings=tuple(
            (binding.defect_id, binding.description, doctored.defect_sections.get(binding.defect_id, ()))
            for binding in bindings
        ),
        mappings=(),
    )
    assert verdict.status == "FAIL"


def test_mutation_run_mutants_change_every_outcome(pipeline) -> None:
    _parsed, _bindings, _as_is, _improved, _workflow = pipeline
    manifest = load_manifest(EXPECTATIONS_PATH)
    html = PBK_HTML_PATH.read_text(encoding="utf-8")
    checked = 0
    survivors = []
    for case in manifest.cases:
        for declaration in case.validators:
            baseline = _single(run_validator(case, declaration))
            expected = declaration.expected
            assert {key: baseline[key] for key in expected} == expected
            for mutation in declaration.mutations:
                checked += 1
                try:
                    mutated = _single(run_validator(case, with_mutation(declaration, mutation)))
                except (KeyError, TypeError, ValueError, ValidationError):
                    continue
                if {key: mutated[key] for key in expected} == expected:
                    survivors.append((case.case_id, mutation.path))
    assert checked >= 8
    assert survivors == [], f"vacuous validators survive mutation: {survivors[:3]}"


def test_counterexample_run_records_contested_dispositions(pipeline) -> None:
    _parsed, _bindings, _as_is, _improved, _workflow = pipeline
    manifest = load_manifest(EXPECTATIONS_PATH)
    flagged = ("contested", "rejected", "blocked", "mismatch", "low", "medium", "insufficient")
    total = 0
    cases_flagged = 0
    for case in manifest.cases:
        case_has_flag = False
        for declaration in case.validators:
            total += 1
            result = _single(run_validator(case, declaration))
            disposition = (
                result.get("disposition")
                or result.get("status")
                or result.get("level")
            )
            assert disposition is not None, f"unclassifiable validator output: {result}"
            if str(disposition) in flagged:
                case_has_flag = True
        if case_has_flag:
            cases_flagged += 1
    assert total == 12
    assert cases_flagged == len(manifest.cases)


def test_ablation_removing_the_validator_loses_detection(pipeline) -> None:
    _parsed, _bindings, _as_is, _improved, _workflow = pipeline
    from app.validation.counterevidence import validate_counterevidence

    manifest = load_manifest(EXPECTATIONS_PATH)
    case = next(c for c in manifest.cases if c.case_id.startswith("pbk-001"))
    declaration = case.validators[0]
    with_validator = _single(run_validator(case, declaration))
    assert with_validator["finding_code"] == declaration.expected["finding_code"]
    assert with_validator["disposition"] == declaration.expected["disposition"]
    # Ablation: zero counterevidence observations produce no finding at all,
    # so the contested disposition is driven by evidence, not hardcoded.
    ablated = result_as_json(
        validate_counterevidence(target_claim=case.claim, observations=())
    )
    assert ablated == []
    assert ablated != result_as_json(run_validator(case, declaration))


def test_deterministic_replay_produces_identical_projection(pipeline) -> None:
    parsed, bindings, as_is, improved, workflow = pipeline
    replayed_parsed = PBKReportParser().parse(
        PBK_HTML_PATH.read_text(encoding="utf-8"), path=PBK_HTML_PATH.name
    )
    replayed = build_as_is_graph(
        replayed_parsed,
        tenant_key=TENANT,
        case_id=CASE_ID,
        artifact_snapshot_id=uuid4(),
        defect_bindings=bindings,
    )

    def fingerprint(graph) -> list:
        id_to_name = {node.node_id: node.name for node in graph.nodes}
        return (
            [
                (node.name, node.impact.value, node.status.value, node.failure_modes)
                for node in graph.nodes
            ],
            sorted(
                (id_to_name[e.source_node_id], id_to_name[e.target_node_id], e.edge_type.value)
                for e in graph.edges
            ),
        )

    assert fingerprint(replayed.graph) == fingerprint(as_is.graph)


def test_failure_injection_rejects_corrupted_span(pipeline) -> None:
    from app.reverse_core.base import FileLineSpan
    from app.reverse_core.evidence.contracts import EvidenceUnit

    with pytest.raises(Exception):
        EvidenceUnit(
            tenant_key=TENANT,
            case_id=CASE_ID,
            evidence_unit_id=uuid4(),
            artifact_snapshot_id=uuid4(),
            span=FileLineSpan(
                path="pbk.html",
                line_start=1,
                line_end=1,
                content_sha256=hashlib.sha256(b"real").hexdigest(),
            ),
            normalized_content="corrupted content",
            evidence_kind="claim",
            epistemic_status="observed",
            trust_level="untrusted",
        )


def test_all_evaluation_runs_recorded_with_honest_release_blocking(pipeline) -> None:
    parsed, bindings, as_is, improved, _workflow = pipeline
    manifest = load_manifest(EXPECTATIONS_PATH)
    html = PBK_HTML_PATH.read_text(encoding="utf-8")
    required_spans = tuple(
        span.text for binding in bindings for span in extract_case_spans(
            next(c for c in manifest.cases if c.claim.claim_id == binding.defect_id), html
        )
    )
    gates = (
        evaluate_rg0_scope_license(
            ScopeLicenseInputs(
                license_classification="private_case",
                sharing_level="private",
                retention_class="tenant_default",
                network="deny",
                dynamic_execution=False,
                expert_approver_user_id=uuid4(),
            )
        ),
        evaluate_rg1_provenance(as_is.graph.nodes),
        evaluate_rg2_parser_completeness(parsed, required_span_texts=required_spans),
        evaluate_rg4_workflow_executability(executed=False),
        evaluate_rg5_fresh_agent(executed=False),
        evaluate_rg6_expert_approval(receipt_id=None),
    )
    statuses = {gate.gate_id: gate.status for gate in gates}
    assert statuses["rg0"] == "PASS"
    assert statuses["rg1"] == "PASS"
    assert statuses["rg2"] == "PASS"
    assert statuses["rg4"] == "NOT_EVALUATED"
    assert statuses["rg5"] == "NOT_EVALUATED"
    assert statuses["rg6"] == "NOT_EVALUATED"

    dimension_scores = (
        DimensionScore(dimension=Dimension.CAPABILITY, status="PASS", score=100.0),
        DimensionScore(dimension=Dimension.EVIDENCE, status="PASS", score=100.0 * graph_high_impact_ratio(as_is.graph.nodes)),
        DimensionScore(dimension=Dimension.GENERALIZATION, status="NOT_EVALUATED", score=None),
        DimensionScore(dimension=Dimension.EXECUTABILITY, status="NOT_EVALUATED", score=None),
        DimensionScore(dimension=Dimension.FIDELITY, status="PASS", score=100.0),
    )
    run = EvaluationRun(
        tenant_key=TENANT,
        case_id=CASE_ID,
        evaluation_run_id=uuid4(),
        evaluation_type=EvaluationType.ORIGINAL_DIFFERENTIAL,
        gate_results=gates,
        dimension_scores=dimension_scores,
    )
    assert run.weighted_total is None
    assert run.release_allowed is False
