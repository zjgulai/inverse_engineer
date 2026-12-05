"""B5 RED/GREEN: improved methodology maps every golden defect explicitly."""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

from app.reverse_adapters.report.pbk_parser import PBKReportParser
from app.reverse_core.capability.contracts import CapabilityImpact, CapabilityStatus
from app.reverse_core.capability.graph import DefectBinding, build_as_is_graph
from app.reverse_core.methodology.builder import build_improved_methodology
from app.reverse_core.methodology.contracts import MethodologyStatus

ROOT = Path(__file__).parent
PROJECT_ROOT = ROOT.parents[2]
PBK_HTML_PATH = PROJECT_ROOT / "PurComfy_PotteryBarnKids_全渠道营销拆解_2026-07.html"
EXPECTATIONS_PATH = PROJECT_ROOT / "tests/golden/fixtures/pbk_audit_expectations.json"

TENANT = "case-tenant"


def _golden_defect_bindings() -> tuple[DefectBinding, ...]:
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


def _as_is():
    parsed = PBKReportParser().parse(
        PBK_HTML_PATH.read_text(encoding="utf-8"), path=PBK_HTML_PATH.name
    )
    return build_as_is_graph(
        parsed,
        tenant_key=TENANT,
        case_id=uuid4(),
        artifact_snapshot_id=uuid4(),
        defect_bindings=_golden_defect_bindings(),
    )


def test_improved_methodology_maps_every_bound_defect_pair() -> None:
    as_is = _as_is()
    bindings = _golden_defect_bindings()
    result = build_improved_methodology(
        as_is_graph=as_is.graph,
        defect_sections=as_is.defect_sections,
        defect_bindings=bindings,
        tenant_key=TENANT,
        case_id=as_is.graph.case_id,
    )
    as_is_node_ids = {node.node_id for node in as_is.graph.nodes}
    expected_pairs = sum(len(sections) for sections in as_is.defect_sections.values())
    assert expected_pairs > len(bindings), "cross-section defects must widen the mapping set"
    assert len(result.methodology.node_mappings) == expected_pairs
    rationales = " | ".join(mapping.rationale for mapping in result.methodology.node_mappings)
    for binding in bindings:
        assert str(binding.defect_id) in rationales
    mapping_pairs = {
        (mapping.as_is_node_id, mapping.improved_node_id)
        for mapping in result.methodology.node_mappings
    }
    assert len(mapping_pairs) == len(result.methodology.node_mappings)
    for mapping in result.methodology.node_mappings:
        assert mapping.as_is_node_id in as_is_node_ids
        assert mapping.improved_node_id not in as_is_node_ids
        assert mapping.rationale
    assert result.methodology.status is MethodologyStatus.CANDIDATE
    assert result.methodology.problem_class


def test_mapped_as_is_nodes_are_exactly_the_high_impact_defect_nodes() -> None:
    as_is = _as_is()
    result = build_improved_methodology(
        as_is_graph=as_is.graph,
        defect_sections=as_is.defect_sections,
        defect_bindings=_golden_defect_bindings(),
        tenant_key=TENANT,
        case_id=as_is.graph.case_id,
    )
    mapped_ids = {mapping.as_is_node_id for mapping in result.methodology.node_mappings}
    node_by_id = {node.node_id: node for node in as_is.graph.nodes}
    high_nodes = {
        node_id
        for node_id, node in node_by_id.items()
        if node.impact is CapabilityImpact.HIGH
    }
    assert mapped_ids == high_nodes
    for node_id in mapped_ids:
        node = node_by_id[node_id]
        assert node.failure_modes
        assert node.status is CapabilityStatus.OBSERVED


def test_improved_methodology_carries_validator_decision_rules() -> None:
    as_is = _as_is()
    result = build_improved_methodology(
        as_is_graph=as_is.graph,
        defect_sections=as_is.defect_sections,
        defect_bindings=_golden_defect_bindings(),
        tenant_key=TENANT,
        case_id=as_is.graph.case_id,
    )
    assert result.methodology.decision_rules
    assert result.methodology.stop_conditions
    assert result.methodology.required_evidence
    assert result.methodology.human_gates
    assert result.methodology.known_failures
