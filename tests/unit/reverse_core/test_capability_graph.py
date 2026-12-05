"""B4 RED/GREEN: As-Is capability graph from parsed report plus golden defects."""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

from app.reverse_adapters.report.pbk_parser import PBKReportParser
from app.reverse_core.capability.contracts import CapabilityImpact, CapabilityStatus
from app.reverse_core.capability.graph import DefectBinding, build_as_is_graph
from tests.golden.pbk_fixture_adapter import extract_case_spans, load_manifest

ROOT = Path(__file__).parent
PROJECT_ROOT = ROOT.parents[2]
PBK_HTML_PATH = PROJECT_ROOT / "PurComfy_PotteryBarnKids_全渠道营销拆解_2026-07.html"
EXPECTATIONS_PATH = PROJECT_ROOT / "tests/golden/fixtures/pbk_audit_expectations.json"

TENANT = "case-tenant"


def _golden_defect_bindings() -> tuple[DefectBinding, ...]:
    manifest = load_manifest(EXPECTATIONS_PATH)
    html = PBK_HTML_PATH.read_text(encoding="utf-8")
    bindings = []
    for case in manifest.cases:
        spans = extract_case_spans(case, html)
        bindings.append(
            DefectBinding(
                defect_id=case.claim.claim_id,
                description=case.epistemic_limitation,
                span_texts=tuple(span.text for span in spans),
            )
        )
    return tuple(bindings)


def test_build_as_is_graph_covers_every_heading_section() -> None:
    parsed = PBKReportParser().parse(
        PBK_HTML_PATH.read_text(encoding="utf-8"), path=PBK_HTML_PATH.name
    )
    heading_count = sum(
        1 for node in parsed.nodes if node.node_kind.value == "heading"
    )
    result = build_as_is_graph(
        parsed,
        tenant_key=TENANT,
        case_id=uuid4(),
        artifact_snapshot_id=uuid4(),
        defect_bindings=_golden_defect_bindings(),
    )
    assert len(result.graph.nodes) == heading_count
    assert all(node.status is CapabilityStatus.OBSERVED for node in result.graph.nodes)
    assert result.graph.lineage_kind.value == "as_is"
    assert result.graph.revision == 1
    hierarchy_edges = [
        edge for edge in result.graph.edges if edge.edge_type.value == "governs"
    ]
    assert hierarchy_edges, "heading hierarchy must produce governs edges"


def test_golden_defects_bind_to_high_impact_sections_with_evidence() -> None:
    parsed = PBKReportParser().parse(
        PBK_HTML_PATH.read_text(encoding="utf-8"), path=PBK_HTML_PATH.name
    )
    bindings = _golden_defect_bindings()
    result = build_as_is_graph(
        parsed,
        tenant_key=TENANT,
        case_id=uuid4(),
        artifact_snapshot_id=uuid4(),
        defect_bindings=bindings,
    )
    node_by_id = {node.node_id: node for node in result.graph.nodes}
    bound_section_ids = {
        section_id
        for binding, section_ids in result.defect_sections.items()
        for section_id in section_ids
    }
    assert bound_section_ids, "golden defects must bind to at least one section"
    for section_id in bound_section_ids:
        node = node_by_id[section_id]
        assert node.impact is CapabilityImpact.HIGH
        assert node.evidence_refs
        assert node.failure_modes
    descriptions = {binding.description for binding in bindings}
    carried = {
        failure_mode
        for section_id in bound_section_ids
        for failure_mode in node_by_id[section_id].failure_modes
    }
    assert descriptions <= carried, "every defect description must surface on a node"


def test_cross_section_defect_yields_conflicts_edges() -> None:
    parsed = PBKReportParser().parse(
        PBK_HTML_PATH.read_text(encoding="utf-8"), path=PBK_HTML_PATH.name
    )
    result = build_as_is_graph(
        parsed,
        tenant_key=TENANT,
        case_id=uuid4(),
        artifact_snapshot_id=uuid4(),
        defect_bindings=_golden_defect_bindings(),
    )
    conflicts = [
        edge for edge in result.graph.edges if edge.edge_type.value == "conflicts_with"
    ]
    assert conflicts, "at least one golden defect spans two sections"
    node_ids = {node.node_id for node in result.graph.nodes}
    for edge in conflicts:
        assert edge.source_node_id in node_ids
        assert edge.target_node_id in node_ids


def test_defect_evidence_units_are_observed_and_sha_bound() -> None:
    parsed = PBKReportParser().parse(
        PBK_HTML_PATH.read_text(encoding="utf-8"), path=PBK_HTML_PATH.name
    )
    bindings = _golden_defect_bindings()
    result = build_as_is_graph(
        parsed,
        tenant_key=TENANT,
        case_id=uuid4(),
        artifact_snapshot_id=uuid4(),
        defect_bindings=bindings,
    )
    golden_unit_texts = {unit.normalized_content for unit in result.defect_evidence_units}
    for binding in bindings:
        for span_text in binding.span_texts:
            assert span_text in golden_unit_texts
    for unit in result.defect_evidence_units:
        assert unit.epistemic_status == "observed"


def test_graph_revision_validates_against_contract() -> None:
    parsed = PBKReportParser().parse(
        PBK_HTML_PATH.read_text(encoding="utf-8"), path=PBK_HTML_PATH.name
    )
    result = build_as_is_graph(
        parsed,
        tenant_key=TENANT,
        case_id=uuid4(),
        artifact_snapshot_id=uuid4(),
        defect_bindings=_golden_defect_bindings(),
    )
    revalidated = type(result.graph).model_validate(result.graph.model_dump(mode="json"))
    assert revalidated == result.graph
    node_ids = {node.node_id for node in result.graph.nodes}
    assert len(node_ids) == len(result.graph.nodes)
