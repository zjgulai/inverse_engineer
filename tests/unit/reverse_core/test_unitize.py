"""B4 RED/GREEN: report AST unitization into exact evidence units."""

from __future__ import annotations

import hashlib
from pathlib import Path
from uuid import uuid4

import pytest

from app.reverse_adapters.report.pbk_parser import PBKReportParser
from app.reverse_core.evidence.contracts import EvidenceKind
from app.reverse_core.evidence.unitize import unitize_report, unitize_report_span

ROOT = Path(__file__).parent
PROJECT_ROOT = ROOT.parents[2]
PBK_HTML_PATH = PROJECT_ROOT / "PurComfy_PotteryBarnKids_全渠道营销拆解_2026-07.html"

TENANT = "case-tenant"
CASE = uuid4()


def _parsed():
    return PBKReportParser().parse(
        PBK_HTML_PATH.read_text(encoding="utf-8"),
        path=PBK_HTML_PATH.name,
    )


def test_unitize_report_binds_every_node_as_observed_evidence() -> None:
    parsed = _parsed()
    snapshot_id = uuid4()
    units = unitize_report(
        parsed,
        tenant_key=TENANT,
        case_id=CASE,
        artifact_snapshot_id=snapshot_id,
    )
    assert len(units) == len(parsed.nodes)
    node_0 = parsed.nodes[0]
    unit_0 = units[0]
    assert unit_0.artifact_snapshot_id == snapshot_id
    assert unit_0.epistemic_status == "observed"
    assert unit_0.span.path == node_0.path
    assert unit_0.span.line_start == node_0.line_start
    assert unit_0.span.line_end == node_0.line_end
    assert unit_0.normalized_content == node_0.raw_html
    assert unit_0.span.content_sha256 == hashlib.sha256(node_0.raw_html.encode()).hexdigest()


def test_unitize_report_maps_evidence_kinds_by_node_kind() -> None:
    parsed = _parsed()
    units = unitize_report(
        parsed,
        tenant_key=TENANT,
        case_id=CASE,
        artifact_snapshot_id=uuid4(),
    )
    unit_by_ordinal = dict(enumerate(units))
    heading_units = [
        unit
        for index, node in enumerate(parsed.nodes)
        if node.node_kind.value == "heading"
        if (unit := unit_by_ordinal[index])
    ]
    assert heading_units, "fixture has headings"
    assert all(unit.evidence_kind is EvidenceKind.STRUCTURE for unit in heading_units)
    paragraph_units = [
        unit_by_ordinal[index]
        for index, node in enumerate(parsed.nodes)
        if node.node_kind.value == "paragraph"
    ]
    assert paragraph_units
    assert all(unit.evidence_kind is EvidenceKind.CLAIM for unit in paragraph_units)
    tile_units = [
        unit_by_ordinal[index]
        for index, node in enumerate(parsed.nodes)
        if node.node_kind.value in ("metric_tile", "stat", "table_cell")
    ]
    assert tile_units
    assert all(unit.evidence_kind is EvidenceKind.CALCULATION for unit in tile_units)


def test_unitize_span_binds_exact_text_and_rejects_unknown_span() -> None:
    parsed = _parsed()
    html = PBK_HTML_PATH.read_text(encoding="utf-8")
    span_text = "<div class=\"pv num\">99 条</div>"
    assert span_text in html
    unit = unitize_report_span(
        parsed,
        span_text,
        tenant_key=TENANT,
        case_id=CASE,
        artifact_snapshot_id=uuid4(),
        evidence_kind=EvidenceKind.CALCULATION,
    )
    assert unit.normalized_content == span_text
    assert unit.span.content_sha256 == hashlib.sha256(span_text.encode()).hexdigest()
    containing = parsed.find_containing(span_text)
    assert containing is not None
    assert unit.span.line_start >= containing.line_start
    assert unit.span.line_end <= containing.line_end
    with pytest.raises(ValueError, match="not"):
        unitize_report_span(
            parsed,
            "span that appears nowhere in the artifact",
            tenant_key=TENANT,
            case_id=CASE,
            artifact_snapshot_id=uuid4(),
        )
