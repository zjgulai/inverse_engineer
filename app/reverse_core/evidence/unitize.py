"""Report AST → EvidenceUnit unitization (spec §6.4; plan B4).

Every parsed node becomes one observed evidence unit whose span binds the
exact raw source segment by SHA-256; ad-hoc span unitization rejects spans
that the parsed artifact does not contain, so no fabricated evidence can
enter the graph.
"""

from __future__ import annotations

import hashlib
from uuid import UUID, uuid4

from app.reverse_adapters.report.report_ast import ParsedReport, ReportNode, ReportNodeKind
from app.reverse_core.base import FileLineSpan, TrustLevel
from app.reverse_core.evidence.contracts import EvidenceKind, EvidenceUnit

_EVIDENCE_KIND_BY_NODE: dict[ReportNodeKind, EvidenceKind] = {
    ReportNodeKind.HEADING: EvidenceKind.STRUCTURE,
    ReportNodeKind.LIST_ITEM: EvidenceKind.STRUCTURE,
    ReportNodeKind.PARAGRAPH: EvidenceKind.CLAIM,
    ReportNodeKind.METRIC_TILE: EvidenceKind.CALCULATION,
    ReportNodeKind.STAT: EvidenceKind.CALCULATION,
    ReportNodeKind.STAT_LABEL: EvidenceKind.CALCULATION,
    ReportNodeKind.STAT_VALUE: EvidenceKind.CALCULATION,
    ReportNodeKind.STAT_SUB: EvidenceKind.CALCULATION,
    ReportNodeKind.TABLE_ROW: EvidenceKind.CALCULATION,
    ReportNodeKind.TABLE_CELL: EvidenceKind.CALCULATION,
}


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _span_for_node(node: ReportNode) -> FileLineSpan:
    return FileLineSpan(
        path=node.path,
        line_start=node.line_start,
        line_end=node.line_end,
        content_sha256=_sha256(node.raw_html),
    )


def _unit(
    *,
    tenant_key: str,
    case_id: UUID,
    artifact_snapshot_id: UUID,
    span: FileLineSpan,
    normalized_content: str,
    evidence_kind: EvidenceKind,
) -> EvidenceUnit:
    return EvidenceUnit(
        tenant_key=tenant_key,
        case_id=case_id,
        evidence_unit_id=uuid4(),
        artifact_snapshot_id=artifact_snapshot_id,
        span=span,
        normalized_content=normalized_content,
        evidence_kind=evidence_kind,
        epistemic_status="observed",
        trust_level=TrustLevel.UNTRUSTED,
    )


def unitize_report(
    parsed_report: ParsedReport,
    *,
    tenant_key: str,
    case_id: UUID,
    artifact_snapshot_id: UUID,
) -> tuple[EvidenceUnit, ...]:
    """One observed evidence unit per parsed node, in document order."""
    return tuple(
        _unit(
            tenant_key=tenant_key,
            case_id=case_id,
            artifact_snapshot_id=artifact_snapshot_id,
            span=_span_for_node(node),
            normalized_content=node.raw_html,
            evidence_kind=_EVIDENCE_KIND_BY_NODE[node.node_kind],
        )
        for node in parsed_report.nodes
    )


def unitize_report_span(
    parsed_report: ParsedReport,
    span_text: str,
    *,
    tenant_key: str,
    case_id: UUID,
    artifact_snapshot_id: UUID,
    evidence_kind: EvidenceKind = EvidenceKind.CLAIM,
) -> EvidenceUnit:
    """Bind one exact source substring; the span must exist in the parsed AST."""
    node = parsed_report.find_containing(span_text)
    if node is None:
        raise ValueError("span text is not contained in the parsed artifact")
    offset = node.raw_html.index(span_text)
    start_line = node.line_start + node.raw_html[:offset].count("\n")
    end_line = start_line + span_text.count("\n")
    return _unit(
        tenant_key=tenant_key,
        case_id=case_id,
        artifact_snapshot_id=artifact_snapshot_id,
        span=FileLineSpan(
            path=node.path,
            line_start=start_line,
            line_end=max(start_line, end_line),
            content_sha256=_sha256(span_text),
        ),
        normalized_content=span_text,
        evidence_kind=evidence_kind,
    )
