"""As-Is capability graph construction (spec §6.5; plan B4).

Sections follow document headings; each section becomes a capability node
carrying its content as observed evidence. Defect bindings (span-exact
methodological defects from the benchmark fixture layer) attach failure
modes and evidence to the owning sections; a defect evidenced across two
or more sections yields conflicts_with edges between them. Heading levels
drive governs edges from parent to child sections.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from uuid import UUID, uuid4

from pydantic import Field

from app.core.types import ContractModel, NonEmptyStr
from app.reverse_adapters.report.report_ast import ParsedReport, ReportNode
from app.reverse_core.capability.contracts import (
    CapabilityEdge,
    CapabilityEdgeType,
    CapabilityGraphRevision,
    CapabilityImpact,
    CapabilityNode,
    CapabilityStatus,
    EvidenceReference,
    GraphLineage,
)
from app.reverse_core.evidence.contracts import EvidenceKind, EvidenceUnit
from app.reverse_core.evidence.unitize import unitize_report, unitize_report_span


class DefectBinding(ContractModel):
    """One span-exact methodological defect; spans must exist in the artifact."""

    defect_id: UUID
    description: NonEmptyStr
    span_texts: tuple[NonEmptyStr, ...] = Field(min_length=1)


@dataclass
class GraphBuildResult:
    graph: CapabilityGraphRevision
    evidence_units: tuple[EvidenceUnit, ...]
    defect_sections: dict[UUID, tuple[UUID, ...]]
    defect_evidence_units: tuple[EvidenceUnit, ...]


@dataclass
class _Section:
    heading: ReportNode | None
    node_id: UUID
    content_nodes: list[ReportNode]
    failure_modes: list[str]
    defect_evidence: list[EvidenceUnit]
    level: int

    @property
    def title(self) -> str:
        if self.heading is not None:
            return self.heading.text.strip() or f"heading-{self.heading.node_ordinal}"
        return "document-preamble"


_HEADING_LEVEL = re.compile(r"^h([1-6])$")


def _heading_level(node: ReportNode) -> int | None:
    if node.node_kind.value != "heading":
        return None
    match = _HEADING_LEVEL.match(node.tag)
    return int(match.group(1)) if match else None


def build_as_is_graph(
    parsed_report: ParsedReport,
    *,
    tenant_key: str,
    case_id: UUID,
    artifact_snapshot_id: UUID,
    defect_bindings: tuple[DefectBinding, ...],
) -> GraphBuildResult:
    sections: list[_Section] = []
    current: _Section | None = None
    for node in parsed_report.nodes:
        level = _heading_level(node)
        if level is not None:
            current = _Section(
                heading=node,
                node_id=uuid4(),
                content_nodes=[node],
                failure_modes=[],
                defect_evidence=[],
                level=level,
            )
            sections.append(current)
            continue
        if current is None:
            current = _Section(
                heading=None,
                node_id=uuid4(),
                content_nodes=[],
                failure_modes=[],
                defect_evidence=[],
                level=0,
            )
            sections.append(current)
        current.content_nodes.append(node)

    node_units = unitize_report(
        parsed_report,
        tenant_key=tenant_key,
        case_id=case_id,
        artifact_snapshot_id=artifact_snapshot_id,
    )
    unit_by_ordinal = {unit_index: unit for unit_index, unit in enumerate(node_units)}

    edges: list[CapabilityEdge] = []
    node_section: dict[int, int] = {}
    for index, section in enumerate(sections):
        for node in section.content_nodes:
            node_section[node.node_ordinal] = index

    defect_evidence_units: list[EvidenceUnit] = []
    defect_sections: dict[UUID, tuple[UUID, ...]] = {}
    section_failures: dict[int, list[str]] = {index: [] for index in range(len(sections))}
    section_defect_evidence: dict[int, list[EvidenceUnit]] = {
        index: [] for index in range(len(sections))
    }
    for binding in defect_bindings:
        bound_sections: list[UUID] = []
        for span_text in binding.span_texts:
            unit = unitize_report_span(
                parsed_report,
                span_text,
                tenant_key=tenant_key,
                case_id=case_id,
                artifact_snapshot_id=artifact_snapshot_id,
                evidence_kind=EvidenceKind.CLAIM,
            )
            defect_evidence_units.append(unit)
            containing = parsed_report.find_containing(span_text)
            if containing is None or containing.node_ordinal not in node_section:
                continue
            section_index = node_section[containing.node_ordinal]
            section_failures[section_index].append(binding.description)
            section_defect_evidence[section_index].append(unit)
            section_id = sections[section_index].node_id
            if section_id not in bound_sections:
                bound_sections.append(section_id)
        defect_sections[binding.defect_id] = tuple(bound_sections)
        for source_index, source_id in enumerate(bound_sections):
            for target_id in bound_sections[source_index + 1 :]:
                edges.append(
                    CapabilityEdge(
                        tenant_key=tenant_key,
                        case_id=case_id,
                        source_node_id=source_id,
                        target_node_id=target_id,
                        edge_type=CapabilityEdgeType.CONFLICTS_WITH,
                    )
                )

    section_nodes: dict[int, CapabilityNode] = {}
    for index, section in enumerate(sections):
        content_units = tuple(
            unit_by_ordinal[node.node_ordinal]
            for node in section.content_nodes
            if node.node_ordinal in unit_by_ordinal
        )
        defect_units = tuple(section_defect_evidence.get(index, ()))
        failures = tuple(section_failures.get(index, ()))
        evidence_refs = tuple(
            EvidenceReference(
                evidence_unit_id=unit.evidence_unit_id, epistemic_status="observed"
            )
            for unit in content_units + defect_units
        )
        section_nodes[index] = CapabilityNode(
            tenant_key=tenant_key,
            case_id=case_id,
            node_id=section.node_id,
            name=section.title,
            purpose=f"As-Is 分析能力：{section.title}",
            capability_class="analysis",
            inputs=(),
            outputs=(),
            preconditions=(),
            postconditions=(),
            invariants=(),
            side_effects=(),
            failure_modes=failures,
            dependencies=(),
            extension_points=(),
            evidence_refs=evidence_refs,
            confidence=1.0,
            applicability_scope=parsed_report.path,
            impact=CapabilityImpact.HIGH if defect_units else CapabilityImpact.NORMAL,
            status=CapabilityStatus.OBSERVED,
        )

    last_heading_by_level: dict[int, UUID] = {}
    for section in sections:
        if section.level == 0:
            continue
        parent_id = next(
            (
                last_heading_by_level[level]
                for level in sorted(last_heading_by_level, reverse=True)
                if level < section.level
            ),
            None,
        )
        if parent_id is not None:
            edges.append(
                CapabilityEdge(
                    tenant_key=tenant_key,
                    case_id=case_id,
                    source_node_id=parent_id,
                    target_node_id=section.node_id,
                    edge_type=CapabilityEdgeType.GOVERNS,
                )
            )
        last_heading_by_level[section.level] = section.node_id

    graph = CapabilityGraphRevision(
        tenant_key=tenant_key,
        case_id=case_id,
        revision=1,
        lineage_kind=GraphLineage.AS_IS,
        nodes=tuple(section_nodes[index] for index in range(len(sections))),
        edges=tuple(edges),
    )
    return GraphBuildResult(
        graph=graph,
        evidence_units=node_units + tuple(defect_evidence_units),
        defect_sections=defect_sections,
        defect_evidence_units=tuple(defect_evidence_units),
    )
