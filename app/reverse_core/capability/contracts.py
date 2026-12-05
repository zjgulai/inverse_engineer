"""Capability graph contracts (spec §6.5)."""

from __future__ import annotations

from enum import StrEnum
from uuid import UUID

from pydantic import Field, model_validator

from app.core.types import ContractModel, NonEmptyStr
from app.reverse_core.base import EpistemicStatus


class CapabilityStatus(StrEnum):
    OBSERVED = "observed"
    INFERRED = "inferred"
    VALIDATED = "validated"
    DEPRECATED = "deprecated"


class CapabilityImpact(StrEnum):
    NORMAL = "normal"
    HIGH = "high"


class EvidenceReference(ContractModel):
    evidence_unit_id: UUID
    epistemic_status: EpistemicStatus


class CapabilityNode(ContractModel):
    node_id: UUID
    tenant_key: NonEmptyStr
    case_id: UUID
    name: NonEmptyStr
    purpose: NonEmptyStr
    capability_class: NonEmptyStr
    inputs: tuple[NonEmptyStr, ...] = ()
    outputs: tuple[NonEmptyStr, ...] = ()
    preconditions: tuple[NonEmptyStr, ...] = ()
    postconditions: tuple[NonEmptyStr, ...] = ()
    invariants: tuple[NonEmptyStr, ...] = ()
    side_effects: tuple[NonEmptyStr, ...] = ()
    failure_modes: tuple[NonEmptyStr, ...] = ()
    dependencies: tuple[NonEmptyStr, ...] = ()
    extension_points: tuple[NonEmptyStr, ...] = ()
    evidence_refs: tuple[EvidenceReference, ...] = ()
    confidence: float = Field(ge=0.0, le=1.0)
    applicability_scope: NonEmptyStr
    impact: CapabilityImpact
    status: CapabilityStatus

    @model_validator(mode="after")
    def _validate_provenance(self) -> CapabilityNode:
        if self.status == CapabilityStatus.VALIDATED and not any(
            ref.epistemic_status is EpistemicStatus.OBSERVED for ref in self.evidence_refs
        ):
            raise ValueError(
                "validated capability requires at least one observed evidence reference"
            )
        if self.impact == CapabilityImpact.HIGH and not self.evidence_refs:
            raise ValueError("high-impact capability requires exact evidence references")
        return self


class CapabilityEdgeType(StrEnum):
    REQUIRES = "requires"
    PRODUCES = "produces"
    VALIDATES = "validates"
    GOVERNS = "governs"
    CONFLICTS_WITH = "conflicts_with"
    ALTERNATIVE_TO = "alternative_to"
    IMPLEMENTS = "implements"
    DERIVED_FROM = "derived_from"


class CapabilityEdge(ContractModel):
    tenant_key: NonEmptyStr
    case_id: UUID
    source_node_id: UUID
    target_node_id: UUID
    edge_type: CapabilityEdgeType


class GraphLineage(StrEnum):
    AS_IS = "as_is"
    IMPROVED = "improved"


class CapabilityGraphRevision(ContractModel):
    tenant_key: NonEmptyStr
    case_id: UUID
    revision: int = Field(ge=1)
    lineage_kind: GraphLineage
    nodes: tuple[CapabilityNode, ...] = ()
    edges: tuple[CapabilityEdge, ...] = ()

    @model_validator(mode="after")
    def _validate_edges(self) -> CapabilityGraphRevision:
        node_ids = {node.node_id for node in self.nodes}
        if len(node_ids) != len(self.nodes):
            raise ValueError("capability node ids must be unique")
        for edge in self.edges:
            if edge.source_node_id not in node_ids or edge.target_node_id not in node_ids:
                raise ValueError("capability edge references an unknown node")
        return self
