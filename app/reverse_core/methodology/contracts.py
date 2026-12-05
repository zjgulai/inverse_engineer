"""MethodologyRevision contract (spec §6.6)."""

from __future__ import annotations

from enum import StrEnum
from uuid import UUID

from pydantic import model_validator

from app.core.types import ContractModel, NonEmptyStr
from app.reverse_core.base import EpistemicStatus


class MethodologyStatus(StrEnum):
    CANDIDATE = "candidate"
    VERIFIED = "verified"
    PROMOTED = "promoted"
    DEPRECATED = "deprecated"


class MethodologyNodeMapping(ContractModel):
    as_is_node_id: UUID
    improved_node_id: UUID
    rationale: NonEmptyStr


class AlternativeHypothesis(ContractModel):
    hypothesis: NonEmptyStr
    epistemic_status: EpistemicStatus
    disproof_evidence_refs: tuple[UUID, ...] = ()


class MethodologyRevision(ContractModel):
    tenant_key: NonEmptyStr
    case_id: UUID
    methodology_id: UUID
    revision: int
    problem_class: NonEmptyStr
    conceptual_framework: NonEmptyStr | None = None
    primitives: tuple[NonEmptyStr, ...] = ()
    decision_rules: tuple[NonEmptyStr, ...] = ()
    stage_order: tuple[NonEmptyStr, ...] = ()
    required_evidence: tuple[NonEmptyStr, ...] = ()
    quality_criteria: tuple[NonEmptyStr, ...] = ()
    stop_conditions: tuple[NonEmptyStr, ...] = ()
    human_gates: tuple[NonEmptyStr, ...] = ()
    alternative_hypotheses: tuple[AlternativeHypothesis, ...] = ()
    counterexamples: tuple[UUID, ...] = ()
    ablation_results: tuple[UUID, ...] = ()
    known_failures: tuple[NonEmptyStr, ...] = ()
    applicability_boundary: NonEmptyStr | None = None
    unresolved_uncertainty: tuple[NonEmptyStr, ...] = ()
    node_mappings: tuple[MethodologyNodeMapping, ...] = ()
    independent_case_ids: tuple[UUID, ...] = ()
    status: MethodologyStatus = MethodologyStatus.CANDIDATE

    @model_validator(mode="after")
    def _validate_status(self) -> MethodologyRevision:
        if self.status is not MethodologyStatus.CANDIDATE and not self.independent_case_ids:
            raise ValueError(
                "methodology without independent case verification must stay candidate"
            )
        return self
