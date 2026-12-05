"""ReverseEngineeringContractRevision and Case aggregate (spec §6.1/§6.2)."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Literal
from uuid import UUID

from pydantic import Field, model_validator

from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr, SHA256Hex
from app.reverse_core.base import RetentionClass, SharingLevel


class ArtifactKind(StrEnum):
    AI_REPORT = "ai_report"
    CODEX_SKILL = "codex_skill"
    GIT_REPOSITORY = "git_repository"


class BudgetTier(StrEnum):
    QUICK = "quick"
    STANDARD = "standard"
    DEEP = "deep"


class HardGateId(StrEnum):
    RG0 = "rg0"
    RG1 = "rg1"
    RG2 = "rg2"
    RG3 = "rg3"
    RG4 = "rg4"
    RG5 = "rg5"
    RG6 = "rg6"


class ScoringWeights(ContractModel):
    """Weighted quality dimensions; spec §14.3 defaults. Must be finite, >0, sum to 1."""

    capability: float = 0.35
    evidence: float = 0.30
    generalization: float = 0.20
    executability: float = 0.10
    fidelity: float = 0.05

    @model_validator(mode="after")
    def _validate_weights(self) -> ScoringWeights:
        values = (
            self.capability,
            self.evidence,
            self.generalization,
            self.executability,
            self.fidelity,
        )
        if not all(value == value and abs(value) != float("inf") for value in values):
            raise ValueError("scoring weights must be finite")
        if any(value <= 0 for value in values):
            raise ValueError("scoring weights must be positive")
        if abs(sum(values) - 1.0) > 1e-9:
            raise ValueError("scoring weights must sum to 1.0")
        return self


class ArtifactInputRef(ContractModel):
    locator: NonEmptyStr
    expected_content_sha256: SHA256Hex


class ExecutionPolicy(ContractModel):
    """M1-B boundary: static, network-denied execution only (plan B-D2/B-D4)."""

    network: Literal["deny"] = "deny"
    dynamic_execution: bool = False
    sandbox_required: bool = False


class ReverseEngineeringContractRevision(ContractModel):
    """Immutable approved contract revision; executions bind the exact revision."""

    tenant_key: NonEmptyStr
    case_id: UUID
    contract_revision: int = Field(ge=1)
    artifact_kind: ArtifactKind
    input_manifest: tuple[ArtifactInputRef, ...] = ()
    expected_output_kinds: tuple[NonEmptyStr, ...] = Field(min_length=1)
    as_is_required: bool = True
    improved_required: bool = True
    license_classification: NonEmptyStr = "private_case"
    retention_class: RetentionClass = RetentionClass.TENANT_DEFAULT
    sharing_level: SharingLevel = SharingLevel.PRIVATE
    execution_policy: ExecutionPolicy = ExecutionPolicy()
    budget_tier: BudgetTier = BudgetTier.STANDARD
    expert_approver_user_id: UUID
    weights: ScoringWeights = ScoringWeights()
    hard_gates: tuple[HardGateId, ...] = tuple(HardGateId)
    holdout_refs: tuple[NonEmptyStr, ...] = ()
    approved_at: AwareUTCDateTime

    @model_validator(mode="after")
    def _validate_hard_gates(self) -> ReverseEngineeringContractRevision:
        if len(set(self.hard_gates)) != len(self.hard_gates):
            raise ValueError("hard gates must be unique")
        missing = set(HardGateId) - set(self.hard_gates)
        if missing:
            raise ValueError(f"contract revision is missing hard gates: {sorted(missing)}")
        return self


class ReverseEngineeringCase(ContractModel):
    """Stable aggregate identity; children are immutable versioned revisions."""

    tenant_key: NonEmptyStr
    case_id: UUID
    title: NonEmptyStr
    created_at: datetime
    current_contract_revision: int = Field(ge=1)
    contract_revision_ids: tuple[UUID, ...] = Field(min_length=1)
    artifact_snapshot_ids: tuple[UUID, ...] = ()
    capability_graph_revision_ids: tuple[UUID, ...] = ()
    methodology_revision_ids: tuple[UUID, ...] = ()
    workflow_revision_ids: tuple[UUID, ...] = ()
    evaluation_run_ids: tuple[UUID, ...] = ()
    expert_lesson_ids: tuple[UUID, ...] = ()
    skill_release_ids: tuple[UUID, ...] = ()
