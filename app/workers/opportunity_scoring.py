"""Opportunity Scoring domain policy bound to exact prior Claims."""

from __future__ import annotations

from decimal import Decimal
from typing import cast
from uuid import UUID

from pydantic import Field, model_validator

from app.core.types import ContractModel, NonEmptyStr
from app.evidence.contracts import ClaimType, ConfidenceLevel
from app.workers.base import BaseWorker, WorkerDraftError
from app.workers.contracts import (
    WorkerRunContext,
    WorkerStructuredDraft,
)

_REQUIRED_DIMENSIONS: frozenset[str] = frozenset(
    {"demand", "whitespace", "feasibility", "evidence_quality", "risk"}
)


class OpportunityDimension(ContractModel):
    dimension: NonEmptyStr
    weight: Decimal = Field(ge=0, le=1, max_digits=5, decimal_places=4)
    score: Decimal = Field(ge=0, le=1, max_digits=5, decimal_places=4)
    cited_claim_id: UUID
    rationale: NonEmptyStr


class OpportunityScoringDraft(WorkerStructuredDraft):
    opportunity_dimensions: tuple[OpportunityDimension, ...]

    @model_validator(mode="after")
    def _validate_dimensions(self) -> OpportunityScoringDraft:
        OpportunityScoringWorker._validate_weights_sum_exactly_one(
            list(self.opportunity_dimensions)
        )
        OpportunityScoringWorker._validate_all_required_dimensions(
            list(self.opportunity_dimensions)
        )
        if len({item.dimension for item in self.opportunity_dimensions}) != len(
            self.opportunity_dimensions
        ):
            raise ValueError("opportunity dimensions must be unique")
        return self


class OpportunityScoringWorker(BaseWorker):
    draft_type = OpportunityScoringDraft

    @property
    def worker_name(self) -> str:
        return "opportunity_scoring"

    @staticmethod
    def _validate_domain_draft(
        draft: WorkerStructuredDraft,
        context: WorkerRunContext,
        prior_claim_ids: set[UUID],
    ) -> None:
        del context
        typed = cast(OpportunityScoringDraft, draft)
        referenced = {
            claim_id
            for claim in typed.proposed_claims
            for claim_id in claim.referenced_prior_claim_ids
        }
        if referenced != prior_claim_ids:
            raise WorkerDraftError("Opportunity draft must cite every exact prior Claim")
        if {
            dimension.cited_claim_id for dimension in typed.opportunity_dimensions
        } - prior_claim_ids:
            raise WorkerDraftError("Opportunity dimension cites an unknown prior Claim")
        claim_types = {claim.claim_type for claim in typed.proposed_claims}
        if ClaimType.FACT in claim_types or ClaimType.RECOMMENDATION not in claim_types:
            raise WorkerDraftError(
                "Opportunity output must be recommendation/inference, never fact"
            )

    @staticmethod
    def _validate_weights_sum_exactly_one(
        dimensions: list[OpportunityDimension],
    ) -> None:
        total = sum(dimension.weight for dimension in dimensions)
        if total != Decimal("1"):
            raise ValueError(
                f"decimal weights must sum exactly to 1; received {total}. "
                f"Individual weights: {[str(item.weight) for item in dimensions]}"
            )

    @staticmethod
    def _validate_all_required_dimensions(
        dimensions: list[OpportunityDimension],
    ) -> None:
        missing = _REQUIRED_DIMENSIONS - {item.dimension for item in dimensions}
        if missing:
            raise ValueError(
                f"missing required dimensions: {sorted(missing)}. "
                f"Required: {sorted(_REQUIRED_DIMENSIONS)}"
            )

    @staticmethod
    def _confidence_from_evidence_quality(
        dimensions: list[OpportunityDimension],
    ) -> ConfidenceLevel:
        for dimension in dimensions:
            if dimension.dimension == "evidence_quality":
                if dimension.score >= Decimal("0.8"):
                    return ConfidenceLevel.HIGH
                if dimension.score >= Decimal("0.5"):
                    return ConfidenceLevel.MEDIUM
                return ConfidenceLevel.LOW
        return ConfidenceLevel.MEDIUM

    @staticmethod
    def _reject_score_as_fact(claim_type: ClaimType) -> None:
        if claim_type == ClaimType.FACT:
            raise ValueError(
                "opportunity score is an inference/recommendation, never a fact; "
                f"received claim_type={claim_type.value}"
            )

    @staticmethod
    def _reject_missing_dimension(dimensions: list[OpportunityDimension]) -> None:
        OpportunityScoringWorker._validate_all_required_dimensions(dimensions)

    @staticmethod
    def _reject_uncited_dimension(dimensions: list[OpportunityDimension]) -> None:
        if any(dimension.cited_claim_id is None for dimension in dimensions):
            raise ValueError("every Opportunity dimension must cite a prior Claim")

    @staticmethod
    def _reject_weights_not_sum_one(dimensions: list[OpportunityDimension]) -> None:
        OpportunityScoringWorker._validate_weights_sum_exactly_one(dimensions)
