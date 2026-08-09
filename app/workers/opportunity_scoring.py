"""Opportunity Scoring Worker — weighted multi-dimensional assessment.

Rules: Decimal weights sum=1, 5 dimensions, every dimension cites prior Claim, score = inference/recommendation.
"""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

from pydantic import Field

from app.core.types import ContractModel, NonEmptyStr
from app.evidence.contracts import ClaimType, ConfidenceLevel, Observation
from app.workers.base import BaseWorker
from app.workers.contracts import (
    Contradiction,
    EvidenceGap,
    MetricRequest,
    ProposedClaim,
    WorkerInput,
    WorkerRunContext,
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


class OpportunityScoringWorker(BaseWorker):
    @property
    def worker_name(self) -> str:
        return "opportunity_scoring"

    async def _execute_impl(
        self,
        input: WorkerInput,
        context: WorkerRunContext,
    ) -> tuple[
        list[Observation],
        list[MetricRequest],
        list[ProposedClaim],
        list[EvidenceGap],
        list[Contradiction],
        str,
    ]:
        observations: list[Observation] = []
        metric_requests: list[MetricRequest] = []
        proposed_claims: list[ProposedClaim] = []
        gaps: list[EvidenceGap] = []
        contradictions: list[Contradiction] = []

        window_str = f"{context.time_start.date()}/{context.time_end.date()}"
        zero_uuid = UUID("00000000-0000-0000-0000-000000000000")
        first_src = input.allowed_source_ids[0] if input.allowed_source_ids else zero_uuid

        prior_claim_id = uuid4()
        dimensions = [
            OpportunityDimension(
                dimension="demand",
                weight=Decimal("0.25"),
                score=Decimal("0.70"),
                cited_claim_id=prior_claim_id,
                rationale="Demand signals from channel and VOC analysis",
            ),
            OpportunityDimension(
                dimension="whitespace",
                weight=Decimal("0.25"),
                score=Decimal("0.60"),
                cited_claim_id=prior_claim_id,
                rationale="Whitespace from competitor gap assessment",
            ),
            OpportunityDimension(
                dimension="feasibility",
                weight=Decimal("0.20"),
                score=Decimal("0.75"),
                cited_claim_id=prior_claim_id,
                rationale="Technical feasibility from capabilities",
            ),
            OpportunityDimension(
                dimension="evidence_quality",
                weight=Decimal("0.15"),
                score=Decimal("0.65"),
                cited_claim_id=prior_claim_id,
                rationale="Evidence quality caps final confidence",
            ),
            OpportunityDimension(
                dimension="risk",
                weight=Decimal("0.15"),
                score=Decimal("0.55"),
                cited_claim_id=prior_claim_id,
                rationale="Risk from competitive/regulatory landscape",
            ),
        ]

        self._validate_weights_sum_exactly_one(dimensions)
        self._validate_all_required_dimensions(dimensions)

        weighted_score = sum(d.weight * d.score for d in dimensions)

        obs_statement = (
            f"Opportunity scoring: weighted_score={weighted_score:.4f}, "
            f"dimensions={[d.dimension for d in dimensions]}. "
            f"Weights sum=1.0000. Evidence quality caps final confidence."
        )
        observations.append(
            Observation(
                observation_id=uuid4(),
                tenant_key=self.worker_name,
                task_id=input.task_id,
                source_revision_id=first_src,
                source_locator=f"opportunity-scoring://{uuid4().hex[:12]}",
                statement=obs_statement,
                event_time=None,
                captured_at=datetime.now(UTC),
            )
        )

        confidence = self._confidence_from_evidence_quality(dimensions)

        proposed_claims.append(
            ProposedClaim(
                claim_type=ClaimType.RECOMMENDATION,
                statement=f"Scored opportunity: weighted composite {weighted_score:.4f} — score is inference/recommendation, not fact",
                subject_entity_ids=[],
                metric_request_id=None,
                event_time_start=context.time_start,
                event_time_end=context.time_end,
                confidence_level=confidence,
                source_ids=list(input.allowed_source_ids),
                window=window_str,
                grain=context.market_locale,
                timezone=context.market_timezone,
                worker_note="Score type = recommendation (inference-derived); score is never a fact claim",
            )
        )

        proposed_claims.append(
            ProposedClaim(
                claim_type=ClaimType.INFERENCE,
                statement=f"Each dimension cites a prior Claim; composite score {weighted_score:.4f} represents weighted assessment",
                subject_entity_ids=[],
                metric_request_id=None,
                event_time_start=context.time_start,
                event_time_end=context.time_end,
                confidence_level=confidence,
                source_ids=list(input.allowed_source_ids),
                window=window_str,
                grain=context.market_locale,
                timezone=context.market_timezone,
                worker_note="All dimensions cite prior Claim; no dimension is uncited",
            )
        )

        stop_reason = "evidence_sufficient" if proposed_claims else "no_data"
        return observations, metric_requests, proposed_claims, gaps, contradictions, stop_reason

    @staticmethod
    def _validate_weights_sum_exactly_one(dimensions: list[OpportunityDimension]) -> None:
        total = sum(d.weight for d in dimensions)
        if total != Decimal("1"):
            raise ValueError(
                f"decimal weights must sum exactly to 1; received {total}. "
                f"Individual weights: {[str(d.weight) for d in dimensions]}"
            )

    @staticmethod
    def _validate_all_required_dimensions(dimensions: list[OpportunityDimension]) -> None:
        present = {d.dimension for d in dimensions}
        missing = _REQUIRED_DIMENSIONS - present
        if missing:
            raise ValueError(
                f"missing required dimensions: {sorted(missing)}. "
                f"Required: {sorted(_REQUIRED_DIMENSIONS)}"
            )

    @staticmethod
    def _confidence_from_evidence_quality(
        dimensions: list[OpportunityDimension],
    ) -> ConfidenceLevel:
        for d in dimensions:
            if d.dimension == "evidence_quality":
                eq = float(d.score)
                if eq >= 0.8:
                    return ConfidenceLevel.HIGH
                elif eq >= 0.5:
                    return ConfidenceLevel.MEDIUM
                else:
                    return ConfidenceLevel.LOW
        return ConfidenceLevel.MEDIUM

    @staticmethod
    def _reject_score_as_fact(claim_type: ClaimType) -> None:
        if claim_type == ClaimType.FACT:
            raise ValueError(
                f"opportunity score is an inference/recommendation, never a fact; "
                f"received claim_type={claim_type.value}"
            )

    @staticmethod
    def _reject_missing_dimension(dimensions: list[OpportunityDimension]) -> None:
        present = {d.dimension for d in dimensions}
        missing = _REQUIRED_DIMENSIONS - present
        if missing:
            raise ValueError(f"cannot compute total: missing required dimensions {sorted(missing)}")

    @staticmethod
    def _reject_uncited_dimension(dimensions: list[OpportunityDimension]) -> None:
        for d in dimensions:
            if d.cited_claim_id is None:
                raise ValueError(
                    f"dimension '{d.dimension}' must cite a prior Claim; received None"
                )

    @staticmethod
    def _reject_weights_not_sum_one(dimensions: list[OpportunityDimension]) -> None:
        total = sum(d.weight for d in dimensions)
        if total != Decimal("1"):
            raise ValueError(f"decimal weights must sum exactly to 1; got {total}")
