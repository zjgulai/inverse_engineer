"""Competitor Research domain policy for exact-Evidence execution."""

from __future__ import annotations

from typing import Annotated, Literal, Self, cast
from uuid import UUID

from pydantic import Field, model_validator

from app.core.types import ContractModel, NonEmptyStr
from app.evidence.contracts import Observation
from app.workers.base import BaseWorker, WorkerDraftError
from app.workers.contracts import (
    WorkerDraftClaim,
    WorkerRunContext,
    WorkerStructuredDraft,
)


class CompetitorActionObservation(Observation):
    entity: NonEmptyStr
    market: NonEmptyStr
    window: NonEmptyStr
    grain: NonEmptyStr
    platform: NonEmptyStr


class OrganizationSignal(Observation):
    entity: NonEmptyStr
    signal_type: NonEmptyStr = Field(default="job_listing")
    role_count: int = Field(ge=0)
    functional_area: NonEmptyStr
    org_scope: NonEmptyStr = Field(default="team_level")

    @model_validator(mode="after")
    def _validate_org_scope(self) -> Self:
        if self.signal_type == "job_listing" and self.org_scope not in (
            "team_level",
            "department_level",
        ):
            raise ValueError(
                "job_listing org_scope must be 'team_level' or 'department_level'; "
                f"'{self.org_scope}' implies strategy fact which job listings cannot support"
            )
        return self


class CompetitorActionSemantics(ContractModel):
    kind: Literal["action"]
    entity: NonEmptyStr
    parent_entity: NonEmptyStr | None = None
    sub_brand: NonEmptyStr | None = None
    relationship_evidence_chunk_ids: tuple[UUID, ...] = ()

    @model_validator(mode="after")
    def _validate_attribution(self) -> Self:
        attributed = self.parent_entity is not None or self.sub_brand is not None
        if attributed and (
            self.parent_entity is None
            or self.sub_brand is None
            or not self.relationship_evidence_chunk_ids
        ):
            raise ValueError(
                "parent/sub-brand action requires exact relationship evidence"
            )
        return self


class CompetitorOrganizationSemantics(ContractModel):
    kind: Literal["organization_signal"]
    signal_type: Literal["job_listing"]
    org_scope: Literal["team_level", "department_level"]
    epistemic_scope: Literal["organization_signal_only"]
    assertion_scope: Literal["organization_signal", "strategy"]


CompetitorResearchClaimSemantics = Annotated[
    CompetitorActionSemantics | CompetitorOrganizationSemantics,
    Field(discriminator="kind"),
]


class CompetitorResearchDraftClaim(WorkerDraftClaim):
    semantics: CompetitorResearchClaimSemantics


class CompetitorResearchDraft(WorkerStructuredDraft):
    proposed_claims: tuple[CompetitorResearchDraftClaim, ...] = ()
    competitor_signal_kind: Literal["action", "organization_signal"]


class CompetitorResearchWorker(BaseWorker):
    draft_type = CompetitorResearchDraft
    requires_claim_or_explicit_gap = True

    @property
    def worker_name(self) -> str:
        return "competitor_research"

    @staticmethod
    def _validate_domain_draft(
        draft: WorkerStructuredDraft,
        context: WorkerRunContext,
        prior_claim_ids: set[UUID],
    ) -> None:
        del context, prior_claim_ids
        typed = cast(CompetitorResearchDraft, draft)
        try:
            if any(
                claim.semantics.kind != typed.competitor_signal_kind
                for claim in typed.proposed_claims
            ):
                raise ValueError(
                    "Competitor Claim semantics must match the bounded competitor operation"
                )
            if any(
                claim.semantics.kind == "organization_signal"
                and claim.semantics.assertion_scope != "organization_signal"
                for claim in typed.proposed_claims
            ):
                raise ValueError("job listing is organization signal only, not strategy")
            for claim in typed.proposed_claims:
                semantics = claim.semantics
                if semantics.kind != "action":
                    continue
                relationship_ids = semantics.relationship_evidence_chunk_ids
                if len(set(relationship_ids)) != len(relationship_ids) or not set(
                    relationship_ids
                ).issubset(claim.evidence_chunk_ids):
                    raise ValueError(
                        "relationship evidence must be a unique subset of the same "
                        "Claim evidence"
                    )
        except ValueError as error:
            raise WorkerDraftError(str(error)) from None

    @staticmethod
    def _reject_parent_spend_for_sub_brand(
        parent_entity: str,
        sub_brand: str,
        has_explicit_relationship: bool,
    ) -> None:
        if not has_explicit_relationship:
            raise ValueError(
                f"parent-company ({parent_entity}) revenue/ad spend without explicit "
                f"relationship to sub-brand ({sub_brand}) cannot support sub-brand Claim"
            )

    @staticmethod
    def _classify_job_listing_signal(org_scope: str) -> str:
        if org_scope in ("team_level", "department_level"):
            return "org_signal_only"
        raise ValueError(
            f"org_scope '{org_scope}' implies strategy fact; "
            "job listing cannot support strategy claims"
        )

    @staticmethod
    def _assert_campaign_attribution(
        brand: str,
        market: str,
        time_window: str,
        has_brand: bool,
        has_market: bool,
        has_time: bool,
    ) -> None:
        if has_brand and has_market and has_time:
            return
        missing = [
            name
            for name, present in (
                ("brand", has_brand),
                ("market", has_market),
                ("time", has_time),
            )
            if not present
        ]
        raise ValueError(
            f"campaign/partnership for '{brand}' in '{market}' ({time_window}) "
            "requires direct brand + market + time attribution; "
            f"missing: {missing}"
        )
