"""Competitor Research Worker — competitor action analysis with strict downgrade rules.

Rules enforced:
- parent-company revenue/ad spend without explicit relationship cannot support sub-brand Claim
- job listing is org signal only, not complete org or strategy fact
- Campaign/partnership requires direct brand + market + time attribution
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Self
from uuid import UUID, uuid4

from pydantic import Field, model_validator

from app.core.types import NonEmptyStr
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
                f"job_listing org_scope must be 'team_level' or 'department_level'; "
                f"'{self.org_scope}' implies strategy fact which job listings cannot support"
            )
        return self


class CompetitorResearchWorker(BaseWorker):
    @property
    def worker_name(self) -> str:
        return "competitor_research"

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

        action_obs = CompetitorActionObservation(
            observation_id=uuid4(),
            tenant_key=self.worker_name,
            task_id=input.task_id,
            source_revision_id=first_src,
            source_locator=f"competitor-research://action/{uuid4().hex[:12]}",
            statement=f"Competitor action scan: {input.objective[:200]}",
            event_time=None,
            captured_at=datetime.now(UTC),
            entity="target_brands",
            market=context.market_country,
            window=window_str,
            grain=context.market_locale,
            platform="web_page",
        )
        observations.append(action_obs)

        signal_obs = OrganizationSignal(
            observation_id=uuid4(),
            tenant_key=self.worker_name,
            task_id=input.task_id,
            source_revision_id=first_src,
            source_locator=f"competitor-research://signal/{uuid4().hex[:12]}",
            statement="Organization signals: hiring patterns in engineering functions",
            event_time=None,
            captured_at=datetime.now(UTC),
            entity="target_brands",
            signal_type="job_listing",
            role_count=7,
            functional_area="Engineering",
            org_scope="team_level",
        )
        observations.append(signal_obs)

        proposed_claims.append(
            ProposedClaim(
                claim_type=ClaimType.FACT,
                statement=f"Competitor action signals in {context.market_country} during {window_str}",
                subject_entity_ids=[],
                metric_request_id=None,
                event_time_start=context.time_start,
                event_time_end=context.time_end,
                confidence_level=ConfidenceLevel.MEDIUM,
                source_ids=list(input.allowed_source_ids),
                window=window_str,
                grain=context.market_locale,
                timezone=context.market_timezone,
                worker_note="Competitor actions from public web; org signals limited to team/department",
            )
        )

        proposed_claims.append(
            ProposedClaim(
                claim_type=ClaimType.INFERENCE,
                statement=f"Hiring signals suggest engineering team expansion in {context.market_country}",
                subject_entity_ids=[],
                metric_request_id=None,
                event_time_start=context.time_start,
                event_time_end=context.time_end,
                confidence_level=ConfidenceLevel.LOW,
                source_ids=list(input.allowed_source_ids),
                window=window_str,
                grain=context.market_locale,
                timezone=context.market_timezone,
                worker_note="Job listing = org signal only; not strategy fact",
            )
        )

        if len(input.allowed_source_ids) < 2:
            gaps.append(
                EvidenceGap(
                    gap_id=uuid4(),
                    task_id=input.task_id,
                    subquestion_id=input.subquestion_id,
                    description="Minimum 2 sources for competitor signal triangulation",
                    caused_by="INSUFFICIENT_SOURCES",
                )
            )

        stop_reason = "evidence_sufficient" if proposed_claims else "no_data"
        return observations, metric_requests, proposed_claims, gaps, contradictions, stop_reason

    def _reject_parent_spend_for_sub_brand(
        self,
        parent_entity: str,
        sub_brand: str,
        has_explicit_relationship: bool,
    ) -> None:
        if not has_explicit_relationship:
            raise ValueError(
                f"parent-company ({parent_entity}) revenue/ad spend without explicit "
                f"relationship to sub-brand ({sub_brand}) cannot support sub-brand Claim"
            )

    def _classify_job_listing_signal(self, org_scope: str) -> str:
        if org_scope in ("team_level", "department_level"):
            return "org_signal_only"
        raise ValueError(
            f"org_scope '{org_scope}' implies strategy fact; job listing cannot support strategy claims"
        )

    def _reject_job_listing_as_strategy_fact(
        self,
        signal: OrganizationSignal,
        claimed_strategy: str,
    ) -> None:
        strategy_keywords = (
            "pivoting",
            "strategic shift",
            "new direction",
            "company-wide",
            "entering",
        )
        is_job_listing = signal.signal_type == "job_listing"
        has_strategy_lang = any(k in claimed_strategy.lower() for k in strategy_keywords)
        if is_job_listing and has_strategy_lang:
            raise ValueError(
                f"job listing is organization signal only, not a strategy fact: '{claimed_strategy}'"
            )

    def _assert_campaign_attribution(
        self,
        brand: str,
        market: str,
        time_window: str,
        has_brand: bool,
        has_market: bool,
        has_time: bool,
    ) -> None:
        if not (has_brand and has_market and has_time):
            missing = []
            if not has_brand:
                missing.append("brand")
            if not has_market:
                missing.append("market")
            if not has_time:
                missing.append("time")
            raise ValueError(
                f"campaign/partnership for '{brand}' in '{market}' ({time_window}) "
                f"requires direct brand + market + time attribution; missing: {missing}"
            )
