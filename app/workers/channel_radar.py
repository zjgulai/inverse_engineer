"""Channel Radar domain policy for exact-Evidence structured execution."""

from __future__ import annotations

from typing import Annotated, Literal, Self, cast
from uuid import UUID

from pydantic import Field, model_validator

from app.core.types import ContractModel, NonEmptyStr
from app.workers.base import BaseWorker, WorkerDraftError
from app.workers.contracts import (
    MetricOperation,
    MetricRequest,
    WorkerDraftClaim,
    WorkerRunContext,
    WorkerStructuredDraft,
)


class ChannelTrendSemantics(ContractModel):
    kind: Literal["trend"]
    period_count: int = Field(ge=3, le=1_000)


class ChannelReachSemantics(ContractModel):
    kind: Literal["reach"]
    reach_basis: Literal["direct_reach", "potential_audience"]
    aggregation: Literal["direct_measure", "sum_follower_counts"]

    @model_validator(mode="after")
    def _validate_reach_operation(self) -> Self:
        if (
            self.aggregation == "sum_follower_counts"
            and self.reach_basis != "potential_audience"
        ):
            raise ValueError("sum_follower_counts is potential audience, never reach")
        return self


class ChannelSignalSemantics(ContractModel):
    kind: Literal["rhythm", "anomaly", "time_window"]
    window: NonEmptyStr


ChannelRadarClaimSemantics = Annotated[
    ChannelTrendSemantics | ChannelReachSemantics | ChannelSignalSemantics,
    Field(discriminator="kind"),
]


class ChannelRadarDraftClaim(WorkerDraftClaim):
    semantics: ChannelRadarClaimSemantics


class ChannelRadarDraft(WorkerStructuredDraft):
    proposed_claims: tuple[ChannelRadarDraftClaim, ...] = ()
    channel_signal_kind: Literal[
        "channel_change",
        "trend",
        "reach",
        "rhythm",
        "anomaly",
        "time_window",
    ]


class ChannelRadarWorker(BaseWorker):
    draft_type = ChannelRadarDraft
    requires_claim_or_explicit_gap = True

    @property
    def worker_name(self) -> str:
        return "channel_radar"

    @staticmethod
    def _validate_domain_draft(
        draft: WorkerStructuredDraft,
        context: WorkerRunContext,
        prior_claim_ids: set[UUID],
    ) -> None:
        del context, prior_claim_ids
        typed = cast(ChannelRadarDraft, draft)
        expected_semantics_kind = (
            "trend"
            if typed.channel_signal_kind == "channel_change"
            else typed.channel_signal_kind
        )
        if any(
            claim.semantics.kind != expected_semantics_kind
            for claim in typed.proposed_claims
        ):
            raise WorkerDraftError(
                "Channel Claim semantics must match the bounded channel operation"
            )

    @staticmethod
    def _reject_trend_from_two_periods(num_periods: int) -> None:
        if num_periods < 3:
            raise ValueError(
                f"trend requires at least 3 periods; received {num_periods}. "
                "Two periods cannot establish a trend."
            )

    @staticmethod
    def _reject_mean_without_median_or_topk(
        metric_requests: list[MetricRequest],
    ) -> None:
        operations = {request.operation for request in metric_requests}
        if MetricOperation.MEAN in operations and not operations.intersection(
            {MetricOperation.MEDIAN, MetricOperation.TOP_K_SHARE}
        ):
            raise ValueError(
                "mean without median or top-k share cannot support a performance trend claim"
            )
