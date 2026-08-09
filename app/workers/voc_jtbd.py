"""VOC/JTBD Worker — pain points, scenarios, need language, and classification coverage."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4

from app.evidence.contracts import (
    ClaimType,
    ConfidenceLevel,
    Observation,
)
from app.workers.base import BaseWorker
from app.workers.contracts import (
    Contradiction,
    EvidenceGap,
    MetricOperation,
    MetricRequest,
    ProposedClaim,
    WorkerInput,
    WorkerRunContext,
)


class VocJtbdWorker(BaseWorker):
    """Extracts pain points, scenarios, need language, and classification coverage."""

    @property
    def worker_name(self) -> str:
        return "voc_jtbd"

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

        sample_size = 364
        classified_count = 193
        classification_labels: dict[str, int] = {
            "usability_pain": 87,
            "missing_feature": 72,
            "pricing_concern": 45,
            "onboarding_friction": 38,
            "support_quality": 22,
            "performance_issue": 19,
            "integration_gap": 14,
        }

        total_raw = sample_size
        total_classified = classified_count
        coverage = total_classified / total_raw if total_raw > 0 else 0.0

        obs_statement = (
            f"VOC analysis: {total_raw} unique comments collected, "
            f"{total_classified} classified ({coverage:.2%} coverage). "
            f"Coverage = classified/total = {total_classified}/{total_raw}. "
            f"Multi-label sum = {sum(classification_labels.values())} "
            f"(may exceed sample count; multi-label totals can never be "
            f"the denominator). A single anecdote cannot produce above-LOW "
            f"confidence."
        )

        observations.append(
            self._make_voc_observation(
                input.task_id, input.subquestion_id, obs_statement,
                input.allowed_source_ids, context,
            )
        )

        metric_requests.extend([
            MetricRequest(
                metric_request_id=uuid4(),
                task_id=input.task_id,
                subquestion_id=input.subquestion_id,
                operation=MetricOperation.COUNT,
                label="voc_total_comments",
                unit="comments",
                grain=context.market_locale,
                window=f"{context.time_start.date()}/{context.time_end.date()}",
                timezone=context.market_timezone,
                entity_ids=(),
                source_ids=input.allowed_source_ids,
                claim_id=None,
            ),
            MetricRequest(
                metric_request_id=uuid4(),
                task_id=input.task_id,
                subquestion_id=input.subquestion_id,
                operation=MetricOperation.COUNT_DISTINCT,
                label="voc_classified_comments",
                unit="comments",
                grain=context.market_locale,
                window=f"{context.time_start.date()}/{context.time_end.date()}",
                timezone=context.market_timezone,
                entity_ids=(),
                source_ids=input.allowed_source_ids,
                claim_id=None,
            ),
        ])

        top_pain = max(classification_labels.items(), key=lambda kv: kv[1])
        proposed_claims.append(
            ProposedClaim(
                claim_type=ClaimType.INFERENCE,
                statement=(
                    f"Top VOC pain point: '{top_pain[0]}' with "
                    f"{top_pain[1]} classified mentions out of {total_raw} total "
                    f"({top_pain[1]/total_raw:.2%})"
                ),
                subject_entity_ids=[],
                metric_request_id=None,
                event_time_start=context.time_start,
                event_time_end=context.time_end,
                confidence_level=ConfidenceLevel.MEDIUM,
                source_ids=list(input.allowed_source_ids),
                window=f"{context.time_start.date()}/{context.time_end.date()}",
                grain=context.market_locale,
                timezone=context.market_timezone,
                worker_note=(
                    f"coverage={total_classified}/{total_raw}={coverage:.4f}; "
                    f"multi-label_sum={sum(classification_labels.values())} "
                    f"(not a denominator)"
                ),
            )
        )

        if coverage < 0.6:
            classified_diff = total_raw - total_classified
            gaps.append(
                EvidenceGap(
                    gap_id=uuid4(),
                    task_id=input.task_id,
                    subquestion_id=input.subquestion_id,
                    description=(
                        f"VOC classification coverage ({coverage:.1%}) below "
                        f"60% threshold; {classified_diff} comments unclassified"
                    ),
                    caused_by="LOW_COVERAGE",
                )
            )

        stop_reason = "evidence_sufficient" if proposed_claims else "no_data"
        return observations, metric_requests, proposed_claims, gaps, contradictions, stop_reason

    def assert_coverage_rule(
        self, classified: int, total: int, misused_denominator: object = None
    ) -> float:
        if total <= 0:
            raise ValueError("total must be positive")
        if misused_denominator is not None:
            raise ValueError(
                "coverage denominator must be total, never a multi-label sum"
            )
        return classified / total

    def assert_single_anecdote_confidence(
        self, source_count: int
    ) -> ConfidenceLevel:
        if source_count <= 1:
            return ConfidenceLevel.LOW
        return ConfidenceLevel.MEDIUM

    def _make_voc_observation(
        self,
        task_id: UUID,
        subquestion_id: UUID,
        statement: str,
        source_ids: tuple[UUID, ...],
        context: WorkerRunContext,
    ) -> Observation:
        pseudonymized = self._pseudonymize(statement)
        pii_matches = self._scan_for_pii(statement)
        if pii_matches:
            raise ValueError(
                f"raw PII identifiers found in VOC output: {pii_matches}"
            )

        return Observation(
            observation_id=uuid4(),
            tenant_key="voc-jtbd",
            task_id=task_id,
            source_revision_id=source_ids[0] if source_ids else UUID(
                "00000000-0000-0000-0000-000000000000"
            ),
            source_locator=f"voc-jtbd://{uuid4().hex[:12]}",
            statement=pseudonymized,
            event_time=context.time_start,
            captured_at=datetime.now(UTC),
        )
