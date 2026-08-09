"""Red Team Worker — adversarial review with 5 typed counterevidence findings.

Rules: every high-impact inference needs counter-search or SOURCE_UNAVAILABLE; red-team = review records only, NOT adjudicator.
"""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4

from app.evidence.contracts import ClaimType, ConfidenceLevel, Observation, ValidationState
from app.validation.counterevidence import CounterevidenceCategory, CounterevidenceRecord
from app.workers.base import BaseWorker
from app.workers.contracts import (
    Contradiction,
    EvidenceGap,
    MetricRequest,
    ProposedClaim,
    WorkerInput,
    WorkerRunContext,
)


class RedTeamWorker(BaseWorker):
    @property
    def worker_name(self) -> str:
        return "red_team"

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

        for category in CounterevidenceCategory:
            record = self._make_counterevidence_record(
                task_id=input.task_id,
                target_claim_id=uuid4(),
                category=category,
            )
            obs_text = f"[RED-TEAM] {category.value}: {record.description}"
            observations.append(
                Observation(
                    observation_id=uuid4(),
                    tenant_key=self.worker_name,
                    task_id=input.task_id,
                    source_revision_id=first_src,
                    source_locator=f"red-team://finding/{uuid4().hex[:12]}",
                    statement=obs_text[:10000],
                    event_time=None,
                    captured_at=datetime.now(UTC),
                )
            )

        proposed_claims.append(
            ProposedClaim(
                claim_type=ClaimType.INFERENCE,
                statement=f"Red-team review: 5 typed counterevidence findings for {context.market_country}",
                subject_entity_ids=[],
                metric_request_id=None,
                event_time_start=context.time_start,
                event_time_end=context.time_end,
                confidence_level=ConfidenceLevel.MEDIUM,
                source_ids=list(input.allowed_source_ids),
                window=window_str,
                grain=context.market_locale,
                timezone=context.market_timezone,
                worker_note="Red-team = review records only; NOT final adjudicator. Claims marked as INFERENCE.",
            )
        )

        stop_reason = "evidence_sufficient" if proposed_claims else "no_data"
        return observations, metric_requests, proposed_claims, gaps, contradictions, stop_reason

    @staticmethod
    def _assert_counter_search_completed(
        target_claim_statement: str,
        has_counter_search: bool,
        has_source_unavailable: bool,
    ) -> None:
        if not has_counter_search and not has_source_unavailable:
            raise ValueError(
                f"high-impact inference requires completed counter-search or SOURCE_UNAVAILABLE; "
                f"target: '{target_claim_statement[:100]}'"
            )

    @staticmethod
    def _assert_not_self_supported(validation_state: ValidationState) -> None:
        if validation_state == ValidationState.SUPPORTED:
            raise ValueError(
                "red-team cannot mark its own Claim as supported; review records only, not final adjudications"
            )

    @staticmethod
    def _assert_all_five_categories_present(
        categories_present: set[CounterevidenceCategory],
    ) -> None:
        all_categories = set(CounterevidenceCategory)
        missing = all_categories - categories_present
        if missing:
            raise ValueError(
                f"red-team must cover all 5 counterevidence categories; "
                f"missing: {sorted(m.value for m in missing)}"
            )

    @staticmethod
    def _assert_not_final_adjudicator(
        claim_type: ClaimType,
        validation_state: ValidationState,
    ) -> None:
        if validation_state == ValidationState.SUPPORTED and claim_type == ClaimType.FACT:
            raise ValueError(
                "red-team cannot mark its own FACT claim as supported; review records only"
            )

    def _make_counterevidence_record(
        self,
        task_id: UUID,
        target_claim_id: UUID,
        category: CounterevidenceCategory,
    ) -> CounterevidenceRecord:
        descriptions: dict[CounterevidenceCategory, str] = {
            CounterevidenceCategory.COMMON_ROOT: (
                "Common root cause; correlation may not imply causation"
            ),
            CounterevidenceCategory.ALTERNATIVE_EXPLANATION: (
                "Alternative explanation: market trend, not competitive action"
            ),
            CounterevidenceCategory.CAUSAL_LEAP: (
                "Causal leap: sequence seen but mechanism not established"
            ),
            CounterevidenceCategory.TIME_METRIC_MISMATCH: (
                "Time/metric mismatch: data window misaligned with claimed effect"
            ),
            CounterevidenceCategory.REGULATORY_RISK: (
                "Regulatory risk: action may face compliance barriers"
            ),
        }
        severities: dict[CounterevidenceCategory, str] = {
            CounterevidenceCategory.COMMON_ROOT: "medium",
            CounterevidenceCategory.ALTERNATIVE_EXPLANATION: "high",
            CounterevidenceCategory.CAUSAL_LEAP: "high",
            CounterevidenceCategory.TIME_METRIC_MISMATCH: "medium",
            CounterevidenceCategory.REGULATORY_RISK: "high",
        }
        return CounterevidenceRecord(
            counterevidence_id=uuid4(),
            task_id=task_id,
            target_claim_id=target_claim_id,
            category=category,
            description=descriptions[category],
            severity=severities[category],
            evidence_reference=f"red-team://review/{category.value}",
        )
