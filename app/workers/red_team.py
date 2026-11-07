"""Red Team domain policy bound to exact high-impact prior Claims."""

from __future__ import annotations

from collections.abc import Set
from typing import Literal, cast
from uuid import UUID

from pydantic import model_validator

from app.evidence.contracts import (
    ClaimType,
    CounterevidenceCategory,
    ValidationState,
)
from app.workers.base import BaseWorker
from app.workers.contracts import (
    CounterreviewAttestation,
    WorkerRunContext,
    WorkerStructuredDraft,
)
from app.workers.projector import WorkerDraftError, _derived_id

_COUNTEREVIDENCE_CATEGORIES = frozenset(
    {
        "common_root",
        "alternative_explanation",
        "causal_leap",
        "time_metric_mismatch",
        "regulatory_risk",
    }
)


def _assert_all_five_categories_present(categories_present: Set[object]) -> None:
    present = {
        value
        for item in categories_present
        if isinstance((value := getattr(item, "value", None)), str)
    }
    missing = _COUNTEREVIDENCE_CATEGORIES - present
    if missing or len(categories_present) != len(_COUNTEREVIDENCE_CATEGORIES):
        raise ValueError(
            "red-team must cover all 5 counterevidence categories; "
            f"missing: {sorted(missing)}"
        )


class RedTeamDraft(WorkerStructuredDraft):
    review_mode: Literal["counter_search"]
    counter_search_completed: bool
    categories_checked: tuple[CounterevidenceCategory, ...]

    @model_validator(mode="after")
    def _validate_producer_completion(self) -> RedTeamDraft:
        if not self.counter_search_completed:
            raise ValueError("red-team counter-search completion must be true")
        categories = set(self.categories_checked)
        if len(categories) != len(self.categories_checked):
            raise ValueError(
                "red-team must cover all 5 counterevidence categories exactly once"
            )
        _assert_all_five_categories_present(categories)
        return self


class RedTeamWorker(BaseWorker):
    draft_type = RedTeamDraft

    @property
    def worker_name(self) -> str:
        return "red_team"

    @staticmethod
    def _validate_domain_draft(
        draft: WorkerStructuredDraft,
        context: WorkerRunContext,
        prior_claim_ids: set[UUID],
    ) -> None:
        typed = cast(RedTeamDraft, draft)
        review_targets = [
            review.target_claim_id for review in typed.counterevidence_reviews
        ]
        expected = set(context.high_impact_claim_ids)
        if len(set(review_targets)) != len(review_targets) or set(review_targets) != expected:
            raise WorkerDraftError(
                "Red Team must review every exact high-impact Claim once"
            )
        if expected - prior_claim_ids:
            raise WorkerDraftError("high-impact Claim is not an exact prior Claim")
        if typed.proposed_claims:
            raise WorkerDraftError("Red Team emits review records, not new Claims")

    @staticmethod
    def _build_counterreview_attestation(
        draft: WorkerStructuredDraft,
        context: WorkerRunContext,
    ) -> CounterreviewAttestation | None:
        typed = cast(RedTeamDraft, draft)
        if context.execution_spec_hash is None:
            raise WorkerDraftError("Red Team requires its exact execution spec hash")
        reviewed_target_claim_ids = tuple(
            review.target_claim_id for review in typed.counterevidence_reviews
        )
        payload = {
            "execution_spec_hash": context.execution_spec_hash,
            "expected_target_claim_ids": [
                str(claim_id) for claim_id in context.high_impact_claim_ids
            ],
            "reviewed_target_claim_ids": [
                str(claim_id) for claim_id in reviewed_target_claim_ids
            ],
            "counter_search_completed": typed.counter_search_completed,
            "categories_checked": [
                category.value for category in typed.categories_checked
            ],
        }
        return CounterreviewAttestation(
            attestation_id=_derived_id(
                context.worker_run_id,
                "counterreview_attestation",
                0,
                payload,
            ),
            execution_spec_hash=context.execution_spec_hash,
            expected_target_claim_ids=context.high_impact_claim_ids,
            reviewed_target_claim_ids=reviewed_target_claim_ids,
            counter_search_completed=True,
            categories_checked=typed.categories_checked,
        )

    @staticmethod
    def _assert_counter_search_completed(
        target_claim_statement: str,
        has_counter_search: bool,
        has_source_unavailable: bool,
    ) -> None:
        if not has_counter_search and not has_source_unavailable:
            raise ValueError(
                "high-impact inference requires completed counter-search or "
                f"SOURCE_UNAVAILABLE; target: '{target_claim_statement[:100]}'"
            )

    @staticmethod
    def _assert_not_self_supported(validation_state: ValidationState) -> None:
        if validation_state == ValidationState.SUPPORTED:
            raise ValueError(
                "red-team cannot mark its own Claim as supported; "
                "review records only, not final adjudications"
            )

    @staticmethod
    def _assert_all_five_categories_present(
        categories_present: set[object],
    ) -> None:
        _assert_all_five_categories_present(categories_present)

    @staticmethod
    def _assert_not_final_adjudicator(
        claim_type: ClaimType,
        validation_state: ValidationState,
    ) -> None:
        if validation_state == ValidationState.SUPPORTED and claim_type == ClaimType.FACT:
            raise ValueError(
                "red-team cannot mark its own FACT claim as supported; review records only"
            )
