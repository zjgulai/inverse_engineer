from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError

from app.connectors.contracts import SourceTier
from app.retrieval.contracts import (
    AnswerOutcome,
    RetrievalAccessSnapshot,
    RetrievalHit,
    access_snapshot_fingerprint,
)
from app.retrieval.question_rewriter import RequestedFacet, ResolvedQuestion
from app.retrieval.sufficiency import (
    EvidenceBundle,
    EvidenceItem,
    SufficiencyDecision,
    SufficiencyReason,
    evaluate_sufficiency,
)

NOW = datetime(2026, 7, 30, 21, 30, tzinfo=UTC)


def _resolved() -> ResolvedQuestion:
    return ResolvedQuestion(
        original_question="What is the positioning and revenue?",
        normalized_question="Positioning and revenue",
        constraints=(),
        requested_facets=(
            RequestedFacet(facet_id="positioning", description="positioning"),
            RequestedFacet(
                facet_id="revenue",
                description="revenue",
                requires_numeric=True,
            ),
        ),
        retrieval_query="What is the positioning and revenue?",
    )


def _snapshot(resource_ids: frozenset[UUID]) -> RetrievalAccessSnapshot:
    return RetrievalAccessSnapshot(
        snapshot_id=uuid4(),
        tenant_key="tenant-a",
        user_id=uuid4(),
        acl_epoch=3,
        allowed_resource_ids=resource_ids,
        checked_at=NOW,
        fingerprint=access_snapshot_fingerprint(resource_ids),
    )


def _item(
    facet_id: str,
    *,
    resource_id: UUID,
    numeric_grounded: bool | None = None,
    current: bool = True,
    active: bool = True,
    authorized: bool = True,
    conflicting_facets: tuple[str, ...] = (),
) -> EvidenceItem:
    index = 1 if facet_id == "positioning" else 2
    hit = RetrievalHit(
        chunk_id=UUID(f"00000000-0000-4600-8000-{index:012d}"),
        source_id=UUID(f"00000000-0000-4601-8000-{index:012d}"),
        resource_id=resource_id,
        text=f"Enterprise evidence for {facet_id}",
        source_locator=f"docx://{facet_id}",
        event_time=NOW,
        captured_at=NOW,
        source_tier=SourceTier.T1,
        lexical_score=1.0,
        vector_score=1.0,
        rerank_score=1.0,
    )
    return EvidenceItem(
        citation_handle=UUID(f"00000000-0000-4602-8000-{index:012d}"),
        hit=hit,
        supported_facets=(facet_id,),
        current=current,
        active=active,
        authorized=authorized,
        numeric_grounded=numeric_grounded,
        conflicting_facets=conflicting_facets,
    )


def _bundle(*items: EvidenceItem) -> EvidenceBundle:
    resource_ids = frozenset(
        item.hit.resource_id for item in items if item.hit.resource_id is not None
    )
    return EvidenceBundle.from_snapshot(
        round_number=1,
        snapshot=_snapshot(resource_ids),
        items=items,
    )


def test_every_requested_facet_requires_current_authorized_reranked_evidence() -> None:
    positioning_resource = uuid4()
    revenue_resource = uuid4()

    decision = evaluate_sufficiency(
        _resolved(),
        _bundle(
            _item("positioning", resource_id=positioning_resource),
            _item(
                "revenue",
                resource_id=revenue_resource,
                numeric_grounded=True,
            ),
        ),
    )

    assert decision.outcome is AnswerOutcome.ANSWER
    assert decision.covered_facets == ("positioning", "revenue")
    assert decision.missing_facets == ()
    assert decision.reason_codes == ()


@pytest.mark.parametrize(
    ("items", "expected_reason"),
    [
        ((), SufficiencyReason.NO_ENTERPRISE_EVIDENCE),
        (
            (_item("positioning", resource_id=UUID(int=101)),),
            SufficiencyReason.MISSING_FACET,
        ),
        (
            (
                _item("positioning", resource_id=UUID(int=102), current=False),
                _item("revenue", resource_id=UUID(int=103), numeric_grounded=True),
            ),
            SufficiencyReason.STALE_EVIDENCE,
        ),
        (
            (
                _item(
                    "positioning",
                    resource_id=UUID(int=104),
                    conflicting_facets=("positioning",),
                ),
                _item("revenue", resource_id=UUID(int=105), numeric_grounded=True),
            ),
            SufficiencyReason.CONFLICTING_EVIDENCE,
        ),
        (
            (
                _item("positioning", resource_id=UUID(int=106)),
                _item("revenue", resource_id=UUID(int=107), numeric_grounded=False),
            ),
            SufficiencyReason.UNSUPPORTED_NUMERIC,
        ),
    ],
)
def test_missing_conflicting_stale_and_numeric_evidence_fail_closed(
    items: tuple[EvidenceItem, ...],
    expected_reason: SufficiencyReason,
) -> None:
    decision = evaluate_sufficiency(_resolved(), _bundle(*items))

    assert decision.outcome in {AnswerOutcome.PARTIAL, AnswerOutcome.REFUSAL}
    assert expected_reason in decision.reason_codes
    assert decision.missing_facets


def test_bundle_rejects_duplicate_handles_and_resources_outside_snapshot() -> None:
    resource_id = uuid4()
    item = _item("positioning", resource_id=resource_id)
    other = _item("revenue", resource_id=resource_id, numeric_grounded=True).model_copy(
        update={"citation_handle": item.citation_handle}
    )
    snapshot = _snapshot(frozenset({resource_id}))

    with pytest.raises(ValidationError, match="citation handles"):
        EvidenceBundle.from_snapshot(
            round_number=1,
            snapshot=snapshot,
            items=(item, other),
        )

    forbidden = _item("positioning", resource_id=uuid4())
    with pytest.raises(ValidationError, match="allowed resource"):
        EvidenceBundle.from_snapshot(
            round_number=1,
            snapshot=snapshot,
            items=(forbidden,),
        )


@pytest.mark.parametrize(
    "decision",
    [
        {
            "outcome": AnswerOutcome.ANSWER,
            "covered_facets": ("positioning",),
            "missing_facets": ("revenue",),
            "reason_codes": (SufficiencyReason.MISSING_FACET,),
        },
        {
            "outcome": AnswerOutcome.PARTIAL,
            "covered_facets": ("positioning",),
            "missing_facets": (),
            "reason_codes": (),
        },
        {
            "outcome": AnswerOutcome.REFUSAL,
            "covered_facets": ("positioning",),
            "missing_facets": ("revenue",),
            "reason_codes": (SufficiencyReason.MISSING_FACET,),
        },
    ],
)
def test_sufficiency_decision_contract_rejects_inconsistent_outcomes(
    decision: dict[str, object],
) -> None:
    with pytest.raises(ValidationError, match="sufficiency outcome"):
        SufficiencyDecision.model_validate(decision)
