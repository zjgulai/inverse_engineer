from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

import pytest

from app.evidence.contracts import (
    ClaimEvidenceRecord,
    ClaimRecord,
    ClaimType,
    ConfidenceLevel,
    EvidenceRelation,
    ValidationState,
)
from app.reports.contracts import (
    ReportBundle,
    ReportClaim,
    ReportEvidence,
    ReportRecommendation,
    ReportSection,
    UnpublishableReportError,
    ValidationSummary,
)
from app.reports.publication import PublicationPolicyError, validate_report_bundle
from app.reports.renderer import ReportRenderer
from app.research.contracts import (
    ConnectorKind,
    MarketScope,
    PlannedSubquestion,
    ResearchContract,
    StopCondition,
    TimeRange,
)

TASK_ID = UUID("00000000-0000-4000-8000-000000000002")
CLAIM_ID = UUID("00000000-0000-4000-8000-000000000500")
SUPPORT_ID = UUID("00000000-0000-4000-8000-000000000701")
COUNTER_ID = UUID("00000000-0000-4000-8000-000000000702")
SUPPORT_CHUNK_ID = UUID("00000000-0000-4000-8000-000000000601")
COUNTER_CHUNK_ID = UUID("00000000-0000-4000-8000-000000000602")


def _dt(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=UTC)


def _contract() -> ResearchContract:
    return ResearchContract.create(
        contract_id=UUID("00000000-0000-4000-8000-000000000001"),
        task_id=TASK_ID,
        revision=1,
        objective="Validate publication boundaries",
        decision_context="m1a-r1",
        markets=[
            MarketScope(
                country="US",
                locale="en-US",
                currency="USD",
                timezone="UTC",
            )
        ],
        time_range=TimeRange(
            start_at=_dt("2026-07-01T00:00:00+00:00"),
            end_at=_dt("2026-07-31T00:00:00+00:00"),
        ),
        subquestions=[
            PlannedSubquestion(
                subquestion_id=UUID("00000000-0000-4000-8000-000000000111"),
                question="What is safe to publish?",
            )
        ],
        included_sources={ConnectorKind.WEB_PAGE},
        excluded_sources=set(),
        estimated_minutes_low=5,
        estimated_minutes_high=20,
        max_cost_usd=Decimal("5.00"),
        max_wall_minutes=30,
        source_budget=30,
        max_expansion_rounds=2,
        stop_conditions={StopCondition.EVIDENCE_SUFFICIENT},
        access_limitations=[],
        approver_user_ids={UUID("00000000-0000-4000-8000-000000000123")},
        approval_expires_at=_dt("2026-12-31T23:59:59+00:00"),
    )


def _claim_evidence(
    *,
    claim_evidence_id: UUID,
    chunk_id: UUID,
    relation: EvidenceRelation,
    root_source_id: UUID,
) -> ClaimEvidenceRecord:
    return ClaimEvidenceRecord(
        claim_evidence_id=claim_evidence_id,
        tenant_key="tenant-a",
        claim_id=CLAIM_ID,
        chunk_id=chunk_id,
        relation=relation,
        root_source_id=root_source_id,
        entailment_verified=True,
        evidence_valid=True,
        numeric_reproduced=True,
    )


def _claim(
    *,
    state: ValidationState = ValidationState.SUPPORTED,
    confidence: ConfidenceLevel = ConfidenceLevel.MEDIUM,
    section: ReportSection = ReportSection.CHANNEL_ANALYSIS,
    claim_type: ClaimType = ClaimType.FACT,
    task_id: UUID = TASK_ID,
    statement: str = "Validated channel fact",
    contested_sides: bool = False,
) -> ReportClaim:
    support = _claim_evidence(
        claim_evidence_id=SUPPORT_ID,
        chunk_id=SUPPORT_CHUNK_ID,
        relation=EvidenceRelation.SUPPORTS,
        root_source_id=UUID("00000000-0000-4000-8000-000000000711"),
    )
    counter = _claim_evidence(
        claim_evidence_id=COUNTER_ID,
        chunk_id=COUNTER_CHUNK_ID,
        relation=EvidenceRelation.CONTRADICTS,
        root_source_id=UUID("00000000-0000-4000-8000-000000000712"),
    )
    return ReportClaim(
        claim=ClaimRecord(
            claim_id=CLAIM_ID,
            task_id=task_id,
            claim_type=claim_type,
            statement=statement,
            subject_entity_ids=[],
            metric_definition_id=None,
            event_time_start=None,
            event_time_end=None,
            valid_until=None,
            confidence_level=confidence,
            validation_state=state,
            created_by_worker="qa",
            model_run_id=UUID("00000000-0000-4000-8000-000000000901"),
        ),
        section=section,
        order=0,
        evidence=(support,) if contested_sides else (),
        counter_evidence=(counter,) if contested_sides else (),
    )


def _mapped_evidence(claim: ReportClaim) -> tuple[ReportEvidence, ...]:
    records = claim.evidence + claim.counter_evidence
    return tuple(
        ReportEvidence(
            claim_evidence_id=record.claim_evidence_id,
            claim_id=record.claim_id,
            chunk_id=record.chunk_id,
            source_id=UUID("00000000-0000-4000-8000-000000000801"),
            source_revision_id=UUID("00000000-0000-4000-8000-000000000802"),
            root_source_id=record.root_source_id,
            source_locator="https://example.test/report",
            locator_span="p1",
            quote="Exact evidence quote",
        )
        for record in records
    )


def _summary_for(claim: ReportClaim) -> ValidationSummary:
    state = claim.claim.validation_state
    confidence = claim.claim.confidence_level
    supported = int(state is ValidationState.SUPPORTED)
    rejected = int(state is ValidationState.REJECTED)
    stale = int(state is ValidationState.STALE)
    insufficient = int(
        confidence is ConfidenceLevel.INSUFFICIENT
        and state not in {ValidationState.SUPPORTED, ValidationState.REJECTED}
    )
    contested = int(state is ValidationState.CONTESTED and not insufficient)
    return ValidationSummary(
        publishable_claims=supported + contested,
        supported_claims=supported,
        contested_claims=contested,
        insufficient_claims=insufficient,
        rejected_claims=rejected,
        stale_claims=stale,
        missing_sources=0,
    )


def _bundle(
    claim: ReportClaim,
    *,
    executive: bool = False,
    recommendations: tuple[ReportRecommendation, ...] = (),
    evidence_map: tuple[ReportEvidence, ...] | None = None,
    summary: ValidationSummary | None = None,
) -> ReportBundle:
    return ReportBundle(
        tenant_key="tenant-a",
        task_id=TASK_ID,
        report_id=UUID("00000000-0000-4000-8000-000000000003"),
        report_version=1,
        audit_id=UUID("00000000-0000-4000-8000-000000000004"),
        research_contract=_contract(),
        generated_at=_dt("2026-08-01T10:00:00+00:00"),
        data_cutoff_at=_dt("2026-08-01T09:50:00+00:00"),
        executive_claim_ids=(claim.claim.claim_id,) if executive else (),
        claims=(claim,),
        recommendations=recommendations,
        evidence_map=_mapped_evidence(claim) if evidence_map is None else evidence_map,
        missing_sources=(),
        validation_summary=summary or _summary_for(claim),
    )


@pytest.mark.parametrize(
    ("state", "confidence"),
    (
        (ValidationState.DRAFT, ConfidenceLevel.MEDIUM),
        (ValidationState.REJECTED, ConfidenceLevel.INSUFFICIENT),
        (ValidationState.STALE, ConfidenceLevel.MEDIUM),
        (ValidationState.CONTESTED, ConfidenceLevel.INSUFFICIENT),
    ),
)
def test_non_publishable_claim_cannot_move_into_substantive_body(
    state: ValidationState,
    confidence: ConfidenceLevel,
) -> None:
    bundle = _bundle(_claim(state=state, confidence=confidence))

    with pytest.raises(PublicationPolicyError, match="substantive"):
        validate_report_bundle(bundle)


def test_limitation_claim_is_explicitly_non_conclusive() -> None:
    claim = _claim(
        state=ValidationState.REJECTED,
        confidence=ConfidenceLevel.INSUFFICIENT,
        section=ReportSection.ADVERSARIAL_AUDIT,
    )

    rendered = ReportRenderer().render(_bundle(claim))

    assert "claim-limitation" in rendered.html
    assert "Non-conclusive limitation" in rendered.html


def test_supported_low_confidence_is_body_only_and_labelled() -> None:
    claim = _claim(confidence=ConfidenceLevel.LOW)
    rendered = ReportRenderer().render(_bundle(claim))

    assert "Low confidence" in rendered.html
    with pytest.raises(UnpublishableReportError, match="Executive summary"):
        validate_report_bundle(_bundle(claim, executive=True))


def test_contested_claim_requires_support_and_counter_evidence() -> None:
    claim = _claim(state=ValidationState.CONTESTED)

    with pytest.raises(PublicationPolicyError, match="both supporting and counter"):
        validate_report_bundle(_bundle(claim))


def test_recommendation_must_reference_same_task_recommendation_claim() -> None:
    claim = _claim(claim_type=ClaimType.FACT)
    recommendation = ReportRecommendation(
        recommendation_id=UUID("00000000-0000-4000-8000-000000000555"),
        claim_id=claim.claim.claim_id,
        hypothesis="Run a bounded experiment",
        owner="Growth PM",
        input_conditions="Stable traffic",
        leading_kpi="CTR",
        lagging_kpi="ROAS",
        experiment_method="A/B test",
        stop_condition="Guardrail breach",
        risk_boundary="No PII",
    )

    with pytest.raises(PublicationPolicyError, match="recommendation Claim"):
        validate_report_bundle(_bundle(claim, recommendations=(recommendation,)))


def test_cross_task_claim_is_rejected() -> None:
    claim = _claim(task_id=UUID("00000000-0000-4000-8000-000000000099"))

    with pytest.raises(PublicationPolicyError, match="task_id"):
        validate_report_bundle(_bundle(claim))


def test_dangling_and_duplicate_exact_evidence_are_rejected() -> None:
    claim = _claim(state=ValidationState.CONTESTED, contested_sides=True)
    evidence_map = _mapped_evidence(claim)
    dangling = evidence_map[0].model_copy(
        update={"claim_evidence_id": UUID("00000000-0000-4000-8000-000000000799")}
    )

    with pytest.raises(PublicationPolicyError, match="Evidence"):
        validate_report_bundle(_bundle(claim, evidence_map=(dangling, evidence_map[1])))

    with pytest.raises(PublicationPolicyError, match="duplicate"):
        validate_report_bundle(
            _bundle(claim, evidence_map=(evidence_map[0], evidence_map[0], evidence_map[1]))
        )


def test_exact_evidence_root_identity_cannot_be_mutated() -> None:
    claim = _claim(state=ValidationState.CONTESTED, contested_sides=True)
    evidence_map = _mapped_evidence(claim)
    mutated = evidence_map[0].model_copy(
        update={"root_source_id": UUID("00000000-0000-4000-8000-000000000799")}
    )

    with pytest.raises(PublicationPolicyError, match="exact Claim Evidence"):
        validate_report_bundle(_bundle(claim, evidence_map=(mutated, evidence_map[1])))


def test_validation_summary_must_match_bundle_exactly() -> None:
    claim = _claim()
    wrong = _summary_for(claim).model_copy(update={"supported_claims": 2})

    with pytest.raises(PublicationPolicyError, match="validation_summary"):
        validate_report_bundle(_bundle(claim, summary=wrong))


def test_renderer_escapes_untrusted_claim_locator_and_quote() -> None:
    claim = _claim(statement='<script>alert("claim")</script>')
    mapped = ReportEvidence(
        claim_evidence_id=SUPPORT_ID,
        claim_id=CLAIM_ID,
        chunk_id=SUPPORT_CHUNK_ID,
        source_id=UUID("00000000-0000-4000-8000-000000000801"),
        source_revision_id=UUID("00000000-0000-4000-8000-000000000802"),
        root_source_id=UUID("00000000-0000-4000-8000-000000000711"),
        source_locator='javascript:<script>alert("locator")</script>',
        locator_span="p1",
        quote='<script>alert("quote")</script>',
    )
    support = _claim_evidence(
        claim_evidence_id=SUPPORT_ID,
        chunk_id=SUPPORT_CHUNK_ID,
        relation=EvidenceRelation.SUPPORTS,
        root_source_id=UUID("00000000-0000-4000-8000-000000000711"),
    )
    claim = claim.model_copy(update={"evidence": (support,)})

    rendered = ReportRenderer().render(_bundle(claim, evidence_map=(mapped,)))

    assert "<script>" not in rendered.html
    assert "&lt;script&gt;" in rendered.html
    assert "href=\"javascript:" not in rendered.html
