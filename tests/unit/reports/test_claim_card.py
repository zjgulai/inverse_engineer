from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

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
    SourceFailure,
    SourceFailureCode,
    ValidationSummary,
)
from app.reports.renderer import ReportRenderer
from app.research.contracts import (
    ConnectorKind,
    MarketScope,
    PlannedSubquestion,
    ResearchContract,
    StopCondition,
    TimeRange,
)
from app.retrieval.contracts import AnswerOutcome
from app.validation.citations import CitationVerificationResult, VerifiedAnswerPublication
from app.validation.contracts import CitationVerdict, CitationVerdictCode, CitationVerification


def _dt(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=UTC)


def _contract() -> ResearchContract:
    return ResearchContract.create(
        contract_id=UUID("00000000-0000-4000-8000-000000000001"),
        task_id=UUID("00000000-0000-4000-8000-000000000002"),
        revision=1,
        objective="Validate channel plan",
        decision_context="pilot-check",
        markets=[MarketScope(country="US", locale="en-US", currency="USD", timezone="UTC")],
        time_range=TimeRange(
            start_at=_dt("2026-07-01T00:00:00+00:00"),
            end_at=_dt("2026-07-31T00:00:00+00:00"),
        ),
        subquestions=[
            PlannedSubquestion(
                subquestion_id=UUID("00000000-0000-4000-8000-000000000111"),
                question="What worked in July?",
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


def _citation_verification() -> CitationVerificationResult:
    citation_id = UUID("00000000-0000-4000-8000-000000000901")
    sentence_id = UUID("00000000-0000-4000-8000-000000000951")
    return CitationVerificationResult(
        verification=CitationVerification(
            outcome=AnswerOutcome.REFUSAL,
            publishable=False,
            sentences=(),
            verdicts=(
                CitationVerdict(
                    sentence_id=sentence_id,
                    citation_id=citation_id,
                    code=CitationVerdictCode.UNSUPPORTED_NUMERIC,
                    reason_code="UNSUPPORTED_NUMERIC",
                    entailment_verified=False,
                    numeric_grounded=False,
                ),
            ),
            rejected_sentence_ids=(sentence_id,),
            verified_at=_dt("2026-08-01T10:00:00+00:00"),
        ),
        citations=(),
        publication=VerifiedAnswerPublication(
            publication_id=UUID("00000000-0000-4000-8000-000000000902"),
            task_id=UUID("00000000-0000-4000-8000-000000000002"),
            outcome=AnswerOutcome.REFUSAL,
            sentences=(),
            missing_facets=("numeric",),
            verified_at=_dt("2026-08-01T10:00:00+00:00"),
        ),
        safe_error_code="SAFE_REFUSAL",
    )


def _claim() -> ReportClaim:
    return ReportClaim(
        claim=ClaimRecord(
            claim_id=UUID("00000000-0000-4000-8000-000000000500"),
            task_id=UUID("00000000-0000-4000-8000-000000000002"),
            claim_type=ClaimType.RECOMMENDATION,
            statement=(
                "Contested inference should show both evidence and counter evidence "
                "blocks when present."
            ),
            subject_entity_ids=[],
            metric_definition_id=UUID("00000000-0000-4000-8000-000000000810"),
            event_time_start=_dt("2026-07-10T00:00:00+00:00"),
            event_time_end=_dt("2026-07-20T00:00:00+00:00"),
            valid_until=_dt("2026-07-31T00:00:00+00:00"),
            confidence_level=ConfidenceLevel.MEDIUM,
            validation_state=ValidationState.CONTESTED,
            created_by_worker="qa",
            model_run_id=UUID("00000000-0000-4000-8000-000000000900"),
        ),
        section=ReportSection.CHANNEL_ANALYSIS,
        order=1,
        evidence=(
            ClaimEvidenceRecord(
                claim_evidence_id=UUID("00000000-0000-4000-8000-000000000701"),
                tenant_key="tenant-a",
                claim_id=UUID("00000000-0000-4000-8000-000000000500"),
                chunk_id=UUID("00000000-0000-4000-8000-000000000601"),
                relation=EvidenceRelation.SUPPORTS,
                root_source_id=UUID("00000000-0000-4000-8000-000000000711"),
                entailment_verified=True,
                evidence_valid=True,
                numeric_reproduced=True,
            ),
        ),
        counter_evidence=(
            ClaimEvidenceRecord(
                claim_evidence_id=UUID("00000000-0000-4000-8000-000000000702"),
                tenant_key="tenant-a",
                claim_id=UUID("00000000-0000-4000-8000-000000000500"),
                chunk_id=UUID("00000000-0000-4000-8000-000000000602"),
                relation=EvidenceRelation.CONTRADICTS,
                root_source_id=UUID("00000000-0000-4000-8000-000000000712"),
                entailment_verified=False,
                evidence_valid=False,
                numeric_reproduced=False,
            ),
        ),
        citation_verification=_citation_verification(),
    )


def _bundle() -> ReportBundle:
    claim = _claim()
    return ReportBundle(
        tenant_key="tenant-a",
        task_id=UUID("00000000-0000-4000-8000-000000000002"),
        report_id=UUID("00000000-0000-4000-8000-000000000003"),
        report_version=1,
        audit_id=UUID("00000000-0000-4000-8000-000000000004"),
        research_contract=_contract(),
        generated_at=_dt("2026-08-01T10:00:00+00:00"),
        data_cutoff_at=_dt("2026-08-01T09:50:00+00:00"),
        executive_claim_ids=(claim.claim.claim_id,),
        claims=(claim,),
        recommendations=(
            ReportRecommendation(
                recommendation_id=UUID("00000000-0000-4000-8000-000000000501"),
                claim_id=claim.claim.claim_id,
                hypothesis="A/B test hypothesis",
                owner="Growth PM",
                input_conditions="Clear channel trend",
                leading_kpi="CTR",
                lagging_kpi="ROAS",
                experiment_method="Split test",
                stop_condition="Underperforming split",
                risk_boundary="No PII",
            ),
        ),
        evidence_map=(
            ReportEvidence(
                claim_evidence_id=UUID("00000000-0000-4000-8000-000000000701"),
                claim_id=claim.claim.claim_id,
                chunk_id=UUID("00000000-0000-4000-8000-000000000601"),
                source_id=UUID("00000000-0000-4000-8000-000000000602"),
                source_revision_id=UUID("00000000-0000-4000-8000-000000000603"),
                root_source_id=UUID("00000000-0000-4000-8000-000000000711"),
                source_locator="https://example.test/supporting",
                locator_span="p12",
                quote="channel trend observed",
            ),
            ReportEvidence(
                claim_evidence_id=UUID("00000000-0000-4000-8000-000000000702"),
                claim_id=claim.claim.claim_id,
                chunk_id=UUID("00000000-0000-4000-8000-000000000602"),
                source_id=UUID("00000000-0000-4000-8000-000000000604"),
                source_revision_id=UUID("00000000-0000-4000-8000-000000000605"),
                root_source_id=UUID("00000000-0000-4000-8000-000000000712"),
                source_locator="https://example.test/counter",
                locator_span="p14",
                quote="channel decline observed",
            ),
        ),
        missing_sources=(
            SourceFailure(
                source_id=UUID("00000000-0000-4000-8000-000000000603"),
                source_locator="https://example.test/missing",
                connector_name=ConnectorKind.WEB_PAGE,
                code=SourceFailureCode.NETWORK,
                detail="timeout",
            ),
        ),
        validation_summary=ValidationSummary(
            publishable_claims=1,
            supported_claims=0,
            contested_claims=1,
            insufficient_claims=0,
            rejected_claims=0,
            stale_claims=0,
            missing_sources=1,
        ),
    )


def test_claim_card_renders_full_card_fields() -> None:
    renderer = ReportRenderer()
    rendered = renderer.render(_bundle())

    assert (
        "Contested inference should show both evidence and counter evidence blocks "
        "when present."
    ) in rendered.html
    assert "Claim ID" in rendered.html
    assert "medium" in rendered.html
    assert "channel_analysis" in rendered.html
    assert "Order 1" in rendered.html
    assert "metric definition" in rendered.html.lower()
    assert "00000000-0000-4000-8000-000000000810" in rendered.html
    assert "2026-07-10 00:00:00+00:00" in rendered.html
    assert "2026-07-20 00:00:00+00:00" in rendered.html
    assert "2026-07-31 00:00:00+00:00" in rendered.html
    assert "Counter evidence" in rendered.html
    assert "claim-contested" in rendered.html
    assert "Contested" in rendered.html
    assert "https://example.test/supporting" in rendered.html
    assert "https://example.test/counter" in rendered.html
    assert "00000000-0000-4000-8000-000000000711" in rendered.html
    assert "00000000-0000-4000-8000-000000000712" in rendered.html
    assert "Citation verification" in rendered.html
    assert "refusal" in rendered.html
    assert "n/a" not in rendered.html


def test_report_template_has_fixed_sections_and_order() -> None:
    renderer = ReportRenderer()
    rendered = renderer.render(_bundle())

    section_ids = (
        "research-contract",
        "executive-summary",
        "evidence-map",
        "channel-analysis",
        "voc-jtbd",
        "reasoning-chain",
        "adversarial-audit",
        "transferability",
        "action-validation-plan",
        "methods-appendix",
    )

    positions = [rendered.html.index(f'id="{section_id}"') for section_id in section_ids]
    assert positions == sorted(positions)
    assert "Research Contract" in rendered.html
    assert "Executive Summary" in rendered.html
    assert "Evidence Map" in rendered.html
    assert "Channel Analysis" in rendered.html
    assert "VOC / JTBD" in rendered.html
    assert "Reasoning Chain" in rendered.html
    assert "Adversarial Audit" in rendered.html
    assert "Transferability" in rendered.html
    assert "Action &amp; Validation Plan" in rendered.html
    assert "Methods Appendix" in rendered.html
    assert rendered.html.count("<section class=\"section") >= 11
    assert "Missing Sources" in rendered.html
    assert "Recommendations" in rendered.html
