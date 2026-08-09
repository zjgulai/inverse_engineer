from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from hashlib import sha256
from uuid import UUID

import pytest

from app.evidence.contracts import (
    ClaimRecord,
    ClaimType,
    ConfidenceLevel,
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
    UnpublishableReportError,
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


def _dt(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=UTC)


def _contract() -> ResearchContract:
    return ResearchContract.create(
        contract_id=UUID("00000000-0000-4000-8000-000000000001"),
        task_id=UUID("00000000-0000-4000-8000-000000000002"),
        revision=1,
        objective="Validate campaign hypotheses",
        decision_context="pilot-check",
        markets=[MarketScope(country="US", locale="en-US", currency="USD", timezone="UTC")],
        time_range=TimeRange(
            start_at=_dt("2026-07-01T00:00:00+00:00"),
            end_at=_dt("2026-07-31T00:00:00+00:00"),
        ),
        subquestions=[
            PlannedSubquestion(
                subquestion_id=UUID("00000000-0000-4000-8000-000000000111"),
                question="What worked in June?",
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


def _claim(
    *,
    claim_id: UUID,
    statement: str,
    validation_state: ValidationState,
    confidence_level: ConfidenceLevel = ConfidenceLevel.MEDIUM,
) -> ReportClaim:
    return ReportClaim(
        claim=ClaimRecord(
            claim_id=claim_id,
            task_id=UUID("00000000-0000-4000-8000-000000000002"),
            claim_type=ClaimType.FACT,
            statement=statement,
            subject_entity_ids=[],
            metric_definition_id=None,
            event_time_start=None,
            event_time_end=None,
            valid_until=None,
            confidence_level=confidence_level,
            validation_state=validation_state,
            created_by_worker="qa",
            model_run_id=UUID("00000000-0000-4000-8000-000000000901"),
        ),
        section=ReportSection.EXECUTIVE_SUMMARY,
        order=0,
    )


def _bundle(*, claims: tuple[ReportClaim, ...]) -> ReportBundle:
    claim_ids = tuple(claim.claim.claim_id for claim in claims)
    return ReportBundle(
        tenant_key="tenant-a",
        task_id=UUID("00000000-0000-4000-8000-000000000002"),
        report_id=UUID("00000000-0000-4000-8000-000000000003"),
        report_version=1,
        audit_id=UUID("00000000-0000-4000-8000-000000000004"),
        research_contract=_contract(),
        generated_at=_dt("2026-08-01T10:00:00+00:00"),
        data_cutoff_at=_dt("2026-08-01T09:50:00+00:00"),
        executive_claim_ids=claim_ids,
        claims=claims,
        recommendations=(
            ReportRecommendation(
                recommendation_id=UUID("00000000-0000-4000-8000-000000000555"),
                hypothesis="Launch two variants in week 2",
                owner="Growth PM",
                input_conditions="Traffic trend stable above 5%",
                leading_kpi="CTR",
                lagging_kpi="RoAS",
                experiment_method="Split users 50/50 for two weeks",
                stop_condition="Negative retention delta above 10%",
                risk_boundary="Budget and policy guardrails",
            ),
        ),
        evidence_map=(
            ReportEvidence(
                claim_id=claims[0].claim.claim_id,
                chunk_id=UUID("00000000-0000-4000-8000-000000000801"),
                source_id=UUID("00000000-0000-4000-8000-000000000802"),
                source_revision_id=UUID("00000000-0000-4000-8000-000000000803"),
                source_locator="https://example.test/report",
                locator_span="p1",
                quote="Observed growth from source.",
                citation_id=UUID("00000000-0000-4000-8000-000000000804"),
            ),
        ),
        missing_sources=(
            SourceFailure(
                source_id=UUID("00000000-0000-4000-8000-000000000901"),
                source_locator="https://example.test/missing",
                connector_name=ConnectorKind.WEB_PAGE,
                code=SourceFailureCode.NETWORK,
                detail="timeout",
            ),
        ),
        validation_summary=ValidationSummary(
            publishable_claims=1,
            supported_claims=1,
            contested_claims=0,
            insufficient_claims=0,
            rejected_claims=0,
            stale_claims=0,
            missing_sources=1,
        ),
    )


def test_renderer_rejects_unvalidated_executive_claims() -> None:
    draft_id = UUID("00000000-0000-4000-8000-000000000201")
    insufficient_id = UUID("00000000-0000-4000-8000-000000000202")
    supported_id = UUID("00000000-0000-4000-8000-000000000203")

    bundle = _bundle(
        claims=(
            _claim(
                claim_id=draft_id,
                statement="Draft claim should be rejected",
                validation_state=ValidationState.DRAFT,
            ),
                _claim(
                    claim_id=insufficient_id,
                    statement="Insufficient claim should be rejected",
                    validation_state=ValidationState.REJECTED,
                    confidence_level=ConfidenceLevel.INSUFFICIENT,
                ),
            _claim(
                claim_id=supported_id,
                statement="Supported claim should pass",
                validation_state=ValidationState.SUPPORTED,
            ),
        )
    )
    renderer = ReportRenderer()

    with pytest.raises(UnpublishableReportError) as exc:
        renderer.render(bundle)

    assert bundle.executive_claim_ids[0] in exc.value.invalid_ids
    assert bundle.executive_claim_ids[1] in exc.value.invalid_ids
    assert str(draft_id) in str(exc.value)
    assert str(insufficient_id) in str(exc.value)
    assert str(supported_id) not in str(exc.value)


def test_renderer_is_deterministic() -> None:
    supported_id = UUID("00000000-0000-4000-8000-000000000221")
    contested_id = UUID("00000000-0000-4000-8000-000000000222")

    first_bundle = _bundle(
        claims=(
            _claim(
                claim_id=supported_id,
                statement="Supported claim A",
                validation_state=ValidationState.SUPPORTED,
            ),
            _claim(
                claim_id=contested_id,
                statement="Contested claim B",
                validation_state=ValidationState.CONTESTED,
            ),
        )
    )
    renderer = ReportRenderer()

    rendered_first = renderer.render(first_bundle)
    rendered_second = renderer.render(first_bundle)

    assert rendered_first.html == rendered_second.html
    assert rendered_first.manifest == rendered_second.manifest
    assert rendered_first.content_sha256 == rendered_second.content_sha256
    assert rendered_first.content_sha256 == sha256(rendered_first.html.encode("utf-8")).hexdigest()
