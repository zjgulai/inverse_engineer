from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4

from app.evidence.contracts import ClaimRecord, ClaimType, ValidationState
from app.reports import service as report_service
from app.reports.contracts import (
    ReportBundle,
    ReportClaim,
    ReportSection,
    SourceFailureCode,
    ValidationSummary,
)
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
        max_cost_usd=5,
        max_wall_minutes=30,
        source_budget=30,
        max_expansion_rounds=2,
        stop_conditions={StopCondition.EVIDENCE_SUFFICIENT},
        access_limitations=[],
        approver_user_ids={UUID("00000000-0000-4000-8000-000000000123")},
        approval_expires_at=_dt("2026-12-31T23:59:59+00:00"),
    )


def _claim(*, claim_id: UUID, statement: str, section: ReportSection) -> ReportClaim:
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
            confidence_level="high",
            validation_state=ValidationState.SUPPORTED,
            created_by_worker="qa",
            model_run_id=UUID("00000000-0000-4000-8000-000000000901"),
        ),
        section=section,
        order=0,
    )


def _bundle(*, report_id: UUID, report_version: int) -> ReportBundle:
    claim_id = uuid4()
    return ReportBundle(
        tenant_key="tenant-a",
        task_id=UUID("00000000-0000-4000-8000-000000000002"),
        report_id=report_id,
        report_version=report_version,
        audit_id=UUID("00000000-0000-4000-8000-000000000004"),
        research_contract=_contract(),
        generated_at=_dt("2026-08-01T10:00:00+00:00"),
        data_cutoff_at=_dt("2026-08-01T09:50:00+00:00"),
        executive_claim_ids=(claim_id,),
        claims=(
            _claim(claim_id=claim_id, statement="Primary claim", section=ReportSection.EXECUTIVE_SUMMARY),
        ),
        recommendations=(),
        evidence_map=(
            {
                "claim_id": claim_id,
                "chunk_id": UUID("00000000-0000-4000-8000-000000000801"),
                "source_id": UUID("00000000-0000-4000-8000-000000000802"),
                "source_revision_id": UUID("00000000-0000-4000-8000-000000000803"),
                "source_locator": "https://example.test/report",
                "locator_span": "p1",
                "quote": "Observed growth from source.",
                "citation_id": UUID("00000000-0000-4000-8000-000000000804"),
            },
        ),
        missing_sources=(
            {
                "source_id": UUID("00000000-0000-4000-8000-000000000901"),
                "source_locator": "https://example.test/missing",
                "connector_name": ConnectorKind.WEB_PAGE,
                "code": SourceFailureCode.NETWORK,
                "detail": "timeout",
            },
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


def test_bundle_hash_ignores_report_id_and_version() -> None:
    first = _bundle(report_id=UUID("00000000-0000-4000-8000-000000000a01"), report_version=1)
    by_version = first.model_copy(update={"report_version": 7})
    by_report = first.model_copy(update={"report_id": UUID("00000000-0000-4000-8000-000000000a02")})

    assert report_service._bundle_hash(first) == report_service._bundle_hash(by_version)
    assert report_service._bundle_hash(first) == report_service._bundle_hash(by_report)


def test_bundle_hash_changes_on_content_changes() -> None:
    first = _bundle(report_id=UUID("00000000-0000-4000-8000-000000000b01"), report_version=1)
    changed = first.model_copy(
        update={
            "claims": (
                _claim(
                    claim_id=UUID("00000000-0000-4000-8000-000000000c01"),
                    statement="Different claim",
                    section=ReportSection.EXECUTIVE_SUMMARY,
                ),
            )
        }
    )

    assert report_service._bundle_hash(first) != report_service._bundle_hash(changed)


def test_report_id_for_error_supports_uuid_and_rejects_invalid() -> None:
    report_id = UUID("00000000-0000-4000-8000-000000000e01")
    parsed = report_service.report_id_for_error(str(report_id))

    assert parsed == report_id
    try:
        report_service.report_id_for_error("not-a-uuid")
    except ValueError as error:
        assert str(error) == "report_id must be a valid UUID"
    else:
        raise AssertionError("invalid report id must raise")
