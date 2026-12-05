from __future__ import annotations

import inspect
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

import pytest

from app.evidence.contracts import (
    ClaimRecord,
    ClaimType,
    ConfidenceLevel,
    EvidenceRelation,
    ValidationState,
)
from app.reports.builder import (
    PostgresReportBundleBuilder,
    ReportBuildError,
    ReportBundleBuilder,
    ReportEvidenceFact,
    assemble_report_bundle,
)
from app.reports.contracts import ReportBundle, ReportSection
from app.reports.publication import validate_report_bundle
from app.research.budget import BudgetSnapshot
from app.research.contracts import (
    ConnectorKind,
    MarketScope,
    PlannedSubquestion,
    ResearchContract,
    SourceFailure,
    SourceFailureCode,
    StopCondition,
    TimeRange,
)
from app.research.dossier import DossierClaimSummary, DossierStatus, ResearchDossier

TENANT = "tenant-a"
TASK_ID = UUID("00000000-0000-4000-8000-000000000002")
REPORT_ID = UUID("00000000-0000-4000-8000-000000000003")
DOSSIER_ID = UUID("00000000-0000-4000-8000-00000000000a")
CLAIM_ID = UUID("00000000-0000-4000-8000-000000000500")
COUNTER_CLAIM_ID = UUID("00000000-0000-4000-8000-000000000501")
SUPPORT_ID = UUID("00000000-0000-4000-8000-000000000701")
COUNTER_ID = UUID("00000000-0000-4000-8000-000000000702")
CHUNK_ID = UUID("00000000-0000-4000-8000-000000000601")
SOURCE_ID = UUID("00000000-0000-4000-8000-000000000801")
SOURCE_REVISION_ID = UUID("00000000-0000-4000-8000-000000000802")
MODEL_RUN_ID = UUID("00000000-0000-4000-8000-000000000901")
DB_STATEMENT = "DB claim statement"
DB_QUOTE = "DB chunk quote"
DB_LOCATOR = "https://example.test/source"
DB_LOCATOR_SPAN = '[{"end":9,"start":0}]'
GENERATED_AT = datetime(2026, 8, 1, 10, 0, tzinfo=UTC)
AUDIT_ID = UUID("00000000-0000-4000-8000-000000000004")


def _dt(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=UTC)


def _contract(*, revision: int = 1) -> ResearchContract:
    return ResearchContract.create(
        contract_id=UUID("00000000-0000-4000-8000-000000000001"),
        task_id=TASK_ID,
        revision=revision,
        objective="Build bundle from exact facts",
        decision_context="m1a-r3",
        markets=[
            MarketScope(country="US", locale="en-US", currency="USD", timezone="UTC")
        ],
        time_range=TimeRange(
            start_at=_dt("2026-07-01T00:00:00+00:00"),
            end_at=_dt("2026-07-31T00:00:00+00:00"),
        ),
        subquestions=[
            PlannedSubquestion(
                subquestion_id=UUID("00000000-0000-4000-8000-000000000111"),
                question="What is supported by exact evidence?",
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


def _claim_record(
    *,
    claim_id: UUID = CLAIM_ID,
    statement: str = DB_STATEMENT,
    claim_type: ClaimType = ClaimType.FACT,
    confidence: ConfidenceLevel = ConfidenceLevel.HIGH,
    state: ValidationState = ValidationState.SUPPORTED,
    metric_definition_id: UUID | None = None,
) -> ClaimRecord:
    return ClaimRecord(
        claim_id=claim_id,
        task_id=TASK_ID,
        claim_type=claim_type,
        statement=statement,
        subject_entity_ids=[],
        metric_definition_id=metric_definition_id,
        event_time_start=None,
        event_time_end=None,
        valid_until=None,
        confidence_level=confidence,
        validation_state=state,
        created_by_worker="channel_radar",
        model_run_id=MODEL_RUN_ID,
    )


def _summary(claim: ClaimRecord) -> DossierClaimSummary:
    return DossierClaimSummary(
        claim_id=claim.claim_id,
        statement=claim.statement,
        confidence=claim.confidence_level.value,
        validation_state=claim.validation_state.value,
        is_contested=claim.validation_state is ValidationState.CONTESTED,
        is_insufficient=claim.confidence_level is ConfidenceLevel.INSUFFICIENT,
        validation_facts_hash=None,
    )


def _fact(
    *,
    claim_id: UUID = CLAIM_ID,
    claim_evidence_id: UUID = SUPPORT_ID,
    relation: EvidenceRelation = EvidenceRelation.SUPPORTS,
    entailment_verified: bool = True,
    evidence_valid: bool = True,
    numeric_reproduced: bool | None = None,
    chunk_status: str = "active",
    revision_status: str = "active",
    source_status: str = "active",
    sync_status: str | None = "succeeded",
    current_source_revision_id: UUID | None = SOURCE_REVISION_ID,
    root_source_id: UUID = SOURCE_ID,
    source_root_source_id: UUID | None = None,
) -> ReportEvidenceFact:
    return ReportEvidenceFact(
        claim_id=claim_id,
        claim_evidence_id=claim_evidence_id,
        chunk_id=CHUNK_ID,
        relation=relation,
        root_source_id=root_source_id,
        entailment_verified=entailment_verified,
        evidence_valid=evidence_valid,
        numeric_reproduced=numeric_reproduced,
        source_id=SOURCE_ID,
        source_revision_id=SOURCE_REVISION_ID,
        source_root_source_id=source_root_source_id,
        source_locator=DB_LOCATOR,
        chunk_status=chunk_status,
        revision_status=revision_status,
        source_status=source_status,
        sync_status=sync_status,
        current_source_revision_id=current_source_revision_id,
        locator_span=DB_LOCATOR_SPAN,
        quote=DB_QUOTE,
    )


def _budget() -> BudgetSnapshot:
    return BudgetSnapshot(
        task_id=TASK_ID,
        max_cost_usd=Decimal("10"),
        reserved_cost_usd=Decimal("0"),
        spent_cost_usd=Decimal("0"),
        remaining_cost_usd=Decimal("10"),
        source_limit=10,
        reserved_source_slots=0,
        consumed_source_slots=0,
        remaining_source_slots=10,
    )


def _dossier(
    *,
    claim: ClaimRecord,
    executive: tuple[UUID, ...] = (CLAIM_ID,),
    body: tuple[UUID, ...] = (),
    excluded: tuple[UUID, ...] = (),
    extra_claims: tuple[ClaimRecord, ...] = (),
    contract_revision: int = 1,
    missing_sources: tuple[SourceFailure, ...] = (),
) -> ResearchDossier:
    return ResearchDossier(
        tenant_key=TENANT,
        dossier_id=DOSSIER_ID,
        dossier_revision=1,
        task_id=TASK_ID,
        research_contract_revision=contract_revision,
        evidence_bundle_version=1,
        task_status=DossierStatus.PARTIAL,
        executive_summary_claim_ids=executive,
        body_claim_ids=body,
        excluded_claim_ids=excluded,
        claim_summaries=tuple(
            _summary(item) for item in (claim, *extra_claims)
        ),
        missing_sources=missing_sources,
        gaps=(),
        unresolved_contradictions=(),
        budget=_budget(),
        stop_reason="evidence_limitations",
        data_cutoff_at=_dt("2026-07-31T00:00:00+00:00"),
    )


def _assemble(
    *,
    dossier: ResearchDossier,
    contract: ResearchContract | None = None,
    claims: tuple[ClaimRecord, ...] = (),
    evidence: tuple[ReportEvidenceFact, ...] = (),
    metric_replays: dict[UUID, bool] | None = None,
) -> ReportBundle:
    claim_records = {claim.claim_id: claim for claim in claims}
    return assemble_report_bundle(
        tenant_key=TENANT,
        task_id=TASK_ID,
        report_id=REPORT_ID,
        report_version=1,
        dossier=dossier,
        contract=contract or _contract(),
        claims=claim_records,
        evidence=_group_by_claim(evidence),
        metric_replays=metric_replays or {},
        generated_at=GENERATED_AT,
        audit_id=AUDIT_ID,
    )


def _group_by_claim(
    facts: tuple[ReportEvidenceFact, ...],
) -> dict[UUID, tuple[ReportEvidenceFact, ...]]:
    grouped: dict[UUID, list[ReportEvidenceFact]] = {}
    for fact in facts:
        grouped.setdefault(fact.claim_id, []).append(fact)
    return {
        claim_id: tuple(sorted(group, key=lambda fact: fact.claim_evidence_id))
        for claim_id, group in grouped.items()
    }


def test_builder_build_signature_accepts_only_exact_coordinates() -> None:
    for builder_type in (ReportBundleBuilder, PostgresReportBundleBuilder):
        signature = inspect.signature(builder_type.build)
        assert tuple(signature.parameters) == (
            "self",
            "tenant_key",
            "task_id",
            "report_id",
            "dossier_id",
            "dossier_revision",
        )
        for name in tuple(signature.parameters)[1:]:
            assert signature.parameters[name].kind is inspect.Parameter.KEYWORD_ONLY


def test_build_rejects_caller_injected_text() -> None:
    builder = PostgresReportBundleBuilder(session_factory=object())  # type: ignore[arg-type]
    coordinates: dict[str, object] = {
        "tenant_key": TENANT,
        "task_id": TASK_ID,
        "report_id": REPORT_ID,
        "dossier_id": DOSSIER_ID,
        "dossier_revision": 1,
    }
    with pytest.raises(TypeError):
        builder.build(statement="injected claim text", **coordinates)  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        builder.build(quote="injected quote", **coordinates)  # type: ignore[call-arg]


def test_assembles_exact_facts_into_publishable_bundle() -> None:
    claim = _claim_record()
    bundle = _assemble(
        dossier=_dossier(claim=claim),
        claims=(claim,),
        evidence=(_fact(),),
    )

    assert bundle.tenant_key == TENANT
    assert bundle.task_id == TASK_ID
    assert bundle.report_id == REPORT_ID
    assert bundle.research_contract.revision == 1
    assert bundle.executive_claim_ids == (CLAIM_ID,)
    assert [item.claim.claim_id for item in bundle.claims] == [CLAIM_ID]
    assert bundle.claims[0].claim.statement == DB_STATEMENT
    assert bundle.claims[0].section is ReportSection.CHANNEL_ANALYSIS
    assert [record.claim_evidence_id for record in bundle.claims[0].evidence] == [SUPPORT_ID]
    assert bundle.recommendations == ()
    assert [mapped.claim_evidence_id for mapped in bundle.evidence_map] == [SUPPORT_ID]
    mapped = bundle.evidence_map[0]
    assert mapped.source_id == SOURCE_ID
    assert mapped.source_revision_id == SOURCE_REVISION_ID
    assert mapped.root_source_id == SOURCE_ID
    assert mapped.source_locator == DB_LOCATOR
    assert mapped.locator_span == DB_LOCATOR_SPAN
    assert mapped.quote == DB_QUOTE
    assert bundle.validation_summary.supported_claims == 1
    assert bundle.validation_summary.publishable_claims == 1
    assert bundle.validation_summary.missing_sources == 0
    validate_report_bundle(bundle)


def test_contract_revision_must_agree_with_dossier() -> None:
    claim = _claim_record()
    with pytest.raises(ReportBuildError, match="CONTRACT_REVISION_MISMATCH") as error:
        _assemble(
            dossier=_dossier(claim=claim, contract_revision=2),
            contract=_contract(revision=1),
            claims=(claim,),
            evidence=(_fact(),),
        )
    assert error.value.code == "CONTRACT_REVISION_MISMATCH"


def test_dossier_coordinates_must_match_build_scope() -> None:
    claim = _claim_record()
    drifted = _dossier(claim=claim)
    other_task = drifted.model_copy(update={"task_id": uuid4()})
    with pytest.raises(ReportBuildError, match="DOSSIER_SCOPE_MISMATCH") as error:
        _assemble(dossier=other_task, claims=(claim,), evidence=(_fact(),))
    assert error.value.code == "DOSSIER_SCOPE_MISMATCH"

    other_tenant = _dossier(claim=claim).model_copy(update={"tenant_key": "tenant-b"})
    with pytest.raises(ReportBuildError, match="DOSSIER_SCOPE_MISMATCH") as error:
        _assemble(dossier=other_tenant, claims=(claim,), evidence=(_fact(),))
    assert error.value.code == "DOSSIER_SCOPE_MISMATCH"


def test_claim_text_drift_from_dossier_fails_closed() -> None:
    claim = _claim_record()
    drifted_statement = _claim_record(statement="caller injected statement")
    with pytest.raises(ReportBuildError, match="CLAIM_DOSSIER_MISMATCH") as error:
        _assemble(
            dossier=_dossier(claim=claim),
            claims=(drifted_statement,),
            evidence=(_fact(),),
        )
    assert error.value.code == "CLAIM_DOSSIER_MISMATCH"

    drifted_state = _claim_record(state=ValidationState.STALE)
    with pytest.raises(ReportBuildError, match="CLAIM_DOSSIER_MISMATCH") as error:
        _assemble(
            dossier=_dossier(claim=claim),
            claims=(drifted_state,),
            evidence=(_fact(),),
        )
    assert error.value.code == "CLAIM_DOSSIER_MISMATCH"

    drifted_confidence = _claim_record(confidence=ConfidenceLevel.LOW)
    with pytest.raises(ReportBuildError, match="CLAIM_DOSSIER_MISMATCH") as error:
        _assemble(
            dossier=_dossier(claim=claim),
            claims=(drifted_confidence,),
            evidence=(_fact(),),
        )
    assert error.value.code == "CLAIM_DOSSIER_MISMATCH"


def test_claim_outside_exact_dossier_fails_closed() -> None:
    claim = _claim_record()
    outside_id = uuid4()
    outside = _claim_record(claim_id=outside_id)
    dossier = _dossier(
        claim=claim,
        executive=(),
        body=(CLAIM_ID,),
        excluded=(outside_id,),
        extra_claims=(outside,),
    )
    with pytest.raises(ReportBuildError, match="CLAIM_OUTSIDE_DOSSIER") as error:
        _assemble(dossier=dossier, claims=(claim, outside), evidence=(_fact(),))
    assert error.value.code == "CLAIM_OUTSIDE_DOSSIER"

    with pytest.raises(ReportBuildError, match="CLAIM_OUTSIDE_DOSSIER") as error:
        _assemble(dossier=dossier, claims=(outside,), evidence=(_fact(),))
    assert error.value.code == "CLAIM_OUTSIDE_DOSSIER"


def test_duplicate_evidence_fails_closed() -> None:
    claim = _claim_record()
    duplicate = _fact(claim_evidence_id=SUPPORT_ID)
    with pytest.raises(ReportBuildError, match="EVIDENCE_DUPLICATE") as error:
        _assemble(
            dossier=_dossier(claim=claim),
            claims=(claim,),
            evidence=(duplicate, duplicate),
        )
    assert error.value.code == "EVIDENCE_DUPLICATE"


@pytest.mark.parametrize(
    "mutation",
    (
        {"chunk_status": "stale"},
        {"revision_status": "stale"},
        {"source_status": "deleted"},
        {"sync_status": "running"},
        {"current_source_revision_id": None},
        {"entailment_verified": False},
        {"evidence_valid": False},
    ),
    ids=(
        "stale-chunk",
        "stale-revision",
        "deleted-source",
        "sync-running",
        "revision-not-current",
        "entailment-unverified",
        "evidence-invalid",
    ),
)
def test_non_current_or_invalid_evidence_fact_fails_closed(mutation: dict[str, object]) -> None:
    claim = _claim_record()
    fact = _fact(**mutation)  # type: ignore[arg-type]
    with pytest.raises(ReportBuildError, match="EVIDENCE_NOT_CURRENT") as error:
        _assemble(dossier=_dossier(claim=claim), claims=(claim,), evidence=(fact,))
    assert error.value.code == "EVIDENCE_NOT_CURRENT"


def test_root_source_binding_mismatch_fails_closed() -> None:
    claim = _claim_record()
    child_root = uuid4()
    child = _fact(source_root_source_id=child_root, root_source_id=child_root)
    bundle = _assemble(
        dossier=_dossier(claim=claim), claims=(claim,), evidence=(child,)
    )
    assert bundle.evidence_map[0].root_source_id == child_root
    validate_report_bundle(bundle)

    forged = _fact(source_root_source_id=child_root, root_source_id=SOURCE_ID)
    with pytest.raises(ReportBuildError, match="EVIDENCE_ROOT_MISMATCH") as error:
        _assemble(dossier=_dossier(claim=claim), claims=(claim,), evidence=(forged,))
    assert error.value.code == "EVIDENCE_ROOT_MISMATCH"


def test_contested_claim_missing_one_side_fails_closed() -> None:
    counter_claim = _claim_record(
        claim_id=COUNTER_CLAIM_ID,
        confidence=ConfidenceLevel.MEDIUM,
        state=ValidationState.CONTESTED,
    )
    dossier = _dossier(
        claim=counter_claim,
        executive=(),
        body=(COUNTER_CLAIM_ID,),
    )
    counter_fact = _fact(
        claim_id=COUNTER_CLAIM_ID,
        claim_evidence_id=COUNTER_ID,
        relation=EvidenceRelation.CONTRADICTS,
    )
    with pytest.raises(ReportBuildError, match="EVIDENCE_SUPPORT_MISSING") as error:
        _assemble(
            dossier=dossier,
            claims=(counter_claim,),
            evidence=(counter_fact,),
        )
    assert error.value.code == "EVIDENCE_SUPPORT_MISSING"

    support_fact = _fact(claim_id=COUNTER_CLAIM_ID, claim_evidence_id=SUPPORT_ID)
    with pytest.raises(ReportBuildError, match="EVIDENCE_SIDE_MISSING") as error:
        _assemble(
            dossier=dossier,
            claims=(counter_claim,),
            evidence=(support_fact,),
        )
    assert error.value.code == "EVIDENCE_SIDE_MISSING"

    both = _assemble(
        dossier=dossier,
        claims=(counter_claim,),
        evidence=(support_fact, counter_fact),
    )
    assert isinstance(both, object)
    assert len(both.claims[0].evidence) == 1
    assert len(both.claims[0].counter_evidence) == 1
    validate_report_bundle(both)


def test_supported_claim_without_current_support_fails_closed() -> None:
    claim = _claim_record()
    counter_only = _fact(
        claim_evidence_id=COUNTER_ID, relation=EvidenceRelation.CONTRADICTS
    )
    with pytest.raises(ReportBuildError, match="EVIDENCE_SUPPORT_MISSING") as error:
        _assemble(dossier=_dossier(claim=claim), claims=(claim,), evidence=(counter_only,))
    assert error.value.code == "EVIDENCE_SUPPORT_MISSING"


def test_calculation_claim_requires_verified_exact_replay() -> None:
    claim = _claim_record(
        claim_type=ClaimType.CALCULATION,
        confidence=ConfidenceLevel.MEDIUM,
        metric_definition_id=UUID("00000000-0000-4000-8000-000000000a01"),
    )
    fact = _fact(numeric_reproduced=None)
    with pytest.raises(ReportBuildError, match="METRIC_REPLAY_MISSING") as error:
        _assemble(
            dossier=_dossier(claim=claim),
            claims=(claim,),
            evidence=(fact,),
            metric_replays={CLAIM_ID: True},
        )
    assert error.value.code == "METRIC_REPLAY_MISSING"

    unverified = _fact(numeric_reproduced=True)
    with pytest.raises(ReportBuildError, match="METRIC_REPLAY_MISSING") as error:
        _assemble(
            dossier=_dossier(claim=claim),
            claims=(claim,),
            evidence=(unverified,),
            metric_replays={CLAIM_ID: False},
        )
    assert error.value.code == "METRIC_REPLAY_MISSING"

    verified = _fact(numeric_reproduced=True)
    bundle = _assemble(
        dossier=_dossier(claim=claim),
        claims=(claim,),
        evidence=(verified,),
        metric_replays={CLAIM_ID: True},
    )
    validate_report_bundle(bundle)


def test_recommendations_are_never_fabricated_without_exact_facts() -> None:
    claim = _claim_record(claim_type=ClaimType.RECOMMENDATION)
    bundle = _assemble(
        dossier=_dossier(claim=claim), claims=(claim,), evidence=(_fact(),)
    )
    assert bundle.recommendations == ()
    validate_report_bundle(bundle)


def test_missing_sources_flow_from_dossier_with_exact_counts() -> None:
    claim = _claim_record()
    failure = SourceFailure(
        source_id=uuid4(),
        source_locator="https://example.test/missing",
        connector_name=ConnectorKind.WEB_PAGE,
        code=SourceFailureCode.SOURCE_UNAVAILABLE,
        detail="source unavailable",
    )
    bundle = _assemble(
        dossier=_dossier(claim=claim, missing_sources=(failure,)),
        claims=(claim,),
        evidence=(_fact(),),
    )
    assert bundle.missing_sources == (failure,)
    assert bundle.validation_summary.missing_sources == 1
    validate_report_bundle(bundle)
