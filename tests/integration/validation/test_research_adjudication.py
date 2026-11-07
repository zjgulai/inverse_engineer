"""Integration tests for DR-T10: Ledger, Adjudication, Dossier."""

from __future__ import annotations

import asyncio
import inspect
import json
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.audit.contracts import AuditEventDraft
from app.audit.service import AuditService
from app.db.models.evidence import Claim
from app.db.session import create_session_factory
from app.evidence import ledger as ledger_module
from app.evidence.contracts import (
    ClaimType,
    ConfidenceLevel,
    Contradiction,
    CounterevidenceCategory,
    CounterevidenceRecord,
    EvidenceGap,
    EvidenceRelation,
    Observation,
)
from app.evidence.ledger import (
    LedgerBindingError,
    LedgerOutputConflict,
    LedgerWriteError,
    LedgerWriteResult,
    LedgerWriteStatus,
    PostgresEvidenceLedger,
    WorkerOutputLedgerEntry,
    _build_write_plan,
    _compute_payload_hash,
    _is_gap_only_output,
)
from app.models.contracts import ModelBudget, canonical_typed_model_output
from app.research.budget import settle_worker_model_reservation_in_session
from app.research.dossier import DossierStatus, PostgresDossierBuilder
from app.validation.adjudicator import (
    AdjudicationConfidence,
    PostgresClaimAdjudicator,
)
from app.validation.independence import IndependenceLevel, PostgresIndependenceChecker
from app.validation.metrics import (
    FORMULA_VERSION,
    ROUNDING_POLICY,
    MetricBindingError,
    MetricPersistenceError,
    MetricReplayConflict,
    MetricResultStatus,
    PostgresMetricDispatcher,
)
from app.workers.channel_radar import ChannelRadarDraft
from app.workers.contracts import (
    CounterreviewAttestation,
    MetricOperand,
    MetricOperandRole,
    MetricOperation,
    MetricRequest,
    ProposedClaim,
    ProposedEvidenceRef,
    WorkerDraftMetricOperand,
    WorkerExecutionContextSeed,
    WorkerExecutionSpec,
    WorkerInput,
    WorkerOutput,
    WorkerRunContext,
    canonical_worker_execution_spec_hash,
    canonical_worker_execution_spec_json,
)
from app.workers.dependencies import WorkerEvidenceMaterial
from app.workers.projector import WorkerOutputProjector
from app.workers.red_team import RedTeamDraft
from tests.integration.db import test_m1a_evidence_integrity_schema as schema_fixture
from tests.integration.db.test_m1a_worker_execution_integrity_schema import (
    _insert_bundle_member,
    _insert_r6_worker_model_policy,
)
from tests.integration.workers.test_red_team_ledger_binding import (
    _reserve_exact_worker_model,
    _seed_approved_budget,
)
from tests.integration.workers.test_worker_output_projection_matrix import (
    _claim as _claim_projection_case,
)
from tests.integration.workers.test_worker_output_projection_matrix import (
    _entry as _projection_entry,
)
from tests.integration.workers.test_worker_output_projection_matrix import (
    _exact_projection,
    _insert_model_binding,
    _terminalize_for_standalone,
)
from tests.integration.workers.test_worker_output_projection_matrix import (
    _new_case as _new_projection_case,
)

NOW = datetime(2026, 8, 1, tzinfo=UTC)
TENANT = "test-t"
TASK_ID = UUID("00000000-0000-4000-8000-000000001001")
WORKER_RUN_ID = UUID("00000000-0000-4000-8000-000000001002")
MODEL_RUN_ID = UUID("00000000-0000-4000-8000-000000001003")
SUBQ_ID = UUID("00000000-0000-4000-8000-000000001004")
SRC_A = UUID("00000000-0000-4000-8000-0000000000a1")
SRC_B = UUID("00000000-0000-4000-8000-0000000000b1")
SRC_C = UUID("00000000-0000-4000-8000-0000000000c1")
CLAIM_ID_1 = UUID("00000000-0000-4000-8000-00000000c001")


@dataclass(frozen=True)
class _LedgerFixture:
    engine: AsyncEngine
    entry: WorkerOutputLedgerEntry
    model_run_id: UUID


def _canonical_output(
    seed: schema_fixture.SeededEvidence,
    *,
    worker_run_id: UUID,
    second_revision_id: UUID,
    second_chunk_id: UUID,
    primary_captured_at: datetime,
    second_captured_at: datetime,
) -> WorkerOutput:
    request_id = uuid4()
    observations = (
        Observation(
            observation_id=uuid4(),
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            source_id=seed.source_id,
            chunk_id=seed.chunk_id,
            source_revision_id=seed.source_revision_id,
            source_locator=f"https://example.invalid/primary-{seed.source_id}",
            statement="Primary source reports one order.",
            event_time=None,
            captured_at=primary_captured_at,
        ),
        Observation(
            observation_id=uuid4(),
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            source_id=seed.other_source_id,
            chunk_id=second_chunk_id,
            source_revision_id=second_revision_id,
            source_locator=f"https://example.invalid/other-{seed.other_source_id}",
            statement="Independent source corroborates the order.",
            event_time=None,
            captured_at=second_captured_at,
        ),
    )
    request = MetricRequest(
        metric_request_id=request_id,
        metric_definition_id=seed.metric_definition_id,
        task_id=seed.task_id,
        subquestion_id=seed.subquestion_id,
        operation=MetricOperation.SUM,
        operands=(
            MetricOperand(
                operand_id=uuid4(),
                value=Decimal("1.000000000000"),
                distinct_key=None,
                role=MetricOperandRole.VALUE,
                entity_id=None,
                source_id=seed.source_id,
                chunk_id=seed.chunk_id,
                unit="count",
                grain="event",
                window="P30D",
                timezone="UTC",
            ),
        ),
        result_unit="count",
        result_grain="event",
        result_window="P30D",
        timezone="UTC",
        top_k=None,
        claim_id=None,
    )
    calculation = ProposedClaim(
        claim_type=ClaimType.CALCULATION,
        statement="The exact deterministic total is one.",
        subject_entity_ids=[],
        metric_request_id=request_id,
        event_time_start=None,
        event_time_end=None,
        confidence_level=ConfidenceLevel.HIGH,
        evidence_refs=(
            ProposedEvidenceRef(
                chunk_id=seed.chunk_id,
                relation=EvidenceRelation.SUPPORTS,
            ),
            ProposedEvidenceRef(
                chunk_id=second_chunk_id,
                relation=EvidenceRelation.SUPPORTS,
            ),
        ),
        window="P30D",
        grain="event",
        timezone="UTC",
    )
    fact = ProposedClaim(
        claim_type=ClaimType.FACT,
        statement="The primary source contains one exact event.",
        subject_entity_ids=[],
        metric_request_id=None,
        event_time_start=None,
        event_time_end=None,
        confidence_level=ConfidenceLevel.MEDIUM,
        evidence_refs=(
            ProposedEvidenceRef(
                chunk_id=seed.chunk_id,
                relation=EvidenceRelation.SUPPORTS,
            ),
        ),
        window="P30D",
        grain="event",
        timezone="UTC",
    )
    preliminary = WorkerOutput(
        worker_run_id=worker_run_id,
        task_id=seed.task_id,
        subquestion_id=seed.subquestion_id,
        observations=observations,
        metric_requests=(request,),
        proposed_claims=(calculation, fact),
        missing_evidence=(
            EvidenceGap(
                gap_id=uuid4(),
                tenant_key=seed.tenant_key,
                task_id=seed.task_id,
                subquestion_id=seed.subquestion_id,
                description="A third independent source is unavailable.",
                caused_by="fixture_source_unavailable",
            ),
        ),
        contradictions=(),
        stop_reason="evidence_sufficient",
    )
    preliminary_entry = WorkerOutputLedgerEntry(
        tenant_key=seed.tenant_key,
        task_id=seed.task_id,
        worker_run_id=worker_run_id,
        evidence_bundle_version=1,
        output=preliminary,
        allowed_source_ids=frozenset({seed.source_id, seed.other_source_id}),
    )
    generated_fact_id = _build_write_plan(preliminary_entry).claim_ids[1]
    return WorkerOutput(
        **{
            **preliminary.model_dump(),
            "contradictions": (
                Contradiction(
                    contradiction_id=uuid4(),
                    tenant_key=seed.tenant_key,
                    task_id=seed.task_id,
                    subquestion_id=seed.subquestion_id,
                    claim_id_a=generated_fact_id,
                    claim_id_b=seed.claim_id,
                    dimension="order_count",
                    detail="The older Claim records a conflicting count.",
                ),
            ),
        }
    )


def _add_counterreview(output: WorkerOutput) -> WorkerOutput:
    target_claim_id = output.contradictions[0].claim_id_b
    review = CounterevidenceRecord(
        counterevidence_id=uuid4(),
        task_id=output.task_id,
        target_claim_id=target_claim_id,
        category="causal_leap",
        description="The high-impact Claim needs an independent check.",
        severity="high",
        evidence_reference=json.dumps(
            {
                "case_id": f"adjudication-{target_claim_id}",
                "finding_code": "causal_overreach",
                "disposition": "contested",
                "reason_code": "COUNTER_SEARCH_CAUSAL_OVERREACH",
                "epistemic_limitation": "Causality remains unverified.",
                "required_fields": {"support_count": "1"},
            },
            sort_keys=True,
        ),
        evidence_chunk_ids=(output.observations[0].chunk_id,),
    )
    return output.model_copy(
        update={
            "observations": output.observations[:1],
            "metric_requests": (),
            "proposed_claims": (),
            "missing_evidence": (),
            "contradictions": (),
            "counterevidence_reviews": (review,),
        }
    )


def _gap_only_output(output: WorkerOutput) -> WorkerOutput:
    return output.model_copy(
        update={
            "observations": (),
            "metric_requests": (),
            "proposed_claims": (),
            "contradictions": (),
            "counterevidence_reviews": (),
            "stop_reason": "no_data",
        }
    )


async def _prepare_canonical_counterreview_fixture(
    database_url: str,
) -> _LedgerFixture:
    case = await _new_projection_case(database_url, "red_team")
    claim = await _claim_projection_case(case)
    draft, output = await _exact_projection(
        case,
        claim.worker_run_id,
        "red_team",
    )
    model_run_id = await _insert_model_binding(
        case,
        claim.worker_run_id,
        "red_team",
        draft,
        include_typed=True,
    )
    await _terminalize_for_standalone(case, claim.worker_run_id, output)
    return _LedgerFixture(
        engine=case.engine,
        entry=_projection_entry(case, output),
        model_run_id=model_run_id,
    )


def _plain_channel_radar_draft(
    seed: schema_fixture.SeededEvidence,
    second_chunk_id: UUID,
    *,
    metric_definition_id: UUID,
    result_window: str,
) -> ChannelRadarDraft:
    return ChannelRadarDraft.model_validate(
        {
            "channel_signal_kind": "rhythm",
            "observations": [
                {
                    "chunk_id": str(seed.chunk_id),
                    "statement": "Primary source reports one order.",
                },
                {
                    "chunk_id": str(second_chunk_id),
                    "statement": "Independent source corroborates the order.",
                },
            ],
            "proposed_claims": [
                {
                    "claim_type": "calculation",
                    "statement": "The exact deterministic total is one.",
                    "confidence_level": "high",
                    "evidence_chunk_ids": [str(seed.chunk_id), str(second_chunk_id)],
                    "referenced_prior_claim_ids": [],
                    "worker_note": "Exact plain-worker fixture coordinates.",
                    "semantics": {"kind": "rhythm", "window": "2026-Q2"},
                },
                {
                    "claim_type": "fact",
                    "statement": "The primary source contains one exact event.",
                    "confidence_level": "medium",
                    "evidence_chunk_ids": [str(seed.chunk_id)],
                    "referenced_prior_claim_ids": [],
                    "worker_note": "Exact plain-worker fixture coordinates.",
                    "semantics": {"kind": "rhythm", "window": "2026-Q2"},
                },
            ],
            "metric_requests": [
                {
                    "metric_definition_id": str(metric_definition_id),
                    "operation": "sum",
                    "operands": [
                        {
                            "chunk_id": str(seed.chunk_id),
                            "source_id": str(seed.source_id),
                            "value": "1.000000000000",
                            "role": "value",
                        }
                    ],
                    "result_unit": "USD",
                    "result_grain": "en-US",
                    "result_window": result_window,
                    "timezone": "UTC",
                    "calculation_claim_ordinal": 0,
                }
            ],
            "contradictions": [
                {
                    "dimension": "order_count",
                    "detail": "The older Claim records a conflicting count.",
                    "claim_a_ordinal": 1,
                    "claim_b_id": str(seed.claim_id),
                }
            ],
            "missing_evidence": [
                {
                    "description": "A third independent source is unavailable.",
                    "caused_by": "fixture_source_unavailable",
                }
            ],
        }
    )


def _plain_projection_materials(
    seed: schema_fixture.SeededEvidence,
    *,
    second_revision_id: UUID,
    second_chunk_id: UUID,
    primary_captured_at: datetime,
) -> tuple[WorkerEvidenceMaterial, ...]:
    """Materials exactly as the Ledger gate reloads them from the frozen Bundle."""
    return (
        WorkerEvidenceMaterial(
            source_id=seed.source_id,
            root_source_id=seed.source_id,
            source_revision_id=seed.source_revision_id,
            chunk_id=seed.chunk_id,
            resource_id=None,
            source_locator=f"https://example.invalid/primary-{seed.source_id}",
            content_text="evidence",
            event_time=None,
            captured_at=primary_captured_at,
        ),
        WorkerEvidenceMaterial(
            source_id=seed.other_source_id,
            root_source_id=seed.other_source_id,
            source_revision_id=second_revision_id,
            chunk_id=second_chunk_id,
            resource_id=None,
            source_locator=f"https://example.invalid/other-{seed.other_source_id}",
            content_text="second evidence",
            event_time=None,
            captured_at=NOW,
        ),
    )


def _plain_runtime_context(
    tenant_key: str,
    spec: WorkerExecutionSpec,
    worker_run_id: UUID,
    spec_hash: str,
) -> WorkerRunContext:
    return WorkerRunContext(
        tenant_key=tenant_key,
        worker_run_id=worker_run_id,
        execution_spec_hash=spec_hash,
        **spec.context_seed.model_dump(mode="python"),
    )


async def _database_has_v2_worker_execution(database_url: str) -> bool:
    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            present = await connection.scalar(
                text(
                    "SELECT to_regclass('public.research_worker_execution_specs') "
                    "IS NOT NULL"
                )
            )
    finally:
        await engine.dispose()
    return bool(present)


DraftTransform = Callable[
    [ChannelRadarDraft, tuple[WorkerEvidenceMaterial, ...]],
    ChannelRadarDraft,
]


async def _prepare_ledger_fixture(
    database_url: str,
    *,
    transform_output: Callable[[WorkerOutput], WorkerOutput] | None = None,
    draft_transform: DraftTransform | None = None,
    model_status: str | None = "succeeded",
) -> _LedgerFixture:
    if transform_output is _add_counterreview and model_status == "succeeded":
        return await _prepare_canonical_counterreview_fixture(database_url)

    seed = await schema_fixture._seed_evidence(database_url)
    worker_run_id = uuid4()
    work_item_id = uuid4()
    lease_generation = uuid4()
    model_run_id = uuid4()
    second_revision_id = uuid4()
    second_chunk_id = uuid4()
    output_metric_definition_id = uuid4()
    second_captured_at = NOW
    engine = create_async_engine(database_url)
    async with engine.connect() as connection:
        primary_captured_at = await connection.scalar(
            text(
                "SELECT captured_at FROM source_revisions "
                "WHERE tenant_key = :tenant_key "
                "AND source_revision_id = :source_revision_id"
            ),
            {
                "tenant_key": seed.tenant_key,
                "source_revision_id": seed.source_revision_id,
            },
        )
    assert isinstance(primary_captured_at, datetime)
    output = _canonical_output(
        seed,
        worker_run_id=worker_run_id,
        second_revision_id=second_revision_id,
        second_chunk_id=second_chunk_id,
        primary_captured_at=primary_captured_at,
        second_captured_at=second_captured_at,
    )
    red_team_spec: WorkerExecutionSpec | None = None
    typed_red_team_output = None
    plain_spec: WorkerExecutionSpec | None = None
    plain_draft: ChannelRadarDraft | None = None
    typed_plain_output = None
    logical_work_kind = "worker"
    lease_owner = "channel_radar"
    worker_input_hash = "a" * 64
    context_result_window = f"{NOW.date()}/{NOW.date()}"
    if output.counterevidence_reviews:
        logical_work_kind = "red_team"
        lease_owner = "red-team-fixture"
        policy_id, policy_hash = await _insert_r6_worker_model_policy(
            database_url,
            tenant_key=seed.tenant_key,
            work_kind="red_team",
        )
        target_claim_ids = tuple(
            review.target_claim_id for review in output.counterevidence_reviews
        )
        red_team_spec = WorkerExecutionSpec(
            schema_version="m1a-worker-execution-spec-v1",
            task_id=seed.task_id,
            work_item_id=work_item_id,
            work_kind="red_team",
            approved_subquestion_id=seed.subquestion_id,
            worker_model_policy_id=policy_id,
            worker_model_policy_hash=policy_hash,
            worker_input=WorkerInput(
                task_id=seed.task_id,
                subquestion_id=seed.subquestion_id,
                objective="Counter-search the exact high-impact Claim.",
                allowed_source_ids=(seed.source_id, seed.other_source_id),
                source_budget=2,
                model_budget=ModelBudget(
                    max_input_tokens=1_000,
                    max_output_tokens=500,
                    max_cost_usd=Decimal("1"),
                    max_wall_seconds=60,
                ),
                required_output_claim_types=(),
            ),
            context_seed=WorkerExecutionContextSeed(
                market_country="US",
                market_locale="en-US",
                market_currency="USD",
                market_timezone="UTC",
                time_start=NOW,
                time_end=NOW,
                allowed_connectors=("web",),
                evidence_bundle_version=1,
                deadline=None,
                prior_claim_ids=target_claim_ids,
                high_impact_claim_ids=target_claim_ids,
            ),
        )
        worker_input_hash = canonical_worker_execution_spec_hash(red_team_spec)
        output = output.model_copy(
            update={
                "counterreview_attestation": CounterreviewAttestation(
                    attestation_id=uuid4(),
                    execution_spec_hash=worker_input_hash,
                    expected_target_claim_ids=target_claim_ids,
                    reviewed_target_claim_ids=target_claim_ids,
                    counter_search_completed=True,
                    categories_checked=tuple(CounterevidenceCategory),
                )
            }
        )
        typed_red_team_output = canonical_typed_model_output(
            RedTeamDraft.model_validate(
                {
                    "review_mode": "counter_search",
                    "counter_search_completed": True,
                    "categories_checked": [
                        category.value for category in CounterevidenceCategory
                    ],
                    "observations": [
                        {
                            "chunk_id": str(observation.chunk_id),
                            "statement": observation.statement,
                        }
                        for observation in output.observations
                    ],
                    "proposed_claims": [],
                    "missing_evidence": [],
                    "counterevidence_reviews": [
                        {
                            "target_claim_id": str(review.target_claim_id),
                            "category": review.category.value,
                            "description": review.description,
                            "severity": review.severity,
                            "evidence_reference": review.evidence_reference,
                            "evidence_chunk_ids": [
                                str(chunk_id)
                                for chunk_id in review.evidence_chunk_ids
                            ],
                        }
                        for review in output.counterevidence_reviews
                    ],
                }
            ),
            schema_version="m1a-red-team-draft-v1",
        )
    elif await _database_has_v2_worker_execution(database_url):
        logical_work_kind = "channel_radar"
        policy_id, policy_hash = await _insert_r6_worker_model_policy(
            database_url,
            tenant_key=seed.tenant_key,
            work_kind="channel_radar",
        )
        allowed_source_ids = tuple(
            sorted(
                (seed.source_id, seed.other_source_id)
                if model_status is not None
                else (),
                key=str,
            )
        )
        plain_spec = WorkerExecutionSpec(
            schema_version="m1a-worker-execution-spec-v1",
            task_id=seed.task_id,
            work_item_id=work_item_id,
            work_kind="channel_radar",
            approved_subquestion_id=seed.subquestion_id,
            worker_model_policy_id=policy_id,
            worker_model_policy_hash=policy_hash,
            worker_input=WorkerInput(
                task_id=seed.task_id,
                subquestion_id=seed.subquestion_id,
                objective="Project the exact channel radar output.",
                allowed_source_ids=allowed_source_ids,
                source_budget=len(allowed_source_ids),
                model_budget=ModelBudget(
                    max_input_tokens=1_000,
                    max_output_tokens=500,
                    max_cost_usd=Decimal("1.00"),
                    max_wall_seconds=60,
                ),
                required_output_claim_types=("calculation", "fact"),
            ),
            context_seed=WorkerExecutionContextSeed(
                market_country="US",
                market_locale="en-US",
                market_currency="USD",
                market_timezone="UTC",
                time_start=NOW,
                time_end=NOW,
                allowed_connectors=("web",),
                evidence_bundle_version=1,
                deadline=None,
                prior_claim_ids=(),
                high_impact_claim_ids=(),
            ),
        )
        worker_input_hash = canonical_worker_execution_spec_hash(plain_spec)
        if model_status == "succeeded":
            plain_draft = _plain_channel_radar_draft(
                seed,
                second_chunk_id,
                metric_definition_id=output_metric_definition_id,
                result_window=context_result_window,
            )
            typed_plain_output = canonical_typed_model_output(
                plain_draft,
                schema_version="m1a-channel-radar-draft-v1",
            )
    if plain_draft is not None and typed_plain_output is not None:
        plain_context = _plain_runtime_context(
            seed.tenant_key, plain_spec, worker_run_id, worker_input_hash
        )
        materials = _plain_projection_materials(
            seed,
            second_revision_id=second_revision_id,
            second_chunk_id=second_chunk_id,
            primary_captured_at=primary_captured_at,
        )
        if draft_transform is not None:
            plain_draft = draft_transform(plain_draft, materials)
            typed_plain_output = canonical_typed_model_output(
                plain_draft,
                schema_version="m1a-channel-radar-draft-v1",
            )
        output = WorkerOutputProjector.for_work_kind("channel_radar").project(
            worker_input=plain_spec.worker_input,
            context=plain_context,
            materials=materials,
            prior_claims=(),
            draft=plain_draft,
        )
    if transform_output is not None:
        output = transform_output(output)
    if plain_spec is not None and _is_gap_only_output(output):
        output = WorkerOutputProjector.for_work_kind("channel_radar").gap_output(
            worker_input=plain_spec.worker_input,
            context=_plain_runtime_context(
                seed.tenant_key, plain_spec, worker_run_id, worker_input_hash
            ),
            caused_by="NO_DATA" if model_status is None else "MODEL_PROVIDER_FAILED",
            description=(
                "No exact Evidence Bundle material is available."
                if model_status is None
                else "The structured model provider was unavailable."
            ),
        )
    entry = WorkerOutputLedgerEntry(
        tenant_key=seed.tenant_key,
        task_id=seed.task_id,
        worker_run_id=worker_run_id,
        evidence_bundle_version=1,
        output=output,
        allowed_source_ids=(
            frozenset()
            if model_status is None
            else frozenset({seed.source_id, seed.other_source_id})
        ),
    )
    payload_hash = _compute_payload_hash(output)
    async with engine.begin() as connection:
        principal_id = await connection.scalar(
            text(
                "SELECT user_id FROM acl_check_runs "
                "WHERE tenant_key = :tenant_key "
                "AND acl_check_run_id = :acl_snapshot_id"
            ),
            {
                "tenant_key": seed.tenant_key,
                "acl_snapshot_id": seed.acl_snapshot_id,
            },
        )
        assert principal_id is not None
        acl_snapshot_id = uuid4()
        for source_id in (seed.source_id, seed.other_source_id):
            resource_id = uuid4()
            await connection.execute(
                text(
                    "INSERT INTO resources "
                    "(tenant_key, resource_id, connector_name, external_id, "
                    "resource_type, status) VALUES "
                    "(:tenant_key, :resource_id, 'web', :external_id, "
                    "'document', 'active')"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "resource_id": resource_id,
                    "external_id": f"t7-ledger-{resource_id}",
                },
            )
            await connection.execute(
                text(
                    "UPDATE sources SET resource_id = :resource_id "
                    "WHERE tenant_key = :tenant_key AND source_id = :source_id"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "resource_id": resource_id,
                    "source_id": source_id,
                },
            )
            if source_id == seed.source_id:
                first_resource_id = resource_id
            else:
                second_resource_id = resource_id
        await connection.execute(
            text(
                "INSERT INTO acl_check_runs "
                "(tenant_key, acl_check_run_id, user_id, credential_id, "
                "acl_epoch, status) VALUES "
                "(:tenant_key, :acl_snapshot_id, :principal_id, "
                ":credential_id, 0, 'running')"
            ),
            {
                "tenant_key": seed.tenant_key,
                "acl_snapshot_id": acl_snapshot_id,
                "principal_id": principal_id,
                "credential_id": uuid4(),
            },
        )
        for resource_id in (first_resource_id, second_resource_id):
            await connection.execute(
                text(
                    "INSERT INTO acl_check_entries "
                    "(tenant_key, acl_check_run_id, resource_id, allowed, "
                    "decision_code) VALUES "
                    "(:tenant_key, :acl_snapshot_id, :resource_id, true, 'allowed')"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "acl_snapshot_id": acl_snapshot_id,
                    "resource_id": resource_id,
                },
            )
        await connection.execute(
            text(
                "UPDATE acl_check_runs SET status = 'succeeded', "
                "fingerprint = acl_allowed_set_fingerprint("
                ":tenant_key, :acl_snapshot_id), "
                "completed_at = statement_timestamp() "
                "WHERE tenant_key = :tenant_key "
                "AND acl_check_run_id = :acl_snapshot_id"
            ),
            {
                "tenant_key": seed.tenant_key,
                "acl_snapshot_id": acl_snapshot_id,
            },
        )
        seed = replace(seed, acl_snapshot_id=acl_snapshot_id)
        await schema_fixture._insert_bundle_version(connection, seed)
        await connection.execute(
            text(
                "INSERT INTO source_revisions "
                "(tenant_key, source_revision_id, source_id, revision_fingerprint, "
                "source_hash, captured_at, status, media_type) VALUES "
                "(:tenant_key, :source_revision_id, :source_id, :fingerprint, "
                ":source_hash, :captured_at, 'active', 'text/html')"
            ),
            {
                "tenant_key": seed.tenant_key,
                "source_revision_id": second_revision_id,
                "source_id": seed.other_source_id,
                "fingerprint": "c" * 64,
                "source_hash": "d" * 64,
                "captured_at": second_captured_at,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO chunks "
                "(tenant_key, chunk_id, source_revision_id, status, locator, spans, "
                "locator_hash, content_hash, content_text, untrusted_content) VALUES "
                "(:tenant_key, :chunk_id, :source_revision_id, 'active', "
                "CAST(:locator AS jsonb), CAST(:spans AS jsonb), :locator_hash, "
                ":content_hash, 'second evidence', true)"
            ),
            {
                "tenant_key": seed.tenant_key,
                "chunk_id": second_chunk_id,
                "source_revision_id": second_revision_id,
                "locator": '{"kind":"line"}',
                "spans": '[{"start":1,"end":1}]',
                "locator_hash": "e" * 64,
                "content_hash": "f" * 64,
            },
        )
        for source_id, revision_id in (
            (seed.source_id, seed.source_revision_id),
            (seed.other_source_id, second_revision_id),
        ):
            await connection.execute(
                text(
                    "INSERT INTO source_sync_state "
                    "(tenant_key, source_id, current_source_revision_id, sync_status, "
                    "last_attempt_at, last_succeeded_at) VALUES "
                    "(:tenant_key, :source_id, :revision_id, 'succeeded', "
                    "statement_timestamp(), statement_timestamp())"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "source_id": source_id,
                    "revision_id": revision_id,
                },
            )
        if plain_draft is not None:
            await connection.execute(
                text(
                    "INSERT INTO metric_definitions "
                    "(tenant_key, metric_definition_id, name, unit, grain, \"window\", "
                    "formula) VALUES (:tenant_key, :metric_definition_id, :metric_name, "
                    "'USD', 'en-US', :result_window, 'sum')"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "metric_definition_id": output_metric_definition_id,
                    "metric_name": f"projected-{output_metric_definition_id}",
                    "result_window": context_result_window,
                },
            )
        if await connection.scalar(
            text("SELECT to_regclass('public.research_evidence_bundle_members')")
        ) is not None and not (
            plain_spec is not None and model_status is None
        ):
            # The 0018 spec trigger requires the spec's allowed source set to
            # equal the frozen Bundle source set, and a no-ModelRun gap-only
            # write requires an empty allowed set, so that case seeds no
            # Bundle members.
            await _insert_bundle_member(connection, seed)
            await _insert_bundle_member(
                connection,
                replace(seed, chunk_id=second_chunk_id),
            )
        await connection.execute(
            text(
                "INSERT INTO research_work_items "
                "(tenant_key, work_item_id, task_id, work_item_key, work_kind, state, "
                "payload_hash, attempt, max_attempts) VALUES "
                "(:tenant_key, :work_item_id, :task_id, :work_item_key, :work_kind, "
                "'pending', :input_hash, 1, 3)"
            ),
            {
                "tenant_key": seed.tenant_key,
                "work_item_id": work_item_id,
                "task_id": seed.task_id,
                "work_item_key": f"ledger-{worker_run_id}",
                "work_kind": logical_work_kind,
                "input_hash": worker_input_hash,
            },
        )
        if red_team_spec is not None:
            await connection.execute(
                text(
                    "INSERT INTO research_worker_execution_specs "
                    "(tenant_key, task_id, work_item_id, schema_version, work_kind, "
                    "approved_subquestion_id, worker_model_policy_id, "
                    "worker_model_policy_hash, evidence_bundle_version, "
                    "spec_payload_json, spec_hash) VALUES "
                    "(:tenant_key, :task_id, :work_item_id, "
                    "'m1a-worker-execution-spec-v1', 'red_team', :subquestion_id, "
                    ":policy_id, :policy_hash, 1, :spec_payload, :spec_hash)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "work_item_id": work_item_id,
                    "subquestion_id": seed.subquestion_id,
                    "policy_id": red_team_spec.worker_model_policy_id,
                    "policy_hash": red_team_spec.worker_model_policy_hash,
                    "spec_payload": canonical_worker_execution_spec_json(
                        red_team_spec
                    ),
                    "spec_hash": worker_input_hash,
                },
            )
        elif plain_spec is not None:
            await connection.execute(
                text(
                    "INSERT INTO research_worker_execution_specs "
                    "(tenant_key, task_id, work_item_id, schema_version, work_kind, "
                    "approved_subquestion_id, worker_model_policy_id, "
                    "worker_model_policy_hash, evidence_bundle_version, "
                    "spec_payload_json, spec_hash) VALUES "
                    "(:tenant_key, :task_id, :work_item_id, "
                    "'m1a-worker-execution-spec-v1', :work_kind, :subquestion_id, "
                    ":policy_id, :policy_hash, 1, :spec_payload, :spec_hash)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "work_item_id": work_item_id,
                    "work_kind": plain_spec.work_kind,
                    "subquestion_id": seed.subquestion_id,
                    "policy_id": plain_spec.worker_model_policy_id,
                    "policy_hash": plain_spec.worker_model_policy_hash,
                    "spec_payload": canonical_worker_execution_spec_json(plain_spec),
                    "spec_hash": worker_input_hash,
                },
            )
        await connection.execute(
            text(
                "UPDATE research_work_items SET state = 'running', "
                "lease_owner = :lease_owner, lease_generation = :lease_generation, "
                "lease_expires_at = statement_timestamp() + interval '5 minutes', "
                "last_heartbeat_at = statement_timestamp(), "
                "started_at = statement_timestamp(), dispatch_ready_at = NULL, "
                "updated_at = statement_timestamp() "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                "AND work_item_id = :work_item_id"
            ),
            {
                "tenant_key": seed.tenant_key,
                "task_id": seed.task_id,
                "work_item_id": work_item_id,
                "lease_owner": lease_owner,
                "lease_generation": lease_generation,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO research_worker_runs "
                "(tenant_key, worker_run_id, task_id, work_item_id, worker_name, "
                "attempt, status, input_hash) VALUES "
                "(:tenant_key, :worker_run_id, :task_id, :work_item_id, "
                ":lease_owner, 1, 'running', :input_hash)"
            ),
            {
                "tenant_key": seed.tenant_key,
                "worker_run_id": worker_run_id,
                "task_id": seed.task_id,
                "work_item_id": work_item_id,
                "lease_owner": lease_owner,
                "input_hash": worker_input_hash,
            },
        )
        if plain_spec is not None and model_status is not None:
            # The Root-B reservation and model binding need the committed
            # running lease; terminalization happens after settlement.
            pass
        else:
            await connection.execute(
                text(
                    "UPDATE research_work_items SET state = 'succeeded', "
                    "lease_owner = NULL, lease_generation = NULL, lease_expires_at = NULL, "
                    "finished_at = statement_timestamp(), result_hash = :result_hash, "
                    "updated_at = statement_timestamp() "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND work_item_id = :work_item_id"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "work_item_id": work_item_id,
                    "result_hash": payload_hash,
                },
            )
            await connection.execute(
                text(
                    "UPDATE research_worker_runs SET status = 'succeeded', "
                    "output_hash = :output_hash, finished_at = statement_timestamp() "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND worker_run_id = :worker_run_id"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "worker_run_id": worker_run_id,
                    "output_hash": payload_hash,
                },
            )
            if model_status is not None:
                await connection.execute(
                    text(
                        "INSERT INTO model_runs "
                        "(tenant_key, model_run_id, request_id, task_id, provider, "
                        "model_name, model_revision, status, prompt_template_version, "
                        "input_source_ids, input_hash, output_hash, latency_ms, "
                        "structured_output_valid, safe_error_code, started_at, "
                        "finished_at) VALUES "
                        "(:tenant_key, :model_run_id, :worker_run_id, :task_id, 'test', "
                        "'test-model', :model_revision, :model_status, "
                        ":prompt_template_version, "
                        "ARRAY[:source_id, :other_source_id]::uuid[], :input_hash, "
                        ":output_hash, 1, :structured_output_valid, :safe_error_code, "
                        "statement_timestamp(), statement_timestamp())"
                    ),
                    {
                        "tenant_key": seed.tenant_key,
                        "model_run_id": model_run_id,
                        "worker_run_id": worker_run_id,
                        "task_id": seed.task_id,
                        "source_id": seed.source_id,
                        "other_source_id": seed.other_source_id,
                        "input_hash": "b" * 64,
                        "prompt_template_version": (
                            "m1a-red-team-prompt-v1"
                            if red_team_spec is not None
                            else "m1a-v1"
                        ),
                        "model_revision": (
                            "test-revision" if model_status == "succeeded" else None
                        ),
                        "model_status": model_status,
                        "output_hash": (
                            typed_red_team_output.output_hash
                            if typed_red_team_output is not None
                            else "9" * 64
                        )
                        if model_status == "succeeded"
                        else None,
                        "structured_output_valid": model_status == "succeeded",
                        "safe_error_code": (
                            None
                            if model_status == "succeeded"
                            else "MODEL_PROVIDER_FAILED"
                        ),
                    },
                )
                if red_team_spec is not None and typed_red_team_output is not None:
                    await connection.execute(
                        text(
                            "INSERT INTO worker_model_outputs "
                            "(tenant_key, task_id, worker_run_id, model_run_id, "
                            "request_id, input_hash, execution_spec_hash, "
                            "prompt_template_version, output_schema_name, "
                            "output_schema_version, output_payload, output_hash) VALUES "
                            "(:tenant_key, :task_id, :worker_run_id, :model_run_id, "
                            ":worker_run_id, :input_hash, :spec_hash, "
                            "'m1a-red-team-prompt-v1', 'RedTeamDraft', "
                            "'m1a-red-team-draft-v1', CAST(:output_payload AS jsonb), "
                            ":output_hash)"
                        ),
                        {
                            "tenant_key": seed.tenant_key,
                            "task_id": seed.task_id,
                            "worker_run_id": worker_run_id,
                            "model_run_id": model_run_id,
                            "input_hash": "b" * 64,
                            "spec_hash": worker_input_hash,
                            "output_payload": json.dumps(
                                typed_red_team_output.output_payload,
                                sort_keys=True,
                            ),
                            "output_hash": typed_red_team_output.output_hash,
                        },
                    )
    if plain_spec is not None and model_status is not None:
        await _seed_approved_budget(engine, seed)
        reservation_id = await _reserve_exact_worker_model(
            engine,
            seed=seed,
            worker_run_id=worker_run_id,
            spec=plain_spec,
            input_hash="8" * 64,
        )
        failed_model = model_status != "succeeded"
        model_input_source_ids = tuple(
            sorted((seed.source_id, seed.other_source_id), key=str)
        )
        factory = create_session_factory(engine)
        async with factory() as session, session.begin():
            await session.execute(
                text(
                    "INSERT INTO model_runs "
                    "(tenant_key, model_run_id, request_id, task_id, work_item_id, "
                    "execution_spec_hash, budget_reservation_id, provider, "
                    "model_name, model_revision, status, prompt_template_version, "
                    "input_source_ids, input_hash, output_hash, latency_ms, "
                    "input_tokens, output_tokens, cost_usd, structured_output_valid, "
                    "safe_error_code, started_at, finished_at) VALUES "
                    "(:tenant_key, :model_run_id, :worker_run_id, :task_id, "
                    ":work_item_id, :spec_hash, :reservation_id, 'test', "
                    "'m1a-worker-structured', 'test-revision', :model_status, "
                    "'m1a-channel-radar-prompt-v1', "
                    "CAST(:model_input_source_ids AS uuid[]), :input_hash, "
                    ":output_hash, 1, 1, 1, :cost_usd, :structured_output_valid, "
                    ":safe_error_code, statement_timestamp(), statement_timestamp())"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "model_run_id": model_run_id,
                    "worker_run_id": worker_run_id,
                    "task_id": seed.task_id,
                    "work_item_id": work_item_id,
                    "spec_hash": worker_input_hash,
                    "reservation_id": reservation_id,
                    "model_status": model_status,
                    "input_hash": "6" * 64 if failed_model else "8" * 64,
                    "model_input_source_ids": list(model_input_source_ids),
                    "output_hash": (
                        None if failed_model else typed_plain_output.output_hash
                    ),
                    "cost_usd": 0 if failed_model else 0.01,
                    "structured_output_valid": not failed_model,
                    "safe_error_code": (
                        "MODEL_PROVIDER_FAILED" if failed_model else None
                    ),
                },
            )
            if plain_draft is not None and typed_plain_output is not None:
                typed_output_id = await session.scalar(
                    text(
                        "INSERT INTO worker_model_outputs "
                        "(tenant_key, task_id, work_item_id, origin_worker_run_id, "
                        "model_run_id, request_id, input_hash, prompt_hash, "
                        "execution_spec_hash, prompt_template_version, "
                        "output_schema_name, output_schema_version, output_payload, "
                        "output_hash) VALUES "
                        "(:tenant_key, :task_id, :work_item_id, :worker_run_id, "
                        ":model_run_id, :worker_run_id, :input_hash, :prompt_hash, "
                        ":spec_hash, 'm1a-channel-radar-prompt-v1', "
                        ":schema_name, :schema_version, CAST(:payload AS jsonb), "
                        ":output_hash) RETURNING typed_output_id"
                    ),
                    {
                        "tenant_key": seed.tenant_key,
                        "task_id": seed.task_id,
                        "work_item_id": work_item_id,
                        "worker_run_id": worker_run_id,
                        "model_run_id": model_run_id,
                        "input_hash": "8" * 64,
                        "prompt_hash": "7" * 64,
                        "spec_hash": worker_input_hash,
                        "schema_name": type(plain_draft).__name__,
                        "schema_version": typed_plain_output.output_schema_version,
                        "payload": json.dumps(
                            typed_plain_output.output_payload,
                            sort_keys=True,
                        ),
                        "output_hash": typed_plain_output.output_hash,
                    },
                )
                assert isinstance(typed_output_id, UUID)
                await session.execute(
                    text(
                        "INSERT INTO worker_model_output_uses "
                        "(tenant_key, task_id, worker_run_id, typed_output_id, "
                        "work_item_id, execution_spec_hash) VALUES "
                        "(:tenant_key, :task_id, :worker_run_id, :typed_output_id, "
                        ":work_item_id, :spec_hash)"
                    ),
                    {
                        "tenant_key": seed.tenant_key,
                        "task_id": seed.task_id,
                        "worker_run_id": worker_run_id,
                        "typed_output_id": typed_output_id,
                        "work_item_id": work_item_id,
                        "spec_hash": worker_input_hash,
                    },
                )
            await settle_worker_model_reservation_in_session(
                session,
                tenant_key=seed.tenant_key,
                task_id=seed.task_id,
                reservation_id=reservation_id,
                actual_cost_usd=Decimal("0") if failed_model else Decimal("0.01"),
            )
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE research_work_items SET state = 'succeeded', "
                    "lease_owner = NULL, lease_generation = NULL, "
                    "lease_expires_at = NULL, "
                    "finished_at = statement_timestamp(), result_hash = :result_hash, "
                    "updated_at = statement_timestamp() "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND work_item_id = :work_item_id"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "work_item_id": work_item_id,
                    "result_hash": payload_hash,
                },
            )
            await connection.execute(
                text(
                    "UPDATE research_worker_runs SET status = 'succeeded', "
                    "output_hash = :output_hash, finished_at = statement_timestamp() "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND worker_run_id = :worker_run_id"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "worker_run_id": worker_run_id,
                    "output_hash": payload_hash,
                },
            )
    return _LedgerFixture(engine=engine, entry=entry, model_run_id=model_run_id)


async def _model_run_bytes(fixture: _LedgerFixture) -> str:
    async with fixture.engine.connect() as connection:
        value = await connection.scalar(
            text(
                "SELECT row_to_json(run)::text FROM model_runs AS run "
                "WHERE tenant_key = :tenant_key AND model_run_id = :model_run_id"
            ),
            {
                "tenant_key": fixture.entry.tenant_key,
                "model_run_id": fixture.model_run_id,
            },
        )
    assert isinstance(value, str)
    return value


async def _ledger_counts(fixture: _LedgerFixture) -> dict[str, int]:
    statements = {
        "observations": (
            "SELECT count(*) FROM observations WHERE tenant_key = :tenant_key "
            "AND task_id = :task_id"
        ),
        "claims": (
            "SELECT count(*) FROM claims WHERE tenant_key = :tenant_key "
            "AND task_id = :task_id AND model_run_id = :model_run_id"
        ),
        "claim_evidence": (
            "SELECT count(*) FROM claim_evidence AS edge JOIN claims AS claim "
            "ON claim.tenant_key = edge.tenant_key AND claim.claim_id = edge.claim_id "
            "WHERE claim.tenant_key = :tenant_key AND claim.task_id = :task_id "
            "AND claim.model_run_id = :model_run_id"
        ),
        "metric_requests": (
            "SELECT count(*) FROM metric_requests WHERE tenant_key = :tenant_key "
            "AND task_id = :task_id AND worker_run_id = :worker_run_id"
        ),
        "metric_request_operands": (
            "SELECT count(*) FROM metric_request_operands AS operand "
            "JOIN metric_requests AS request ON request.tenant_key = operand.tenant_key "
            "AND request.task_id = operand.task_id "
            "AND request.metric_request_id = operand.metric_request_id "
            "WHERE request.tenant_key = :tenant_key AND request.task_id = :task_id "
            "AND request.worker_run_id = :worker_run_id"
        ),
        "evidence_gaps": (
            "SELECT count(*) FROM evidence_gaps WHERE tenant_key = :tenant_key "
            "AND task_id = :task_id AND worker_run_id = :worker_run_id"
        ),
        "claim_contradictions": (
            "SELECT count(*) FROM claim_contradictions WHERE tenant_key = :tenant_key "
            "AND task_id = :task_id AND worker_run_id = :worker_run_id"
        ),
        "worker_output_commits": (
            "SELECT count(*) FROM worker_output_commits WHERE tenant_key = :tenant_key "
            "AND task_id = :task_id AND worker_run_id = :worker_run_id"
        ),
        "worker_output_commit_manifests": (
            "SELECT count(*) FROM worker_output_commit_manifests "
            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
            "AND worker_run_id = :worker_run_id"
        ),
        "worker_output_commit_manifests_v2": (
            "SELECT count(*) FROM worker_output_commit_manifests_v2 "
            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
            "AND worker_run_id = :worker_run_id"
        ),
    }
    parameters = {
        "tenant_key": fixture.entry.tenant_key,
        "task_id": fixture.entry.task_id,
        "worker_run_id": fixture.entry.worker_run_id,
        "model_run_id": fixture.model_run_id,
    }
    async with fixture.engine.connect() as connection:
        return {
            name: int(await connection.scalar(text(statement), parameters) or 0)
            for name, statement in statements.items()
        }


def test_worker_output_is_atomic_and_exactly_replayable() -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(database_url)
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                ledger = PostgresEvidenceLedger(factory)
                before_model = await _model_run_bytes(fixture)

                committed = await ledger.write_worker_output(fixture.entry)
                assert committed.status is LedgerWriteStatus.COMMITTED
                assert await _ledger_counts(fixture) == {
                    "observations": 2,
                    "claims": 2,
                    "claim_evidence": 3,
                    "metric_requests": 1,
                    "metric_request_operands": 1,
                    "evidence_gaps": 1,
                    "claim_contradictions": 1,
                    "worker_output_commits": 1,
                    "worker_output_commit_manifests": 0,
                    "worker_output_commit_manifests_v2": 1,
                }
                plan = _build_write_plan(fixture.entry)
                async with fixture.engine.connect() as connection:
                    request_row = (
                        await connection.execute(
                            text(
                                "SELECT status, block_reason, subquestion_id, claim_id "
                                "FROM metric_requests WHERE tenant_key = :tenant_key "
                                "AND task_id = :task_id AND worker_run_id = :worker_run_id"
                            ),
                            {
                                "tenant_key": fixture.entry.tenant_key,
                                "task_id": fixture.entry.task_id,
                                "worker_run_id": fixture.entry.worker_run_id,
                            },
                        )
                    ).one()
                    assert tuple(request_row) == (
                        "pending",
                        None,
                        fixture.entry.output.subquestion_id,
                        plan.claim_ids[0],
                    )
                    assert await connection.scalar(
                        text(
                            "SELECT count(*) FROM metric_computations "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                        ),
                        {
                            "tenant_key": fixture.entry.tenant_key,
                            "task_id": fixture.entry.task_id,
                        },
                    ) == 0
                    roots = dict(
                        (
                            await connection.execute(
                                text(
                                    "SELECT edge.chunk_id, edge.root_source_id "
                                    "FROM claim_evidence AS edge JOIN claims AS claim "
                                    "ON claim.tenant_key = edge.tenant_key "
                                    "AND claim.claim_id = edge.claim_id "
                                    "WHERE claim.tenant_key = :tenant_key "
                                    "AND claim.task_id = :task_id "
                                    "AND claim.model_run_id = :model_run_id"
                                ),
                                {
                                    "tenant_key": fixture.entry.tenant_key,
                                    "task_id": fixture.entry.task_id,
                                    "model_run_id": fixture.model_run_id,
                                },
                            )
                        ).all()
                    )
                    assert roots == {
                        fixture.entry.output.observations[0].chunk_id:
                            fixture.entry.output.observations[0].source_id,
                        fixture.entry.output.observations[1].chunk_id:
                            fixture.entry.output.observations[1].source_id,
                    }

                replay = await ledger.write_worker_output(fixture.entry)
                assert replay.status is LedgerWriteStatus.IDEMPOTENT_ALREADY_EXISTS
                assert replay.model_dump(exclude={"status"}) == committed.model_dump(
                    exclude={"status"}
                )
                assert await _ledger_counts(fixture) == {
                    "observations": 2,
                    "claims": 2,
                    "claim_evidence": 3,
                    "metric_requests": 1,
                    "metric_request_operands": 1,
                    "evidence_gaps": 1,
                    "claim_contradictions": 1,
                    "worker_output_commits": 1,
                    "worker_output_commit_manifests": 0,
                    "worker_output_commit_manifests_v2": 1,
                }

                mutated_output = WorkerOutput(
                    **{
                        **fixture.entry.output.model_dump(),
                        "stop_reason": "deadline",
                    }
                )
                conflicting = WorkerOutputLedgerEntry(
                    **{
                        **fixture.entry.model_dump(),
                        "output": mutated_output,
                    }
                )
                with pytest.raises(LedgerOutputConflict) as conflict:
                    await ledger.write_worker_output(conflicting)
                assert conflict.value.safe_error_code == "LEDGER_OUTPUT_CONFLICT"
                assert await _model_run_bytes(fixture) == before_model
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


@pytest.mark.parametrize(
    ("model_status", "expects_model_run"),
    ((None, False), ("failed", True)),
    ids=("empty-no-model", "provider-failed-model"),
)
def test_gap_only_worker_output_commits_and_replays_without_succeeded_model(
    model_status: str | None,
    expects_model_run: bool,
) -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(
                database_url,
                transform_output=_gap_only_output,
                model_status=model_status,
            )
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                ledger = PostgresEvidenceLedger(factory)

                committed = await ledger.write_worker_output(fixture.entry)
                assert committed.status is LedgerWriteStatus.COMMITTED
                replay = await ledger.write_worker_output(fixture.entry)
                assert replay.status is LedgerWriteStatus.IDEMPOTENT_ALREADY_EXISTS
                assert replay.model_dump(exclude={"status"}) == committed.model_dump(
                    exclude={"status"}
                )

                async with fixture.engine.connect() as connection:
                    row = (
                        await connection.execute(
                            text(
                                "SELECT model_run_id, output_hash FROM "
                                "worker_output_commits WHERE tenant_key = :tenant_key "
                                "AND task_id = :task_id "
                                "AND worker_run_id = :worker_run_id"
                            ),
                            {
                                "tenant_key": fixture.entry.tenant_key,
                                "task_id": fixture.entry.task_id,
                                "worker_run_id": fixture.entry.worker_run_id,
                            },
                        )
                    ).one()
                    assert (row.model_run_id is not None) is expects_model_run
                    if expects_model_run:
                        assert row.model_run_id == fixture.model_run_id
                    assert row.output_hash == _compute_payload_hash(fixture.entry.output)
                    assert await connection.scalar(
                        text(
                            "SELECT count(*) FROM evidence_gaps "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                            "AND worker_run_id = :worker_run_id"
                        ),
                        {
                            "tenant_key": fixture.entry.tenant_key,
                            "task_id": fixture.entry.task_id,
                            "worker_run_id": fixture.entry.worker_run_id,
                        },
                    ) == 1
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


def test_evidence_bearing_worker_output_rejects_failed_model_run() -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(
                database_url,
                model_status="failed",
            )
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                ledger = PostgresEvidenceLedger(factory)
                with pytest.raises(LedgerBindingError) as failure:
                    await ledger.write_worker_output(fixture.entry)
                assert failure.value.safe_error_code == "LEDGER_BINDING_INVALID"

                async with fixture.engine.connect() as connection:
                    assert await connection.scalar(
                        text(
                            "SELECT count(*) FROM worker_output_commits "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                            "AND worker_run_id = :worker_run_id"
                        ),
                        {
                            "tenant_key": fixture.entry.tenant_key,
                            "task_id": fixture.entry.task_id,
                            "worker_run_id": fixture.entry.worker_run_id,
                        },
                    ) == 0
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


def test_v2_counterreview_commit_is_atomic_and_exactly_replayable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(
                database_url,
                transform_output=_add_counterreview,
            )
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                ledger = PostgresEvidenceLedger(factory)
                original = ledger._insert_output_commit

                async def fail_after_commit(*args: Any, **kwargs: Any) -> None:
                    await original(*args, **kwargs)
                    raise RuntimeError("injected failure after v2 commit")

                monkeypatch.setattr(ledger, "_insert_output_commit", fail_after_commit)
                with pytest.raises(RuntimeError, match="injected failure"):
                    await ledger.write_worker_output(fixture.entry)

                async with fixture.engine.connect() as connection:
                    for table_name in (
                        "counterevidence_reviews",
                        "worker_counterreview_attestations",
                        "worker_output_commit_manifests_v2",
                        "worker_output_commits",
                    ):
                        assert await connection.scalar(
                                text(
                                    f"SELECT count(*) FROM {table_name} "
                                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                                    "AND worker_run_id = :worker_run_id"
                                ),
                                {
                                    "tenant_key": fixture.entry.tenant_key,
                                    "task_id": fixture.entry.task_id,
                                    "worker_run_id": fixture.entry.worker_run_id,
                                },
                            ) == 0

                fresh = PostgresEvidenceLedger(factory)
                committed = await fresh.write_worker_output(fixture.entry)
                reviews = fixture.entry.output.counterevidence_reviews
                review_ids = tuple(review.counterevidence_id for review in reviews)
                # The v2 manifest persists each membership family sorted and
                # unique; the write result and the verifier both report that
                # persisted canonical order, not the entry's draft order.
                persisted_review_ids = tuple(
                    UUID(value) for value in sorted(str(value) for value in review_ids)
                )
                attestation = fixture.entry.output.counterreview_attestation
                assert attestation is not None
                assert committed.counterevidence_review_ids == persisted_review_ids
                assert committed.counterreview_attestation_ids == (
                    attestation.attestation_id,
                )

                async with factory() as session:
                    verified = await ledger_module.verify_worker_output_commit_membership(
                        session,
                        tenant_key=fixture.entry.tenant_key,
                        task_id=fixture.entry.task_id,
                        worker_run_id=fixture.entry.worker_run_id,
                        expected_evidence_bundle_version=1,
                    )
                    assert verified.counterevidence_review_ids == persisted_review_ids
                    assert verified.counterreview_attestation_ids == (
                        attestation.attestation_id,
                    )

                async with fixture.engine.connect() as connection:
                    row = (
                        await connection.execute(
                            text(
                                "SELECT review.claim_id, review.evidence_bundle_version, "
                                "review.schema_version, review.status, review.result_payload, "
                                "manifest.schema_version, manifest.membership_payload "
                                "FROM counterevidence_reviews AS review "
                                "JOIN worker_output_commit_manifests_v2 AS manifest "
                                "ON manifest.tenant_key = review.tenant_key "
                                "AND manifest.task_id = review.task_id "
                                "AND manifest.worker_run_id = review.worker_run_id "
                                "WHERE review.tenant_key = :tenant_key "
                                "AND review.task_id = :task_id "
                                "AND review.counterevidence_review_id = :review_id"
                            ),
                            {
                                "tenant_key": fixture.entry.tenant_key,
                                "task_id": fixture.entry.task_id,
                                "review_id": review_ids[0],
                            },
                        )
                    ).one()
                    assert row[0] == reviews[0].target_claim_id
                    assert tuple(row[1:4]) == (1, "counterevidence-v1", "completed")
                    assert row[4]["counterevidence_id"] == str(review_ids[0])
                    assert row[5] == "worker-output-membership-v2"
                    assert row[6]["counterevidence_review_ids"] == [
                        str(review_id) for review_id in persisted_review_ids
                    ]
                    assert row[6]["counterreview_attestation_ids"] == [
                        str(attestation.attestation_id)
                    ]

                replay = await fresh.write_worker_output(fixture.entry)
                assert replay.status is LedgerWriteStatus.IDEMPOTENT_ALREADY_EXISTS
                assert replay.counterevidence_review_ids == persisted_review_ids
                assert replay.counterreview_attestation_ids == (
                    attestation.attestation_id,
                )
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


def test_legacy_v1_commit_remains_readable_after_0018_upgrade() -> None:
    with schema_fixture._database_at("0017_m1a_dossier_integrity") as (
        database_url,
        config,
    ):

        async def commit_v1() -> WorkerOutputLedgerEntry:
            fixture = await _prepare_ledger_fixture(database_url)
            entry = fixture.entry
            output = entry.output
            plan = _build_write_plan(entry)
            request = output.metric_requests[0]
            request_claim_id = dict(plan.request_claim_ids)[
                request.metric_request_id
            ]
            gap = output.missing_evidence[0]
            contradiction = output.contradictions[0]
            membership_payload = ledger_module._membership_payload(plan)
            manifest_hash = ledger_module._compute_membership_manifest_hash(
                tenant_key=entry.tenant_key,
                task_id=entry.task_id,
                worker_run_id=entry.worker_run_id,
                output_hash=plan.payload_hash,
                model_run_id=fixture.model_run_id,
                evidence_bundle_version=entry.evidence_bundle_version,
                membership_payload=membership_payload,
                schema_version=ledger_module.MEMBERSHIP_SCHEMA_VERSION,
            )
            try:
                async with fixture.engine.begin() as connection:
                    for observation in output.observations:
                        await connection.execute(
                            text(
                                "INSERT INTO observations "
                                "(tenant_key, observation_id, task_id, source_id, "
                                "source_revision_id, chunk_id, lineage_status, "
                                "source_locator, statement, event_time, captured_at) "
                                "VALUES (:tenant_key, :observation_id, :task_id, "
                                ":source_id, :source_revision_id, :chunk_id, 'bound', "
                                ":source_locator, :statement, :event_time, "
                                ":captured_at)"
                            ),
                            {
                                "tenant_key": entry.tenant_key,
                                "observation_id": observation.observation_id,
                                "task_id": entry.task_id,
                                "source_id": observation.source_id,
                                "source_revision_id": observation.source_revision_id,
                                "chunk_id": observation.chunk_id,
                                "source_locator": observation.source_locator,
                                "statement": observation.statement,
                                "event_time": observation.event_time,
                                "captured_at": observation.captured_at,
                            },
                        )
                    for claim_id, claim in zip(
                        plan.claim_ids,
                        output.proposed_claims,
                        strict=True,
                    ):
                        linked_request = (
                            request if claim.metric_request_id is not None else None
                        )
                        await connection.execute(
                            text(
                                "INSERT INTO claims "
                                "(tenant_key, claim_id, task_id, claim_type, "
                                "statement, metric_definition_id, event_time_start, "
                                "event_time_end, confidence_level, validation_state, "
                                "created_by_worker, model_run_id) VALUES "
                                "(:tenant_key, :claim_id, :task_id, :claim_type, "
                                ":statement, :metric_definition_id, "
                                ":event_time_start, :event_time_end, "
                                ":confidence_level, 'draft', 'worker', :model_run_id)"
                            ),
                            {
                                "tenant_key": entry.tenant_key,
                                "claim_id": claim_id,
                                "task_id": entry.task_id,
                                "claim_type": claim.claim_type.value,
                                "statement": claim.statement,
                                "metric_definition_id": (
                                    linked_request.metric_definition_id
                                    if linked_request is not None
                                    else None
                                ),
                                "event_time_start": claim.event_time_start,
                                "event_time_end": claim.event_time_end,
                                "confidence_level": claim.confidence_level.value,
                                "model_run_id": fixture.model_run_id,
                            },
                        )
                    evidence_refs = [
                        (claim_id, evidence_ref)
                        for claim_id, claim in zip(
                            plan.claim_ids,
                            output.proposed_claims,
                            strict=True,
                        )
                        for evidence_ref in claim.evidence_refs
                    ]
                    for evidence_id, (claim_id, evidence_ref) in zip(
                        plan.claim_evidence_ids,
                        evidence_refs,
                        strict=True,
                    ):
                        await connection.execute(
                            text(
                                "INSERT INTO claim_evidence "
                                "(tenant_key, claim_evidence_id, claim_id, chunk_id, "
                                "relation, root_source_id, entailment_verified, "
                                "evidence_valid) VALUES "
                                "(CAST(:tenant_key AS text), :claim_evidence_id, :claim_id, "
                                ":chunk_id, :relation, "
                                "(SELECT COALESCE(source.root_source_id, "
                                "source.source_id) FROM chunks AS chunk "
                                "JOIN source_revisions AS revision ON "
                                "revision.tenant_key = chunk.tenant_key "
                                "AND revision.source_revision_id = "
                                "chunk.source_revision_id "
                                "JOIN sources AS source ON "
                                "source.tenant_key = revision.tenant_key "
                                "AND source.source_id = revision.source_id "
                                "WHERE chunk.tenant_key = :tenant_key "
                                "AND chunk.chunk_id = :chunk_id), false, true)"
                            ),
                            {
                                "tenant_key": entry.tenant_key,
                                "claim_evidence_id": evidence_id,
                                "claim_id": claim_id,
                                "chunk_id": evidence_ref.chunk_id,
                                "relation": evidence_ref.relation.value,
                            },
                        )
                    await connection.execute(
                        text(
                            "INSERT INTO metric_requests "
                            "(tenant_key, task_id, metric_request_id, worker_run_id, "
                            "metric_definition_id, subquestion_id, claim_id, "
                            "operation, result_unit, result_grain, result_window, "
                            "timezone, top_k, input_hash, status) VALUES "
                            "(:tenant_key, :task_id, :metric_request_id, "
                            ":worker_run_id, :metric_definition_id, :subquestion_id, "
                            ":claim_id, :operation, :result_unit, :result_grain, "
                            ":result_window, :timezone, NULL, :input_hash, 'pending')"
                        ),
                        {
                            "tenant_key": entry.tenant_key,
                            "task_id": entry.task_id,
                            "metric_request_id": request.metric_request_id,
                            "worker_run_id": entry.worker_run_id,
                            "metric_definition_id": request.metric_definition_id,
                            "subquestion_id": request.subquestion_id,
                            "claim_id": request_claim_id,
                            "operation": request.operation.value,
                            "result_unit": request.result_unit,
                            "result_grain": request.result_grain,
                            "result_window": request.result_window,
                            "timezone": request.timezone,
                            "input_hash": ledger_module._metric_request_input_hash(
                                request,
                                request_claim_id,
                            ),
                        },
                    )
                    for ordinal, operand in enumerate(request.operands):
                        await connection.execute(
                            text(
                                "INSERT INTO metric_request_operands "
                                "(tenant_key, task_id, metric_request_id, operand_id, "
                                "ordinal, role, value, distinct_key, entity_id, "
                                "source_id, chunk_id, unit, grain, \"window\", timezone) "
                                "VALUES (:tenant_key, :task_id, :metric_request_id, "
                                ":operand_id, :ordinal, :role, :value, :distinct_key, "
                                ":entity_id, :source_id, :chunk_id, :unit, :grain, "
                                ":window, :timezone)"
                            ),
                            {
                                "tenant_key": entry.tenant_key,
                                "task_id": entry.task_id,
                                "metric_request_id": request.metric_request_id,
                                "operand_id": operand.operand_id,
                                "ordinal": ordinal,
                                "role": operand.role.value,
                                "value": operand.value,
                                "distinct_key": operand.distinct_key,
                                "entity_id": operand.entity_id,
                                "source_id": operand.source_id,
                                "chunk_id": operand.chunk_id,
                                "unit": operand.unit,
                                "grain": operand.grain,
                                "window": operand.window,
                                "timezone": operand.timezone,
                            },
                        )
                    await connection.execute(
                        text(
                            "INSERT INTO evidence_gaps "
                            "(tenant_key, task_id, gap_id, worker_run_id, "
                            "subquestion_id, description, caused_by, impact) VALUES "
                            "(:tenant_key, :task_id, :gap_id, :worker_run_id, "
                            ":subquestion_id, :description, :caused_by, NULL)"
                        ),
                        {
                            "tenant_key": entry.tenant_key,
                            "task_id": entry.task_id,
                            "gap_id": plan.gap_ids[0],
                            "worker_run_id": entry.worker_run_id,
                            "subquestion_id": gap.subquestion_id,
                            "description": gap.description,
                            "caused_by": gap.caused_by,
                        },
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO claim_contradictions "
                            "(tenant_key, task_id, contradiction_id, worker_run_id, "
                            "subquestion_id, claim_id_a, claim_id_b, dimension, "
                            "detail) VALUES (:tenant_key, :task_id, "
                            ":contradiction_id, :worker_run_id, :subquestion_id, "
                            ":claim_id_a, :claim_id_b, :dimension, :detail)"
                        ),
                        {
                            "tenant_key": entry.tenant_key,
                            "task_id": entry.task_id,
                            "contradiction_id": plan.contradiction_ids[0],
                            "worker_run_id": entry.worker_run_id,
                            "subquestion_id": contradiction.subquestion_id,
                            "claim_id_a": contradiction.claim_id_a,
                            "claim_id_b": contradiction.claim_id_b,
                            "dimension": contradiction.dimension,
                            "detail": contradiction.detail,
                        },
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO worker_output_commit_manifests "
                            "(tenant_key, task_id, worker_run_id, schema_version, "
                            "membership_payload, manifest_hash) VALUES "
                            "(:tenant_key, :task_id, :worker_run_id, "
                            ":schema_version, CAST(:membership_payload AS jsonb), "
                            ":manifest_hash)"
                        ),
                        {
                            "tenant_key": entry.tenant_key,
                            "task_id": entry.task_id,
                            "worker_run_id": entry.worker_run_id,
                            "schema_version": (
                                ledger_module.MEMBERSHIP_SCHEMA_VERSION
                            ),
                            "membership_payload": json.dumps(membership_payload),
                            "manifest_hash": manifest_hash,
                        },
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO worker_output_commits "
                            "(tenant_key, task_id, worker_run_id, output_hash, "
                            "model_run_id, evidence_bundle_version) VALUES "
                            "(:tenant_key, :task_id, :worker_run_id, :output_hash, "
                            ":model_run_id, 1)"
                        ),
                        {
                            "tenant_key": entry.tenant_key,
                            "task_id": entry.task_id,
                            "worker_run_id": entry.worker_run_id,
                            "output_hash": plan.payload_hash,
                            "model_run_id": fixture.model_run_id,
                        },
                    )
            finally:
                await fixture.engine.dispose()
            return entry

        entry = asyncio.run(commit_v1())
        from alembic import command

        command.upgrade(config, "0018_m1a_worker_execution")

        async def verify_legacy() -> None:
            engine = create_async_engine(database_url)
            factory = async_sessionmaker(engine, expire_on_commit=False)
            try:
                async with factory() as session:
                    verified = await ledger_module.verify_worker_output_commit_membership(
                        session,
                        tenant_key=entry.tenant_key,
                        task_id=entry.task_id,
                        worker_run_id=entry.worker_run_id,
                        expected_evidence_bundle_version=1,
                    )
                assert verified.schema_version == "worker-output-membership-v1"
                assert verified.counterevidence_review_ids == ()
                replay = await PostgresEvidenceLedger(factory).write_worker_output(entry)
                assert replay.status is LedgerWriteStatus.IDEMPOTENT_ALREADY_EXISTS
            finally:
                await engine.dispose()

        asyncio.run(verify_legacy())


@pytest.mark.parametrize(
    "attack",
    ("missing-v2", "missing-review", "late-extra-review", "corrupt-review"),
)
def test_v2_counterreview_corruption_fails_with_fixed_membership_conflict(
    attack: str,
) -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(
                database_url,
                transform_output=_add_counterreview,
            )
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                await PostgresEvidenceLedger(factory).write_worker_output(fixture.entry)
                review = fixture.entry.output.counterevidence_reviews[0]
                async with fixture.engine.begin() as connection:
                    if attack == "missing-v2":
                        await connection.execute(
                            text(
                                "ALTER TABLE worker_output_commit_manifests_v2 "
                                "DISABLE TRIGGER "
                                "worker_output_commit_manifests_v2_append_only"
                            )
                        )
                        await connection.execute(
                            text(
                                "DELETE FROM worker_output_commit_manifests_v2 "
                                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                                "AND worker_run_id = :worker_run_id"
                            ),
                            {
                                "tenant_key": fixture.entry.tenant_key,
                                "task_id": fixture.entry.task_id,
                                "worker_run_id": fixture.entry.worker_run_id,
                            },
                        )
                    elif attack == "missing-review":
                        await connection.execute(
                            text(
                                "ALTER TABLE counterevidence_reviews DISABLE TRIGGER "
                                "counterevidence_reviews_append_only"
                            )
                        )
                        await connection.execute(
                            text(
                                "DELETE FROM counterevidence_reviews "
                                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                                "AND worker_run_id = :worker_run_id"
                            ),
                            {
                                "tenant_key": fixture.entry.tenant_key,
                                "task_id": fixture.entry.task_id,
                                "worker_run_id": fixture.entry.worker_run_id,
                            },
                        )
                    elif attack == "late-extra-review":
                        late_claim_id = uuid4()
                        await connection.execute(
                            text(
                                "INSERT INTO claims "
                                "(tenant_key, claim_id, task_id, claim_type, statement, "
                                "confidence_level, validation_state, created_by_worker, "
                                "model_run_id) SELECT tenant_key, :late_claim_id, task_id, "
                                "'fact', 'Late prior Claim', 'low', 'draft', "
                                "'channel_radar', model_run_id FROM claims "
                                "WHERE tenant_key = :tenant_key AND claim_id = :claim_id"
                            ),
                            {
                                "late_claim_id": late_claim_id,
                                "tenant_key": fixture.entry.tenant_key,
                                "claim_id": review.target_claim_id,
                            },
                        )
                        await connection.execute(
                            text(
                                "INSERT INTO counterevidence_reviews "
                                "(tenant_key, counterevidence_review_id, task_id, "
                                "claim_id, worker_run_id, evidence_bundle_version, "
                                "schema_version, result_hash, status, query_hash, "
                                "result_payload, completed_at) VALUES "
                                "(:tenant_key, :review_id, :task_id, :claim_id, "
                                ":worker_run_id, 1, 'counterevidence-v1', :result_hash, "
                                "'completed', :query_hash, '{}'::jsonb, "
                                "statement_timestamp())"
                            ),
                            {
                                "tenant_key": fixture.entry.tenant_key,
                                "review_id": uuid4(),
                                "task_id": fixture.entry.task_id,
                                "claim_id": late_claim_id,
                                "worker_run_id": fixture.entry.worker_run_id,
                                "result_hash": "e" * 64,
                                "query_hash": "f" * 64,
                            },
                        )
                    else:
                        await connection.execute(
                            text(
                                "ALTER TABLE counterevidence_reviews DISABLE TRIGGER "
                                "counterevidence_reviews_append_only"
                            )
                        )
                        await connection.execute(
                            text(
                                "UPDATE counterevidence_reviews SET result_hash = :hash "
                                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                                "AND worker_run_id = :worker_run_id"
                            ),
                            {
                                "hash": "f" * 64,
                                "tenant_key": fixture.entry.tenant_key,
                                "task_id": fixture.entry.task_id,
                                "worker_run_id": fixture.entry.worker_run_id,
                            },
                        )

                async with factory() as session:
                    with pytest.raises(
                        ledger_module.LedgerOutputMembershipConflict
                    ) as conflict:
                        await ledger_module.verify_worker_output_commit_membership(
                            session,
                            tenant_key=fixture.entry.tenant_key,
                            task_id=fixture.entry.task_id,
                            worker_run_id=fixture.entry.worker_run_id,
                            expected_evidence_bundle_version=1,
                        )
                assert conflict.value.safe_error_code == (
                    "LEDGER_OUTPUT_MEMBERSHIP_CONFLICT"
                )
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


def test_concurrent_worker_output_writes_converge_to_one_manifest() -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(database_url)
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                ledger = PostgresEvidenceLedger(factory)
                results = await asyncio.gather(
                    ledger.write_worker_output(fixture.entry),
                    ledger.write_worker_output(fixture.entry),
                )
                assert {result.status for result in results} == {
                    LedgerWriteStatus.COMMITTED,
                    LedgerWriteStatus.IDEMPOTENT_ALREADY_EXISTS,
                }
                counts = await _ledger_counts(fixture)
                assert counts["worker_output_commits"] == 1
                assert counts["worker_output_commit_manifests"] == 0
                assert counts["worker_output_commit_manifests_v2"] == 1
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


def test_legacy_commit_without_manifest_fails_public_verification() -> None:
    with schema_fixture._database_at("0016_m1a_evidence_integrity") as (
        database_url,
        config,
    ):
        seed = asyncio.run(schema_fixture._seed_evidence(database_url))

        async def seed_legacy_commit() -> None:
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await schema_fixture._insert_bundle_version(connection, seed)
                    await schema_fixture._insert_worker_output_commit(connection, seed)
            finally:
                await engine.dispose()

        asyncio.run(seed_legacy_commit())
        from alembic import command

        command.upgrade(config, "0017_m1a_dossier_integrity")

        async def verify_legacy() -> None:
            engine = create_async_engine(database_url)
            try:
                factory = async_sessionmaker(engine, expire_on_commit=False)
                async with factory() as session:
                    with pytest.raises(
                        ledger_module.LedgerOutputMembershipConflict
                    ) as conflict:
                        await ledger_module.verify_worker_output_commit_membership(
                            session,
                            tenant_key=seed.tenant_key,
                            task_id=seed.task_id,
                            worker_run_id=seed.worker_run_id,
                            expected_evidence_bundle_version=1,
                        )
                    assert (
                        conflict.value.safe_error_code
                        == "LEDGER_OUTPUT_MEMBERSHIP_CONFLICT"
                    )
            finally:
                await engine.dispose()

        asyncio.run(verify_legacy())


def test_metric_dispatcher_terminalizes_and_replays_exact_computation() -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(database_url)
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                ledger = PostgresEvidenceLedger(factory)
                assert (
                    await ledger.write_worker_output(fixture.entry)
                ).status is LedgerWriteStatus.COMMITTED
                request = fixture.entry.output.metric_requests[0]
                dispatcher = PostgresMetricDispatcher(factory)

                first = await dispatcher.dispatch(
                    tenant_key=fixture.entry.tenant_key,
                    task_id=fixture.entry.task_id,
                    requests=(request,),
                )
                replay = await dispatcher.dispatch(
                    tenant_key=fixture.entry.tenant_key,
                    task_id=fixture.entry.task_id,
                    requests=(request,),
                )

                assert replay == first
                assert first[0].status is MetricResultStatus.SUCCESS
                assert first[0].value == Decimal("1.000000000000")
                assert first[0].formula_version == FORMULA_VERSION
                assert first[0].rounding_policy == ROUNDING_POLICY
                async with fixture.engine.connect() as connection:
                    request_row = (
                        await connection.execute(
                            text(
                                "SELECT status, block_reason FROM metric_requests "
                                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                                "AND metric_request_id = :metric_request_id"
                            ),
                            {
                                "tenant_key": fixture.entry.tenant_key,
                                "task_id": fixture.entry.task_id,
                                "metric_request_id": request.metric_request_id,
                            },
                        )
                    ).one()
                    computation = (
                        await connection.execute(
                            text(
                                "SELECT result, input_hash, output_hash, formula_version, "
                                "rounding_policy FROM metric_computations "
                                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                                "AND metric_request_id = :metric_request_id"
                            ),
                            {
                                "tenant_key": fixture.entry.tenant_key,
                                "task_id": fixture.entry.task_id,
                                "metric_request_id": request.metric_request_id,
                            },
                        )
                    ).one()
                    assert tuple(request_row) == ("succeeded", None)
                    assert tuple(computation) == (
                        first[0].value,
                        first[0].input_hash,
                        first[0].output_hash,
                        FORMULA_VERSION,
                        ROUNDING_POLICY,
                    )
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


def test_metric_dispatcher_rejects_changed_payload_after_terminalization() -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(database_url)
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                assert (
                    await PostgresEvidenceLedger(factory).write_worker_output(fixture.entry)
                ).status is LedgerWriteStatus.COMMITTED
                request = fixture.entry.output.metric_requests[0]
                dispatcher = PostgresMetricDispatcher(factory)
                await dispatcher.dispatch(
                    tenant_key=fixture.entry.tenant_key,
                    task_id=fixture.entry.task_id,
                    requests=(request,),
                )
                changed_operand = MetricOperand(
                    **{**request.operands[0].model_dump(), "value": Decimal("2")}
                )
                changed = MetricRequest(
                    **{**request.model_dump(), "operands": (changed_operand,)}
                )

                with pytest.raises(MetricReplayConflict) as conflict:
                    await dispatcher.dispatch(
                        tenant_key=fixture.entry.tenant_key,
                        task_id=fixture.entry.task_id,
                        requests=(changed,),
                    )

                assert conflict.value.safe_error_code == "METRIC_REPLAY_CONFLICT"
                async with fixture.engine.connect() as connection:
                    assert await connection.scalar(
                        text(
                            "SELECT count(*) FROM metric_computations "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                            "AND metric_request_id = :metric_request_id"
                        ),
                        {
                            "tenant_key": fixture.entry.tenant_key,
                            "task_id": fixture.entry.task_id,
                            "metric_request_id": request.metric_request_id,
                        },
                    ) == 1
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


def test_metric_dispatcher_persists_blocked_result_without_computation() -> None:
    def zero_denominator(
        draft: ChannelRadarDraft,
        materials: tuple[WorkerEvidenceMaterial, ...],
    ) -> ChannelRadarDraft:
        request = draft.metric_requests[0]
        source_by_chunk = {
            material.chunk_id: material.source_id for material in materials
        }
        first_chunk = draft.observations[0].chunk_id
        second_chunk = draft.observations[1].chunk_id
        numerator = request.operands[0].model_copy(
            update={"role": MetricOperandRole.NUMERATOR}
        )
        denominator = WorkerDraftMetricOperand(
            chunk_id=second_chunk,
            source_id=source_by_chunk[second_chunk],
            value=Decimal("0"),
            role=MetricOperandRole.DENOMINATOR,
        )
        mutated = request.model_copy(
            update={
                "operation": MetricOperation.RATIO,
                "operands": (numerator, denominator),
            }
        )
        assert first_chunk == mutated.operands[0].chunk_id
        return draft.model_copy(update={"metric_requests": (mutated,)})

    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(
                database_url,
                draft_transform=zero_denominator,
            )
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                assert (
                    await PostgresEvidenceLedger(factory).write_worker_output(fixture.entry)
                ).status is LedgerWriteStatus.COMMITTED
                request = fixture.entry.output.metric_requests[0]
                dispatcher = PostgresMetricDispatcher(factory)

                first = await dispatcher.dispatch(
                    tenant_key=fixture.entry.tenant_key,
                    task_id=fixture.entry.task_id,
                    requests=(request,),
                )
                replay = await dispatcher.dispatch(
                    tenant_key=fixture.entry.tenant_key,
                    task_id=fixture.entry.task_id,
                    requests=(request,),
                )

                assert replay == first
                assert first[0].status is MetricResultStatus.BLOCKED
                assert first[0].value is None
                assert first[0].block_reason == "denominator_zero"
                async with fixture.engine.connect() as connection:
                    row = (
                        await connection.execute(
                            text(
                                "SELECT status, block_reason FROM metric_requests "
                                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                                "AND metric_request_id = :metric_request_id"
                            ),
                            {
                                "tenant_key": fixture.entry.tenant_key,
                                "task_id": fixture.entry.task_id,
                                "metric_request_id": request.metric_request_id,
                            },
                        )
                    ).one()
                    assert tuple(row) == ("blocked", "denominator_zero")
                    assert await connection.scalar(
                        text(
                            "SELECT count(*) FROM metric_computations "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                            "AND metric_request_id = :metric_request_id"
                        ),
                        {
                            "tenant_key": fixture.entry.tenant_key,
                            "task_id": fixture.entry.task_id,
                            "metric_request_id": request.metric_request_id,
                        },
                    ) == 0
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


def test_concurrent_metric_dispatch_converges_to_one_computation() -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(database_url)
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                assert (
                    await PostgresEvidenceLedger(factory).write_worker_output(fixture.entry)
                ).status is LedgerWriteStatus.COMMITTED
                request = fixture.entry.output.metric_requests[0]
                first, second = await asyncio.gather(
                    PostgresMetricDispatcher(factory).dispatch(
                        tenant_key=fixture.entry.tenant_key,
                        task_id=fixture.entry.task_id,
                        requests=(request,),
                    ),
                    PostgresMetricDispatcher(factory).dispatch(
                        tenant_key=fixture.entry.tenant_key,
                        task_id=fixture.entry.task_id,
                        requests=(request,),
                    ),
                )

                assert first == second
                async with fixture.engine.connect() as connection:
                    assert await connection.scalar(
                        text(
                            "SELECT count(*) FROM metric_computations "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                            "AND metric_request_id = :metric_request_id"
                        ),
                        {
                            "tenant_key": fixture.entry.tenant_key,
                            "task_id": fixture.entry.task_id,
                            "metric_request_id": request.metric_request_id,
                        },
                    ) == 1
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


def test_metric_dispatcher_uses_exact_application_privileges() -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(database_url)
            app_engine = create_async_engine(
                database_url,
                connect_args={"server_settings": {"role": "gtm_agent_app"}},
            )
            try:
                factory = async_sessionmaker(app_engine, expire_on_commit=False)
                assert (
                    await PostgresEvidenceLedger(factory).write_worker_output(fixture.entry)
                ).status is LedgerWriteStatus.COMMITTED
                request = fixture.entry.output.metric_requests[0]

                result = await PostgresMetricDispatcher(factory).dispatch(
                    tenant_key=fixture.entry.tenant_key,
                    task_id=fixture.entry.task_id,
                    requests=(request,),
                )

                assert result[0].status is MetricResultStatus.SUCCESS
                async with fixture.engine.connect() as connection:
                    assert await connection.scalar(
                        text(
                            "SELECT count(*) FROM metric_computations "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                            "AND metric_request_id = :metric_request_id"
                        ),
                        {
                            "tenant_key": fixture.entry.tenant_key,
                            "task_id": fixture.entry.task_id,
                            "metric_request_id": request.metric_request_id,
                        },
                    ) == 1
            finally:
                await app_engine.dispose()
                await fixture.engine.dispose()

        asyncio.run(scenario())


def test_metric_dispatcher_rolls_back_failed_terminalization_and_retries() -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(database_url)
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                assert (
                    await PostgresEvidenceLedger(factory).write_worker_output(fixture.entry)
                ).status is LedgerWriteStatus.COMMITTED
                request = fixture.entry.output.metric_requests[0]
                async with fixture.engine.begin() as connection:
                    await connection.execute(
                        text(
                            "CREATE FUNCTION public.fail_t4_computation() RETURNS trigger "
                            "LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected'; END $$"
                        )
                    )
                    await connection.execute(
                        text(
                            "CREATE TRIGGER fail_t4_computation BEFORE INSERT ON "
                            "metric_computations FOR EACH ROW EXECUTE FUNCTION "
                            "public.fail_t4_computation()"
                        )
                    )

                with pytest.raises(MetricPersistenceError) as failure:
                    await PostgresMetricDispatcher(factory).dispatch(
                        tenant_key=fixture.entry.tenant_key,
                        task_id=fixture.entry.task_id,
                        requests=(request,),
                    )
                assert failure.value.safe_error_code == "METRIC_PERSISTENCE_FAILED"
                async with fixture.engine.connect() as connection:
                    state = (
                        await connection.execute(
                            text(
                                "SELECT status, block_reason FROM metric_requests "
                                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                                "AND metric_request_id = :metric_request_id"
                            ),
                            {
                                "tenant_key": fixture.entry.tenant_key,
                                "task_id": fixture.entry.task_id,
                                "metric_request_id": request.metric_request_id,
                            },
                        )
                    ).one()
                    assert tuple(state) == ("pending", None)
                    assert await connection.scalar(
                        text(
                            "SELECT count(*) FROM metric_computations "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                            "AND metric_request_id = :metric_request_id"
                        ),
                        {
                            "tenant_key": fixture.entry.tenant_key,
                            "task_id": fixture.entry.task_id,
                            "metric_request_id": request.metric_request_id,
                        },
                    ) == 0

                async with fixture.engine.begin() as connection:
                    await connection.execute(
                        text("DROP TRIGGER fail_t4_computation ON metric_computations")
                    )
                    await connection.execute(
                        text("DROP FUNCTION public.fail_t4_computation()")
                    )
                retried = await PostgresMetricDispatcher(factory).dispatch(
                    tenant_key=fixture.entry.tenant_key,
                    task_id=fixture.entry.task_id,
                    requests=(request,),
                )
                assert retried[0].status is MetricResultStatus.SUCCESS
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


def test_metric_replay_rejects_drifted_persisted_operands() -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(database_url)
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                assert (
                    await PostgresEvidenceLedger(factory).write_worker_output(fixture.entry)
                ).status is LedgerWriteStatus.COMMITTED
                request = fixture.entry.output.metric_requests[0]
                dispatcher = PostgresMetricDispatcher(factory)
                await dispatcher.dispatch(
                    tenant_key=fixture.entry.tenant_key,
                    task_id=fixture.entry.task_id,
                    requests=(request,),
                )
                async with fixture.engine.begin() as connection:
                    await connection.execute(
                        text("ALTER TABLE metric_computations DISABLE TRIGGER USER")
                    )
                    await connection.execute(
                        text(
                            "UPDATE metric_computations SET operands = '[]'::jsonb "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                            "AND metric_request_id = :metric_request_id"
                        ),
                        {
                            "tenant_key": fixture.entry.tenant_key,
                            "task_id": fixture.entry.task_id,
                            "metric_request_id": request.metric_request_id,
                        },
                    )
                    await connection.execute(
                        text("ALTER TABLE metric_computations ENABLE TRIGGER USER")
                    )

                with pytest.raises(MetricReplayConflict):
                    await dispatcher.dispatch(
                        tenant_key=fixture.entry.tenant_key,
                        task_id=fixture.entry.task_id,
                        requests=(request,),
                    )
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


@pytest.mark.parametrize(
    ("mutation", "statement"),
    (
        (
            "metric_definition",
            "UPDATE metric_definitions SET unit = 'EUR' "
            "WHERE tenant_key = :tenant_key AND metric_definition_id = :identity",
        ),
        (
            "source",
            "UPDATE sources SET status = 'deleted' "
            "WHERE tenant_key = :tenant_key AND source_id = :identity",
        ),
        (
            "source_revision",
            "UPDATE source_revisions SET status = 'stale' "
            "WHERE tenant_key = :tenant_key AND source_revision_id = :identity",
        ),
        (
            "chunk",
            "UPDATE chunks SET status = 'stale' "
            "WHERE tenant_key = :tenant_key AND chunk_id = :identity",
        ),
    ),
)
def test_metric_dispatcher_revalidates_mutable_definition_and_lineage(
    mutation: str,
    statement: str,
) -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(database_url)
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                assert (
                    await PostgresEvidenceLedger(factory).write_worker_output(fixture.entry)
                ).status is LedgerWriteStatus.COMMITTED
                request = fixture.entry.output.metric_requests[0]
                first_operand = request.operands[0]
                identities = {
                    "metric_definition": request.metric_definition_id,
                    "source": first_operand.source_id,
                    "source_revision": fixture.entry.output.observations[
                        0
                    ].source_revision_id,
                    "chunk": first_operand.chunk_id,
                }
                async with fixture.engine.begin() as connection:
                    await connection.execute(
                        text(statement),
                        {
                            "tenant_key": fixture.entry.tenant_key,
                            "identity": identities[mutation],
                        },
                    )

                with pytest.raises(MetricBindingError):
                    await PostgresMetricDispatcher(factory).dispatch(
                        tenant_key=fixture.entry.tenant_key,
                        task_id=fixture.entry.task_id,
                        requests=(request,),
                    )
                async with fixture.engine.connect() as connection:
                    state = (
                        await connection.execute(
                            text(
                                "SELECT status, block_reason FROM metric_requests "
                                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                                "AND metric_request_id = :metric_request_id"
                            ),
                            {
                                "tenant_key": fixture.entry.tenant_key,
                                "task_id": fixture.entry.task_id,
                                "metric_request_id": request.metric_request_id,
                            },
                        )
                    ).one()
                    assert tuple(state) == ("pending", None)
                    assert await connection.scalar(
                        text(
                            "SELECT count(*) FROM metric_computations "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                            "AND metric_request_id = :metric_request_id"
                        ),
                        {
                            "tenant_key": fixture.entry.tenant_key,
                            "task_id": fixture.entry.task_id,
                            "metric_request_id": request.metric_request_id,
                        },
                    ) == 0
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


def test_metric_dispatcher_rejects_noncurrent_active_revision() -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(database_url)
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                assert (
                    await PostgresEvidenceLedger(factory).write_worker_output(fixture.entry)
                ).status is LedgerWriteStatus.COMMITTED
                request = fixture.entry.output.metric_requests[0]
                source_id = request.operands[0].source_id
                replacement_revision_id = uuid4()
                async with fixture.engine.begin() as connection:
                    await connection.execute(
                        text(
                            "INSERT INTO source_revisions "
                            "(tenant_key, source_revision_id, source_id, "
                            "revision_fingerprint, source_hash, captured_at, status, "
                            "media_type) VALUES (:tenant_key, :revision_id, :source_id, "
                            ":fingerprint, :source_hash, statement_timestamp(), "
                            "'active', 'text/html')"
                        ),
                        {
                            "tenant_key": fixture.entry.tenant_key,
                            "revision_id": replacement_revision_id,
                            "source_id": source_id,
                            "fingerprint": "7" * 64,
                            "source_hash": "8" * 64,
                        },
                    )
                    await connection.execute(
                        text(
                            "UPDATE source_sync_state SET "
                            "current_source_revision_id = :revision_id, "
                            "row_version = row_version + 1, "
                            "updated_at = statement_timestamp() "
                            "WHERE tenant_key = :tenant_key AND source_id = :source_id"
                        ),
                        {
                            "tenant_key": fixture.entry.tenant_key,
                            "source_id": source_id,
                            "revision_id": replacement_revision_id,
                        },
                    )

                with pytest.raises(MetricBindingError):
                    await PostgresMetricDispatcher(factory).dispatch(
                        tenant_key=fixture.entry.tenant_key,
                        task_id=fixture.entry.task_id,
                        requests=(request,),
                    )
                async with fixture.engine.connect() as connection:
                    state = (
                        await connection.execute(
                            text(
                                "SELECT status, block_reason FROM metric_requests "
                                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                                "AND metric_request_id = :metric_request_id"
                            ),
                            {
                                "tenant_key": fixture.entry.tenant_key,
                                "task_id": fixture.entry.task_id,
                                "metric_request_id": request.metric_request_id,
                            },
                        )
                    ).one()
                    assert tuple(state) == ("pending", None)
                    assert await connection.scalar(
                        text(
                            "SELECT count(*) FROM metric_computations "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                            "AND metric_request_id = :metric_request_id"
                        ),
                        {
                            "tenant_key": fixture.entry.tenant_key,
                            "task_id": fixture.entry.task_id,
                            "metric_request_id": request.metric_request_id,
                        },
                    ) == 0
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


def test_metric_dispatcher_locks_current_revision_pointer_during_binding() -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(database_url)
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                assert (
                    await PostgresEvidenceLedger(factory).write_worker_output(fixture.entry)
                ).status is LedgerWriteStatus.COMMITTED
                request = fixture.entry.output.metric_requests[0]
                dispatcher = PostgresMetricDispatcher(factory)
                source_id = request.operands[0].source_id

                async with factory.begin() as held_session:
                    await dispatcher._load_exact_request(
                        held_session,
                        tenant_key=fixture.entry.tenant_key,
                        task_id=fixture.entry.task_id,
                        supplied=request,
                    )
                    engine = create_async_engine(database_url)
                    try:
                        async with engine.begin() as blocked_connection:
                            await blocked_connection.execute(
                                text("SET LOCAL lock_timeout = '100ms'")
                            )
                            with pytest.raises(DBAPIError) as blocked:
                                await blocked_connection.execute(
                                    text(
                                        "UPDATE source_sync_state SET "
                                        "row_version = row_version + 1 "
                                        "WHERE tenant_key = :tenant_key "
                                        "AND source_id = :source_id"
                                    ),
                                    {
                                        "tenant_key": fixture.entry.tenant_key,
                                        "source_id": source_id,
                                    },
                                )
                            assert getattr(blocked.value.orig, "sqlstate", None) == "55P03"
                    finally:
                        await engine.dispose()
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


def test_worker_output_commits_with_exact_application_privileges() -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(database_url)
            app_engine = create_async_engine(
                database_url,
                connect_args={"server_settings": {"role": "gtm_agent_app"}},
            )
            try:
                factory = async_sessionmaker(app_engine, expire_on_commit=False)
                result = await PostgresEvidenceLedger(factory).write_worker_output(
                    fixture.entry
                )
                assert result.status is LedgerWriteStatus.COMMITTED
                assert (await _ledger_counts(fixture))["worker_output_commits"] == 1
            finally:
                await app_engine.dispose()
                await fixture.engine.dispose()

        asyncio.run(scenario())


def test_concurrent_same_output_converges_to_one_commit() -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(database_url)
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                first, second = await asyncio.gather(
                    PostgresEvidenceLedger(factory).write_worker_output(fixture.entry),
                    PostgresEvidenceLedger(factory).write_worker_output(fixture.entry),
                )
                assert {first.status, second.status} == {
                    LedgerWriteStatus.COMMITTED,
                    LedgerWriteStatus.IDEMPOTENT_ALREADY_EXISTS,
                }
                assert first.model_dump(exclude={"status"}) == second.model_dump(
                    exclude={"status"}
                )
                assert (await _ledger_counts(fixture))["worker_output_commits"] == 1
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


def test_replay_revalidates_the_full_allowed_source_set() -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(database_url)
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                ledger = PostgresEvidenceLedger(factory)
                assert (
                    await ledger.write_worker_output(fixture.entry)
                ).status is LedgerWriteStatus.COMMITTED
                foreign = await schema_fixture._seed_evidence(database_url)
                replay_with_foreign_source = WorkerOutputLedgerEntry(
                    **{
                        **fixture.entry.model_dump(),
                        "allowed_source_ids": (
                            set(fixture.entry.allowed_source_ids) | {foreign.source_id}
                        ),
                    }
                )

                with pytest.raises(LedgerBindingError) as exc_info:
                    await ledger.write_worker_output(replay_with_foreign_source)
                assert "allowed source" in exc_info.value.detail
                assert (await _ledger_counts(fixture))["worker_output_commits"] == 1
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


def test_replay_rejects_same_tenant_active_allowlist_expansion() -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(database_url)
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                ledger = PostgresEvidenceLedger(factory)
                assert (
                    await ledger.write_worker_output(fixture.entry)
                ).status is LedgerWriteStatus.COMMITTED

                extra_source_id = uuid4()
                async with fixture.engine.begin() as connection:
                    await connection.execute(
                        text(
                            "INSERT INTO sources "
                            "(tenant_key, source_id, connector_name, external_id, "
                            "source_locator, source_tier, status) VALUES "
                            "(:tenant_key, :source_id, 'web', :external_id, "
                            ":source_locator, 'T2', 'active')"
                        ),
                        {
                            "tenant_key": fixture.entry.tenant_key,
                            "source_id": extra_source_id,
                            "external_id": f"extra-{extra_source_id}",
                            "source_locator": (
                                f"https://example.invalid/extra-{extra_source_id}"
                            ),
                        },
                    )
                expanded_entry = WorkerOutputLedgerEntry(
                    **{
                        **fixture.entry.model_dump(),
                        "allowed_source_ids": (
                            set(fixture.entry.allowed_source_ids) | {extra_source_id}
                        ),
                    }
                )

                with pytest.raises(LedgerBindingError) as exc_info:
                    await ledger.write_worker_output(expanded_entry)
                assert "exact ModelRun input sources" in exc_info.value.detail
                assert (await _ledger_counts(fixture))["worker_output_commits"] == 1
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


def test_worker_output_rejects_wrong_persisted_source_locator() -> None:
    def replace_locator(output: WorkerOutput) -> WorkerOutput:
        wrong_observation = Observation(
            **{
                **output.observations[0].model_dump(),
                "source_locator": "https://wrong.invalid/not-the-persisted-source",
            }
        )
        return WorkerOutput(
            **{
                **output.model_dump(),
                "observations": (wrong_observation, output.observations[1]),
            }
        )

    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(
                database_url,
                transform_output=replace_locator,
            )
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                with pytest.raises(LedgerBindingError) as exc_info:
                    await PostgresEvidenceLedger(factory).write_worker_output(
                        fixture.entry
                    )
                assert "locator is invalid" in exc_info.value.detail
                assert await _ledger_counts(fixture) == {
                    "observations": 0,
                    "claims": 0,
                    "claim_evidence": 0,
                    "metric_requests": 0,
                    "metric_request_operands": 0,
                    "evidence_gaps": 0,
                    "claim_contradictions": 0,
                    "worker_output_commits": 0,
                    "worker_output_commit_manifests": 0,
                    "worker_output_commit_manifests_v2": 0,
                }
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


def test_worker_output_rejects_metric_definition_scope_mismatch() -> None:
    def replace_scope(output: WorkerOutput) -> WorkerOutput:
        request = output.metric_requests[0]
        operand = MetricOperand(
            **{
                **request.operands[0].model_dump(),
                "unit": "USD",
                "grain": "monthly",
                "window": "P7D",
            }
        )
        mismatched_request = MetricRequest(
            **{
                **request.model_dump(),
                "operands": (operand,),
                "result_unit": "USD",
                "result_grain": "monthly",
                "result_window": "P7D",
            }
        )
        return WorkerOutput(
            **{
                **output.model_dump(),
                "metric_requests": (mismatched_request,),
            }
        )

    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(
                database_url,
                transform_output=replace_scope,
            )
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                with pytest.raises(LedgerBindingError) as exc_info:
                    await PostgresEvidenceLedger(factory).write_worker_output(
                        fixture.entry
                    )
                assert "metric definition scope" in exc_info.value.detail
                assert await _ledger_counts(fixture) == {
                    "observations": 0,
                    "claims": 0,
                    "claim_evidence": 0,
                    "metric_requests": 0,
                    "metric_request_operands": 0,
                    "evidence_gaps": 0,
                    "claim_contradictions": 0,
                    "worker_output_commits": 0,
                    "worker_output_commit_manifests": 0,
                    "worker_output_commit_manifests_v2": 0,
                }
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


@pytest.mark.parametrize(
    "binding_target",
    ("source", "revision", "chunk", "metric_definition"),
)
def test_validated_lineage_rows_remain_locked_until_ledger_commit(
    binding_target: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(database_url)
            validated = asyncio.Event()
            release_validation = asyncio.Event()
            write_task: asyncio.Task[LedgerWriteResult] | None = None
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                ledger = PostgresEvidenceLedger(factory)
                original = ledger._validate_database_bindings

                async def pause_after_validation(*args: Any, **kwargs: Any) -> Any:
                    context = await original(*args, **kwargs)
                    validated.set()
                    await release_validation.wait()
                    return context

                monkeypatch.setattr(
                    ledger,
                    "_validate_database_bindings",
                    pause_after_validation,
                )
                write_task = asyncio.create_task(ledger.write_worker_output(fixture.entry))
                await validated.wait()

                observation = fixture.entry.output.observations[1]
                if binding_target == "source":
                    mutation_sql = (
                        "UPDATE sources SET source_locator = :changed_locator "
                        "WHERE tenant_key = :tenant_key AND source_id = :binding_id"
                    )
                    binding_id = observation.source_id
                elif binding_target == "chunk":
                    mutation_sql = (
                        "UPDATE chunks SET status = 'stale' "
                        "WHERE tenant_key = :tenant_key AND chunk_id = :binding_id"
                    )
                    binding_id = observation.chunk_id
                elif binding_target == "revision":
                    mutation_sql = (
                        "UPDATE source_revisions SET status = 'stale' "
                        "WHERE tenant_key = :tenant_key "
                        "AND source_revision_id = :binding_id"
                    )
                    binding_id = observation.source_revision_id
                else:
                    mutation_sql = (
                        "UPDATE metric_definitions SET unit = 'USD' "
                        "WHERE tenant_key = :tenant_key "
                        "AND metric_definition_id = :binding_id"
                    )
                    binding_id = (
                        fixture.entry.output.metric_requests[0].metric_definition_id
                    )

                blocked_error: DBAPIError | None = None
                async with fixture.engine.connect() as connection:
                    transaction = await connection.begin()
                    try:
                        await connection.execute(text("SET LOCAL lock_timeout = '200ms'"))
                        await connection.execute(
                            text(mutation_sql),
                            {
                                "tenant_key": fixture.entry.tenant_key,
                                "binding_id": binding_id,
                                "changed_locator": (
                                    "https://example.invalid/concurrent-move"
                                ),
                            },
                        )
                    except DBAPIError as error:
                        blocked_error = error
                    finally:
                        await transaction.rollback()

                release_validation.set()
                result = await write_task
                assert result.status is LedgerWriteStatus.COMMITTED
                assert blocked_error is not None
                assert getattr(blocked_error.orig, "sqlstate", None) == "55P03"
            finally:
                release_validation.set()
                if write_task is not None and not write_task.done():
                    await write_task
                await fixture.engine.dispose()

        asyncio.run(scenario())


@pytest.mark.parametrize(
    "binding_case",
    (
        "inactive_chunk",
        "inactive_revision",
        "missing_model",
        "model_input_missing_source",
        "cross_tenant_allowlist",
        "wrong_root",
    ),
)
def test_worker_output_invalid_binding_writes_zero_rows(
    binding_case: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(database_url)
            entry = fixture.entry
            try:
                async with fixture.engine.begin() as connection:
                    if binding_case == "inactive_chunk":
                        await connection.execute(
                            text(
                                "UPDATE chunks SET status = 'stale' "
                                "WHERE tenant_key = :tenant_key AND chunk_id = :chunk_id"
                            ),
                            {
                                "tenant_key": entry.tenant_key,
                                "chunk_id": entry.output.observations[1].chunk_id,
                            },
                        )
                    elif binding_case == "inactive_revision":
                        await connection.execute(
                            text(
                                "UPDATE source_revisions SET status = 'stale' "
                                "WHERE tenant_key = :tenant_key "
                                "AND source_revision_id = :source_revision_id"
                            ),
                            {
                                "tenant_key": entry.tenant_key,
                                "source_revision_id": (
                                    entry.output.observations[1].source_revision_id
                                ),
                            },
                        )
                    elif binding_case == "missing_model":
                        # worker_model_outputs and its uses row are append-only,
                        # and a succeeded ModelRun cannot commit without its
                        # typed row (0018 INSERT trigger). The legal simulation
                        # of a missing model binding is therefore the exact
                        # inverse: revoke the succeeded status under the typed
                        # row so the Ledger can no longer bind the output.
                        await connection.execute(
                            text(
                                "UPDATE model_runs SET status = 'failed', "
                                "output_hash = NULL, structured_output_valid = false, "
                                "safe_error_code = 'MODEL_PROVIDER_FAILED' "
                                "WHERE tenant_key = :tenant_key "
                                "AND model_run_id = :model_run_id"
                            ),
                            {
                                "tenant_key": entry.tenant_key,
                                "model_run_id": fixture.model_run_id,
                            },
                        )
                    elif binding_case == "model_input_missing_source":
                        await connection.execute(
                            text(
                                "UPDATE model_runs SET input_source_ids = "
                                "ARRAY[:source_id]::uuid[] "
                                "WHERE tenant_key = :tenant_key "
                                "AND model_run_id = :model_run_id"
                            ),
                            {
                                "tenant_key": entry.tenant_key,
                                "model_run_id": fixture.model_run_id,
                                "source_id": entry.output.observations[0].source_id,
                            },
                        )

                if binding_case == "cross_tenant_allowlist":
                    foreign = await schema_fixture._seed_evidence(database_url)
                    entry = WorkerOutputLedgerEntry(
                        **{
                            **entry.model_dump(),
                            "allowed_source_ids": (
                                set(entry.allowed_source_ids) | {foreign.source_id}
                            ),
                        }
                    )

                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                ledger = PostgresEvidenceLedger(factory)
                if binding_case == "wrong_root":
                    original = ledger._validate_database_bindings

                    async def corrupt_validated_root(*args: Any, **kwargs: Any) -> Any:
                        context = await original(*args, **kwargs)
                        wrong_roots = dict(context.root_source_by_chunk)
                        wrong_roots[entry.output.observations[0].chunk_id] = (
                            entry.output.observations[1].source_id
                        )
                        return replace(context, root_source_by_chunk=wrong_roots)

                    monkeypatch.setattr(
                        ledger,
                        "_validate_database_bindings",
                        corrupt_validated_root,
                    )
                    expected_error: type[Exception] = LedgerWriteError
                else:
                    expected_error = LedgerBindingError

                with pytest.raises(expected_error) as exc_info:
                    await ledger.write_worker_output(entry)
                if binding_case == "wrong_root":
                    assert (
                        exc_info.value.safe_error_code
                        == "LEDGER_PERSISTENCE_FAILED"
                    )
                    assert str(exc_info.value) == "LEDGER_PERSISTENCE_FAILED"
                    assert exc_info.value.detail == "database operation failed"
                assert await _ledger_counts(fixture) == {
                    "observations": 0,
                    "claims": 0,
                    "claim_evidence": 0,
                    "metric_requests": 0,
                    "metric_request_operands": 0,
                    "evidence_gaps": 0,
                    "claim_contradictions": 0,
                    "worker_output_commits": 0,
                    "worker_output_commit_manifests": 0,
                    "worker_output_commit_manifests_v2": 0,
                }
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


@pytest.mark.parametrize(
    "insert_group",
    (
        "_insert_observations",
        "_insert_claims",
        "_insert_claim_evidence",
        "_insert_metric_requests",
        "_insert_metric_operands",
        "_insert_gaps",
        "_insert_contradictions",
        "_insert_output_manifest",
        "_insert_output_commit",
    ),
)
def test_worker_output_rolls_back_every_insert_group(
    insert_group: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(database_url)
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                ledger = PostgresEvidenceLedger(factory)
                original = getattr(ledger, insert_group)

                async def fail_after_insert(*args: Any, **kwargs: Any) -> None:
                    await original(*args, **kwargs)
                    raise RuntimeError(f"injected failure after {insert_group}")

                monkeypatch.setattr(ledger, insert_group, fail_after_insert)
                with pytest.raises(RuntimeError, match=r"injected failure"):
                    await ledger.write_worker_output(fixture.entry)
                assert await _ledger_counts(fixture) == {
                    "observations": 0,
                    "claims": 0,
                    "claim_evidence": 0,
                    "metric_requests": 0,
                    "metric_request_operands": 0,
                    "evidence_gaps": 0,
                    "claim_contradictions": 0,
                    "worker_output_commits": 0,
                    "worker_output_commit_manifests": 0,
                    "worker_output_commit_manifests_v2": 0,
                }

                retry = await PostgresEvidenceLedger(factory).write_worker_output(
                    fixture.entry
                )
                assert retry.status is LedgerWriteStatus.COMMITTED
                assert await _ledger_counts(fixture) == {
                    "observations": 2,
                    "claims": 2,
                    "claim_evidence": 3,
                    "metric_requests": 1,
                    "metric_request_operands": 1,
                    "evidence_gaps": 1,
                    "claim_contradictions": 1,
                    "worker_output_commits": 1,
                    "worker_output_commit_manifests": 0,
                    "worker_output_commit_manifests_v2": 1,
                }
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


class TestAdjudicationRules:
    def test_insufficient_no_evidence(self) -> None:
        result = PostgresClaimAdjudicator._classify(
            CLAIM_ID_1,
            _mock_claim(CLAIM_ID_1),
            [],
        )
        assert result.confidence == AdjudicationConfidence.INSUFFICIENT

    def test_high_two_t0_t2_roots(self) -> None:
        rows = [
            ("supports", UUID("00000000-0000-4000-8000-00000000a001"), "T0"),
            ("supports", UUID("00000000-0000-4000-8000-00000000a002"), "T1"),
        ]
        result = PostgresClaimAdjudicator._classify(
            CLAIM_ID_1, _mock_claim(CLAIM_ID_1), rows
        )
        assert result.confidence == AdjudicationConfidence.HIGH
        assert result.independent_roots == 2
        assert not result.contested

    def test_medium_one_t0_t2_plus_corroboration(self) -> None:
        rows = [
            ("supports", UUID("bbbbbbbb-bbbb-4bbb-bbbb-bbbbbbbbbbb1"), "T1"),
            ("supports", UUID("bbbbbbbb-bbbb-4bbb-bbbb-bbbbbbbbbbb2"), "T3"),
        ]
        result = PostgresClaimAdjudicator._classify(
            CLAIM_ID_1, _mock_claim(CLAIM_ID_1), rows
        )
        assert result.confidence == AdjudicationConfidence.MEDIUM

    def test_low_single_source(self) -> None:
        rows = [
            ("supports", UUID("cccccccc-cccc-4ccc-cccc-ccccccccccc1"), "T2"),
        ]
        result = PostgresClaimAdjudicator._classify(
            CLAIM_ID_1, _mock_claim(CLAIM_ID_1), rows
        )
        assert result.confidence == AdjudicationConfidence.LOW

    def test_contested_all_contradicts(self) -> None:
        rows = [
            ("contradicts", UUID("dddddddd-dddd-4ddd-dddd-ddddddddddd1"), "T1"),
            ("contradicts", UUID("dddddddd-dddd-4ddd-dddd-ddddddddddd2"), "T2"),
        ]
        result = PostgresClaimAdjudicator._classify(
            CLAIM_ID_1, _mock_claim(CLAIM_ID_1), rows
        )
        assert result.confidence == AdjudicationConfidence.INSUFFICIENT
        assert result.contested

    def test_calculation_definition_alone_is_not_high(self) -> None:
        rows = [
            ("supports", UUID("eeeeeeee-eeee-4eee-eeee-eeeeeeeeeee1"), "T2"),
        ]
        claim = _mock_claim(CLAIM_ID_1, claim_type="calculation", metric_def_id=uuid4())
        result = PostgresClaimAdjudicator._classify(CLAIM_ID_1, claim, rows)

        assert result.confidence is not AdjudicationConfidence.HIGH

    def test_calculation_with_two_roots_still_requires_exact_replay(self) -> None:
        rows = [
            ("supports", UUID("eeeeeeee-eeee-4eee-eeee-eeeeeeeeeee1"), "T1"),
            ("supports", UUID("eeeeeeee-eeee-4eee-eeee-eeeeeeeeeee2"), "T2"),
        ]
        claim = _mock_claim(CLAIM_ID_1, claim_type="calculation", metric_def_id=uuid4())

        result = PostgresClaimAdjudicator._classify(CLAIM_ID_1, claim, rows)

        assert result.confidence is not AdjudicationConfidence.HIGH

    def test_exact_reproduced_calculation_is_high(self) -> None:
        rows = [
            ("supports", UUID("eeeeeeee-eeee-4eee-eeee-eeeeeeeeeee1"), "T2"),
        ]
        claim = _mock_claim(CLAIM_ID_1, claim_type="calculation", metric_def_id=uuid4())
        result = PostgresClaimAdjudicator._classify(
            CLAIM_ID_1,
            claim,
            rows,
            calculation_verified=True,
            all_numeric_reproduced=True,
        )

        assert result.confidence == AdjudicationConfidence.HIGH

    def test_support_and_contradiction_is_contested(self) -> None:
        rows = [
            ("supports", UUID("eeeeeeee-eeee-4eee-eeee-eeeeeeeeeee1"), "T1"),
            ("contradicts", UUID("eeeeeeee-eeee-4eee-eeee-eeeeeeeeeee2"), "T1"),
        ]
        result = PostgresClaimAdjudicator._classify(
            CLAIM_ID_1,
            _mock_claim(CLAIM_ID_1),
            rows,
            has_unresolved_contradiction=True,
        )

        assert result.validation_state == "contested"
        assert result.contested is True


def test_adjudicator_interface_requires_exact_tenant_task_claim_scope() -> None:
    signature = inspect.signature(PostgresClaimAdjudicator.adjudicate)

    assert tuple(signature.parameters) == (
        "self",
        "tenant_key",
        "task_id",
        "claim_id",
    )
    assert all(
        signature.parameters[name].kind is inspect.Parameter.KEYWORD_ONLY
        for name in ("tenant_key", "task_id", "claim_id")
    )


async def _make_t5_evidence_current(
    fixture: _LedgerFixture,
    *,
    numeric_reproduced: bool,
) -> None:
    async with fixture.engine.begin() as connection:
        await connection.execute(
            text(
                "UPDATE claim_evidence SET evidence_valid = true, "
                "entailment_verified = true, numeric_reproduced = :numeric_reproduced "
                "WHERE tenant_key = :tenant_key"
            ),
            {
                "tenant_key": fixture.entry.tenant_key,
                "numeric_reproduced": numeric_reproduced,
            },
        )


def test_independence_uses_only_requested_exact_evidence_ids() -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(database_url)
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                assert (
                    await PostgresEvidenceLedger(factory).write_worker_output(
                        fixture.entry
                    )
                ).status is LedgerWriteStatus.COMMITTED
                await _make_t5_evidence_current(
                    fixture,
                    numeric_reproduced=True,
                )
                plan = _build_write_plan(fixture.entry)
                checker = PostgresIndependenceChecker(factory)

                one = await checker.check_independence(
                    tenant_key=fixture.entry.tenant_key,
                    task_id=fixture.entry.task_id,
                    claim_id=plan.claim_ids[0],
                    evidence_ids=frozenset({plan.claim_evidence_ids[0]}),
                )
                both = await checker.check_independence(
                    tenant_key=fixture.entry.tenant_key,
                    task_id=fixture.entry.task_id,
                    claim_id=plan.claim_ids[0],
                    evidence_ids=frozenset(plan.claim_evidence_ids[:2]),
                )
                foreign_claim = await checker.check_independence(
                    tenant_key=fixture.entry.tenant_key,
                    task_id=fixture.entry.task_id,
                    claim_id=plan.claim_ids[1],
                    evidence_ids=frozenset(plan.claim_evidence_ids[:2]),
                )

                assert one.level is IndependenceLevel.LOW
                assert one.total_evidence_count == 1
                assert both.level is IndependenceLevel.LOW
                assert both.total_evidence_count == 2
                assert foreign_claim.level is IndependenceLevel.INSUFFICIENT
                assert foreign_claim.total_evidence_count == 0
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


def test_independence_same_ids_remain_tenant_and_task_scoped() -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            first = await schema_fixture._seed_evidence(database_url)
            second = await schema_fixture._seed_evidence(database_url)
            shared_claim_id = first.claim_id
            shared_evidence_id = uuid4()
            engine = create_async_engine(database_url)
            try:
                async with engine.begin() as connection:
                    await connection.execute(
                        text(
                            "INSERT INTO claims "
                            "(tenant_key, claim_id, task_id, claim_type, statement, "
                            "confidence_level, validation_state, created_by_worker, "
                            "model_run_id) VALUES "
                            "(:tenant_key, :claim_id, :task_id, 'fact', 'same id', "
                            "'low', 'draft', 'channel_radar', :model_run_id)"
                        ),
                        {
                            "tenant_key": second.tenant_key,
                            "claim_id": shared_claim_id,
                            "task_id": second.task_id,
                            "model_run_id": second.model_run_id,
                        },
                    )
                    for seed in (first, second):
                        await connection.execute(
                            text(
                                "INSERT INTO source_sync_state "
                                "(tenant_key, source_id, current_source_revision_id, "
                                "sync_status, last_attempt_at, last_succeeded_at) VALUES "
                                "(:tenant_key, :source_id, :revision_id, 'succeeded', "
                                "statement_timestamp(), statement_timestamp())"
                            ),
                            {
                                "tenant_key": seed.tenant_key,
                                "source_id": seed.source_id,
                                "revision_id": seed.source_revision_id,
                            },
                        )
                        await connection.execute(
                            text(
                                "INSERT INTO claim_evidence "
                                "(tenant_key, claim_evidence_id, claim_id, chunk_id, "
                                "relation, root_source_id, entailment_verified, "
                                "evidence_valid) VALUES "
                                "(:tenant_key, :claim_evidence_id, :claim_id, :chunk_id, "
                                "'supports', :root_source_id, true, true)"
                            ),
                            {
                                "tenant_key": seed.tenant_key,
                                "claim_evidence_id": shared_evidence_id,
                                "claim_id": shared_claim_id,
                                "chunk_id": seed.chunk_id,
                                "root_source_id": seed.source_id,
                            },
                        )

                factory = async_sessionmaker(engine, expire_on_commit=False)
                checker = PostgresIndependenceChecker(factory)
                first_result = await checker.check_independence(
                    tenant_key=first.tenant_key,
                    task_id=first.task_id,
                    claim_id=shared_claim_id,
                    evidence_ids=frozenset({shared_evidence_id}),
                )
                second_result = await checker.check_independence(
                    tenant_key=second.tenant_key,
                    task_id=second.task_id,
                    claim_id=shared_claim_id,
                    evidence_ids=frozenset({shared_evidence_id}),
                )
                wrong_task = await checker.check_independence(
                    tenant_key=first.tenant_key,
                    task_id=second.task_id,
                    claim_id=shared_claim_id,
                    evidence_ids=frozenset({shared_evidence_id}),
                )
                adjudicator = PostgresClaimAdjudicator(
                    factory,
                    AuditService(factory),
                )
                wrong_scopes = (
                    await adjudicator.adjudicate(
                        tenant_key=first.tenant_key,
                        task_id=second.task_id,
                        claim_id=shared_claim_id,
                    ),
                    await adjudicator.adjudicate(
                        tenant_key=second.tenant_key,
                        task_id=first.task_id,
                        claim_id=shared_claim_id,
                    ),
                )

                async with engine.connect() as connection:
                    scoped_claims = (
                        await connection.execute(
                            text(
                                "SELECT tenant_key, confidence_level, validation_state "
                                "FROM claims WHERE claim_id = :claim_id "
                                "ORDER BY tenant_key"
                            ),
                            {"claim_id": shared_claim_id},
                        )
                    ).all()
                    audit_count = await connection.scalar(
                        text(
                            "SELECT count(*) FROM audit_events "
                            "WHERE object_id = :claim_id"
                        ),
                        {"claim_id": str(shared_claim_id)},
                    )

                assert first_result.total_evidence_count == 1
                assert second_result.total_evidence_count == 1
                assert first_result.root_source_ids == frozenset()
                assert second_result.root_source_ids == frozenset()
                assert wrong_task.level is IndependenceLevel.INSUFFICIENT
                assert wrong_task.total_evidence_count == 0
                assert len({result.model_dump_json() for result in wrong_scopes}) == 1
                assert [tuple(row)[1:] for row in scoped_claims] == [
                    ("low", "draft"),
                    ("low", "draft"),
                ]
                assert audit_count == 0
            finally:
                await engine.dispose()

        asyncio.run(scenario())


@pytest.mark.parametrize(
    "mutation",
    (
        "evidence_invalid",
        "entailment_unverified",
        "chunk_stale",
        "revision_stale",
        "source_noncurrent",
    ),
)
def test_invalid_or_noncurrent_evidence_is_excluded_from_both_paths(
    mutation: str,
) -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            def without_contradictions(
                draft: ChannelRadarDraft,
                materials: tuple[WorkerEvidenceMaterial, ...],
            ) -> ChannelRadarDraft:
                del materials
                return draft.model_copy(update={"contradictions": ()})

            fixture = await _prepare_ledger_fixture(
                database_url,
                draft_transform=without_contradictions,
            )
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                assert (
                    await PostgresEvidenceLedger(factory).write_worker_output(
                        fixture.entry
                    )
                ).status is LedgerWriteStatus.COMMITTED
                await _make_t5_evidence_current(fixture, numeric_reproduced=False)
                plan = _build_write_plan(fixture.entry)
                claim_id = plan.claim_ids[1]
                evidence_id = plan.claim_evidence_ids[-1]

                async with fixture.engine.begin() as connection:
                    if mutation == "evidence_invalid":
                        await connection.execute(
                            text(
                                "UPDATE claim_evidence SET evidence_valid = false "
                                "WHERE tenant_key = :tenant_key "
                                "AND claim_evidence_id = :evidence_id"
                            ),
                            {
                                "tenant_key": fixture.entry.tenant_key,
                                "evidence_id": evidence_id,
                            },
                        )
                    elif mutation == "entailment_unverified":
                        await connection.execute(
                            text(
                                "UPDATE claim_evidence "
                                "SET entailment_verified = false "
                                "WHERE tenant_key = :tenant_key "
                                "AND claim_evidence_id = :evidence_id"
                            ),
                            {
                                "tenant_key": fixture.entry.tenant_key,
                                "evidence_id": evidence_id,
                            },
                        )
                    else:
                        lineage = (
                            await connection.execute(
                                text(
                                    "SELECT chunk.chunk_id, chunk.source_revision_id, "
                                    "revision.source_id FROM claim_evidence AS evidence "
                                    "JOIN chunks AS chunk "
                                    "ON chunk.tenant_key = evidence.tenant_key "
                                    "AND chunk.chunk_id = evidence.chunk_id "
                                    "JOIN source_revisions AS revision "
                                    "ON revision.tenant_key = chunk.tenant_key "
                                    "AND revision.source_revision_id = "
                                    "chunk.source_revision_id "
                                    "WHERE evidence.tenant_key = :tenant_key "
                                    "AND evidence.claim_evidence_id = :evidence_id"
                                ),
                                {
                                    "tenant_key": fixture.entry.tenant_key,
                                    "evidence_id": evidence_id,
                                },
                            )
                        ).one()
                        if mutation == "chunk_stale":
                            await connection.execute(
                                text(
                                    "UPDATE chunks SET status = 'stale' "
                                    "WHERE tenant_key = :tenant_key "
                                    "AND chunk_id = :chunk_id"
                                ),
                                {
                                    "tenant_key": fixture.entry.tenant_key,
                                    "chunk_id": lineage.chunk_id,
                                },
                            )
                        elif mutation == "revision_stale":
                            await connection.execute(
                                text(
                                    "UPDATE source_revisions SET status = 'stale' "
                                    "WHERE tenant_key = :tenant_key "
                                    "AND source_revision_id = :revision_id"
                                ),
                                {
                                    "tenant_key": fixture.entry.tenant_key,
                                    "revision_id": lineage.source_revision_id,
                                },
                            )
                        else:
                            replacement_revision_id = uuid4()
                            await connection.execute(
                                text(
                                    "INSERT INTO source_revisions "
                                    "(tenant_key, source_revision_id, source_id, "
                                    "revision_fingerprint, source_hash, captured_at, "
                                    "status, media_type) VALUES "
                                    "(:tenant_key, :revision_id, :source_id, "
                                    ":fingerprint, :source_hash, "
                                    "statement_timestamp(), 'active', 'text/html')"
                                ),
                                {
                                    "tenant_key": fixture.entry.tenant_key,
                                    "revision_id": replacement_revision_id,
                                    "source_id": lineage.source_id,
                                    "fingerprint": uuid4().hex.ljust(64, "0"),
                                    "source_hash": uuid4().hex.ljust(64, "1"),
                                },
                            )
                            await connection.execute(
                                text(
                                    "UPDATE source_sync_state SET "
                                    "current_source_revision_id = :revision_id "
                                    "WHERE tenant_key = :tenant_key "
                                    "AND source_id = :source_id"
                                ),
                                {
                                    "tenant_key": fixture.entry.tenant_key,
                                    "revision_id": replacement_revision_id,
                                    "source_id": lineage.source_id,
                                },
                            )

                independence = await PostgresIndependenceChecker(
                    factory
                ).check_independence(
                    tenant_key=fixture.entry.tenant_key,
                    task_id=fixture.entry.task_id,
                    claim_id=claim_id,
                    evidence_ids=frozenset({evidence_id}),
                )
                adjudication = await PostgresClaimAdjudicator(
                    factory,
                    AuditService(factory),
                ).adjudicate(
                    tenant_key=fixture.entry.tenant_key,
                    task_id=fixture.entry.task_id,
                    claim_id=claim_id,
                )

                assert independence.level is IndependenceLevel.INSUFFICIENT
                assert independence.total_evidence_count == 0
                assert adjudication.confidence is AdjudicationConfidence.INSUFFICIENT
                assert adjudication.total_evidence == 0
                assert adjudication.validation_state == "rejected"
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


def test_nested_self_and_ineligible_root_chains_never_increase_independence() -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            seed = await schema_fixture._seed_evidence(database_url)
            engine = create_async_engine(database_url)
            top_root_id = uuid4()
            nested_root_id = uuid4()
            self_root_id = uuid4()
            nested_material_id = uuid4()
            self_material_id = uuid4()
            gdelt_material_id = uuid4()
            nested_revision_id = uuid4()
            self_revision_id = uuid4()
            gdelt_revision_id = uuid4()
            nested_chunk_id = uuid4()
            self_chunk_id = uuid4()
            gdelt_chunk_id = uuid4()
            nested_evidence_id = uuid4()
            self_evidence_id = uuid4()
            gdelt_evidence_id = uuid4()
            try:
                async with engine.begin() as connection:
                    for source_id, connector_name, root_source_id in (
                        (top_root_id, "official_filing_sec", None),
                        (nested_root_id, "official_filing_sec", top_root_id),
                        (self_root_id, "official_filing_sec", self_root_id),
                        (nested_material_id, "web_page", nested_root_id),
                        (self_material_id, "web_page", self_root_id),
                        (gdelt_material_id, "news_gdelt", top_root_id),
                    ):
                        await connection.execute(
                            text(
                                "INSERT INTO sources "
                                "(tenant_key, source_id, connector_name, external_id, "
                                "source_locator, source_tier, root_source_id, status) "
                                "VALUES (:tenant_key, :source_id, :connector_name, "
                                ":external_id, :source_locator, 'T2', "
                                ":root_source_id, 'active')"
                            ),
                            {
                                "tenant_key": seed.tenant_key,
                                "source_id": source_id,
                                "connector_name": connector_name,
                                "external_id": f"root-chain-{source_id}",
                                "source_locator": (
                                    f"https://example.invalid/root-chain-{source_id}"
                                ),
                                "root_source_id": root_source_id,
                            },
                        )
                    for ordinal, (
                        source_id,
                        revision_id,
                        chunk_id,
                        evidence_id,
                        recorded_root_id,
                    ) in enumerate(
                        (
                            (
                                nested_material_id,
                                nested_revision_id,
                                nested_chunk_id,
                                nested_evidence_id,
                                nested_root_id,
                            ),
                            (
                                self_material_id,
                                self_revision_id,
                                self_chunk_id,
                                self_evidence_id,
                                self_root_id,
                            ),
                            (
                                gdelt_material_id,
                                gdelt_revision_id,
                                gdelt_chunk_id,
                                gdelt_evidence_id,
                                top_root_id,
                            ),
                        ),
                        start=1,
                    ):
                        await connection.execute(
                            text(
                                "INSERT INTO source_revisions "
                                "(tenant_key, source_revision_id, source_id, "
                                "revision_fingerprint, source_hash, captured_at, "
                                "status, media_type) VALUES "
                                "(:tenant_key, :revision_id, :source_id, "
                                ":fingerprint, :source_hash, "
                                "statement_timestamp(), 'active', 'text/html')"
                            ),
                            {
                                "tenant_key": seed.tenant_key,
                                "revision_id": revision_id,
                                "source_id": source_id,
                                "fingerprint": f"{ordinal}" * 64,
                                "source_hash": f"{ordinal + 2}" * 64,
                            },
                        )
                        await connection.execute(
                            text(
                                "INSERT INTO chunks "
                                "(tenant_key, chunk_id, source_revision_id, status, "
                                "locator, spans, locator_hash, content_hash, "
                                "content_text, untrusted_content) VALUES "
                                "(:tenant_key, :chunk_id, :revision_id, 'active', "
                                "CAST(:locator AS jsonb), CAST(:spans AS jsonb), "
                                ":locator_hash, :content_hash, 'root chain', true)"
                            ),
                            {
                                "tenant_key": seed.tenant_key,
                                "chunk_id": chunk_id,
                                "revision_id": revision_id,
                                "locator": '{"kind":"line"}',
                                "spans": '[{"start":1,"end":1}]',
                                "locator_hash": f"{ordinal + 4}" * 64,
                                "content_hash": f"{ordinal + 6}" * 64,
                            },
                        )
                        await connection.execute(
                            text(
                                "INSERT INTO source_sync_state "
                                "(tenant_key, source_id, "
                                "current_source_revision_id, sync_status, "
                                "last_attempt_at, last_succeeded_at) VALUES "
                                "(:tenant_key, :source_id, :revision_id, "
                                "'succeeded', statement_timestamp(), "
                                "statement_timestamp())"
                            ),
                            {
                                "tenant_key": seed.tenant_key,
                                "source_id": source_id,
                                "revision_id": revision_id,
                            },
                        )
                        await connection.execute(
                            text(
                                "INSERT INTO claim_evidence "
                                "(tenant_key, claim_evidence_id, claim_id, chunk_id, "
                                "relation, root_source_id, entailment_verified, "
                                "evidence_valid) VALUES "
                                "(:tenant_key, :evidence_id, :claim_id, :chunk_id, "
                                "'supports', :root_source_id, true, true)"
                            ),
                            {
                                "tenant_key": seed.tenant_key,
                                "evidence_id": evidence_id,
                                "claim_id": seed.claim_id,
                                "chunk_id": chunk_id,
                                "root_source_id": recorded_root_id,
                            },
                        )

                factory = async_sessionmaker(engine, expire_on_commit=False)
                evidence_ids = frozenset(
                    {nested_evidence_id, self_evidence_id, gdelt_evidence_id}
                )
                independence = await PostgresIndependenceChecker(
                    factory
                ).check_independence(
                    tenant_key=seed.tenant_key,
                    task_id=seed.task_id,
                    claim_id=seed.claim_id,
                    evidence_ids=evidence_ids,
                )
                adjudication = await PostgresClaimAdjudicator(
                    factory,
                    AuditService(factory),
                ).adjudicate(
                    tenant_key=seed.tenant_key,
                    task_id=seed.task_id,
                    claim_id=seed.claim_id,
                )

                assert independence.total_evidence_count == 3
                assert independence.distinct_root_count == 0
                assert independence.root_source_ids == frozenset()
                assert adjudication.total_evidence == 3
                assert adjudication.independent_roots == 0
                assert adjudication.confidence is AdjudicationConfidence.LOW
            finally:
                await engine.dispose()

        asyncio.run(scenario())


def test_adjudication_updates_claim_and_audit_atomically(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(database_url)
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                assert (
                    await PostgresEvidenceLedger(factory).write_worker_output(
                        fixture.entry
                    )
                ).status is LedgerWriteStatus.COMMITTED
                await _make_t5_evidence_current(fixture, numeric_reproduced=False)
                plan = _build_write_plan(fixture.entry)
                claim_id = plan.claim_ids[1]
                service = AuditService(factory)
                adjudicator = PostgresClaimAdjudicator(factory, service)

                original_append = service.append_in_session

                async def fail_after_append(
                    session: AsyncSession,
                    event: AuditEventDraft,
                ) -> object:
                    await original_append(session, event)
                    raise RuntimeError("controlled audit failure")

                monkeypatch.setattr(service, "append_in_session", fail_after_append)
                with pytest.raises(RuntimeError, match="controlled audit failure"):
                    await adjudicator.adjudicate(
                        tenant_key=fixture.entry.tenant_key,
                        task_id=fixture.entry.task_id,
                        claim_id=claim_id,
                    )

                async with fixture.engine.connect() as connection:
                    rolled_back = (
                        await connection.execute(
                            text(
                                "SELECT confidence_level, validation_state FROM claims "
                                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                                "AND claim_id = :claim_id"
                            ),
                            {
                                "tenant_key": fixture.entry.tenant_key,
                                "task_id": fixture.entry.task_id,
                                "claim_id": claim_id,
                            },
                        )
                    ).one()
                    audit_count = await connection.scalar(
                        text(
                            "SELECT count(*) FROM audit_events "
                            "WHERE tenant_key = :tenant_key AND object_id = :claim_id"
                        ),
                        {
                            "tenant_key": fixture.entry.tenant_key,
                            "claim_id": str(claim_id),
                        },
                    )
                assert tuple(rolled_back) == ("medium", "draft")
                assert audit_count == 0

                monkeypatch.setattr(service, "append_in_session", original_append)
                result = await adjudicator.adjudicate(
                    tenant_key=fixture.entry.tenant_key,
                    task_id=fixture.entry.task_id,
                    claim_id=claim_id,
                )
                assert result.contested is True

                async with fixture.engine.connect() as connection:
                    committed = (
                        await connection.execute(
                            text(
                                "SELECT confidence_level, validation_state FROM claims "
                                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                                "AND claim_id = :claim_id"
                            ),
                            {
                                "tenant_key": fixture.entry.tenant_key,
                                "task_id": fixture.entry.task_id,
                                "claim_id": claim_id,
                            },
                        )
                    ).one()
                    audit_rows = (
                        await connection.execute(
                            text(
                                "SELECT action, outcome FROM audit_events "
                                "WHERE tenant_key = :tenant_key AND object_id = :claim_id"
                            ),
                            {
                                "tenant_key": fixture.entry.tenant_key,
                                "claim_id": str(claim_id),
                            },
                        )
                    ).all()
                assert tuple(committed) == ("medium", "contested")
                assert audit_rows == [("claim.adjudicate", "success")]
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


def test_calculation_adjudication_requires_exact_succeeded_replay() -> None:
    with schema_fixture._database_at("0018_m1a_worker_execution") as (
        database_url,
        _config,
    ):

        async def scenario() -> None:
            fixture = await _prepare_ledger_fixture(database_url)
            try:
                factory = async_sessionmaker(fixture.engine, expire_on_commit=False)
                assert (
                    await PostgresEvidenceLedger(factory).write_worker_output(
                        fixture.entry
                    )
                ).status is LedgerWriteStatus.COMMITTED
                await _make_t5_evidence_current(fixture, numeric_reproduced=True)
                plan = _build_write_plan(fixture.entry)
                claim_id = plan.claim_ids[0]
                request = fixture.entry.output.metric_requests[0]
                adjudicator = PostgresClaimAdjudicator(factory, AuditService(factory))

                before = await adjudicator.adjudicate(
                    tenant_key=fixture.entry.tenant_key,
                    task_id=fixture.entry.task_id,
                    claim_id=claim_id,
                )
                assert before.confidence is AdjudicationConfidence.INSUFFICIENT

                metric_result = await PostgresMetricDispatcher(factory).dispatch(
                    tenant_key=fixture.entry.tenant_key,
                    task_id=fixture.entry.task_id,
                    requests=(request,),
                )
                assert metric_result[0].status is MetricResultStatus.SUCCESS
                after = await adjudicator.adjudicate(
                    tenant_key=fixture.entry.tenant_key,
                    task_id=fixture.entry.task_id,
                    claim_id=claim_id,
                )
                assert after.confidence is AdjudicationConfidence.HIGH

                async with fixture.engine.begin() as connection:
                    await connection.execute(
                        text(
                            "ALTER TABLE metric_computations "
                            "DISABLE TRIGGER metric_computations_append_only"
                        )
                    )
                async with fixture.engine.begin() as connection:
                    await connection.execute(
                        text(
                            "UPDATE metric_computations SET output_hash = :wrong_hash "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                            "AND metric_request_id = :metric_request_id"
                        ),
                        {
                            "wrong_hash": "0" * 64,
                            "tenant_key": fixture.entry.tenant_key,
                            "task_id": fixture.entry.task_id,
                            "metric_request_id": request.metric_request_id,
                        },
                    )
                async with fixture.engine.begin() as connection:
                    await connection.execute(
                        text(
                            "ALTER TABLE metric_computations "
                            "ENABLE TRIGGER metric_computations_append_only"
                        )
                    )
                drifted = await adjudicator.adjudicate(
                    tenant_key=fixture.entry.tenant_key,
                    task_id=fixture.entry.task_id,
                    claim_id=claim_id,
                )
                assert drifted.confidence is AdjudicationConfidence.INSUFFICIENT
            finally:
                await fixture.engine.dispose()

        asyncio.run(scenario())


class TestDossierAssembly:
    def test_dossier_excludes_insufficient_from_executive(self) -> None:
        from app.research.dossier import ResearchDossier

        executive_id = UUID("00000000-0000-4000-8000-00000000e001")
        insufficient_id = UUID("00000000-0000-4000-8000-00000000e099")
        dossier = ResearchDossier.model_validate(
            {
                "tenant_key": TENANT,
                "dossier_id": str(TASK_ID),
                "dossier_revision": 1,
                "task_id": str(TASK_ID),
                "research_contract_revision": 1,
                "evidence_bundle_version": 1,
                "task_status": "PARTIAL",
                "executive_summary_claim_ids": [str(executive_id)],
                "body_claim_ids": [],
                "excluded_claim_ids": [str(insufficient_id)],
                "claim_summaries": [
                    {
                        "claim_id": str(executive_id),
                        "statement": "supported claim",
                        "confidence": "high",
                        "validation_state": "supported",
                    },
                    {
                        "claim_id": str(insufficient_id),
                        "statement": "insufficient claim",
                        "confidence": "insufficient",
                        "validation_state": "rejected",
                        "is_insufficient": True,
                    },
                ],
                "missing_sources": [],
                "gaps": [],
                "unresolved_contradictions": [],
                "budget": {
                    "task_id": str(TASK_ID),
                    "max_cost_usd": "5",
                    "reserved_cost_usd": "0",
                    "spent_cost_usd": "1",
                    "remaining_cost_usd": "4",
                    "source_limit": 30,
                    "reserved_source_slots": 0,
                    "consumed_source_slots": 1,
                    "remaining_source_slots": 29,
                },
                "stop_reason": "evidence_limitations",
                "data_cutoff_at": NOW.isoformat(),
            }
        )
        assert dossier.task_status == DossierStatus.PARTIAL
        assert insufficient_id in dossier.excluded_claim_ids
        assert insufficient_id not in dossier.executive_summary_claim_ids

    def test_zero_publishable_is_an_error_not_a_failed_dossier(self) -> None:
        from app.research.dossier import DossierBuildError

        error = DossierBuildError("ZERO_PUBLISHABLE_CLAIMS")
        assert error.code == "ZERO_PUBLISHABLE_CLAIMS"
        assert not hasattr(PostgresDossierBuilder, "_failed_final")
        assert {status.value for status in DossierStatus} == {"COMPLETED", "PARTIAL"}


def _mock_claim(
    claim_id: UUID,
    *,
    claim_type: str = "fact",
    metric_def_id: UUID | None = None,
) -> Claim:
    c = Claim()
    c.claim_id = claim_id
    c.tenant_key = TENANT
    c.task_id = TASK_ID
    c.claim_type = claim_type
    c.statement = "test claim"
    c.subject_entity_ids = []
    c.metric_definition_id = metric_def_id
    c.event_time_start = None
    c.event_time_end = None
    c.valid_until = None
    c.confidence_level = "medium"
    c.validation_state = "draft"
    c.created_by_worker = "test"
    c.model_run_id = MODEL_RUN_ID
    c.created_at = NOW
    return c
