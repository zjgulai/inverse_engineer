"""Real-PostgreSQL Root C projection matrix; live execution is approval-gated."""

from __future__ import annotations

import inspect
import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.audit.service import AuditService
from app.db.session import create_session_factory
from app.evidence import ledger as ledger_module
from app.evidence.contracts import (
    ClaimRecord,
    ClaimType,
    CounterevidenceCategory,
    EvidenceGap,
)
from app.evidence.ledger import (
    LedgerBindingError,
    PostgresEvidenceLedger,
    WorkerOutputLedgerEntry,
    _compute_payload_hash,
)
from app.models.contracts import (
    ModelBudget,
    ModelRequest,
    canonical_typed_model_output,
)
from app.research.budget import (
    PostgresWorkerModelBudgetAuthority,
    settle_worker_model_reservation_in_session,
)
from app.tasks.work_items import (
    WorkItemRepository,
)
from app.workers.channel_radar import ChannelRadarDraft
from app.workers.competitor_research import CompetitorResearchDraft
from app.workers.content_analysis import ContentAnalysisDraft
from app.workers.contracts import (
    WorkerExecutionContextSeed,
    WorkerExecutionSpec,
    WorkerInput,
    WorkerOutput,
    WorkerRunContext,
    WorkerStructuredDraft,
    canonical_worker_execution_spec_hash,
    canonical_worker_execution_spec_json,
)
from app.workers.dependencies import WorkerEvidenceMaterial
from app.workers.opportunity_scoring import (
    OpportunityDimension,
    OpportunityScoringDraft,
)
from app.workers.projector import WorkerOutputProjector
from app.workers.red_team import RedTeamDraft
from app.workers.voc_jtbd import VocJtbdDraft
from tests.integration.db.test_m1a_evidence_integrity_schema import (
    SeededEvidence,
    _database_at,
)
from tests.integration.db.test_m1a_worker_execution_integrity_schema import (
    _insert_bundle_member,
    _insert_r6_worker_model_policy,
    _seed_bundle,
)
from tests.integration.workers.test_red_team_ledger_binding import (
    _counterevidence_reference,
    _seed_approved_budget,
)

_OWNER = "root-c-matrix:delivery"
_WORK_KINDS = (
    "channel_radar",
    "voc_jtbd",
    "competitor_research",
    "content_analysis",
    "opportunity_scoring",
    "red_team",
)
_ORDINARY_KINDS = _WORK_KINDS[:-1]
_DOMAIN_KINDS = _WORK_KINDS[:4]
_MODES = ("same_session", "standalone")
_MUTATION_SURFACE_BY_WORK_KIND = {
    "channel_radar": "statement",
    "voc_jtbd": "observation",
    "competitor_research": "domain_semantic",
    "content_analysis": "claim",
    "opportunity_scoring": "statement",
    "red_team": "gap",
}
_REQUIRED_TYPES = {
    "channel_radar": ("fact",),
    "voc_jtbd": ("fact",),
    "competitor_research": ("fact", "inference"),
    "content_analysis": ("fact", "inference"),
    "opportunity_scoring": ("inference", "recommendation"),
    "red_team": (),
}


def test_legacy_v1_read_path_remains_outside_v2_projection() -> None:
    """The historical v1 reader is a read-compatibility branch, not a v2 replay."""

    membership_payload = {key: [] for key in ledger_module._MEMBERSHIP_KEYS}
    parsed = ledger_module._parse_membership_payload(
        schema_version=ledger_module.MEMBERSHIP_SCHEMA_VERSION,
        membership_payload=membership_payload,
    )
    assert parsed["counterevidence_review_ids"] == ()
    assert parsed["counterreview_attestation_ids"] == ()

    source = inspect.getsource(PostgresEvidenceLedger._validate_worker_output_projection)
    legacy_prefix = source[: source.index("spec_row =")]
    assert "legacy_manifest is not None and v2_manifest is None" in legacy_prefix
    assert "return" in legacy_prefix
    assert "WorkerOutputProjector" not in legacy_prefix


@pytest.fixture(scope="module")
def database_url() -> Any:
    with _database_at("0018_m1a_worker_execution") as (url, _config):
        yield url


@dataclass
class _MatrixCase:
    engine: AsyncEngine
    seed: SeededEvidence
    repository: WorkItemRepository
    ledger: PostgresEvidenceLedger
    work_item_id: UUID
    spec: WorkerExecutionSpec
    spec_hash: str
    now: datetime


@dataclass(frozen=True)
class _Predecessor:
    work_item_id: UUID
    claim_ids: tuple[UUID, ...]


async def _build_case(
    database_url: str,
    engine: AsyncEngine,
    seed: SeededEvidence,
    work_kind: str,
    *,
    with_material: bool,
    prior_claim_ids: tuple[UUID, ...] = (),
    high_impact_claim_ids: tuple[UUID, ...] = (),
    dependency_work_item_ids: tuple[UUID, ...] = (),
) -> _MatrixCase:
    factory = create_session_factory(engine)
    repository = WorkItemRepository(factory, AuditService(factory))
    policy_id, policy_hash = await _insert_r6_worker_model_policy(
        database_url,
        tenant_key=seed.tenant_key,
        work_kind=work_kind,
    )
    work_item_id = uuid4()
    now = datetime.now(UTC)
    allowed_sources = (seed.source_id,) if with_material else ()
    spec = WorkerExecutionSpec(
        schema_version="m1a-worker-execution-spec-v1",
        task_id=seed.task_id,
        work_item_id=work_item_id,
        work_kind=work_kind,
        approved_subquestion_id=seed.subquestion_id,
        worker_model_policy_id=policy_id,
        worker_model_policy_hash=policy_hash,
        worker_input=WorkerInput(
            task_id=seed.task_id,
            subquestion_id=seed.subquestion_id,
            objective=f"Project exact {work_kind} output.",
            allowed_source_ids=allowed_sources,
            source_budget=len(allowed_sources),
            model_budget=ModelBudget(
                max_input_tokens=1_000,
                max_output_tokens=500,
                max_cost_usd=Decimal("1.00"),
                max_wall_seconds=60,
            ),
            required_output_claim_types=_REQUIRED_TYPES[work_kind],
        ),
        context_seed=WorkerExecutionContextSeed(
            market_country="US",
            market_locale="en-US",
            market_currency="USD",
            market_timezone="UTC",
            time_start=now - timedelta(days=30),
            time_end=now,
            allowed_connectors=("web",),
            evidence_bundle_version=1,
            deadline=now + timedelta(minutes=30),
            prior_claim_ids=prior_claim_ids,
            high_impact_claim_ids=high_impact_claim_ids,
        ),
    )
    spec_hash = canonical_worker_execution_spec_hash(spec)
    async with engine.begin() as connection:
        database_now = await connection.scalar(text("SELECT statement_timestamp()"))
    assert isinstance(database_now, datetime)
    work_item_key = f"root-c-matrix-{work_kind}-{work_item_id}"
    # Persist the exact spec and dependency edges before dispatch.  This is the
    # production ordering and keeps the dependency set immutable once a worker
    # can claim the item.
    async with factory() as session, session.begin():
        task = await repository._lock_task(session, seed.tenant_key, seed.task_id)
        await repository.create_once_in_session(
            session,
            task=task,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            work_item_key=work_item_key,
            work_kind=work_kind,
            payload_hash=spec_hash,
            max_attempts=2,
            now=database_now,
            dispatch=False,
            work_item_id=work_item_id,
        )
        await session.execute(
            text(
                "INSERT INTO research_worker_execution_specs "
                "(tenant_key, task_id, work_item_id, schema_version, work_kind, "
                "approved_subquestion_id, worker_model_policy_id, "
                "worker_model_policy_hash, evidence_bundle_version, "
                "spec_payload_json, spec_hash) VALUES "
                "(:tenant_key, :task_id, :work_item_id, "
                "'m1a-worker-execution-spec-v1', :work_kind, :subquestion_id, "
                ":policy_id, :policy_hash, 1, :spec_payload_json, :spec_hash)"
            ),
            {
                "tenant_key": seed.tenant_key,
                "task_id": seed.task_id,
                "work_item_id": work_item_id,
                "work_kind": work_kind,
                "subquestion_id": seed.subquestion_id,
                "policy_id": policy_id,
                "policy_hash": policy_hash,
                "spec_payload_json": canonical_worker_execution_spec_json(spec),
                "spec_hash": spec_hash,
            },
        )
        for dependency_work_item_id in sorted(
            dependency_work_item_ids,
            key=str,
        ):
            await session.execute(
                text(
                    "INSERT INTO research_work_item_dependencies "
                    "(tenant_key, task_id, work_item_id, "
                    "depends_on_work_item_id, created_at) VALUES "
                    "(:tenant_key, :task_id, :work_item_id, "
                    ":dependency_work_item_id, :database_now)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "work_item_id": work_item_id,
                    "dependency_work_item_id": dependency_work_item_id,
                    "database_now": database_now,
                },
            )
        await repository.dispatch_once_in_session(
            session,
            task=task,
            work_item_key=work_item_key,
            available_at=database_now,
        )
    return _MatrixCase(
        engine=engine,
        seed=seed,
        repository=repository,
        ledger=PostgresEvidenceLedger(factory),
        work_item_id=work_item_id,
        spec=spec,
        spec_hash=spec_hash,
        now=database_now,
    )


async def _new_case(
    database_url: str,
    work_kind: str,
    *,
    with_material: bool = True,
) -> _MatrixCase:
    seed = await _seed_bundle(database_url)
    engine = create_async_engine(database_url)
    if with_material:
        await _seed_approved_budget(engine, seed)
        async with engine.begin() as connection:
            await _insert_bundle_member(connection, seed)

    predecessors: tuple[_Predecessor, ...] = ()
    if work_kind in {"opportunity_scoring", "red_team"}:
        predecessors = tuple(
            [
                await _finalize_predecessor(
                    await _build_case(
                        database_url,
                        engine,
                        seed,
                        predecessor_kind,
                        with_material=with_material,
                    ),
                    predecessor_kind,
                )
                for predecessor_kind in _DOMAIN_KINDS
            ]
        )

    if work_kind == "opportunity_scoring":
        return await _build_case(
            database_url,
            engine,
            seed,
            work_kind,
            with_material=with_material,
            prior_claim_ids=tuple(
                claim_id for predecessor in predecessors for claim_id in predecessor.claim_ids
            ),
            dependency_work_item_ids=tuple(
                predecessor.work_item_id for predecessor in predecessors
            ),
        )

    if work_kind == "red_team":
        opportunity = await _build_case(
            database_url,
            engine,
            seed,
            "opportunity_scoring",
            with_material=with_material,
            prior_claim_ids=tuple(
                claim_id for predecessor in predecessors for claim_id in predecessor.claim_ids
            ),
            dependency_work_item_ids=tuple(
                predecessor.work_item_id for predecessor in predecessors
            ),
        )
        opportunity_predecessor = await _finalize_predecessor(
            opportunity,
            "opportunity_scoring",
        )
        return await _build_case(
            database_url,
            engine,
            seed,
            work_kind,
            with_material=with_material,
            prior_claim_ids=opportunity_predecessor.claim_ids,
            high_impact_claim_ids=opportunity_predecessor.claim_ids,
            dependency_work_item_ids=(opportunity_predecessor.work_item_id,),
        )

    return await _build_case(
        database_url,
        engine,
        seed,
        work_kind,
        with_material=with_material,
    )


async def _material_and_prior(
    case: _MatrixCase,
) -> tuple[WorkerEvidenceMaterial, tuple[ClaimRecord, ...]]:
    async with case.engine.connect() as connection:
        row = (
            await connection.execute(
                text(
                    "SELECT source.root_source_id, source.resource_id, "
                    "source.source_locator, revision.event_time, "
                    "revision.captured_at, chunk.content_text "
                    "FROM sources AS source JOIN source_revisions AS revision "
                    "ON revision.tenant_key = source.tenant_key "
                    "AND revision.source_id = source.source_id JOIN chunks AS chunk "
                    "ON chunk.tenant_key = revision.tenant_key "
                    "AND chunk.source_revision_id = revision.source_revision_id "
                    "WHERE source.tenant_key = :tenant_key "
                    "AND source.source_id = :source_id "
                    "AND revision.source_revision_id = :revision_id "
                    "AND chunk.chunk_id = :chunk_id"
                ),
                {
                    "tenant_key": case.seed.tenant_key,
                    "source_id": case.seed.source_id,
                    "revision_id": case.seed.source_revision_id,
                    "chunk_id": case.seed.chunk_id,
                },
            )
        ).one()
        claim_rows: list[Any] = []
        if case.spec.context_seed.prior_claim_ids:
            claim_rows = (
                (
                    await connection.execute(
                        text(
                            "SELECT claim_id, task_id, claim_type, statement, "
                            "subject_entity_ids, metric_definition_id, event_time_start, "
                            "event_time_end, valid_until, confidence_level, "
                            "validation_state, created_by_worker, model_run_id "
                            "FROM claims WHERE tenant_key = :tenant_key "
                            "AND task_id = :task_id "
                            "AND claim_id = ANY(CAST(:claim_ids AS uuid[]))"
                        ),
                        {
                            "tenant_key": case.seed.tenant_key,
                            "task_id": case.seed.task_id,
                            "claim_ids": list(case.spec.context_seed.prior_claim_ids),
                        },
                    )
                )
                .mappings()
                .all()
            )
    material = WorkerEvidenceMaterial(
        source_id=case.seed.source_id,
        root_source_id=row.root_source_id or case.seed.source_id,
        source_revision_id=case.seed.source_revision_id,
        chunk_id=case.seed.chunk_id,
        resource_id=row.resource_id,
        source_locator=row.source_locator,
        content_text=row.content_text,
        event_time=row.event_time,
        captured_at=row.captured_at,
    )
    claims_by_id = {
        UUID(str(item["claim_id"])): ClaimRecord.model_validate(item) for item in claim_rows
    }
    return material, tuple(
        claims_by_id[claim_id] for claim_id in case.spec.context_seed.prior_claim_ids
    )


def _draft_claim(
    case: _MatrixCase,
    claim_type: str,
    *,
    semantics: dict[str, Any] | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "claim_type": claim_type,
        "statement": f"Exact {claim_type} statement.",
        "confidence_level": "low",
        "evidence_chunk_ids": [str(case.seed.chunk_id)],
        "referenced_prior_claim_ids": [
            str(value) for value in case.spec.context_seed.prior_claim_ids
        ],
        "worker_note": "Exact matrix coordinates.",
    }
    if semantics is not None:
        payload["semantics"] = semantics
    return payload


def _draft(case: _MatrixCase, work_kind: str) -> WorkerStructuredDraft:
    observations = [{"chunk_id": str(case.seed.chunk_id), "statement": "Exact observation."}]
    if work_kind == "channel_radar":
        return ChannelRadarDraft.model_validate(
            {
                "channel_signal_kind": "rhythm",
                "observations": observations,
                "proposed_claims": [
                    _draft_claim(
                        case,
                        "fact",
                        semantics={"kind": "rhythm", "window": "2026-Q2"},
                    )
                ],
            }
        )
    if work_kind == "voc_jtbd":
        return VocJtbdDraft.model_validate(
            {
                "voc_signal_kind": "pain_point",
                "observations": observations,
                "proposed_claims": [
                    _draft_claim(
                        case,
                        "fact",
                        semantics={"kind": "pain_point", "source_count": 1},
                    )
                ],
            }
        )
    if work_kind in {"competitor_research", "content_analysis"}:
        semantics = (
            {"kind": "action", "entity": "Competitor A"}
            if work_kind == "competitor_research"
            else {"kind": "hook", "platform": "instagram"}
        )
        payload = {
            "observations": observations,
            "proposed_claims": [
                _draft_claim(case, value, semantics=semantics) for value in ("fact", "inference")
            ],
        }
        if work_kind == "competitor_research":
            payload["competitor_signal_kind"] = "action"
            return CompetitorResearchDraft.model_validate(payload)
        payload["content_signal_kind"] = "hook"
        return ContentAnalysisDraft.model_validate(payload)
    if work_kind == "opportunity_scoring":
        cited_claim_id = case.spec.context_seed.prior_claim_ids[0]
        return OpportunityScoringDraft.model_validate(
            {
                "observations": observations,
                "proposed_claims": [
                    _draft_claim(case, value) for value in ("inference", "recommendation")
                ],
                "opportunity_dimensions": [
                    OpportunityDimension(
                        dimension=dimension,
                        weight=Decimal("0.2"),
                        score=Decimal("0.5"),
                        cited_claim_id=cited_claim_id,
                        rationale=f"Exact {dimension} rationale.",
                    )
                    for dimension in (
                        "demand",
                        "whitespace",
                        "feasibility",
                        "evidence_quality",
                        "risk",
                    )
                ],
            }
        )
    if work_kind == "red_team":
        return RedTeamDraft.model_validate(
            {
                "review_mode": "counter_search",
                "counter_search_completed": True,
                "categories_checked": [value.value for value in CounterevidenceCategory],
                "observations": observations,
                "counterevidence_reviews": [
                    {
                        "target_claim_id": str(target_claim_id),
                        "category": "causal_leap",
                        "description": "Exact counter-search review.",
                        "severity": "high",
                        "evidence_reference": _counterevidence_reference(target_claim_id),
                        "evidence_chunk_ids": [str(case.seed.chunk_id)],
                    }
                    for target_claim_id in (case.spec.context_seed.high_impact_claim_ids)
                ],
            }
        )
    raise AssertionError(work_kind)


async def _exact_projection(
    case: _MatrixCase,
    worker_run_id: UUID,
    work_kind: str,
) -> tuple[WorkerStructuredDraft, WorkerOutput]:
    material, prior_claims = await _material_and_prior(case)
    draft = _draft(case, work_kind)
    context = WorkerRunContext(
        tenant_key=case.seed.tenant_key,
        worker_run_id=worker_run_id,
        execution_spec_hash=case.spec_hash,
        **case.spec.context_seed.model_dump(mode="python"),
    )
    output = WorkerOutputProjector.for_work_kind(work_kind).project(
        worker_input=case.spec.worker_input,
        context=context,
        materials=(material,),
        prior_claims=prior_claims,
        draft=draft,
    )
    return draft, output


async def _insert_model_binding(
    case: _MatrixCase,
    worker_run_id: UUID,
    work_kind: str,
    draft: WorkerStructuredDraft,
    *,
    include_typed: bool,
) -> UUID:
    reservation_id = await _reserve_worker_model(case, worker_run_id, work_kind)
    typed = canonical_typed_model_output(
        draft,
        schema_version=f"m1a-{work_kind.replace('_', '-')}-draft-v1",
    )
    model_run_id = uuid4()
    factory = create_session_factory(case.engine)
    async with factory() as session, session.begin():
        await session.execute(
            text(
                "INSERT INTO model_runs "
                "(tenant_key, model_run_id, request_id, task_id, work_item_id, "
                "execution_spec_hash, budget_reservation_id, provider, "
                "model_name, model_revision, status, prompt_template_version, "
                "input_source_ids, input_hash, output_hash, latency_ms, "
                "input_tokens, output_tokens, cost_usd, structured_output_valid, "
                "started_at, finished_at) VALUES "
                "(:tenant_key, :model_run_id, :worker_run_id, :task_id, "
                ":work_item_id, :spec_hash, :reservation_id, 'test', "
                "'m1a-worker-structured', 'test-revision', 'succeeded', "
                ":prompt_version, ARRAY[:source_id]::uuid[], :input_hash, "
                ":output_hash, 1, 1, 1, 0.01, true, statement_timestamp(), "
                "statement_timestamp())"
            ),
            {
                "tenant_key": case.seed.tenant_key,
                "model_run_id": model_run_id,
                "worker_run_id": worker_run_id,
                "task_id": case.seed.task_id,
                "work_item_id": case.work_item_id,
                "spec_hash": case.spec_hash,
                "reservation_id": reservation_id,
                "prompt_version": f"m1a-{work_kind.replace('_', '-')}-prompt-v1",
                "source_id": case.seed.source_id,
                "input_hash": "8" * 64,
                "output_hash": typed.output_hash,
            },
        )
        if not include_typed:
            return model_run_id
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
                ":spec_hash, :prompt_version, :schema_name, :schema_version, "
                "CAST(:payload AS jsonb), :output_hash) RETURNING typed_output_id"
            ),
            {
                "tenant_key": case.seed.tenant_key,
                "task_id": case.seed.task_id,
                "work_item_id": case.work_item_id,
                "worker_run_id": worker_run_id,
                "model_run_id": model_run_id,
                "input_hash": "8" * 64,
                "prompt_hash": "7" * 64,
                "spec_hash": case.spec_hash,
                "prompt_version": f"m1a-{work_kind.replace('_', '-')}-prompt-v1",
                "schema_name": type(draft).__name__,
                "schema_version": typed.output_schema_version,
                "payload": json.dumps(typed.output_payload, sort_keys=True),
                "output_hash": typed.output_hash,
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
                "tenant_key": case.seed.tenant_key,
                "task_id": case.seed.task_id,
                "worker_run_id": worker_run_id,
                "typed_output_id": typed_output_id,
                "work_item_id": case.work_item_id,
                "spec_hash": case.spec_hash,
            },
        )
        await settle_worker_model_reservation_in_session(
            session,
            tenant_key=case.seed.tenant_key,
            task_id=case.seed.task_id,
            reservation_id=reservation_id,
            actual_cost_usd=Decimal("0.01"),
        )
    return model_run_id


async def _reserve_worker_model(
    case: _MatrixCase,
    worker_run_id: UUID,
    work_kind: str,
) -> UUID:
    request = ModelRequest(
        request_id=worker_run_id,
        tenant_key=case.seed.tenant_key,
        task_id=case.seed.task_id,
        model_name="m1a-worker-structured",
        prompt_template_version=f"m1a-{work_kind.replace('_', '-')}-prompt-v1",
        output_schema_version=f"m1a-{work_kind.replace('_', '-')}-draft-v1",
        input_hash="8" * 64,
        prompt=SecretStr("root-c-matrix exact stable prompt"),
        input_source_ids=tuple(sorted(case.spec.worker_input.allowed_source_ids, key=str)),
        credential_id=None,
        budget=case.spec.worker_input.model_budget,
    )
    return await PostgresWorkerModelBudgetAuthority(
        create_session_factory(case.engine),
        tenant_key=case.seed.tenant_key,
    ).reserve_worker_model(request, execution_spec_hash=case.spec_hash)


async def _insert_failed_model_run(
    case: _MatrixCase,
    worker_run_id: UUID,
    work_kind: str,
) -> UUID:
    """Seed the canonical failed-provider state without a typed output row."""

    reservation_id = await _reserve_worker_model(case, worker_run_id, work_kind)
    model_run_id = uuid4()
    factory = create_session_factory(case.engine)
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
                "'m1a-worker-structured', 'test-revision', 'failed', "
                ":prompt_version, ARRAY[:source_id]::uuid[], :input_hash, NULL, "
                "1, 1, 0, 0, false, 'MODEL_PROVIDER_FAILED', statement_timestamp(), "
                "statement_timestamp())"
            ),
            {
                "tenant_key": case.seed.tenant_key,
                "model_run_id": model_run_id,
                "worker_run_id": worker_run_id,
                "task_id": case.seed.task_id,
                "work_item_id": case.work_item_id,
                "spec_hash": case.spec_hash,
                "reservation_id": reservation_id,
                "prompt_version": f"m1a-{work_kind.replace('_', '-')}-prompt-v1",
                "source_id": case.seed.source_id,
                "input_hash": "6" * 64,
            },
        )
        await settle_worker_model_reservation_in_session(
            session,
            tenant_key=case.seed.tenant_key,
            task_id=case.seed.task_id,
            reservation_id=reservation_id,
            actual_cost_usd=Decimal("0"),
        )
    return model_run_id


def _entry(case: _MatrixCase, output: WorkerOutput) -> WorkerOutputLedgerEntry:
    return WorkerOutputLedgerEntry(
        tenant_key=case.seed.tenant_key,
        task_id=case.seed.task_id,
        worker_run_id=output.worker_run_id,
        evidence_bundle_version=1,
        output=output,
        allowed_source_ids=frozenset(case.spec.worker_input.allowed_source_ids),
    )


async def _terminalize_for_standalone(
    case: _MatrixCase,
    worker_run_id: UUID,
    output: WorkerOutput,
) -> None:
    output_hash = _compute_payload_hash(output)
    async with case.engine.begin() as connection:
        await connection.execute(
            text(
                "UPDATE research_work_items SET state = 'succeeded', "
                "lease_owner = NULL, lease_generation = NULL, "
                "lease_expires_at = NULL, result_hash = :output_hash, "
                "finished_at = statement_timestamp() "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                "AND work_item_id = :work_item_id"
            ),
            {
                "tenant_key": case.seed.tenant_key,
                "task_id": case.seed.task_id,
                "work_item_id": case.work_item_id,
                "output_hash": output_hash,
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
                "tenant_key": case.seed.tenant_key,
                "task_id": case.seed.task_id,
                "worker_run_id": worker_run_id,
                "output_hash": output_hash,
            },
        )


async def _assert_zero_ledger_rows(
    case: _MatrixCase,
    worker_run_id: UUID,
    output: WorkerOutput,
    model_run_id: UUID | None,
) -> None:
    ids = [
        *(value.observation_id for value in output.observations),
        *(value.gap_id for value in output.missing_evidence),
        *(value.counterevidence_id for value in output.counterevidence_reviews),
    ]
    async with case.engine.connect() as connection:
        commit_count = await connection.scalar(
            text(
                "SELECT count(*) FROM worker_output_commits "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                "AND worker_run_id = :worker_run_id"
            ),
            {
                "tenant_key": case.seed.tenant_key,
                "task_id": case.seed.task_id,
                "worker_run_id": worker_run_id,
            },
        )
        manifest_count = await connection.scalar(
            text(
                "SELECT count(*) FROM worker_output_commit_manifests_v2 "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                "AND worker_run_id = :worker_run_id"
            ),
            {
                "tenant_key": case.seed.tenant_key,
                "task_id": case.seed.task_id,
                "worker_run_id": worker_run_id,
            },
        )
        fact_count = await connection.scalar(
            text(
                "SELECT "
                "(SELECT count(*) FROM observations WHERE tenant_key = :tenant_key "
                "AND observation_id = ANY(CAST(:ids AS uuid[]))) + "
                "(SELECT count(*) FROM evidence_gaps WHERE tenant_key = :tenant_key "
                "AND gap_id = ANY(CAST(:ids AS uuid[]))) + "
                "(SELECT count(*) FROM counterevidence_reviews "
                "WHERE tenant_key = :tenant_key "
                "AND counterevidence_review_id = ANY(CAST(:ids AS uuid[]))) + "
                "(SELECT count(*) FROM worker_counterreview_attestations "
                "WHERE tenant_key = :tenant_key "
                "AND worker_run_id = :worker_run_id) + "
                "(SELECT count(*) FROM claims WHERE tenant_key = :tenant_key "
                "AND model_run_id = :model_run_id)"
            ),
            {
                "tenant_key": case.seed.tenant_key,
                "ids": ids,
                "worker_run_id": worker_run_id,
                "model_run_id": model_run_id,
            },
        )
    assert (commit_count, manifest_count, fact_count) == (0, 0, 0)


async def _assert_reservation(
    case: _MatrixCase,
    worker_run_id: UUID,
    *,
    status: str,
    actual_cost_usd: Decimal | None,
) -> None:
    async with case.engine.connect() as connection:
        row = (
            await connection.execute(
                text(
                    "SELECT status, actual_cost_usd FROM budget_reservations "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND worker_run_id = :worker_run_id"
                ),
                {
                    "tenant_key": case.seed.tenant_key,
                    "task_id": case.seed.task_id,
                    "worker_run_id": worker_run_id,
                },
            )
        ).one()
    assert row.status == status
    assert (
        None if row.actual_cost_usd is None else Decimal(row.actual_cost_usd)
    ) == actual_cost_usd


async def _assert_no_typed_model_facts(
    case: _MatrixCase,
    worker_run_id: UUID,
) -> None:
    async with case.engine.connect() as connection:
        counts = (
            await connection.execute(
                text(
                    "SELECT "
                    "(SELECT count(*) FROM model_runs "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND request_id = :worker_run_id), "
                    "(SELECT count(*) FROM worker_model_outputs "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND origin_worker_run_id = :worker_run_id), "
                    "(SELECT count(*) FROM worker_model_output_uses "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND worker_run_id = :worker_run_id)"
                ),
                {
                    "tenant_key": case.seed.tenant_key,
                    "task_id": case.seed.task_id,
                    "worker_run_id": worker_run_id,
                },
            )
        ).one()
    assert tuple(counts) == (0, 0, 0)


async def _claim(case: _MatrixCase) -> Any:
    claim = await case.repository.claim(
        work_item_id=case.work_item_id,
        worker_id=_OWNER,
        now=case.now,
        lease_duration=timedelta(minutes=5),
    )
    assert claim.worker_run_id is not None
    assert claim.lease_generation is not None
    return claim


async def _write(
    case: _MatrixCase,
    mode: str,
    claim: Any,
    output: WorkerOutput,
    *,
    terminalize_standalone: bool = True,
) -> Any:
    entry = _entry(case, output)
    if mode == "standalone":
        if terminalize_standalone:
            await _terminalize_for_standalone(case, claim.worker_run_id, output)
        return await case.ledger.write_worker_output(entry)

    prepared = case.ledger.prepare_runtime_write(
        entry,
        work_item_id=claim.work_item_id,
        attempt=claim.attempt,
        lease_owner=_OWNER,
        worker_name=case.spec.work_kind,
        lease_generation=claim.lease_generation,
    )

    return await case.repository.succeed(
        claim,
        worker_id=_OWNER,
        result_hash=prepared.payload_hash,
        now=case.now,
        persist_output=prepared.persist,
        expected_result_hash=prepared.payload_hash,
    )


async def _finalize_predecessor(
    case: _MatrixCase,
    work_kind: str,
) -> _Predecessor:
    claim = await _claim(case)
    if case.spec.worker_input.allowed_source_ids:
        draft, output = await _exact_projection(
            case,
            claim.worker_run_id,
            work_kind,
        )
        await _insert_model_binding(
            case,
            claim.worker_run_id,
            work_kind,
            draft,
            include_typed=True,
        )
    else:
        context = WorkerRunContext(
            tenant_key=case.seed.tenant_key,
            worker_run_id=claim.worker_run_id,
            execution_spec_hash=case.spec_hash,
            **case.spec.context_seed.model_dump(mode="python"),
        )
        output = WorkerOutputProjector.for_work_kind(work_kind).gap_output(
            worker_input=case.spec.worker_input,
            context=context,
            caused_by="NO_DATA",
            description="No exact Evidence Bundle material is available.",
        )
    await _write(case, "same_session", claim, output)
    async with case.engine.connect() as connection:
        membership_payload = await connection.scalar(
            text(
                "SELECT membership_payload "
                "FROM worker_output_commit_manifests_v2 "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                "AND worker_run_id = :worker_run_id"
            ),
            {
                "tenant_key": case.seed.tenant_key,
                "task_id": case.seed.task_id,
                "worker_run_id": claim.worker_run_id,
            },
        )
    assert isinstance(membership_payload, dict)
    return _Predecessor(
        work_item_id=case.work_item_id,
        claim_ids=tuple(UUID(value) for value in membership_payload["claim_ids"]),
    )


def _mutated_output(
    case: _MatrixCase,
    work_kind: str,
    output: WorkerOutput,
) -> WorkerOutput:
    """Change one distinct output surface while retaining all Root-B bindings."""

    surface = _MUTATION_SURFACE_BY_WORK_KIND[work_kind]
    if surface == "statement":
        claim = output.proposed_claims[0].model_copy(
            update={"statement": "Altered after typed draft A."}
        )
        return output.model_copy(update={"proposed_claims": (claim,)})
    if surface == "observation":
        observation = output.observations[0].model_copy(
            update={"statement": "Altered observation after typed draft A."}
        )
        return output.model_copy(update={"observations": (observation,)})
    if surface == "domain_semantic":
        claim = output.proposed_claims[0].model_copy(update={"grain": "mutated-domain-semantic"})
        return output.model_copy(update={"proposed_claims": (claim, *output.proposed_claims[1:])})
    if surface == "claim":
        claim = output.proposed_claims[0].model_copy(
            update={"claim_type": ClaimType.RECOMMENDATION}
        )
        return output.model_copy(update={"proposed_claims": (claim, *output.proposed_claims[1:])})
    if surface == "gap":
        gap = EvidenceGap(
            gap_id=uuid4(),
            tenant_key=case.seed.tenant_key,
            task_id=case.seed.task_id,
            subquestion_id=case.seed.subquestion_id,
            description="Injected gap after typed Red Team draft A.",
            caused_by="MODEL_NO_USABLE_OUTPUT",
        )
        return output.model_copy(update={"missing_evidence": (gap,)})
    raise AssertionError(surface)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", _MODES)
@pytest.mark.parametrize("work_kind", _WORK_KINDS)
async def test_exact_projection_commits_for_each_work_kind_and_path(
    database_url: str,
    work_kind: str,
    mode: str,
) -> None:
    case = await _new_case(database_url, work_kind)
    try:
        claim = await _claim(case)
        draft, output = await _exact_projection(case, claim.worker_run_id, work_kind)
        await _insert_model_binding(
            case,
            claim.worker_run_id,
            work_kind,
            draft,
            include_typed=True,
        )
        await _assert_reservation(
            case,
            claim.worker_run_id,
            status="settled",
            actual_cost_usd=Decimal("0.01"),
        )
        await _write(case, mode, claim, output)
        async with case.engine.connect() as connection:
            assert (
                await connection.scalar(
                    text(
                        "SELECT count(*) FROM worker_output_commits "
                        "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                        "AND worker_run_id = :worker_run_id"
                    ),
                    {
                        "tenant_key": case.seed.tenant_key,
                        "task_id": case.seed.task_id,
                        "worker_run_id": claim.worker_run_id,
                    },
                )
                == 1
            )
    finally:
        await case.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", _MODES)
@pytest.mark.parametrize("work_kind", _WORK_KINDS)
async def test_typed_draft_a_to_mutated_output_b_rejects_atomically(
    database_url: str,
    work_kind: str,
    mode: str,
) -> None:
    case = await _new_case(database_url, work_kind)
    model_run_id: UUID | None = None
    try:
        claim = await _claim(case)
        draft, output = await _exact_projection(case, claim.worker_run_id, work_kind)
        model_run_id = await _insert_model_binding(
            case,
            claim.worker_run_id,
            work_kind,
            draft,
            include_typed=True,
        )
        await _assert_reservation(
            case,
            claim.worker_run_id,
            status="settled",
            actual_cost_usd=Decimal("0.01"),
        )
        altered = _mutated_output(case, work_kind, output)
        with pytest.raises(LedgerBindingError) as rejected:
            await _write(
                case,
                mode,
                claim,
                altered,
                terminalize_standalone=mode == "standalone",
            )
        assert rejected.value.safe_error_code == "LEDGER_BINDING_INVALID"
        assert rejected.value.detail == "WorkerOutput does not match exact typed projection"
        await _assert_zero_ledger_rows(
            case,
            claim.worker_run_id,
            altered,
            model_run_id,
        )
    finally:
        await case.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("work_kind", _WORK_KINDS)
async def test_succeeded_model_run_without_typed_row_rejects_atomically(
    database_url: str,
    work_kind: str,
) -> None:
    case = await _new_case(database_url, work_kind)
    try:
        claim = await _claim(case)
        draft, output = await _exact_projection(case, claim.worker_run_id, work_kind)
        # A canonical Root-B ModelRun cannot be committed without its stable
        # typed row; do not fake an old unbound ModelRun to get past this guard.
        with pytest.raises(
            DBAPIError,
            match="succeeded Worker ModelRun requires atomic typed output",
        ):
            await _insert_model_binding(
                case,
                claim.worker_run_id,
                work_kind,
                draft,
                include_typed=False,
            )
        # Root-B holds the worst-case reservation if typed persistence rolls
        # back; this is a fail-closed replay boundary, not a successful run.
        await _assert_reservation(
            case,
            claim.worker_run_id,
            status="reserved",
            actual_cost_usd=None,
        )
        await _assert_no_typed_model_facts(case, claim.worker_run_id)
        await _assert_zero_ledger_rows(
            case,
            claim.worker_run_id,
            output,
            None,
        )
    finally:
        await case.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", _MODES)
@pytest.mark.parametrize("work_kind", _ORDINARY_KINDS)
async def test_ordinary_worker_no_model_gap_remains_legal(
    database_url: str,
    work_kind: str,
    mode: str,
) -> None:
    case = await _new_case(database_url, work_kind, with_material=False)
    try:
        claim = await _claim(case)
        context = WorkerRunContext(
            tenant_key=case.seed.tenant_key,
            worker_run_id=claim.worker_run_id,
            execution_spec_hash=case.spec_hash,
            **case.spec.context_seed.model_dump(mode="python"),
        )
        output = WorkerOutputProjector.for_work_kind(work_kind).gap_output(
            worker_input=case.spec.worker_input,
            context=context,
            caused_by="NO_DATA",
            description="No exact Evidence Bundle material is available.",
        )
        await _write(case, mode, claim, output)
    finally:
        await case.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", _MODES)
@pytest.mark.parametrize("work_kind", _ORDINARY_KINDS)
async def test_ordinary_worker_failed_model_gap_remains_legal(
    database_url: str,
    work_kind: str,
    mode: str,
) -> None:
    case = await _new_case(database_url, work_kind)
    try:
        claim = await _claim(case)
        await _insert_failed_model_run(case, claim.worker_run_id, work_kind)
        await _assert_reservation(
            case,
            claim.worker_run_id,
            status="settled",
            actual_cost_usd=Decimal("0"),
        )
        context = WorkerRunContext(
            tenant_key=case.seed.tenant_key,
            worker_run_id=claim.worker_run_id,
            execution_spec_hash=case.spec_hash,
            **case.spec.context_seed.model_dump(mode="python"),
        )
        output = WorkerOutputProjector.for_work_kind(work_kind).gap_output(
            worker_input=case.spec.worker_input,
            context=context,
            caused_by="MODEL_PROVIDER_FAILED",
            description="The structured model provider was unavailable.",
        )
        await _write(case, mode, claim, output)
    finally:
        await case.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", _MODES)
async def test_red_team_nonempty_targets_reject_provider_failure_gap(
    database_url: str,
    mode: str,
) -> None:
    case = await _new_case(database_url, "red_team")
    try:
        claim = await _claim(case)
        await _insert_failed_model_run(case, claim.worker_run_id, "red_team")
        await _assert_reservation(
            case,
            claim.worker_run_id,
            status="settled",
            actual_cost_usd=Decimal("0"),
        )
        context = WorkerRunContext(
            tenant_key=case.seed.tenant_key,
            worker_run_id=claim.worker_run_id,
            execution_spec_hash=case.spec_hash,
            **case.spec.context_seed.model_dump(mode="python"),
        )
        with pytest.raises(
            ValueError,
            match="WORKER_DRAFT_INVALID",
        ):
            WorkerOutputProjector.for_work_kind("red_team").gap_output(
                worker_input=case.spec.worker_input,
                context=context,
                caused_by="MODEL_PROVIDER_FAILED",
                description="The structured model provider was unavailable.",
            )
        rejected_gap = EvidenceGap(
            gap_id=uuid4(),
            tenant_key=case.seed.tenant_key,
            task_id=case.seed.task_id,
            subquestion_id=case.seed.subquestion_id,
            description="Direct provider-failure gap must not terminalize Red Team.",
            caused_by="MODEL_PROVIDER_FAILED",
        )
        output = WorkerOutput(
            worker_run_id=claim.worker_run_id,
            task_id=case.seed.task_id,
            subquestion_id=case.seed.subquestion_id,
            observations=(),
            metric_requests=(),
            proposed_claims=(),
            missing_evidence=(rejected_gap,),
            contradictions=(),
            counterevidence_reviews=(),
            stop_reason="no_data",
        )
        with pytest.raises(LedgerBindingError) as rejected:
            await _write(
                case,
                mode,
                claim,
                output,
                terminalize_standalone=mode == "standalone",
            )
        assert rejected.value.safe_error_code == "LEDGER_BINDING_INVALID"
        assert (
            rejected.value.detail == "Red Team with high-impact targets cannot succeed with a gap"
        )
        await _assert_zero_ledger_rows(
            case,
            claim.worker_run_id,
            output,
            None,
        )
    finally:
        await case.engine.dispose()
