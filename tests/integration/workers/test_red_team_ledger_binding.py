"""Real-PostgreSQL binding for RedTeam typed output and Ledger attestation."""

from __future__ import annotations

import json
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.audit.service import AuditService
from app.db.session import create_session_factory
from app.evidence.contracts import (
    ClaimRecord,
    CounterevidenceCategory,
    CounterevidenceRecord,
    EvidenceGap,
)
from app.evidence.ledger import (
    LedgerBindingError,
    LedgerWriteError,
    LedgerWriteStatus,
    PostgresEvidenceLedger,
    WorkerOutputLedgerEntry,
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
from app.research.contracts import (
    ConnectorKind,
    MarketScope,
    PlannedSubquestion,
    ResearchContract,
    StopCondition,
    TimeRange,
)
from app.tasks.work_items import (
    PreparedWorkItemResult,
    WorkItemRepository,
    WorkItemRunner,
    WorkItemRunOutcome,
)
from app.workers.channel_radar import ChannelRadarDraft
from app.workers.contracts import (
    CounterreviewAttestation,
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
from tests.integration.db.test_m1a_evidence_integrity_schema import (
    SeededEvidence,
    _database_at,
)
from tests.integration.db.test_m1a_worker_execution_integrity_schema import (
    _insert_bundle_member,
    _insert_r6_worker_model_policy,
    _seed_bundle,
)
from tests.integration.workers.test_worker_runtime_atomic_finalize import (
    LEASE_OWNER,
    _assert_failed_atomic,
    _evidence_output,
    _insert_model_run,
    _new_case,
)


@pytest.fixture(scope="module")
def database_url() -> Any:
    with _database_at("0018_m1a_worker_execution") as (url, _config):
        yield url


def _counterevidence_reference(target_claim_id: UUID) -> str:
    return json.dumps(
        {
            "case_id": f"red-team-{target_claim_id}",
            "finding_code": "causal_overreach",
            "disposition": "contested",
            "reason_code": "COUNTER_SEARCH_CAUSAL_OVERREACH",
            "epistemic_limitation": "The exact evidence does not establish causality.",
            "required_fields": {"support_count": "1"},
        },
        sort_keys=True,
    )


def _red_team_draft_payload(
    chunk_id: UUID,
    target_claim_ids: tuple[UUID, ...],
) -> dict[str, Any]:
    return {
        "review_mode": "counter_search",
        "counter_search_completed": True,
        "categories_checked": [category.value for category in CounterevidenceCategory],
        "observations": [
            {"chunk_id": str(chunk_id), "statement": "Exact counter-search evidence."}
        ],
        "proposed_claims": [],
        "missing_evidence": [],
        "counterevidence_reviews": [
            {
                "target_claim_id": str(target_claim_id),
                "category": "causal_leap",
                "description": "The high-impact inference has causal overreach.",
                "severity": "high",
                "evidence_reference": _counterevidence_reference(target_claim_id),
                "evidence_chunk_ids": [str(chunk_id)],
            }
            for target_claim_id in target_claim_ids
        ],
    }


async def _seed_approved_budget(
    engine: AsyncEngine,
    seed: SeededEvidence,
) -> None:
    contract_id = uuid4()
    async with engine.begin() as connection:
        existing_contract = (
            await connection.execute(
                text(
                    "SELECT contract_id, current_revision FROM research_contracts "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                ),
                {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
            )
        ).one_or_none()
        if existing_contract is not None:
            contract_id = existing_contract.contract_id
            current_revision = int(existing_contract.current_revision)
        else:
            current_revision = 1
            approver_id = await connection.scalar(
                text(
                    "SELECT session.user_id FROM research_tasks AS task "
                    "JOIN sessions AS session ON session.tenant_key = task.tenant_key "
                    "AND session.session_id = task.session_id "
                    "WHERE task.tenant_key = :tenant_key AND task.task_id = :task_id"
                ),
                {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
            )
            assert isinstance(approver_id, UUID)
            contract = ResearchContract.create(
                contract_id=contract_id,
                task_id=seed.task_id,
                revision=1,
                objective="Create one exact upstream Claim for Root C binding tests.",
                decision_context="Approved isolated Root C fixture.",
                markets=(
                    MarketScope(
                        country="US",
                        locale="en-US",
                        currency="USD",
                        timezone="UTC",
                    ),
                ),
                time_range=TimeRange(
                    start_at=datetime(2026, 1, 1, tzinfo=UTC),
                    end_at=datetime(2026, 2, 1, tzinfo=UTC),
                ),
                subquestions=(
                    PlannedSubquestion(
                        subquestion_id=seed.subquestion_id,
                        question="What exact upstream fact is supported?",
                    ),
                ),
                included_sources={ConnectorKind.WEB_PAGE},
                excluded_sources=set(),
                estimated_minutes_low=1,
                estimated_minutes_high=5,
                max_cost_usd=Decimal("10"),
                max_wall_minutes=10,
                source_budget=10,
                max_expansion_rounds=1,
                stop_conditions={StopCondition.EVIDENCE_SUFFICIENT},
                access_limitations=(),
                approver_user_ids={approver_id},
                approval_expires_at=datetime(2030, 1, 1, tzinfo=UTC),
            )
            await connection.execute(
                text(
                    "INSERT INTO research_contracts "
                    "(tenant_key, task_id, contract_id, current_revision) VALUES "
                    "(:tenant_key, :task_id, :contract_id, 1)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "contract_id": contract_id,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO research_contract_revisions "
                    "(tenant_key, task_id, contract_id, revision, contract_hash, "
                    "contract_payload) VALUES "
                    "(:tenant_key, :task_id, :contract_id, 1, :contract_hash, "
                    "CAST(:contract_payload AS jsonb))"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "contract_id": contract_id,
                    "contract_hash": contract.contract_hash,
                    "contract_payload": json.dumps(contract.model_dump(mode="json")),
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO research_contract_approvals "
                    "(tenant_key, task_id, approval_id, contract_id, revision, "
                    "approver_user_id, action_token_hash) VALUES "
                    "(:tenant_key, :task_id, :approval_id, :contract_id, 1, "
                    ":approver_id, :token_hash)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "approval_id": uuid4(),
                    "contract_id": contract_id,
                    "approver_id": approver_id,
                    "token_hash": uuid4().hex.ljust(64, "0"),
                },
            )
        existing_budget = (
            await connection.execute(
                text(
                    "SELECT 1 FROM research_budgets "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                ),
                {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
            )
        ).scalar()
        if existing_budget is not None:
            return
        await connection.execute(
            text(
                "INSERT INTO research_budgets "
                "(tenant_key, task_id, contract_id, contract_revision, "
                "max_cost_usd, reserved_cost_usd, spent_cost_usd, source_limit, "
                "reserved_source_slots, consumed_source_slots) VALUES "
                "(:tenant_key, :task_id, :contract_id, :contract_revision, "
                "10, 0, 0, 10, 0, 0)"
            ),
            {
                "tenant_key": seed.tenant_key,
                "task_id": seed.task_id,
                "contract_id": contract_id,
                "contract_revision": current_revision,
            },
        )


async def _reserve_exact_worker_model(
    engine: AsyncEngine,
    *,
    seed: SeededEvidence,
    worker_run_id: UUID,
    spec: WorkerExecutionSpec,
    input_hash: str,
) -> UUID:
    request = ModelRequest(
        request_id=worker_run_id,
        tenant_key=seed.tenant_key,
        task_id=seed.task_id,
        model_name="m1a-worker-structured",
        prompt_template_version=(
            f"m1a-{spec.work_kind.replace('_', '-')}-prompt-v1"
        ),
        output_schema_version=(
            f"m1a-{spec.work_kind.replace('_', '-')}-draft-v1"
        ),
        input_hash=input_hash,
        prompt=SecretStr("exact Root C model prompt"),
        input_source_ids=spec.worker_input.allowed_source_ids,
        credential_id=None,
        budget=spec.worker_input.model_budget,
    )
    return await PostgresWorkerModelBudgetAuthority(
        create_session_factory(engine),
        tenant_key=seed.tenant_key,
    ).reserve_worker_model(request, execution_spec_hash=canonical_worker_execution_spec_hash(spec))


@dataclass
class _RedTeamCase:
    engine: AsyncEngine
    seed: SeededEvidence
    repository: WorkItemRepository
    runner: WorkItemRunner
    ledger: PostgresEvidenceLedger
    work_item_id: UUID
    spec: WorkerExecutionSpec
    spec_hash: str
    now: datetime


async def _seed_verified_prior_claim(
    database_url: str,
    engine: AsyncEngine,
    seed: SeededEvidence,
) -> SeededEvidence:
    policy_id, policy_hash = await _insert_r6_worker_model_policy(
        database_url,
        tenant_key=seed.tenant_key,
        work_kind="channel_radar",
    )
    work_item_id = uuid4()
    spec = WorkerExecutionSpec(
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
            objective="Produce the exact upstream Claim.",
            allowed_source_ids=(seed.source_id,),
            source_budget=1,
            model_budget=ModelBudget(
                max_input_tokens=1_000,
                max_output_tokens=500,
                max_cost_usd=Decimal("1.00"),
                max_wall_seconds=60,
            ),
            required_output_claim_types=("fact",),
        ),
        context_seed=WorkerExecutionContextSeed(
            market_country="US",
            market_locale="en-US",
            market_currency="USD",
            market_timezone="UTC",
            time_start=datetime.now(UTC) - timedelta(days=30),
            time_end=datetime.now(UTC),
            allowed_connectors=("web",),
            evidence_bundle_version=1,
            deadline=None,
        ),
    )
    spec_hash = canonical_worker_execution_spec_hash(spec)
    session_factory = create_session_factory(engine)
    repository = WorkItemRepository(
        session_factory,
        AuditService(session_factory),
    )
    async with session_factory() as session, session.begin():
        database_now = await session.scalar(text("SELECT statement_timestamp()"))
        assert isinstance(database_now, datetime)
        task = await repository._lock_task(session, seed.tenant_key, seed.task_id)
        await repository.create_once_in_session(
            session,
            task=task,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            work_item_key=f"root-c-upstream-{work_item_id}",
            work_kind="channel_radar",
            payload_hash=spec_hash,
            max_attempts=2,
            now=database_now,
            dispatch=True,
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
                "'m1a-worker-execution-spec-v1', 'channel_radar', "
                ":subquestion_id, :policy_id, :policy_hash, 1, "
                ":spec_payload_json, :spec_hash)"
            ),
            {
                "tenant_key": seed.tenant_key,
                "task_id": seed.task_id,
                "work_item_id": work_item_id,
                "subquestion_id": seed.subquestion_id,
                "policy_id": policy_id,
                "policy_hash": policy_hash,
                "spec_payload_json": canonical_worker_execution_spec_json(spec),
                "spec_hash": spec_hash,
            },
        )

    claim = await repository.claim(
        work_item_id=work_item_id,
        worker_id="upstream-host:delivery",
        now=database_now,
        lease_duration=timedelta(minutes=5),
    )
    assert claim.worker_run_id is not None
    assert claim.lease_generation is not None
    worker_run_id = claim.worker_run_id

    async with engine.connect() as connection:
        material_row = (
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
                    "tenant_key": seed.tenant_key,
                    "source_id": seed.source_id,
                    "revision_id": seed.source_revision_id,
                    "chunk_id": seed.chunk_id,
                },
            )
        ).one()
    material = WorkerEvidenceMaterial(
        source_id=seed.source_id,
        root_source_id=material_row.root_source_id or seed.source_id,
        source_revision_id=seed.source_revision_id,
        chunk_id=seed.chunk_id,
        resource_id=material_row.resource_id,
        source_locator=material_row.source_locator,
        content_text=material_row.content_text,
        event_time=material_row.event_time,
        captured_at=material_row.captured_at,
    )
    draft = ChannelRadarDraft.model_validate(
        {
            "channel_signal_kind": "rhythm",
            "observations": [
                {
                    "chunk_id": str(seed.chunk_id),
                    "statement": "Exact upstream observation.",
                }
            ],
            "proposed_claims": [
                {
                    "claim_type": "fact",
                    "statement": "Verified exact upstream Claim.",
                    "confidence_level": "low",
                    "evidence_chunk_ids": [str(seed.chunk_id)],
                    "referenced_prior_claim_ids": [],
                    "worker_note": "Exact upstream fixture.",
                    "semantics": {"kind": "rhythm", "window": "2026-Q1"},
                }
            ],
        }
    )
    context = WorkerRunContext(
        tenant_key=seed.tenant_key,
        worker_run_id=worker_run_id,
        execution_spec_hash=spec_hash,
        **spec.context_seed.model_dump(mode="python"),
    )
    output = WorkerOutputProjector.for_work_kind("channel_radar").project(
        worker_input=spec.worker_input,
        context=context,
        materials=(material,),
        prior_claims=(),
        draft=draft,
    )
    typed = canonical_typed_model_output(
        draft,
        schema_version="m1a-channel-radar-draft-v1",
    )
    input_hash = "8" * 64
    reservation_id = await _reserve_exact_worker_model(
        engine,
        seed=seed,
        worker_run_id=worker_run_id,
        spec=spec,
        input_hash=input_hash,
    )
    model_run_id = uuid4()
    async with session_factory() as session, session.begin():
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
                "'m1a-channel-radar-prompt-v1', ARRAY[:source_id]::uuid[], "
                ":input_hash, :output_hash, 1, 1, 1, 0.01, true, "
                "statement_timestamp(), statement_timestamp())"
            ),
            {
                "tenant_key": seed.tenant_key,
                "model_run_id": model_run_id,
                "worker_run_id": worker_run_id,
                "task_id": seed.task_id,
                "work_item_id": work_item_id,
                "spec_hash": spec_hash,
                "reservation_id": reservation_id,
                "source_id": seed.source_id,
                "input_hash": input_hash,
                "output_hash": typed.output_hash,
            },
        )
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
                "'ChannelRadarDraft', 'm1a-channel-radar-draft-v1', "
                "CAST(:payload AS jsonb), :output_hash) RETURNING typed_output_id"
            ),
            {
                "tenant_key": seed.tenant_key,
                "task_id": seed.task_id,
                "work_item_id": work_item_id,
                "worker_run_id": worker_run_id,
                "model_run_id": model_run_id,
                "input_hash": input_hash,
                "prompt_hash": "7" * 64,
                "spec_hash": spec_hash,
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
                "tenant_key": seed.tenant_key,
                "task_id": seed.task_id,
                "worker_run_id": worker_run_id,
                "typed_output_id": typed_output_id,
                "work_item_id": work_item_id,
                "spec_hash": spec_hash,
            },
        )
        await settle_worker_model_reservation_in_session(
            session,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            reservation_id=reservation_id,
            actual_cost_usd=Decimal("0.01"),
        )

    ledger = PostgresEvidenceLedger(session_factory)
    entry = WorkerOutputLedgerEntry(
        tenant_key=seed.tenant_key,
        task_id=seed.task_id,
        worker_run_id=worker_run_id,
        evidence_bundle_version=1,
        output=output,
        allowed_source_ids=frozenset({seed.source_id}),
    )
    prepared = ledger.prepare_runtime_write(
        entry,
        work_item_id=work_item_id,
        attempt=claim.attempt,
        lease_owner="upstream-host:delivery",
        worker_name="channel_radar",
        lease_generation=claim.lease_generation,
    )
    await repository.succeed(
        claim,
        worker_id="upstream-host:delivery",
        result_hash=prepared.payload_hash,
        now=database_now,
        persist_output=prepared.persist,
        expected_result_hash=prepared.payload_hash,
    )
    async with engine.connect() as connection:
        claim_id = await connection.scalar(
            text(
                "SELECT claim_id FROM claims WHERE tenant_key = :tenant_key "
                "AND task_id = :task_id AND model_run_id = :model_run_id"
            ),
            {
                "tenant_key": seed.tenant_key,
                "task_id": seed.task_id,
                "model_run_id": model_run_id,
            },
        )
    assert isinstance(claim_id, UUID)
    return replace(
        seed,
        worker_run_id=worker_run_id,
        model_run_id=model_run_id,
        claim_id=claim_id,
    )


async def _new_red_team_case(database_url: str) -> _RedTeamCase:
    # Import at fixture execution time because the projection matrix reuses the
    # Red Team budget/reference helpers from this module during collection.
    from tests.integration.workers.test_worker_output_projection_matrix import (
        _new_case as _new_projection_case,
    )

    projection_case = await _new_projection_case(database_url, "red_team")
    target_claim_ids = projection_case.spec.context_seed.high_impact_claim_ids
    assert target_claim_ids
    return _RedTeamCase(
        engine=projection_case.engine,
        seed=replace(projection_case.seed, claim_id=target_claim_ids[0]),
        repository=projection_case.repository,
        runner=WorkItemRunner(
            projection_case.repository,
            lease_duration=timedelta(minutes=5),
            clock=lambda: projection_case.now,
        ),
        ledger=projection_case.ledger,
        work_item_id=projection_case.work_item_id,
        spec=projection_case.spec,
        spec_hash=projection_case.spec_hash,
        now=projection_case.now,
    )


async def _new_red_team_case_without_dependency(database_url: str) -> _RedTeamCase:
    seed = await _seed_bundle(database_url)
    engine = create_async_engine(database_url)
    await _seed_approved_budget(engine, seed)
    async with engine.begin() as connection:
        await _insert_bundle_member(connection, seed)
    seed = await _seed_verified_prior_claim(database_url, engine, seed)
    factory = create_session_factory(engine)
    repository = WorkItemRepository(factory, AuditService(factory))
    work_item_id = uuid4()
    policy_id, policy_hash = await _insert_r6_worker_model_policy(
        database_url,
        tenant_key=seed.tenant_key,
        work_kind="red_team",
    )
    now = datetime.now(UTC)
    spec = WorkerExecutionSpec(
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
            objective="Counter-search every exact high-impact inference.",
            allowed_source_ids=(seed.source_id,),
            source_budget=1,
            model_budget=ModelBudget(
                max_input_tokens=1_000,
                max_output_tokens=500,
                max_cost_usd=Decimal("1.00"),
                max_wall_seconds=60,
            ),
            required_output_claim_types=(),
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
            prior_claim_ids=(seed.claim_id,),
            high_impact_claim_ids=(seed.claim_id,),
        ),
    )
    spec_hash = canonical_worker_execution_spec_hash(spec)
    async with engine.begin() as connection:
        database_now = await connection.scalar(text("SELECT statement_timestamp()"))
    assert isinstance(database_now, datetime)
    await repository.create_once(
        tenant_key=seed.tenant_key,
        task_id=seed.task_id,
        work_item_key=f"red-team-attestation-{work_item_id}",
        work_kind="red_team",
        payload_hash=spec_hash,
        max_attempts=2,
        now=database_now,
        dispatch=True,
        work_item_id=work_item_id,
    )
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO research_worker_execution_specs "
                "(tenant_key, task_id, work_item_id, schema_version, work_kind, "
                "approved_subquestion_id, worker_model_policy_id, "
                "worker_model_policy_hash, evidence_bundle_version, "
                "spec_payload_json, spec_hash) VALUES "
                "(:tenant_key, :task_id, :work_item_id, "
                "'m1a-worker-execution-spec-v1', 'red_team', :subquestion_id, "
                ":policy_id, :policy_hash, 1, :spec_payload_json, :spec_hash)"
            ),
            {
                "tenant_key": seed.tenant_key,
                "task_id": seed.task_id,
                "work_item_id": work_item_id,
                "subquestion_id": seed.subquestion_id,
                "policy_id": policy_id,
                "policy_hash": policy_hash,
                "spec_payload_json": canonical_worker_execution_spec_json(spec),
                "spec_hash": spec_hash,
            },
        )
    return _RedTeamCase(
        engine=engine,
        seed=seed,
        repository=repository,
        runner=WorkItemRunner(
            repository,
            lease_duration=timedelta(minutes=5),
            clock=lambda: database_now,
        ),
        ledger=PostgresEvidenceLedger(factory),
        work_item_id=work_item_id,
        spec=spec,
        spec_hash=spec_hash,
        now=database_now,
    )


async def _insert_typed_red_team_output(
    case: _RedTeamCase,
    *,
    worker_run_id: UUID,
    target_claim_ids: tuple[UUID, ...],
) -> RedTeamDraft:
    draft = RedTeamDraft.model_validate(
        _red_team_draft_payload(case.seed.chunk_id, target_claim_ids)
    )
    typed = canonical_typed_model_output(
        draft,
        schema_version="m1a-red-team-draft-v1",
    )
    input_hash = "8" * 64
    reservation_id = await _reserve_exact_worker_model(
        case.engine,
        seed=case.seed,
        worker_run_id=worker_run_id,
        spec=case.spec,
        input_hash=input_hash,
    )
    model_run_id = uuid4()
    session_factory = create_session_factory(case.engine)
    async with session_factory() as session, session.begin():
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
                "'m1a-red-team-prompt-v1', ARRAY[:source_id]::uuid[], "
                ":input_hash, :output_hash, 1, 1, 1, 0.01, true, "
                "statement_timestamp(), statement_timestamp())"
            ),
            {
                "tenant_key": case.seed.tenant_key,
                "model_run_id": model_run_id,
                "worker_run_id": worker_run_id,
                "task_id": case.seed.task_id,
                "work_item_id": case.work_item_id,
                "spec_hash": case.spec_hash,
                "reservation_id": reservation_id,
                "source_id": case.seed.source_id,
                "input_hash": input_hash,
                "output_hash": typed.output_hash,
            },
        )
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
                ":execution_spec_hash, "
                "'m1a-red-team-prompt-v1', 'RedTeamDraft', "
                "'m1a-red-team-draft-v1', CAST(:output_payload AS jsonb), "
                ":output_hash) RETURNING typed_output_id"
            ),
            {
                "tenant_key": case.seed.tenant_key,
                "task_id": case.seed.task_id,
                "work_item_id": case.work_item_id,
                "worker_run_id": worker_run_id,
                "model_run_id": model_run_id,
                "input_hash": input_hash,
                "prompt_hash": "7" * 64,
                "execution_spec_hash": case.spec_hash,
                "output_payload": json.dumps(typed.output_payload, sort_keys=True),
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
                ":work_item_id, :execution_spec_hash)"
            ),
            {
                "tenant_key": case.seed.tenant_key,
                "task_id": case.seed.task_id,
                "worker_run_id": worker_run_id,
                "typed_output_id": typed_output_id,
                "work_item_id": case.work_item_id,
                "execution_spec_hash": case.spec_hash,
            },
        )
        await settle_worker_model_reservation_in_session(
            session,
            tenant_key=case.seed.tenant_key,
            task_id=case.seed.task_id,
            reservation_id=reservation_id,
            actual_cost_usd=Decimal("0.01"),
        )
    return draft


async def _insert_failed_red_team_model(
    case: _RedTeamCase,
    *,
    worker_run_id: UUID,
) -> None:
    input_hash = "6" * 64
    reservation_id = await _reserve_exact_worker_model(
        case.engine,
        seed=case.seed,
        worker_run_id=worker_run_id,
        spec=case.spec,
        input_hash=input_hash,
    )
    session_factory = create_session_factory(case.engine)
    async with session_factory() as session, session.begin():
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
                "'m1a-red-team-prompt-v1', ARRAY[:source_id]::uuid[], "
                ":input_hash, NULL, 1, 1, 0, 0, false, "
                "'MODEL_PROVIDER_FAILED', statement_timestamp(), "
                "statement_timestamp())"
            ),
            {
                "tenant_key": case.seed.tenant_key,
                "model_run_id": uuid4(),
                "worker_run_id": worker_run_id,
                "task_id": case.seed.task_id,
                "work_item_id": case.work_item_id,
                "spec_hash": case.spec_hash,
                "reservation_id": reservation_id,
                "source_id": case.seed.source_id,
                "input_hash": input_hash,
            },
        )
        await settle_worker_model_reservation_in_session(
            session,
            tenant_key=case.seed.tenant_key,
            task_id=case.seed.task_id,
            reservation_id=reservation_id,
            actual_cost_usd=Decimal("0"),
        )


async def _red_team_output(
    case: _RedTeamCase,
    *,
    worker_run_id: UUID,
    target_claim_ids: tuple[UUID, ...],
    context_target_claim_ids: tuple[UUID, ...] | None = None,
) -> WorkerOutput:
    async with case.engine.connect() as connection:
        coordinates = (
            await connection.execute(
                text(
                    "SELECT source.root_source_id, source.resource_id, "
                    "source.source_locator, revision.event_time, "
                    "revision.captured_at, chunk.content_text FROM sources AS source "
                    "JOIN source_revisions AS revision "
                    "ON revision.tenant_key = source.tenant_key "
                    "AND revision.source_id = source.source_id "
                    "JOIN chunks AS chunk "
                    "ON chunk.tenant_key = revision.tenant_key "
                    "AND chunk.source_revision_id = revision.source_revision_id "
                    "WHERE source.tenant_key = :tenant_key "
                    "AND source.source_id = :source_id "
                    "AND revision.source_revision_id = :source_revision_id "
                    "AND chunk.chunk_id = :chunk_id"
                ),
                {
                    "tenant_key": case.seed.tenant_key,
                    "source_id": case.seed.source_id,
                    "source_revision_id": case.seed.source_revision_id,
                    "chunk_id": case.seed.chunk_id,
                },
            )
        ).one()
        claim_rows = (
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
                    "claim_ids": list(target_claim_ids),
                },
            )
        ).mappings().all()
    material = WorkerEvidenceMaterial(
        source_id=case.seed.source_id,
        root_source_id=coordinates.root_source_id or case.seed.source_id,
        source_revision_id=case.seed.source_revision_id,
        chunk_id=case.seed.chunk_id,
        resource_id=coordinates.resource_id,
        source_locator=coordinates.source_locator,
        content_text=coordinates.content_text,
        event_time=coordinates.event_time,
        captured_at=coordinates.captured_at,
    )
    claims_by_id = {
        UUID(str(row["claim_id"])): ClaimRecord.model_validate(row)
        for row in claim_rows
    }
    prior_claims = tuple(claims_by_id[claim_id] for claim_id in target_claim_ids)
    draft = RedTeamDraft.model_validate(
        _red_team_draft_payload(case.seed.chunk_id, target_claim_ids)
    )
    context_seed = case.spec.context_seed
    if context_target_claim_ids is not None:
        context_seed = context_seed.model_copy(
            update={
                "prior_claim_ids": context_target_claim_ids,
                "high_impact_claim_ids": context_target_claim_ids,
            }
        )
    context = WorkerRunContext(
        tenant_key=case.seed.tenant_key,
        worker_run_id=worker_run_id,
        execution_spec_hash=case.spec_hash,
        **context_seed.model_dump(mode="python"),
    )
    return WorkerOutputProjector.for_work_kind("red_team").project(
        worker_input=case.spec.worker_input,
        context=context,
        materials=(material,),
        prior_claims=prior_claims,
        draft=draft,
    )


def _prepare_red_team_result(
    case: _RedTeamCase,
    claim: Any,
    output: WorkerOutput,
) -> tuple[PreparedWorkItemResult, WorkerOutputLedgerEntry]:
    assert claim.worker_run_id == output.worker_run_id
    assert claim.lease_generation is not None
    entry = WorkerOutputLedgerEntry(
        tenant_key=case.seed.tenant_key,
        task_id=case.seed.task_id,
        worker_run_id=claim.worker_run_id,
        evidence_bundle_version=1,
        output=output,
        allowed_source_ids=frozenset({case.seed.source_id}),
    )
    prepared = case.ledger.prepare_runtime_write(
        entry,
        work_item_id=claim.work_item_id,
        attempt=claim.attempt,
        lease_owner=LEASE_OWNER,
        worker_name="red_team",
        lease_generation=claim.lease_generation,
    )
    return (
        PreparedWorkItemResult(
            value=prepared.canonical_result,
            persist_output=prepared.persist,
            expected_result_hash=prepared.payload_hash,
        ),
        entry,
    )


@pytest.mark.asyncio
async def test_red_team_attestation_is_atomic_and_standalone_replay_verified(
    database_url: str,
) -> None:
    case = await _new_red_team_case(database_url)
    target_claim_ids = case.spec.context_seed.high_impact_claim_ids
    captured: dict[str, Any] = {}
    try:
        async def execute(claim: Any) -> PreparedWorkItemResult:
            assert claim.worker_run_id is not None
            await _insert_typed_red_team_output(
                case,
                worker_run_id=claim.worker_run_id,
                target_claim_ids=target_claim_ids,
            )
            output = await _red_team_output(
                case,
                worker_run_id=claim.worker_run_id,
                target_claim_ids=target_claim_ids,
            )
            prepared, entry = _prepare_red_team_result(case, claim, output)
            captured.update(entry=entry, worker_run_id=claim.worker_run_id)
            return prepared

        result = await case.runner.run(
            work_item_id=case.work_item_id,
            worker_id=LEASE_OWNER,
            now=case.now,
            execute=execute,
        )
        assert result.outcome is WorkItemRunOutcome.EXECUTED
        async with case.engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT manifest.membership_payload, "
                        "(SELECT count(*) FROM counterevidence_reviews AS review "
                        "WHERE review.tenant_key = commit.tenant_key "
                        "AND review.task_id = commit.task_id "
                        "AND review.worker_run_id = commit.worker_run_id) AS reviews, "
                        "(SELECT count(*) FROM worker_counterreview_attestations AS a "
                        "WHERE a.tenant_key = commit.tenant_key "
                        "AND a.task_id = commit.task_id "
                        "AND a.worker_run_id = commit.worker_run_id) AS attestations "
                        "FROM worker_output_commits AS commit "
                        "JOIN worker_output_commit_manifests_v2 AS manifest "
                        "ON manifest.tenant_key = commit.tenant_key "
                        "AND manifest.task_id = commit.task_id "
                        "AND manifest.worker_run_id = commit.worker_run_id "
                        "WHERE commit.tenant_key = :tenant_key "
                        "AND commit.task_id = :task_id "
                        "AND commit.worker_run_id = :worker_run_id"
                    ),
                    {
                        "tenant_key": case.seed.tenant_key,
                        "task_id": case.seed.task_id,
                        "worker_run_id": captured["worker_run_id"],
                    },
                )
            ).one()
        assert row.reviews == len(target_claim_ids)
        assert row.attestations == 1
        assert len(row.membership_payload["counterevidence_review_ids"]) == len(
            target_claim_ids
        )
        assert len(row.membership_payload["counterreview_attestation_ids"]) == 1

        replay = await case.ledger.write_worker_output(captured["entry"])
        assert replay.status is LedgerWriteStatus.IDEMPOTENT_ALREADY_EXISTS
        assert len(replay.counterreview_attestation_ids) == 1
    finally:
        await case.engine.dispose()


@pytest.mark.asyncio
async def test_red_team_ledger_rejects_missing_opportunity_dependency_atomically(
    database_url: str,
) -> None:
    case = await _new_red_team_case_without_dependency(database_url)
    target_claim_ids = case.spec.context_seed.high_impact_claim_ids
    captured: dict[str, UUID] = {}
    try:
        async def execute(claim: Any) -> PreparedWorkItemResult:
            assert claim.worker_run_id is not None
            await _insert_typed_red_team_output(
                case,
                worker_run_id=claim.worker_run_id,
                target_claim_ids=target_claim_ids,
            )
            output = await _red_team_output(
                case,
                worker_run_id=claim.worker_run_id,
                target_claim_ids=target_claim_ids,
            )
            prepared, _entry = _prepare_red_team_result(case, claim, output)
            captured["worker_run_id"] = claim.worker_run_id
            return prepared

        with pytest.raises(LedgerBindingError) as rejected:
            await case.runner.run(
                work_item_id=case.work_item_id,
                worker_id=LEASE_OWNER,
                now=case.now,
                execute=execute,
            )
        assert rejected.value.safe_error_code == "LEDGER_BINDING_INVALID"
        assert rejected.value.detail == "Worker dependency authority is invalid"
        async with case.engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT item.state, run.status, "
                        "(SELECT count(*) FROM worker_output_commits AS commit "
                        "WHERE commit.tenant_key = run.tenant_key "
                        "AND commit.task_id = run.task_id "
                        "AND commit.worker_run_id = run.worker_run_id) "
                        "FROM research_work_items AS item "
                        "JOIN research_worker_runs AS run "
                        "ON run.tenant_key = item.tenant_key "
                        "AND run.task_id = item.task_id "
                        "AND run.work_item_id = item.work_item_id "
                        "WHERE item.tenant_key = :tenant_key "
                        "AND item.work_item_id = :work_item_id "
                        "AND run.worker_run_id = :worker_run_id"
                    ),
                    {
                        "tenant_key": case.seed.tenant_key,
                        "work_item_id": case.work_item_id,
                        "worker_run_id": captured["worker_run_id"],
                    },
                )
            ).one()
        assert row == ("running", "running", 0)
    finally:
        await case.engine.dispose()


async def _insert_secondary_claim(case: _RedTeamCase) -> UUID:
    claim_id = uuid4()
    async with case.engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO claims "
                "(tenant_key, claim_id, task_id, claim_type, statement, "
                "confidence_level, validation_state, created_by_worker, model_run_id) "
                "VALUES (:tenant_key, :claim_id, :task_id, 'inference', "
                "'A foreign high-impact inference.', 'low', 'draft', "
                "'opportunity_scoring', :model_run_id)"
            ),
            {
                "tenant_key": case.seed.tenant_key,
                "claim_id": claim_id,
                "task_id": case.seed.task_id,
                "model_run_id": case.seed.model_run_id,
            },
        )
    return claim_id


@pytest.mark.asyncio
@pytest.mark.parametrize("mutation", ("spec_target", "typed_target"))
async def test_red_team_ledger_rejects_spec_or_typed_target_mismatch_atomically(
    database_url: str,
    mutation: str,
) -> None:
    case = await _new_red_team_case(database_url)
    target_claim_ids = case.spec.context_seed.high_impact_claim_ids
    captured: dict[str, Any] = {}
    try:
        secondary_claim_id = await _insert_secondary_claim(case)

        async def execute(claim: Any) -> PreparedWorkItemResult:
            assert claim.worker_run_id is not None
            await _insert_typed_red_team_output(
                case,
                worker_run_id=claim.worker_run_id,
                target_claim_ids=(secondary_claim_id,),
            )
            output_targets = (
                (secondary_claim_id,)
                if mutation == "spec_target"
                else target_claim_ids
            )
            output = await _red_team_output(
                case,
                worker_run_id=claim.worker_run_id,
                target_claim_ids=output_targets,
                context_target_claim_ids=(
                    (secondary_claim_id,) if mutation == "spec_target" else None
                ),
            )
            prepared, _entry = _prepare_red_team_result(case, claim, output)
            captured["worker_run_id"] = claim.worker_run_id
            return prepared

        with pytest.raises(LedgerBindingError):
            await case.runner.run(
                work_item_id=case.work_item_id,
                worker_id=LEASE_OWNER,
                now=case.now,
                execute=execute,
            )
        async with case.engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT item.state, run.status, "
                        "(SELECT count(*) FROM worker_output_commits AS commit "
                        "WHERE commit.tenant_key = run.tenant_key "
                        "AND commit.task_id = run.task_id "
                        "AND commit.worker_run_id = run.worker_run_id), "
                        "(SELECT count(*) FROM counterevidence_reviews AS review "
                        "WHERE review.tenant_key = run.tenant_key "
                        "AND review.task_id = run.task_id "
                        "AND review.worker_run_id = run.worker_run_id), "
                        "(SELECT count(*) FROM worker_counterreview_attestations AS a "
                        "WHERE a.tenant_key = run.tenant_key "
                        "AND a.task_id = run.task_id "
                        "AND a.worker_run_id = run.worker_run_id) "
                        "FROM research_work_items AS item "
                        "JOIN research_worker_runs AS run "
                        "ON run.tenant_key = item.tenant_key "
                        "AND run.task_id = item.task_id "
                        "AND run.work_item_id = item.work_item_id "
                        "WHERE item.tenant_key = :tenant_key "
                        "AND item.work_item_id = :work_item_id "
                        "AND run.worker_run_id = :worker_run_id"
                    ),
                    {
                        "tenant_key": case.seed.tenant_key,
                        "work_item_id": case.work_item_id,
                        "worker_run_id": captured["worker_run_id"],
                    },
                )
            ).one()
        assert row == ("running", "running", 0, 0, 0)
    finally:
        await case.engine.dispose()


@pytest.mark.asyncio
async def test_generic_worker_ledger_rejects_counterreview_atomically(
    database_url: str,
) -> None:
    case = await _new_case(database_url)
    captured: dict[str, Any] = {}
    try:
        async def execute(claim: Any) -> PreparedWorkItemResult:
            assert claim.worker_run_id is not None
            assert claim.lease_generation is not None
            await _insert_model_run(
                case,
                worker_run_id=claim.worker_run_id,
                status="succeeded",
            )
            base_output = await _evidence_output(case, claim.worker_run_id)
            review = CounterevidenceRecord(
                counterevidence_id=uuid4(),
                task_id=case.seed.task_id,
                target_claim_id=case.seed.claim_id,
                category="causal_leap",
                description="Generic workers cannot emit this review.",
                severity="high",
                evidence_reference=_counterevidence_reference(case.seed.claim_id),
                evidence_chunk_ids=(case.seed.chunk_id,),
            )
            attestation = CounterreviewAttestation(
                attestation_id=uuid4(),
                execution_spec_hash="e" * 64,
                expected_target_claim_ids=(case.seed.claim_id,),
                reviewed_target_claim_ids=(case.seed.claim_id,),
                counter_search_completed=True,
                categories_checked=tuple(CounterevidenceCategory),
            )
            output = WorkerOutput.model_validate(
                {
                    **base_output.model_dump(mode="python"),
                    "counterevidence_reviews": (review,),
                    "counterreview_attestation": attestation,
                }
            )
            entry = WorkerOutputLedgerEntry(
                tenant_key=case.seed.tenant_key,
                task_id=case.seed.task_id,
                worker_run_id=claim.worker_run_id,
                evidence_bundle_version=1,
                output=output,
                allowed_source_ids=frozenset({case.seed.source_id}),
            )
            prepared = case.ledger.prepare_runtime_write(
                entry,
                work_item_id=claim.work_item_id,
                attempt=claim.attempt,
                lease_owner=LEASE_OWNER,
                worker_name="channel_radar",
                lease_generation=claim.lease_generation,
            )
            captured.update(
                worker_run_id=claim.worker_run_id,
                observation_id=base_output.observations[0].observation_id,
            )
            return PreparedWorkItemResult(
                value=prepared.canonical_result,
                persist_output=prepared.persist,
                expected_result_hash=prepared.payload_hash,
            )

        with pytest.raises(LedgerWriteError):
            await case.runner.run(
                work_item_id=case.work_item_id,
                worker_id=LEASE_OWNER,
                now=case.now,
                execute=execute,
            )
        await _assert_failed_atomic(
            case,
            worker_run_id=captured["worker_run_id"],
            observation_id=captured["observation_id"],
        )
    finally:
        await case.engine.dispose()


@pytest.mark.asyncio
async def test_same_session_ledger_rejects_worker_output_mutated_after_typed_draft(
    database_url: str,
) -> None:
    case = await _new_red_team_case(database_url)
    target_claim_ids = case.spec.context_seed.high_impact_claim_ids
    captured: dict[str, Any] = {}
    try:
        async def execute(claim: Any) -> PreparedWorkItemResult:
            assert claim.worker_run_id is not None
            await _insert_typed_red_team_output(
                case,
                worker_run_id=claim.worker_run_id,
                target_claim_ids=target_claim_ids,
            )
            output = await _red_team_output(
                case,
                worker_run_id=claim.worker_run_id,
                target_claim_ids=target_claim_ids,
            )
            observation = output.observations[0].model_copy(
                update={"statement": "Altered after typed persistence."}
            )
            altered = output.model_copy(update={"observations": (observation,)})
            prepared, _entry = _prepare_red_team_result(case, claim, altered)
            captured["worker_run_id"] = claim.worker_run_id
            return prepared

        with pytest.raises(LedgerBindingError) as rejected:
            await case.runner.run(
                work_item_id=case.work_item_id,
                worker_id=LEASE_OWNER,
                now=case.now,
                execute=execute,
            )
        assert rejected.value.safe_error_code == "LEDGER_BINDING_INVALID"
        assert (
            rejected.value.detail
            == "WorkerOutput does not match exact typed projection"
        )
        async with case.engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT item.state, run.status, "
                        "(SELECT count(*) FROM worker_output_commits AS commit "
                        "WHERE commit.tenant_key = run.tenant_key "
                        "AND commit.task_id = run.task_id "
                        "AND commit.worker_run_id = run.worker_run_id) "
                        "FROM research_work_items AS item "
                        "JOIN research_worker_runs AS run "
                        "ON run.tenant_key = item.tenant_key "
                        "AND run.task_id = item.task_id "
                        "AND run.work_item_id = item.work_item_id "
                        "WHERE item.tenant_key = :tenant_key "
                        "AND item.work_item_id = :work_item_id "
                        "AND run.worker_run_id = :worker_run_id"
                    ),
                    {
                        "tenant_key": case.seed.tenant_key,
                        "work_item_id": case.work_item_id,
                        "worker_run_id": captured["worker_run_id"],
                    },
                )
            ).one()
        assert row == ("running", "running", 0)
    finally:
        await case.engine.dispose()


@pytest.mark.asyncio
async def test_red_team_nonempty_targets_cannot_finalize_gap_or_unlock_adjudication(
    database_url: str,
) -> None:
    case = await _new_red_team_case(database_url)
    captured: dict[str, Any] = {}
    try:
        async def execute(claim: Any) -> PreparedWorkItemResult:
            assert claim.worker_run_id is not None
            await _insert_failed_red_team_model(
                case,
                worker_run_id=claim.worker_run_id,
            )
            gap = EvidenceGap(
                gap_id=uuid4(),
                tenant_key=case.seed.tenant_key,
                task_id=case.seed.task_id,
                subquestion_id=case.seed.subquestion_id,
                description="Counter-search was not completed.",
                caused_by="NO_DATA",
            )
            output = WorkerOutput(
                worker_run_id=claim.worker_run_id,
                task_id=case.seed.task_id,
                subquestion_id=case.seed.subquestion_id,
                observations=(),
                metric_requests=(),
                proposed_claims=(),
                missing_evidence=(gap,),
                contradictions=(),
                counterevidence_reviews=(),
                stop_reason="no_data",
            )
            entry = WorkerOutputLedgerEntry(
                tenant_key=case.seed.tenant_key,
                task_id=case.seed.task_id,
                worker_run_id=claim.worker_run_id,
                evidence_bundle_version=1,
                output=output,
                allowed_source_ids=frozenset({case.seed.source_id}),
            )
            assert claim.lease_generation is not None
            prepared_write = case.ledger.prepare_runtime_write(
                entry,
                work_item_id=claim.work_item_id,
                attempt=claim.attempt,
                lease_owner=LEASE_OWNER,
                worker_name="red_team",
                lease_generation=claim.lease_generation,
            )
            captured["worker_run_id"] = claim.worker_run_id
            return PreparedWorkItemResult(
                value=prepared_write.canonical_result,
                persist_output=prepared_write.persist,
                expected_result_hash=prepared_write.payload_hash,
            )

        with pytest.raises(LedgerBindingError) as rejected:
            await case.runner.run(
                work_item_id=case.work_item_id,
                worker_id=LEASE_OWNER,
                now=case.now,
                execute=execute,
            )
        assert rejected.value.safe_error_code == "LEDGER_BINDING_INVALID"
        assert (
            rejected.value.detail
            == "Red Team with high-impact targets cannot succeed with a gap"
        )
        async with case.engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT item.state, run.status, "
                        "(SELECT count(*) FROM worker_output_commits AS commit "
                        "WHERE commit.tenant_key = run.tenant_key "
                        "AND commit.task_id = run.task_id "
                        "AND commit.worker_run_id = run.worker_run_id) "
                        "FROM research_work_items AS item "
                        "JOIN research_worker_runs AS run "
                        "ON run.tenant_key = item.tenant_key "
                        "AND run.task_id = item.task_id "
                        "AND run.work_item_id = item.work_item_id "
                        "WHERE item.tenant_key = :tenant_key "
                        "AND item.work_item_id = :work_item_id "
                        "AND run.worker_run_id = :worker_run_id"
                    ),
                    {
                        "tenant_key": case.seed.tenant_key,
                        "work_item_id": case.work_item_id,
                        "worker_run_id": captured["worker_run_id"],
                    },
                )
            ).one()
        assert row == ("running", "running", 0)
    finally:
        await case.engine.dispose()
