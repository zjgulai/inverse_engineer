from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.audit.service import AuditService
from app.db.session import create_session_factory
from app.evidence.contracts import ClaimType
from app.evidence.ledger import PostgresEvidenceLedger, WorkerOutputLedgerEntry
from app.models.contracts import canonical_typed_model_output
from app.research.budget import settle_worker_model_reservation_in_session
from app.research.contracts import (
    ConnectorKind,
    MarketScope,
    PlannedSubquestion,
    ResearchContract,
    StopCondition,
    TimeRange,
)
from app.research.orchestrator import OrchestratorError, PostgresResearchOrchestrator
from app.tasks.work_items import (
    PreparedWorkItemResult,
    WorkItemRepository,
    WorkItemRunner,
    WorkItemRunOutcome,
)
from app.workers.contracts import (
    ModelBudget,
    WorkerExecutionContextSeed,
    WorkerExecutionSpec,
    WorkerInput,
    WorkerModelPolicy,
    WorkerStructuredDraft,
    canonical_worker_execution_spec_hash,
    canonical_worker_execution_spec_json,
    canonical_worker_model_policy_hash,
    canonical_worker_model_policy_json,
)
from app.workers.dependencies import (
    DatabaseVerifiedMembershipClaimReader,
    PriorClaimReadError,
)
from tests.integration.db.test_m1a_evidence_integrity_schema import (
    SeededEvidence,
    _database_at,
)
from tests.integration.db.test_m1a_worker_execution_integrity_schema import (
    _insert_bundle_member,
    _seed_bundle,
)
from tests.integration.workers.test_worker_output_projection_matrix import (
    _exact_projection,
    _reserve_worker_model,
)
from tests.unit.research.test_orchestrator import _set_work_item_terminated

DOMAIN_KINDS = (
    "channel_radar",
    "voc_jtbd",
    "competitor_research",
    "content_analysis",
)
WORKER_KINDS = (*DOMAIN_KINDS, "opportunity_scoring", "red_team")
REQUIRED_CLAIM_TYPES = {
    "channel_radar": ("fact",),
    "voc_jtbd": ("fact",),
    "competitor_research": ("fact", "inference"),
    "content_analysis": ("fact", "inference"),
    "opportunity_scoring": ("inference", "recommendation"),
    "red_team": (),
}


@pytest.fixture(scope="module")
def database_url() -> Any:
    with _database_at("0018_m1a_worker_execution") as (url, _config):
        yield url


async def _insert_policy(
    connection: Any,
    *,
    tenant_key: str,
    work_kind: str,
) -> WorkerModelPolicy:
    policy = WorkerModelPolicy(
        schema_version="m1a-worker-model-policy-v1",
        policy_id=uuid4(),
        work_kind=work_kind,  # type: ignore[arg-type]
        max_input_tokens=4096,
        max_output_tokens=1024,
        single_call_cost_cap_usd=(
            Decimal("10") if work_kind == "channel_radar" else Decimal("2")
        ),
        wall_time_cap_seconds=600 if work_kind == "channel_radar" else 60,
    )
    payload_json = canonical_worker_model_policy_json(policy)
    await connection.execute(
        text(
            "INSERT INTO research_worker_model_policies "
            "(tenant_key, policy_id, schema_version, work_kind, "
            "max_input_tokens, max_output_tokens, single_call_cost_cap_usd, "
            "wall_time_cap_seconds, policy_payload_json, policy_hash) VALUES "
            "(:tenant_key, :policy_id, :schema_version, :work_kind, "
            ":max_input_tokens, :max_output_tokens, :cost_cap, :wall_cap, "
            ":payload_json, :policy_hash)"
        ),
        {
            "tenant_key": tenant_key,
            "policy_id": policy.policy_id,
            "schema_version": policy.schema_version,
            "work_kind": policy.work_kind,
            "max_input_tokens": policy.max_input_tokens,
            "max_output_tokens": policy.max_output_tokens,
            "cost_cap": policy.single_call_cost_cap_usd,
            "wall_cap": policy.wall_time_cap_seconds,
            "payload_json": payload_json,
            "policy_hash": canonical_worker_model_policy_hash(policy),
        },
    )
    return policy


async def _seed_approved_execution_task(
    database_url: str,
    *,
    subquestion_count: int,
    omitted_policy: str | None = None,
    market_count: int = 1,
) -> tuple[SeededEvidence, tuple[UUID, ...]]:
    seed = await _seed_bundle(database_url)
    subquestion_ids = (
        seed.subquestion_id,
        *(uuid4() for _ in range(subquestion_count - 1)),
    )
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await _insert_bundle_member(connection, seed)
            approver_id = await connection.scalar(
                text(
                    "SELECT session.user_id FROM research_tasks AS task "
                    "JOIN sessions AS session "
                    "ON session.tenant_key = task.tenant_key "
                    "AND session.session_id = task.session_id "
                    "WHERE task.tenant_key = :tenant_key AND task.task_id = :task_id"
                ),
                {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
            )
            assert isinstance(approver_id, UUID)
            contract_id = uuid4()
            contract = ResearchContract.create(
                contract_id=contract_id,
                task_id=seed.task_id,
                revision=1,
                objective="Answer each exact approved subquestion.",
                decision_context="Approved R6-O execution context.",
                markets=tuple(
                    MarketScope(
                        country="US" if index == 0 else "CA",
                        locale="en-US" if index == 0 else "en-CA",
                        currency="USD" if index == 0 else "CAD",
                        timezone="UTC",
                    )
                    for index in range(market_count)
                ),
                time_range=TimeRange(
                    start_at=datetime(2026, 1, 1, tzinfo=UTC),
                    end_at=datetime(2026, 2, 1, tzinfo=UTC),
                ),
                subquestions=tuple(
                    PlannedSubquestion(
                        subquestion_id=subquestion_id,
                        question=f"Approved question {index}",
                    )
                    for index, subquestion_id in enumerate(subquestion_ids, start=1)
                ),
                included_sources={ConnectorKind.WEB_PAGE},
                excluded_sources=set(),
                estimated_minutes_low=5,
                estimated_minutes_high=10,
                max_cost_usd=Decimal("5"),
                max_wall_minutes=5,
                source_budget=3,
                max_expansion_rounds=1,
                stop_conditions={StopCondition.EVIDENCE_SUFFICIENT},
                access_limitations=(),
                approver_user_ids={approver_id},
                approval_expires_at=datetime(2030, 1, 1, tzinfo=UTC),
            )
            await connection.execute(
                text(
                    "INSERT INTO research_contracts "
                    "(tenant_key, task_id, contract_id, current_revision) "
                    "VALUES (:tenant_key, :task_id, :contract_id, 1)"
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
                    "token_hash": "a" * 64,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO research_budgets "
                    "(tenant_key, task_id, contract_id, contract_revision, "
                    "max_cost_usd, reserved_cost_usd, spent_cost_usd, source_limit, "
                    "reserved_source_slots, consumed_source_slots) VALUES "
                    "(:tenant_key, :task_id, :contract_id, 1, 5, 1, 1, 3, 0, 1)"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "contract_id": contract_id,
                },
            )
            for work_kind in WORKER_KINDS:
                if work_kind != omitted_policy:
                    await _insert_policy(
                        connection,
                        tenant_key=seed.tenant_key,
                        work_kind=work_kind,
                    )
    finally:
        await engine.dispose()
    return seed, subquestion_ids


async def _spec_rows(
    engine: AsyncEngine,
    *,
    tenant_key: str,
    task_id: UUID,
) -> list[Any]:
    async with engine.connect() as connection:
        return list(
            (
                await connection.execute(
                    text(
                        "SELECT item.work_item_id, item.work_kind, item.work_item_key, "
                        "item.payload_hash, spec.approved_subquestion_id, "
                        "spec.spec_payload_json, spec.spec_hash "
                        "FROM research_work_items AS item "
                        "JOIN research_worker_execution_specs AS spec "
                        "ON spec.tenant_key = item.tenant_key "
                        "AND spec.task_id = item.task_id "
                        "AND spec.work_item_id = item.work_item_id "
                        "WHERE item.tenant_key = :tenant_key AND item.task_id = :task_id "
                        "ORDER BY item.work_kind, spec.approved_subquestion_id"
                    ),
                    {"tenant_key": tenant_key, "task_id": task_id},
                )
            ).mappings()
        )


async def _dependency_edges(
    engine: AsyncEngine,
    *,
    tenant_key: str,
    task_id: UUID,
) -> set[tuple[UUID, UUID]]:
    async with engine.connect() as connection:
        rows = await connection.execute(
            text(
                "SELECT work_item_id, depends_on_work_item_id "
                "FROM research_work_item_dependencies "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id"
            ),
            {"tenant_key": tenant_key, "task_id": task_id},
        )
        return {(row[0], row[1]) for row in rows}


async def _logical_dispatch_count(
    engine: AsyncEngine,
    *,
    tenant_key: str,
    task_id: UUID,
) -> int:
    async with engine.connect() as connection:
        count = await connection.scalar(
            text(
                "SELECT count(*) FROM outbox_events AS event "
                "JOIN research_work_items AS item "
                "ON item.tenant_key = event.tenant_key "
                "AND item.work_item_id::text = event.aggregate_id "
                "WHERE item.tenant_key = :tenant_key AND item.task_id = :task_id "
                "AND event.aggregate_type = 'research_work_item' "
                "AND event.event_type = 'research.work_item.dispatch'"
            ),
            {"tenant_key": tenant_key, "task_id": task_id},
        )
    assert isinstance(count, int)
    return count


async def _append_bundle_version(
    engine: AsyncEngine,
    *,
    seed: SeededEvidence,
    evidence_bundle_version: int,
) -> None:
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO research_evidence_bundle_versions "
                "(tenant_key, task_id, evidence_bundle_version, bundle_hash, "
                "acl_snapshot_id, index_generation) VALUES "
                "(:tenant_key, :task_id, :version, :bundle_hash, "
                ":acl_snapshot_id, 0)"
            ),
            {
                "tenant_key": seed.tenant_key,
                "task_id": seed.task_id,
                "version": evidence_bundle_version,
                "bundle_hash": f"{evidence_bundle_version:064x}",
                "acl_snapshot_id": seed.acl_snapshot_id,
            },
        )
        await _insert_bundle_member(
            connection,
            seed,
            evidence_bundle_version=evidence_bundle_version,
        )


async def _create_shadow_execution_without_edge(
    engine: AsyncEngine,
    *,
    seed: SeededEvidence,
    approved_subquestion_id: UUID,
    evidence_bundle_version: int,
) -> UUID:
    async with engine.connect() as connection:
        row = (
            await connection.execute(
                text(
                    "SELECT policy_id, policy_hash, max_input_tokens, "
                    "max_output_tokens, single_call_cost_cap_usd, "
                    "wall_time_cap_seconds FROM research_worker_model_policies "
                    "WHERE tenant_key = :tenant_key AND work_kind = 'red_team'"
                ),
                {"tenant_key": seed.tenant_key},
            )
        ).mappings().one()
        now = await connection.scalar(text("SELECT statement_timestamp()"))
    assert isinstance(now, datetime)
    work_item_id = uuid4()
    spec = WorkerExecutionSpec(
        schema_version="m1a-worker-execution-spec-v1",
        task_id=seed.task_id,
        work_item_id=work_item_id,
        work_kind="red_team",
        approved_subquestion_id=approved_subquestion_id,
        worker_model_policy_id=row.policy_id,
        worker_model_policy_hash=row.policy_hash,
        worker_input=WorkerInput(
            task_id=seed.task_id,
            subquestion_id=approved_subquestion_id,
            objective="Unrelated same-subquestion verified output.",
            allowed_source_ids=(seed.source_id,),
            source_budget=1,
            model_budget=ModelBudget(
                max_input_tokens=row.max_input_tokens,
                max_output_tokens=row.max_output_tokens,
                max_cost_usd=row.single_call_cost_cap_usd,
                max_wall_seconds=row.wall_time_cap_seconds,
            ),
            required_output_claim_types=(),
        ),
        context_seed=WorkerExecutionContextSeed(
            market_country="US",
            market_locale="en-US",
            market_currency="USD",
            market_timezone="UTC",
            time_start=datetime(2026, 1, 1, tzinfo=UTC),
            time_end=datetime(2026, 2, 1, tzinfo=UTC),
            allowed_connectors=("web_page",),
            evidence_bundle_version=evidence_bundle_version,
            deadline=None,
        ),
    )
    spec_hash = canonical_worker_execution_spec_hash(spec)
    repository = WorkItemRepository(
        create_session_factory(engine),
        AuditService(create_session_factory(engine)),
    )
    await repository.create_once(
        tenant_key=seed.tenant_key,
        task_id=seed.task_id,
        work_item_id=work_item_id,
        work_item_key=(
            f"dr:{seed.task_id}:red_team:{approved_subquestion_id}"
        ),
        work_kind="red_team",
        payload_hash=spec_hash,
        max_attempts=3,
        now=now,
    )
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO research_worker_execution_specs "
                "(tenant_key, task_id, work_item_id, schema_version, work_kind, "
                "approved_subquestion_id, worker_model_policy_id, "
                "worker_model_policy_hash, evidence_bundle_version, "
                "spec_payload_json, spec_hash) VALUES "
                "(:tenant_key, :task_id, :work_item_id, :schema_version, :work_kind, "
                ":approved_subquestion_id, :policy_id, :policy_hash, "
                ":bundle_version, :payload, :spec_hash)"
            ),
            {
                "tenant_key": seed.tenant_key,
                "task_id": seed.task_id,
                "work_item_id": work_item_id,
                "schema_version": spec.schema_version,
                "work_kind": spec.work_kind,
                "approved_subquestion_id": approved_subquestion_id,
                "policy_id": spec.worker_model_policy_id,
                "policy_hash": spec.worker_model_policy_hash,
                "bundle_version": evidence_bundle_version,
                "payload": canonical_worker_execution_spec_json(spec),
                "spec_hash": spec_hash,
            },
        )
    return work_item_id


async def _advance_contract_without_approval(
    engine: AsyncEngine,
    *,
    seed: SeededEvidence,
) -> None:
    async with engine.begin() as connection:
        row = (
            await connection.execute(
                text(
                    "SELECT contract.contract_id, revision.contract_payload "
                    "FROM research_contracts AS contract "
                    "JOIN research_contract_revisions AS revision "
                    "ON revision.tenant_key = contract.tenant_key "
                    "AND revision.task_id = contract.task_id "
                    "AND revision.contract_id = contract.contract_id "
                    "AND revision.revision = contract.current_revision "
                    "WHERE contract.tenant_key = :tenant_key "
                    "AND contract.task_id = :task_id"
                ),
                {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
            )
        ).mappings().one()
        current = ResearchContract.model_validate(row.contract_payload)
        values = current.model_dump(mode="python", exclude={"contract_hash"})
        values["revision"] = 2
        values["objective"] = "Unapproved replacement objective."
        replacement = ResearchContract.create(**values)
        await connection.execute(
            text(
                "INSERT INTO research_contract_revisions "
                "(tenant_key, task_id, contract_id, revision, contract_hash, "
                "contract_payload) VALUES "
                "(:tenant_key, :task_id, :contract_id, 2, :contract_hash, "
                "CAST(:contract_payload AS jsonb))"
            ),
            {
                "tenant_key": seed.tenant_key,
                "task_id": seed.task_id,
                "contract_id": row.contract_id,
                "contract_hash": replacement.contract_hash,
                "contract_payload": json.dumps(replacement.model_dump(mode="json")),
            },
        )
        await connection.execute(
            text(
                "UPDATE research_contracts SET current_revision = 2, "
                "updated_at = statement_timestamp() "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id"
            ),
            {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
        )


async def _insert_partial_domain_execution(
    engine: AsyncEngine,
    *,
    seed: SeededEvidence,
    approved_subquestion_id: UUID,
    work_kind: str = "channel_radar",
) -> UUID:
    async with engine.connect() as connection:
        policy = (
            await connection.execute(
                text(
                    "SELECT policy_id, policy_hash, max_input_tokens, "
                    "max_output_tokens, single_call_cost_cap_usd, "
                    "wall_time_cap_seconds FROM research_worker_model_policies "
                    "WHERE tenant_key = :tenant_key AND work_kind = :work_kind"
                ),
                {"tenant_key": seed.tenant_key, "work_kind": work_kind},
            )
        ).mappings().one()
        database_now = await connection.scalar(text("SELECT statement_timestamp()"))
    assert isinstance(database_now, datetime)
    work_item_id = uuid4()
    spec = WorkerExecutionSpec(
        schema_version="m1a-worker-execution-spec-v1",
        task_id=seed.task_id,
        work_item_id=work_item_id,
        work_kind=work_kind,  # type: ignore[arg-type]
        approved_subquestion_id=approved_subquestion_id,
        worker_model_policy_id=policy.policy_id,
        worker_model_policy_hash=policy.policy_hash,
        worker_input=WorkerInput(
            task_id=seed.task_id,
            subquestion_id=approved_subquestion_id,
            objective="Persisted partial domain recovery fixture.",
            allowed_source_ids=(seed.source_id,),
            source_budget=1,
            model_budget=ModelBudget(
                max_input_tokens=policy.max_input_tokens,
                max_output_tokens=policy.max_output_tokens,
                max_cost_usd=policy.single_call_cost_cap_usd,
                max_wall_seconds=policy.wall_time_cap_seconds,
            ),
            required_output_claim_types=REQUIRED_CLAIM_TYPES[work_kind],
        ),
        context_seed=WorkerExecutionContextSeed(
            market_country="US",
            market_locale="en-US",
            market_currency="USD",
            market_timezone="UTC",
            time_start=datetime(2026, 1, 1, tzinfo=UTC),
            time_end=datetime(2026, 2, 1, tzinfo=UTC),
            allowed_connectors=("web_page",),
            evidence_bundle_version=1,
            deadline=None,
        ),
    )
    spec_hash = canonical_worker_execution_spec_hash(spec)
    repository = WorkItemRepository(
        create_session_factory(engine),
        AuditService(create_session_factory(engine)),
    )
    await repository.create_once(
        tenant_key=seed.tenant_key,
        task_id=seed.task_id,
        work_item_id=work_item_id,
        work_item_key=f"dr:{seed.task_id}:{work_kind}:{approved_subquestion_id}",
        work_kind=work_kind,
        payload_hash=spec_hash,
        max_attempts=3,
        now=database_now,
    )
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO research_worker_execution_specs "
                "(tenant_key, task_id, work_item_id, schema_version, work_kind, "
                "approved_subquestion_id, worker_model_policy_id, "
                "worker_model_policy_hash, evidence_bundle_version, "
                "spec_payload_json, spec_hash) VALUES "
                "(:tenant_key, :task_id, :work_item_id, :schema_version, "
                ":work_kind, :subquestion_id, :policy_id, :policy_hash, 1, "
                ":payload, :spec_hash)"
            ),
            {
                "tenant_key": seed.tenant_key,
                "task_id": seed.task_id,
                "work_item_id": work_item_id,
                "schema_version": spec.schema_version,
                "work_kind": work_kind,
                "subquestion_id": approved_subquestion_id,
                "policy_id": spec.worker_model_policy_id,
                "policy_hash": spec.worker_model_policy_hash,
                "payload": canonical_worker_execution_spec_json(spec),
                "spec_hash": spec_hash,
            },
        )
    return work_item_id


@pytest.mark.asyncio
async def test_dispatch_creates_exact_domain_specs_with_budget_caps_and_is_idempotent(
    database_url: str,
) -> None:
    seed, subquestion_ids = await _seed_approved_execution_task(
        database_url,
        subquestion_count=2,
    )
    engine = create_async_engine(database_url)
    try:
        orchestrator = PostgresResearchOrchestrator(
            create_session_factory(engine),
            tenant_key=seed.tenant_key,
        )
        result = await orchestrator.dispatch(seed.task_id)
        assert result.dispatched_work_items == 8
        rows = await _spec_rows(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        )
        assert len(rows) == 8
        identities: set[tuple[str, UUID]] = set()
        frozen_hashes: dict[UUID, str] = {}
        for row in rows:
            spec = WorkerExecutionSpec.model_validate_json(row.spec_payload_json)
            identities.add((spec.work_kind, spec.approved_subquestion_id))
            frozen_hashes[row.work_item_id] = row.spec_hash
            assert row.payload_hash == row.spec_hash
            assert canonical_worker_execution_spec_hash(spec) == row.spec_hash
            assert spec.worker_input.allowed_source_ids == (seed.source_id,)
            assert spec.worker_input.source_budget == 1
            assert (
                spec.worker_input.required_output_claim_types
                == REQUIRED_CLAIM_TYPES[spec.work_kind]
            )
            assert spec.context_seed.evidence_bundle_version == 1
            assert spec.context_seed.allowed_connectors == ("web_page",)
            assert str(spec.approved_subquestion_id) in row.work_item_key
            assert spec.work_kind in row.work_item_key
            if spec.work_kind == "channel_radar":
                assert spec.worker_input.model_budget.max_cost_usd == Decimal("3")
                assert spec.worker_input.model_budget.max_wall_seconds == 600
            else:
                assert spec.worker_input.model_budget.max_cost_usd == Decimal("2")
                assert spec.worker_input.model_budget.max_wall_seconds == 60
        assert identities == {
            (work_kind, subquestion_id)
            for work_kind in DOMAIN_KINDS
            for subquestion_id in subquestion_ids
        }
        assert await _dependency_edges(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        ) == set()
        assert await _logical_dispatch_count(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        ) == 8

        await orchestrator.dispatch(seed.task_id)
        replay_rows = await _spec_rows(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        )
        assert {row.work_item_id: row.spec_hash for row in replay_rows} == frozen_hashes

        repository = WorkItemRepository(
            create_session_factory(engine),
            AuditService(create_session_factory(engine)),
        )
        loaded = await repository.load_worker_execution_spec(  # type: ignore[attr-defined]
            tenant_key=seed.tenant_key,
            work_item_id=rows[0].work_item_id,
        )
        assert loaded == WorkerExecutionSpec.model_validate_json(rows[0].spec_payload_json)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_multi_market_contract_fails_closed_before_any_execution_write(
    database_url: str,
) -> None:
    seed, _ = await _seed_approved_execution_task(
        database_url,
        subquestion_count=1,
        market_count=2,
    )
    engine = create_async_engine(database_url)
    try:
        orchestrator = PostgresResearchOrchestrator(
            create_session_factory(engine),
            tenant_key=seed.tenant_key,
        )
        with pytest.raises(OrchestratorError, match="EXECUTION_MARKET_SCOPE_INVALID"):
            await orchestrator.dispatch(seed.task_id)
        assert await _spec_rows(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        ) == []
        assert await _dependency_edges(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        ) == set()
        assert await _logical_dispatch_count(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        ) == 0
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_missing_policy_rolls_back_workitems_and_specs(database_url: str) -> None:
    seed, _subquestion_ids = await _seed_approved_execution_task(
        database_url,
        subquestion_count=1,
        omitted_policy="channel_radar",
    )
    engine = create_async_engine(database_url)
    try:
        orchestrator = PostgresResearchOrchestrator(
            create_session_factory(engine),
            tenant_key=seed.tenant_key,
        )
        with pytest.raises(OrchestratorError, match="WORKER_MODEL_POLICY_MISSING"):
            await orchestrator.dispatch(seed.task_id)
        assert await _spec_rows(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        ) == []
        async with engine.connect() as connection:
            created = await connection.scalar(
                text(
                    "SELECT count(*) FROM research_work_items "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND work_kind = ANY(CAST(:work_kinds AS text[]))"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "work_kinds": list(WORKER_KINDS),
                },
            )
        assert created == 0
    finally:
        await engine.dispose()


async def _insert_canonical_model_binding(
    case: Any,
    worker_run_id: UUID,
    work_kind: str,
    draft: WorkerStructuredDraft,
) -> None:
    reservation_id = await _reserve_worker_model(case, worker_run_id, work_kind)
    typed = canonical_typed_model_output(
        draft,
        schema_version=f"m1a-{work_kind.replace('_', '-')}-draft-v1",
    )
    model_run_id = uuid4()
    prompt_version = f"m1a-{work_kind.replace('_', '-')}-prompt-v1"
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
                ":output_hash, 1, 1, 1, 0, true, statement_timestamp(), "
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
                "prompt_version": prompt_version,
                "source_id": case.seed.source_id,
                "input_hash": "8" * 64,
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
                "prompt_version": prompt_version,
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
            actual_cost_usd=Decimal("0"),
        )


async def _finalize_claim(
    engine: AsyncEngine,
    *,
    seed: SeededEvidence,
    work_item_id: UUID,
    work_kind: str,
    claim_type: ClaimType,
    evidence_bundle_version: int = 1,
) -> tuple[UUID, ...]:
    factory = create_session_factory(engine)
    repository = WorkItemRepository(factory, AuditService(factory))
    ledger = PostgresEvidenceLedger(factory)
    async with engine.connect() as connection:
        now = await connection.scalar(text("SELECT statement_timestamp()"))
    assert isinstance(now, datetime)
    runner = WorkItemRunner(
        repository,
        lease_duration=timedelta(minutes=2),
        clock=lambda: now,
    )
    spec = await repository.load_worker_execution_spec(
        tenant_key=seed.tenant_key,
        work_item_id=work_item_id,
    )
    assert spec.work_kind == work_kind
    assert claim_type.value in spec.worker_input.required_output_claim_types
    projection_case = SimpleNamespace(
        engine=engine,
        seed=seed,
        repository=repository,
        ledger=ledger,
        work_item_id=work_item_id,
        spec=spec,
        spec_hash=canonical_worker_execution_spec_hash(spec),
        now=now,
    )
    captured: dict[str, UUID] = {}

    async def execute(claim: Any) -> PreparedWorkItemResult:
        assert claim.worker_run_id is not None
        assert claim.lease_generation is not None
        draft, output = await _exact_projection(
            projection_case,
            claim.worker_run_id,
            work_kind,
        )
        await _insert_canonical_model_binding(
            projection_case,
            claim.worker_run_id,
            work_kind,
            draft,
        )
        entry = WorkerOutputLedgerEntry(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            worker_run_id=claim.worker_run_id,
            evidence_bundle_version=evidence_bundle_version,
            output=output,
            allowed_source_ids=frozenset({seed.source_id}),
        )
        prepared = ledger.prepare_runtime_write(
            entry,
            work_item_id=claim.work_item_id,
            attempt=claim.attempt,
            lease_owner="orchestrator-test:delivery",
            worker_name=work_kind,
            lease_generation=claim.lease_generation,
        )
        captured["worker_run_id"] = claim.worker_run_id
        return PreparedWorkItemResult(
            value=prepared.canonical_result,
            persist_output=prepared.persist,
            expected_result_hash=prepared.payload_hash,
        )

    result = await runner.run(
        work_item_id=work_item_id,
        worker_id="orchestrator-test:delivery",
        now=now,
        execute=execute,
    )
    assert result.outcome is WorkItemRunOutcome.EXECUTED
    async with engine.connect() as connection:
        claim_ids = await connection.scalar(
            text(
                "SELECT membership_payload->'claim_ids' "
                "FROM worker_output_commit_manifests_v2 "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                "AND worker_run_id = :worker_run_id"
            ),
            {
                "tenant_key": seed.tenant_key,
                "task_id": seed.task_id,
                "worker_run_id": captured["worker_run_id"],
            },
        )
    assert isinstance(claim_ids, list)
    return tuple(sorted((UUID(value) for value in claim_ids), key=str))


@pytest.mark.asyncio
async def test_subquestion_dag_uses_verified_draft_claims_and_one_adjudication(
    database_url: str,
) -> None:
    seed, (subquestion_id,) = await _seed_approved_execution_task(
        database_url,
        subquestion_count=1,
    )
    engine = create_async_engine(database_url)
    try:
        factory = create_session_factory(engine)
        orchestrator = PostgresResearchOrchestrator(
            factory,
            tenant_key=seed.tenant_key,
        )
        await orchestrator.dispatch(seed.task_id)
        rows = await _spec_rows(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        )
        domain_rows = {row.work_kind: row for row in rows}
        domain_claim_ids: tuple[UUID, ...] = ()
        for work_kind in DOMAIN_KINDS:
            domain_claim_ids += await _finalize_claim(
                engine,
                seed=seed,
                work_item_id=domain_rows[work_kind].work_item_id,
                work_kind=work_kind,
                claim_type=ClaimType.FACT,
            )

        await orchestrator.dispatch(seed.task_id)
        rows = await _spec_rows(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        )
        opportunity_row = next(row for row in rows if row.work_kind == "opportunity_scoring")
        opportunity_spec = WorkerExecutionSpec.model_validate_json(
            opportunity_row.spec_payload_json
        )
        assert set(opportunity_spec.context_seed.prior_claim_ids) == set(domain_claim_ids)
        assert opportunity_spec.context_seed.high_impact_claim_ids == ()

        reader = DatabaseVerifiedMembershipClaimReader(factory)
        loaded = await reader.load_verified_membership(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            approved_subquestion_id=subquestion_id,
            evidence_bundle_version=1,
            claim_ids=domain_claim_ids,
        )
        assert {claim.claim_id for claim in loaded} == set(domain_claim_ids)
        assert {claim.validation_state for claim in loaded} == {"draft"}
        for invalid_call in (
            {"claim_ids": (uuid4(),)},
            {"approved_subquestion_id": uuid4(), "claim_ids": domain_claim_ids},
            {"evidence_bundle_version": 2, "claim_ids": domain_claim_ids},
            {"task_id": uuid4(), "claim_ids": domain_claim_ids},
        ):
            arguments: dict[str, Any] = {
                "tenant_key": seed.tenant_key,
                "task_id": seed.task_id,
                "approved_subquestion_id": subquestion_id,
                "evidence_bundle_version": 1,
                **invalid_call,
            }
            with pytest.raises(PriorClaimReadError):
                await reader.load_verified_membership(**arguments)

        opportunity_claim_ids = await _finalize_claim(
            engine,
            seed=seed,
            work_item_id=opportunity_row.work_item_id,
            work_kind="opportunity_scoring",
            claim_type=ClaimType.INFERENCE,
        )
        await orchestrator.dispatch(seed.task_id)
        rows = await _spec_rows(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        )
        red_team_row = next(row for row in rows if row.work_kind == "red_team")
        red_team_spec = WorkerExecutionSpec.model_validate_json(
            red_team_row.spec_payload_json
        )
        assert red_team_spec.context_seed.prior_claim_ids == opportunity_claim_ids
        assert red_team_spec.context_seed.high_impact_claim_ids == opportunity_claim_ids
        async with engine.connect() as connection:
            assert await connection.scalar(
                text(
                    "SELECT count(*) FROM research_work_items "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND work_kind = 'adjudication'"
                ),
                {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
            ) == 0

        await _set_work_item_terminated(
            engine,
            seed.tenant_key,
            red_team_row.work_item_id,
            "succeeded",
        )
        await orchestrator.dispatch(seed.task_id)
        await orchestrator.dispatch(seed.task_id)
        async with engine.connect() as connection:
            assert await connection.scalar(
                text(
                    "SELECT count(*) FROM research_work_items "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND work_kind = 'adjudication'"
                ),
                {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
            ) == 1
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_multi_subquestion_dag_has_exact_edges_and_one_task_adjudication(
    database_url: str,
) -> None:
    seed, subquestion_ids = await _seed_approved_execution_task(
        database_url,
        subquestion_count=2,
    )
    engine = create_async_engine(database_url)
    try:
        orchestrator = PostgresResearchOrchestrator(
            create_session_factory(engine),
            tenant_key=seed.tenant_key,
        )
        await orchestrator.dispatch(seed.task_id)
        domain_rows = await _spec_rows(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        )
        domain_by_scope = {
            (row.work_kind, row.approved_subquestion_id): row for row in domain_rows
        }
        for subquestion_id in subquestion_ids:
            for work_kind in DOMAIN_KINDS:
                row = domain_by_scope[(work_kind, subquestion_id)]
                await _finalize_claim(
                    engine,
                    seed=seed,
                    work_item_id=row.work_item_id,
                    work_kind=work_kind,
                    claim_type=ClaimType.FACT,
                )

        await orchestrator.dispatch(seed.task_id)
        rows = await _spec_rows(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        )
        opportunity_rows = {
            row.approved_subquestion_id: row
            for row in rows
            if row.work_kind == "opportunity_scoring"
        }
        assert set(opportunity_rows) == set(subquestion_ids)
        expected_opportunity_edges = {
            (
                opportunity_rows[subquestion_id].work_item_id,
                domain_by_scope[(work_kind, subquestion_id)].work_item_id,
            )
            for subquestion_id in subquestion_ids
            for work_kind in DOMAIN_KINDS
        }
        assert await _dependency_edges(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        ) == expected_opportunity_edges

        for row in opportunity_rows.values():
            await _finalize_claim(
                engine,
                seed=seed,
                work_item_id=row.work_item_id,
                work_kind="opportunity_scoring",
                claim_type=ClaimType.INFERENCE,
            )
        await orchestrator.dispatch(seed.task_id)
        rows = await _spec_rows(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        )
        red_team_rows = {
            row.approved_subquestion_id: row
            for row in rows
            if row.work_kind == "red_team"
        }
        assert set(red_team_rows) == set(subquestion_ids)
        expected_red_team_edges = {
            (
                red_team_rows[subquestion_id].work_item_id,
                opportunity_rows[subquestion_id].work_item_id,
            )
            for subquestion_id in subquestion_ids
        }
        assert await _dependency_edges(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        ) == expected_opportunity_edges | expected_red_team_edges

        for row in red_team_rows.values():
            await _set_work_item_terminated(
                engine,
                seed.tenant_key,
                row.work_item_id,
                "succeeded",
            )
        await orchestrator.dispatch(seed.task_id)
        await orchestrator.dispatch(seed.task_id)
        async with engine.connect() as connection:
            adjudication_rows = list(
                (
                    await connection.execute(
                        text(
                            "SELECT work_item_id FROM research_work_items "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                            "AND work_kind = 'adjudication'"
                        ),
                        {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
                    )
                ).scalars()
            )
            adjudication_spec_count = await connection.scalar(
                text(
                    "SELECT count(*) FROM research_worker_execution_specs AS spec "
                    "JOIN research_work_items AS item "
                    "ON item.tenant_key = spec.tenant_key "
                    "AND item.work_item_id = spec.work_item_id "
                    "WHERE item.tenant_key = :tenant_key AND item.task_id = :task_id "
                    "AND item.work_kind = 'adjudication'"
                ),
                {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
            )
        assert len(adjudication_rows) == 1
        assert adjudication_spec_count == 0
        adjudication_edges = {
            (adjudication_rows[0], row.work_item_id)
            for row in red_team_rows.values()
        }
        assert await _dependency_edges(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        ) == expected_opportunity_edges | expected_red_team_edges | adjudication_edges
        assert await _logical_dispatch_count(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        ) == 13
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_dependency_and_dispatch_failure_rolls_back_whole_wave(
    database_url: str,
) -> None:
    seed, (subquestion_id,) = await _seed_approved_execution_task(
        database_url,
        subquestion_count=1,
    )
    engine = create_async_engine(database_url)
    try:
        orchestrator = PostgresResearchOrchestrator(
            create_session_factory(engine),
            tenant_key=seed.tenant_key,
        )
        await orchestrator.dispatch(seed.task_id)
        domain_rows = await _spec_rows(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        )
        for row in domain_rows:
            await _finalize_claim(
                engine,
                seed=seed,
                work_item_id=row.work_item_id,
                work_kind=row.work_kind,
                claim_type=ClaimType.FACT,
            )

        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "CREATE FUNCTION public.t7_fail_work_dispatch() RETURNS trigger "
                    "LANGUAGE plpgsql AS $$ BEGIN "
                    "IF NEW.event_type = 'research.work_item.dispatch' THEN "
                    "RAISE EXCEPTION 'injected dispatch failure' USING ERRCODE = '55000'; "
                    "END IF; RETURN NEW; END; $$"
                )
            )
            await connection.execute(
                text(
                    "CREATE TRIGGER t7_fail_work_dispatch BEFORE INSERT ON outbox_events "
                    "FOR EACH ROW EXECUTE FUNCTION public.t7_fail_work_dispatch()"
                )
            )
        try:
            with pytest.raises(DBAPIError, match="injected dispatch failure"):
                await orchestrator.dispatch(seed.task_id)
            rows = await _spec_rows(
                engine,
                tenant_key=seed.tenant_key,
                task_id=seed.task_id,
            )
            assert all(row.work_kind in DOMAIN_KINDS for row in rows)
            assert all(row.approved_subquestion_id == subquestion_id for row in rows)
            assert await _dependency_edges(
                engine,
                tenant_key=seed.tenant_key,
                task_id=seed.task_id,
            ) == set()
            assert await _logical_dispatch_count(
                engine,
                tenant_key=seed.tenant_key,
                task_id=seed.task_id,
            ) == 4
        finally:
            async with engine.begin() as connection:
                await connection.execute(
                    text("DROP TRIGGER t7_fail_work_dispatch ON outbox_events")
                )
                await connection.execute(
                    text("DROP FUNCTION public.t7_fail_work_dispatch()")
                )
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_shadow_execution_without_persisted_edge_is_rejected_before_downstream(
    database_url: str,
) -> None:
    seed, (subquestion_id,) = await _seed_approved_execution_task(
        database_url,
        subquestion_count=1,
    )
    engine = create_async_engine(database_url)
    try:
        orchestrator = PostgresResearchOrchestrator(
            create_session_factory(engine),
            tenant_key=seed.tenant_key,
        )
        await orchestrator.dispatch(seed.task_id)
        domain_rows = await _spec_rows(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        )
        for row in domain_rows:
            await _finalize_claim(
                engine,
                seed=seed,
                work_item_id=row.work_item_id,
                work_kind=row.work_kind,
                claim_type=ClaimType.FACT,
            )
        await _create_shadow_execution_without_edge(
            engine,
            seed=seed,
            approved_subquestion_id=subquestion_id,
            evidence_bundle_version=1,
        )
        dispatch_count_before = await _logical_dispatch_count(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        )
        spec_ids_before = {
            row.work_item_id
            for row in await _spec_rows(
                engine,
                tenant_key=seed.tenant_key,
                task_id=seed.task_id,
            )
        }

        with pytest.raises(
            OrchestratorError,
            match="WORKER_DEPENDENCY_AUTHORITY_INVALID",
        ):
            await orchestrator.dispatch(seed.task_id)

        rows_after = await _spec_rows(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        )
        assert {row.work_item_id for row in rows_after} == spec_ids_before
        assert not any(row.work_kind == "opportunity_scoring" for row in rows_after)
        assert await _logical_dispatch_count(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        ) == dispatch_count_before
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_specs_freeze_bundle_and_replay_budget_but_reject_stale_approval(
    database_url: str,
) -> None:
    seed, _ = await _seed_approved_execution_task(
        database_url,
        subquestion_count=1,
    )
    engine = create_async_engine(database_url)
    try:
        await _append_bundle_version(
            engine,
            seed=seed,
            evidence_bundle_version=2,
        )
        orchestrator = PostgresResearchOrchestrator(
            create_session_factory(engine),
            tenant_key=seed.tenant_key,
        )
        await orchestrator.dispatch(seed.task_id)
        domain_rows = await _spec_rows(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        )
        domain_hashes = {row.work_item_id: row.spec_hash for row in domain_rows}
        assert {
            WorkerExecutionSpec.model_validate_json(
                row.spec_payload_json
            ).context_seed.evidence_bundle_version
            for row in domain_rows
        } == {2}

        for row in domain_rows:
            await _finalize_claim(
                engine,
                seed=seed,
                work_item_id=row.work_item_id,
                work_kind=row.work_kind,
                claim_type=ClaimType.FACT,
                evidence_bundle_version=2,
            )

        await _append_bundle_version(
            engine,
            seed=seed,
            evidence_bundle_version=3,
        )
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE research_budgets SET spent_cost_usd = 2.5, "
                    "reserved_cost_usd = 1, updated_at = statement_timestamp() "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                ),
                {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
            )
        await orchestrator.dispatch(seed.task_id)
        replay_rows = await _spec_rows(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        )
        assert {
            row.work_item_id: row.spec_hash
            for row in replay_rows
            if row.work_kind in DOMAIN_KINDS
        } == domain_hashes
        opportunity_row = next(
            row
            for row in await _spec_rows(
                engine,
                tenant_key=seed.tenant_key,
                task_id=seed.task_id,
            )
            if row.work_kind == "opportunity_scoring"
        )
        opportunity_spec = WorkerExecutionSpec.model_validate_json(
            opportunity_row.spec_payload_json
        )
        assert opportunity_spec.context_seed.evidence_bundle_version == 2
        assert opportunity_spec.worker_input.model_budget.max_cost_usd == Decimal(
            "1.5"
        )
        assert opportunity_spec.worker_input.source_budget == 1

        await _advance_contract_without_approval(engine, seed=seed)
        with pytest.raises(OrchestratorError, match="RESEARCH_APPROVAL_STALE"):
            await orchestrator.dispatch(seed.task_id)
        assert not any(
            row.work_kind == "red_team"
            for row in await _spec_rows(
                engine,
                tenant_key=seed.tenant_key,
                task_id=seed.task_id,
            )
        )
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_partial_domain_recovery_reports_only_newly_created_dispatches(
    database_url: str,
) -> None:
    seed, (subquestion_id,) = await _seed_approved_execution_task(
        database_url,
        subquestion_count=1,
    )
    engine = create_async_engine(database_url)
    try:
        await _insert_partial_domain_execution(
            engine,
            seed=seed,
            approved_subquestion_id=subquestion_id,
        )
        orchestrator = PostgresResearchOrchestrator(
            create_session_factory(engine),
            tenant_key=seed.tenant_key,
        )

        result = await orchestrator.dispatch(seed.task_id)

        assert result.dispatched_work_items == 3
        assert len(
            await _spec_rows(
                engine,
                tenant_key=seed.tenant_key,
                task_id=seed.task_id,
            )
        ) == 4
        assert await _logical_dispatch_count(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        ) == 4
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "attack",
    ("missing", "extra", "wrong_domain", "cross_subquestion"),
)
async def test_persisted_opportunity_edges_are_only_red_team_authority(
    database_url: str,
    attack: str,
) -> None:
    seed, subquestion_ids = await _seed_approved_execution_task(
        database_url,
        subquestion_count=2,
    )
    engine = create_async_engine(database_url)
    try:
        orchestrator = PostgresResearchOrchestrator(
            create_session_factory(engine),
            tenant_key=seed.tenant_key,
        )
        await orchestrator.dispatch(seed.task_id)
        domain_rows = await _spec_rows(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        )
        domain_by_scope = {
            (row.work_kind, row.approved_subquestion_id): row for row in domain_rows
        }
        for row in domain_rows:
            await _finalize_claim(
                engine,
                seed=seed,
                work_item_id=row.work_item_id,
                work_kind=row.work_kind,
                claim_type=ClaimType.FACT,
            )
        await orchestrator.dispatch(seed.task_id)
        rows = await _spec_rows(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        )
        opportunity_rows = {
            row.approved_subquestion_id: row
            for row in rows
            if row.work_kind == "opportunity_scoring"
        }
        for row in opportunity_rows.values():
            await _finalize_claim(
                engine,
                seed=seed,
                work_item_id=row.work_item_id,
                work_kind=row.work_kind,
                claim_type=ClaimType.INFERENCE,
            )

        target = opportunity_rows[subquestion_ids[0]]
        if attack == "missing":
            missing_predecessor = domain_by_scope[
                ("channel_radar", subquestion_ids[0])
            ].work_item_id
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "ALTER TABLE research_work_item_dependencies "
                        "DISABLE TRIGGER USER"
                    )
                )
                await connection.execute(
                    text(
                        "DELETE FROM research_work_item_dependencies "
                        "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                        "AND work_item_id = :work_item_id "
                        "AND depends_on_work_item_id = :predecessor_id"
                    ),
                    {
                        "tenant_key": seed.tenant_key,
                        "task_id": seed.task_id,
                        "work_item_id": target.work_item_id,
                        "predecessor_id": missing_predecessor,
                    },
                )
                await connection.execute(
                    text(
                        "ALTER TABLE research_work_item_dependencies "
                        "ENABLE TRIGGER USER"
                    )
                )
        else:
            if attack == "extra":
                async with engine.connect() as connection:
                    database_now = await connection.scalar(
                        text("SELECT statement_timestamp()")
                    )
                assert isinstance(database_now, datetime)
                extra = await WorkItemRepository(
                    create_session_factory(engine),
                    AuditService(create_session_factory(engine)),
                ).create_once(
                    tenant_key=seed.tenant_key,
                    task_id=seed.task_id,
                    work_item_id=uuid4(),
                    work_item_key=f"dr:{seed.task_id}:extra-authority",
                    work_kind="source_query",
                    payload_hash="9" * 64,
                    max_attempts=1,
                    now=database_now,
                )
                predecessor_id = extra.work_item_id
            elif attack == "wrong_domain":
                predecessor_id = opportunity_rows[
                    subquestion_ids[1]
                ].work_item_id
            else:
                predecessor_id = domain_by_scope[
                    ("channel_radar", subquestion_ids[1])
                ].work_item_id
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "ALTER TABLE research_work_item_dependencies "
                        "DISABLE TRIGGER USER"
                    )
                )
                await connection.execute(
                    text(
                        "INSERT INTO research_work_item_dependencies "
                        "(tenant_key, task_id, work_item_id, "
                        "depends_on_work_item_id, created_at) VALUES "
                        "(:tenant_key, :task_id, :work_item_id, "
                        ":predecessor_id, statement_timestamp())"
                    ),
                    {
                        "tenant_key": seed.tenant_key,
                        "task_id": seed.task_id,
                        "work_item_id": target.work_item_id,
                        "predecessor_id": predecessor_id,
                    },
                )
                await connection.execute(
                    text(
                        "ALTER TABLE research_work_item_dependencies "
                        "ENABLE TRIGGER USER"
                    )
                )

        with pytest.raises(OrchestratorError, match="WORKER_DEPENDENCY_AUTHORITY_INVALID"):
            await orchestrator.dispatch(seed.task_id)

        assert not any(
            row.work_kind == "red_team"
            for row in await _spec_rows(
                engine,
                tenant_key=seed.tenant_key,
                task_id=seed.task_id,
            )
        )
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_persisted_red_team_edges_are_only_adjudication_authority(
    database_url: str,
) -> None:
    seed, subquestion_ids = await _seed_approved_execution_task(
        database_url,
        subquestion_count=2,
    )
    engine = create_async_engine(database_url)
    try:
        orchestrator = PostgresResearchOrchestrator(
            create_session_factory(engine),
            tenant_key=seed.tenant_key,
        )
        await orchestrator.dispatch(seed.task_id)
        domain_rows = await _spec_rows(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        )
        for row in domain_rows:
            await _finalize_claim(
                engine,
                seed=seed,
                work_item_id=row.work_item_id,
                work_kind=row.work_kind,
                claim_type=ClaimType.FACT,
            )
        await orchestrator.dispatch(seed.task_id)
        opportunity_rows = {
            row.approved_subquestion_id: row
            for row in await _spec_rows(
                engine,
                tenant_key=seed.tenant_key,
                task_id=seed.task_id,
            )
            if row.work_kind == "opportunity_scoring"
        }
        for row in opportunity_rows.values():
            await _finalize_claim(
                engine,
                seed=seed,
                work_item_id=row.work_item_id,
                work_kind=row.work_kind,
                claim_type=ClaimType.INFERENCE,
            )
        await orchestrator.dispatch(seed.task_id)
        red_team_rows = {
            row.approved_subquestion_id: row
            for row in await _spec_rows(
                engine,
                tenant_key=seed.tenant_key,
                task_id=seed.task_id,
            )
            if row.work_kind == "red_team"
        }
        for row in red_team_rows.values():
            await _set_work_item_terminated(
                engine,
                seed.tenant_key,
                row.work_item_id,
                "succeeded",
            )
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "ALTER TABLE research_work_item_dependencies "
                    "DISABLE TRIGGER USER"
                )
            )
            await connection.execute(
                text(
                    "INSERT INTO research_work_item_dependencies "
                    "(tenant_key, task_id, work_item_id, "
                    "depends_on_work_item_id, created_at) VALUES "
                    "(:tenant_key, :task_id, :work_item_id, "
                    ":predecessor_id, statement_timestamp())"
                ),
                {
                    "tenant_key": seed.tenant_key,
                    "task_id": seed.task_id,
                    "work_item_id": red_team_rows[
                        subquestion_ids[0]
                    ].work_item_id,
                    "predecessor_id": opportunity_rows[
                        subquestion_ids[1]
                    ].work_item_id,
                },
            )
            await connection.execute(
                text(
                    "ALTER TABLE research_work_item_dependencies "
                    "ENABLE TRIGGER USER"
                )
            )

        with pytest.raises(OrchestratorError, match="WORKER_DEPENDENCY_AUTHORITY_INVALID"):
            await orchestrator.dispatch(seed.task_id)
        async with engine.connect() as connection:
            adjudication_count = await connection.scalar(
                text(
                    "SELECT count(*) FROM research_work_items "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND work_kind = 'adjudication'"
                ),
                {"tenant_key": seed.tenant_key, "task_id": seed.task_id},
            )
        assert adjudication_count == 0
    finally:
        await engine.dispose()
