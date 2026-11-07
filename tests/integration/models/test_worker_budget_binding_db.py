from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID

import httpx
import pytest
from pydantic import SecretStr
from sqlalchemy import func, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine

from app.audit.service import AuditService
from app.core.types import ContractModel
from app.db.models.audit import AuditEvent
from app.db.models.evidence import ModelRun
from app.db.models.research import (
    budget_reservations,
    worker_model_outputs,
)
from app.db.session import create_session_factory
from app.models.audit import (
    DatabaseModelInvocationAuditSink,
    DatabaseTypedModelOutputReplay,
    ModelOutputReplayConflict,
)
from app.models.contracts import ModelRequest
from app.models.openai_compatible import ModelGatewayError, OpenAICompatibleModelGateway
from app.research import budget as budget_module
from app.research.orchestrator import PostgresResearchOrchestrator
from app.tasks.work_items import WorkItemClaim, WorkItemRepository
from app.workers.contracts import WorkerExecutionSpec
from tests.integration.db.test_m1a_evidence_integrity_schema import _database_at
from tests.integration.research.test_orchestrator_execution_specs import (
    _seed_approved_execution_task,
    _spec_rows,
)


class WorkerDraft(ContractModel):
    label: str
    score: int


class FailingAuditService(AuditService):
    async def append_in_session(self, session: object, draft: object) -> object:
        del session, draft
        raise RuntimeError("simulated terminal audit rollback")


async def _running_workers(
    database_url: str,
    *,
    count: int,
    max_cost_usd: Decimal,
    source_limit: int = 1,
    work_kinds: tuple[str, ...] | None = None,
) -> tuple[
    AsyncEngine,
    async_sessionmaker,
    str,
    UUID,
    tuple[tuple[WorkItemClaim, WorkerExecutionSpec], ...],
]:
    seed, _ = await _seed_approved_execution_task(database_url, subquestion_count=1)
    engine = create_async_engine(database_url)
    session_factory = create_session_factory(engine)
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "UPDATE research_budgets SET max_cost_usd = :max_cost, "
                "reserved_cost_usd = 0, spent_cost_usd = 0, "
                "source_limit = :source_limit, reserved_source_slots = 0, "
                "consumed_source_slots = 0, updated_at = statement_timestamp() "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id"
            ),
            {
                "tenant_key": seed.tenant_key,
                "task_id": seed.task_id,
                "max_cost": max_cost_usd,
                "source_limit": source_limit,
            },
        )
    await PostgresResearchOrchestrator(
        session_factory,
        tenant_key=seed.tenant_key,
    ).dispatch(seed.task_id)
    rows = await _spec_rows(
        engine,
        tenant_key=seed.tenant_key,
        task_id=seed.task_id,
    )
    repository = WorkItemRepository(session_factory, AuditService(session_factory))
    claimed: list[tuple[WorkItemClaim, WorkerExecutionSpec]] = []
    selected_rows = (
        rows if work_kinds is None else [row for row in rows if row.work_kind in work_kinds]
    )
    for index, row in enumerate(selected_rows[:count]):
        claim = await repository.claim(
            work_item_id=row.work_item_id,
            worker_id=f"host:delivery-{index}",
            now=datetime.now(UTC),
            lease_duration=timedelta(minutes=5),
        )
        assert claim.worker_run_id is not None
        spec = WorkerExecutionSpec.model_validate_json(row.spec_payload_json)
        claimed.append((claim, spec))
    return engine, session_factory, seed.tenant_key, seed.task_id, tuple(claimed)


def _request(claim: WorkItemClaim, spec: WorkerExecutionSpec) -> ModelRequest:
    return ModelRequest(
        request_id=claim.worker_run_id,
        tenant_key=claim.tenant_key,
        task_id=claim.task_id,
        model_name="approved-model",
        prompt_template_version=f"{spec.work_kind}@1",
        output_schema_version="worker-draft@1",
        input_hash="a" * 64,
        prompt=SecretStr("exact stable worker prompt"),
        input_source_ids=spec.worker_input.allowed_source_ids,
        credential_id=None,
        budget=spec.worker_input.model_budget,
    )


def _provider(counter: list[int], *, status_code: int = 200) -> httpx.MockTransport:
    def handler(_: httpx.Request) -> httpx.Response:
        counter[0] += 1
        if status_code != 200:
            return httpx.Response(status_code, json={"error": "safe failure"})
        return httpx.Response(
            200,
            json={
                "model": "approved-model@revision-a",
                "choices": [{"message": {"content": '{"label":"relevant","score":9}'}}],
                "usage": {
                    "prompt_tokens": 10,
                    "completion_tokens": 4,
                    "total_tokens": 14,
                },
            },
        )

    return httpx.MockTransport(handler)


def _budget_authority(session_factory: async_sessionmaker, tenant_key: str) -> object:
    authority_type = budget_module.PostgresWorkerModelBudgetAuthority  # type: ignore[attr-defined]
    return authority_type(session_factory, tenant_key=tenant_key)


async def _gateway(
    *,
    session_factory: async_sessionmaker,
    tenant_key: str,
    provider_calls: list[int],
    audit_service: AuditService | None = None,
    status_code: int = 200,
) -> tuple[OpenAICompatibleModelGateway, httpx.AsyncClient]:
    client = httpx.AsyncClient(
        base_url="https://approved-model.example.test",
        transport=_provider(provider_calls, status_code=status_code),
    )
    sink = DatabaseModelInvocationAuditSink(
        session_factory,
        audit_service or AuditService(session_factory),
    )
    return (
        OpenAICompatibleModelGateway(
            client=client,
            api_key=SecretStr("secret"),
            provider="approved-provider",
            input_cost_per_million_usd=Decimal("1"),
            output_cost_per_million_usd=Decimal("1"),
            audit_sink=sink,
            typed_output_replay=DatabaseTypedModelOutputReplay(session_factory),
            budget_authority=_budget_authority(session_factory, tenant_key),
        ),
        client,
    )


async def _expire_and_reclaim(
    session_factory: async_sessionmaker,
    claim: WorkItemClaim,
) -> WorkItemClaim:
    repository = WorkItemRepository(
        session_factory,
        AuditService(session_factory),
    )
    assert claim.lease_owner is not None
    now = datetime.now(UTC)
    await repository.fail(
        claim,
        worker_id=claim.lease_owner,
        now=now,
        retryable=True,
        retry_delay=timedelta(0),
        safe_error_code="MODEL_RETRY_TEST",
    )
    return await repository.claim(
        work_item_id=claim.work_item_id,
        worker_id="host:delivery-retry",
        now=now,
        lease_duration=timedelta(minutes=5),
    )


def test_model_success_survives_ledger_rollback_and_replays_on_new_attempt() -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):

        async def exercise() -> None:
            engine, session_factory, tenant_key, _task_id, workers = await _running_workers(
                database_url,
                count=1,
                max_cost_usd=Decimal("2"),
            )
            try:
                claim, spec = workers[0]
                provider_calls = [0]
                gateway, client = await _gateway(
                    session_factory=session_factory,
                    tenant_key=tenant_key,
                    provider_calls=provider_calls,
                )
                async with client:
                    assert await gateway.generate_structured(
                        _request(claim, spec),
                        WorkerDraft,
                        execution_spec_hash=claim.payload_hash,
                    ) == WorkerDraft(label="relevant", score=9)
                    async with session_factory() as session:
                        assert (
                            await session.scalar(text("SELECT count(*) FROM worker_output_commits"))
                            == 0
                        )

                    retry = await _expire_and_reclaim(session_factory, claim)
                    retry_request = _request(retry, spec)
                    assert await gateway.generate_structured(
                        retry_request,
                        WorkerDraft,
                        execution_spec_hash=retry.payload_hash,
                    ) == WorkerDraft(label="relevant", score=9)

                async with session_factory() as session:
                    assert provider_calls == [1]
                    assert (
                        await session.scalar(
                            select(func.count())
                            .select_from(ModelRun)
                            .where(
                                ModelRun.tenant_key == claim.tenant_key,
                                ModelRun.task_id == claim.task_id,
                                ModelRun.work_item_id == claim.work_item_id,
                                ModelRun.request_id == claim.worker_run_id,
                            )
                        )
                        == 1
                    )
                    assert (
                        await session.scalar(
                            select(func.count())
                            .select_from(ModelRun)
                            .where(
                                ModelRun.tenant_key == retry.tenant_key,
                                ModelRun.task_id == retry.task_id,
                                ModelRun.work_item_id == retry.work_item_id,
                                ModelRun.request_id == retry.worker_run_id,
                            )
                        )
                        == 0
                    )
                    assert (
                        await session.scalar(
                            select(func.count())
                            .select_from(worker_model_outputs)
                            .where(
                                worker_model_outputs.c.tenant_key == claim.tenant_key,
                                worker_model_outputs.c.task_id == claim.task_id,
                                worker_model_outputs.c.work_item_id == claim.work_item_id,
                                worker_model_outputs.c.execution_spec_hash == claim.payload_hash,
                            )
                        )
                        == 1
                    )
                    assert (
                        await session.scalar(
                            text(
                                "SELECT count(*) FROM worker_model_output_uses "
                                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                                "AND work_item_id = :work_item_id"
                            ),
                            {
                                "tenant_key": claim.tenant_key,
                                "task_id": claim.task_id,
                                "work_item_id": claim.work_item_id,
                            },
                        )
                        == 2
                    )
                    assert (
                        await session.scalar(
                            select(func.count())
                            .select_from(budget_reservations)
                            .where(
                                budget_reservations.c.tenant_key == claim.tenant_key,
                                budget_reservations.c.task_id == claim.task_id,
                                budget_reservations.c.work_item_id == claim.work_item_id,
                            )
                        )
                        == 1
                    )
            finally:
                await engine.dispose()

        asyncio.run(exercise())


def test_retry_binding_mutations_conflict_before_reserve_or_provider() -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):

        async def exercise() -> None:
            engine, session_factory, tenant_key, _task_id, workers = await _running_workers(
                database_url,
                count=1,
                max_cost_usd=Decimal("2"),
            )
            try:
                claim, spec = workers[0]
                provider_calls = [0]
                gateway, client = await _gateway(
                    session_factory=session_factory,
                    tenant_key=tenant_key,
                    provider_calls=provider_calls,
                )
                async with client:
                    await gateway.generate_structured(
                        _request(claim, spec),
                        WorkerDraft,
                        execution_spec_hash=claim.payload_hash,
                    )
                    retry = await _expire_and_reclaim(session_factory, claim)
                    exact = _request(retry, spec)
                    for changed, spec_hash in (
                        (exact.model_copy(update={"input_hash": "b" * 64}), retry.payload_hash),
                        (
                            exact.model_copy(
                                update={"prompt": SecretStr("changed stable worker prompt")}
                            ),
                            retry.payload_hash,
                        ),
                        (exact.model_copy(update={"input_source_ids": ()}), retry.payload_hash),
                        (exact, "f" * 64),
                    ):
                        with pytest.raises(
                            ModelOutputReplayConflict,
                            match="MODEL_REPLAY_CONFLICT",
                        ):
                            await gateway.generate_structured(
                                changed,
                                WorkerDraft,
                                execution_spec_hash=spec_hash,
                            )
                    newer = await _expire_and_reclaim(session_factory, retry)
                    assert newer.attempt == retry.attempt + 1
                    with pytest.raises(
                        ModelOutputReplayConflict,
                        match="MODEL_REPLAY_CONFLICT",
                    ):
                        await gateway.generate_structured(
                            exact,
                            WorkerDraft,
                            execution_spec_hash=retry.payload_hash,
                        )
                assert provider_calls == [1]
                async with session_factory() as session:
                    assert (
                        await session.scalar(select(func.count()).select_from(budget_reservations))
                        == 1
                    )
                with pytest.raises(DBAPIError) as mutated_reservation:
                    async with engine.begin() as connection:
                        await connection.execute(
                            text(
                                "UPDATE budget_reservations SET "
                                "execution_spec_hash = :wrong_hash "
                                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                                "AND work_item_id = :work_item_id"
                            ),
                            {
                                "wrong_hash": "f" * 64,
                                "tenant_key": retry.tenant_key,
                                "task_id": retry.task_id,
                                "work_item_id": retry.work_item_id,
                            },
                        )
                assert getattr(mutated_reservation.value.orig, "sqlstate", None) == "55000"
            finally:
                await engine.dispose()

        asyncio.run(exercise())


def test_failed_attempt_can_reserve_new_worker_attempt_once() -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):

        async def exercise() -> None:
            engine, session_factory, tenant_key, task_id, workers = await _running_workers(
                database_url,
                count=1,
                max_cost_usd=Decimal("2"),
            )
            try:
                first_claim, spec = workers[0]
                assert first_claim.worker_run_id is not None
                failed_calls = [0]
                failed_gateway, failed_client = await _gateway(
                    session_factory=session_factory,
                    tenant_key=tenant_key,
                    provider_calls=failed_calls,
                    status_code=503,
                )
                async with failed_client:
                    with pytest.raises(ModelGatewayError, match="MODEL_PROVIDER_ERROR"):
                        await failed_gateway.generate_structured(
                            _request(first_claim, spec),
                            WorkerDraft,
                            execution_spec_hash=first_claim.payload_hash,
                        )

                second_claim = await _expire_and_reclaim(session_factory, first_claim)
                assert second_claim.worker_run_id is not None
                assert second_claim.attempt == first_claim.attempt + 1
                succeeded_calls = [0]
                succeeded_gateway, succeeded_client = await _gateway(
                    session_factory=session_factory,
                    tenant_key=tenant_key,
                    provider_calls=succeeded_calls,
                )
                second_request = _request(second_claim, spec)
                async with succeeded_client:
                    assert await succeeded_gateway.generate_structured(
                        second_request,
                        WorkerDraft,
                        execution_spec_hash=second_claim.payload_hash,
                    ) == WorkerDraft(label="relevant", score=9)
                    assert await succeeded_gateway.generate_structured(
                        second_request,
                        WorkerDraft,
                        execution_spec_hash=second_claim.payload_hash,
                    ) == WorkerDraft(label="relevant", score=9)

                assert failed_calls == [1]
                assert succeeded_calls == [1]
                async with session_factory() as session:
                    runs = tuple(
                        (
                            await session.execute(
                                select(
                                    ModelRun.request_id,
                                    ModelRun.status,
                                    ModelRun.work_item_id,
                                    ModelRun.execution_spec_hash,
                                    ModelRun.budget_reservation_id,
                                )
                                .where(
                                    ModelRun.tenant_key == tenant_key,
                                    ModelRun.task_id == task_id,
                                    ModelRun.work_item_id == first_claim.work_item_id,
                                    ModelRun.request_id.in_(
                                        (
                                            first_claim.worker_run_id,
                                            second_claim.worker_run_id,
                                        )
                                    ),
                                )
                                .order_by(ModelRun.started_at)
                            )
                        ).mappings()
                    )
                    assert tuple((row.request_id, row.status) for row in runs) == (
                        (first_claim.worker_run_id, "failed"),
                        (second_claim.worker_run_id, "succeeded"),
                    )
                    assert all(row.work_item_id == first_claim.work_item_id for row in runs)
                    assert all(row.execution_spec_hash == first_claim.payload_hash for row in runs)
                    assert all(row.budget_reservation_id is not None for row in runs)
                    reservations = tuple(
                        (
                            await session.execute(
                                select(
                                    budget_reservations.c.worker_run_id,
                                    budget_reservations.c.status,
                                    budget_reservations.c.source_slots,
                                )
                                .where(
                                    budget_reservations.c.tenant_key == tenant_key,
                                    budget_reservations.c.task_id == task_id,
                                    budget_reservations.c.work_item_id == first_claim.work_item_id,
                                )
                                .order_by(budget_reservations.c.created_at)
                            )
                        ).mappings()
                    )
                    assert tuple(
                        (row.worker_run_id, row.status, row.source_slots) for row in reservations
                    ) == (
                        (first_claim.worker_run_id, "settled", 1),
                        (second_claim.worker_run_id, "settled", 0),
                    )
                    assert (
                        await session.scalar(
                            select(func.count())
                            .select_from(worker_model_outputs)
                            .where(
                                worker_model_outputs.c.tenant_key == tenant_key,
                                worker_model_outputs.c.task_id == task_id,
                                worker_model_outputs.c.work_item_id == first_claim.work_item_id,
                                worker_model_outputs.c.execution_spec_hash
                                == first_claim.payload_hash,
                            )
                        )
                        == 1
                    )
                    assert (
                        await session.scalar(
                            text(
                                "SELECT count(*) FROM research_bundle_budget_reservations "
                                "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                            ),
                            {"tenant_key": tenant_key, "task_id": task_id},
                        )
                        == 1
                    )
            finally:
                await engine.dispose()

        asyncio.run(exercise())


def test_concurrent_worker_budget_and_bundle_sources_are_reserved_once() -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):

        async def exercise() -> None:
            engine, session_factory, tenant_key, task_id, workers = await _running_workers(
                database_url,
                count=2,
                max_cost_usd=Decimal("1"),
            )
            try:
                provider_calls = [0]
                gateway, client = await _gateway(
                    session_factory=session_factory,
                    tenant_key=tenant_key,
                    provider_calls=provider_calls,
                )
                async with client:
                    results = await asyncio.gather(
                        *(
                            gateway.generate_structured(
                                _request(claim, spec),
                                WorkerDraft,
                                execution_spec_hash=claim.payload_hash,
                            )
                            for claim, spec in workers
                        ),
                        return_exceptions=True,
                    )
                assert sum(isinstance(result, WorkerDraft) for result in results) == 1
                assert sum(isinstance(result, ModelGatewayError) for result in results) == 1
                assert provider_calls == [1]
                async with session_factory() as session:
                    budget = (
                        await session.execute(
                            text(
                                "SELECT reserved_cost_usd, spent_cost_usd, "
                                "reserved_source_slots, consumed_source_slots "
                                "FROM research_budgets WHERE tenant_key = :tenant_key "
                                "AND task_id = :task_id"
                            ),
                            {"tenant_key": tenant_key, "task_id": task_id},
                        )
                    ).one()
                    assert budget.reserved_cost_usd + budget.spent_cost_usd <= Decimal("1")
                    assert budget.reserved_source_slots + budget.consumed_source_slots == 1
                    assert (
                        await session.scalar(
                            text("SELECT count(*) FROM research_bundle_budget_reservations")
                        )
                        == 1
                    )
            finally:
                await engine.dispose()

        asyncio.run(exercise())


def test_provider_failure_settles_but_audit_rollback_keeps_worst_case_reserved() -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):

        async def exercise() -> None:
            engine, session_factory, tenant_key, _task_id, workers = await _running_workers(
                database_url,
                count=2,
                max_cost_usd=Decimal("2"),
            )
            try:
                failed_claim, failed_spec = workers[0]
                failed_calls = [0]
                failed_gateway, failed_client = await _gateway(
                    session_factory=session_factory,
                    tenant_key=tenant_key,
                    provider_calls=failed_calls,
                    status_code=503,
                )
                async with failed_client:
                    with pytest.raises(ModelGatewayError, match="MODEL_PROVIDER_ERROR"):
                        await failed_gateway.generate_structured(
                            _request(failed_claim, failed_spec),
                            WorkerDraft,
                            execution_spec_hash=failed_claim.payload_hash,
                        )

                rollback_claim, rollback_spec = workers[1]
                rollback_calls = [0]
                rollback_gateway, rollback_client = await _gateway(
                    session_factory=session_factory,
                    tenant_key=tenant_key,
                    provider_calls=rollback_calls,
                    audit_service=FailingAuditService(session_factory),
                )
                async with rollback_client:
                    with pytest.raises(
                        RuntimeError,
                        match="simulated terminal audit rollback",
                    ):
                        await rollback_gateway.generate_structured(
                            _request(rollback_claim, rollback_spec),
                            WorkerDraft,
                            execution_spec_hash=rollback_claim.payload_hash,
                        )

                async with session_factory() as session:
                    assert failed_calls == [1]
                    assert rollback_calls == [1]
                    failed_model_run_id = await session.scalar(
                        select(ModelRun.model_run_id).where(
                            ModelRun.tenant_key == failed_claim.tenant_key,
                            ModelRun.task_id == failed_claim.task_id,
                            ModelRun.work_item_id == failed_claim.work_item_id,
                            ModelRun.request_id == failed_claim.worker_run_id,
                        )
                    )
                    assert failed_model_run_id is not None
                    assert (
                        await session.scalar(
                            select(func.count())
                            .select_from(ModelRun)
                            .where(
                                ModelRun.tenant_key == rollback_claim.tenant_key,
                                ModelRun.task_id == rollback_claim.task_id,
                                ModelRun.work_item_id == rollback_claim.work_item_id,
                                ModelRun.request_id == rollback_claim.worker_run_id,
                            )
                        )
                        == 0
                    )
                    assert (
                        await session.scalar(
                            select(func.count())
                            .select_from(AuditEvent)
                            .where(
                                AuditEvent.tenant_key == failed_claim.tenant_key,
                                AuditEvent.model_run_id == failed_model_run_id,
                            )
                        )
                        == 1
                    )
                    assert (
                        await session.scalar(
                            select(func.count())
                            .select_from(worker_model_outputs)
                            .where(
                                worker_model_outputs.c.tenant_key == failed_claim.tenant_key,
                                worker_model_outputs.c.task_id == failed_claim.task_id,
                                worker_model_outputs.c.work_item_id.in_(
                                    (
                                        failed_claim.work_item_id,
                                        rollback_claim.work_item_id,
                                    )
                                ),
                            )
                        )
                        == 0
                    )
                    statuses = tuple(
                        (
                            await session.execute(
                                select(budget_reservations.c.status)
                                .where(
                                    budget_reservations.c.tenant_key == failed_claim.tenant_key,
                                    budget_reservations.c.task_id == failed_claim.task_id,
                                    budget_reservations.c.work_item_id.in_(
                                        (
                                            failed_claim.work_item_id,
                                            rollback_claim.work_item_id,
                                        )
                                    ),
                                )
                                .order_by(budget_reservations.c.created_at)
                            )
                        ).scalars()
                    )
                    assert statuses == ("settled", "reserved")
            finally:
                await engine.dispose()

        asyncio.run(exercise())


def test_cost_affordable_workers_reuse_bundle_source_charge_once() -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):

        async def exercise() -> None:
            engine, session_factory, tenant_key, task_id, workers = await _running_workers(
                database_url,
                count=2,
                max_cost_usd=Decimal("4"),
                work_kinds=("competitor_research", "content_analysis"),
            )
            try:
                assert {spec.work_kind for _, spec in workers} == {
                    "competitor_research",
                    "content_analysis",
                }
                assert all(
                    spec.worker_input.model_budget.max_cost_usd == Decimal("2")
                    for _, spec in workers
                )
                provider_calls = [0]
                gateway, client = await _gateway(
                    session_factory=session_factory,
                    tenant_key=tenant_key,
                    provider_calls=provider_calls,
                )
                async with client:
                    results = await asyncio.gather(
                        *(
                            gateway.generate_structured(
                                _request(claim, spec),
                                WorkerDraft,
                                execution_spec_hash=claim.payload_hash,
                            )
                            for claim, spec in workers
                        )
                    )
                assert results == [
                    WorkerDraft(label="relevant", score=9),
                    WorkerDraft(label="relevant", score=9),
                ]
                assert provider_calls == [2]
                async with session_factory() as session:
                    assert (
                        await session.scalar(select(func.count()).select_from(budget_reservations))
                        == 2
                    )
                    assert (
                        await session.scalar(
                            text("SELECT count(*) FROM research_bundle_budget_reservations")
                        )
                        == 1
                    )
                    budget = (
                        await session.execute(
                            text(
                                "SELECT reserved_source_slots, consumed_source_slots "
                                "FROM research_budgets WHERE tenant_key = :tenant_key "
                                "AND task_id = :task_id"
                            ),
                            {"tenant_key": tenant_key, "task_id": task_id},
                        )
                    ).one()
                    assert budget.reserved_source_slots == 0
                    assert budget.consumed_source_slots == 1
            finally:
                await engine.dispose()

        asyncio.run(exercise())


def test_legacy_reservation_cannot_be_promoted_to_worker_binding() -> None:
    with _database_at("0018_m1a_worker_execution") as (database_url, _config):

        async def exercise() -> None:
            engine, session_factory, tenant_key, task_id, workers = await _running_workers(
                database_url,
                count=1,
                max_cost_usd=Decimal("2"),
            )
            try:
                claim, spec = workers[0]
                store_type = budget_module.PostgresBudgetStore
                legacy = await store_type(
                    session_factory,
                    tenant_key=tenant_key,
                ).reserve(
                    task_id,
                    "legacy-generic-reservation",
                    Decimal("1"),
                )
                assert not isinstance(legacy, budget_module.BudgetDenied)
                with pytest.raises(DBAPIError) as promoted:
                    async with engine.begin() as connection:
                        await connection.execute(
                            text(
                                "UPDATE budget_reservations SET "
                                "operation_key = :operation_key, "
                                "work_item_id = :work_item_id, "
                                "worker_run_id = :worker_run_id, attempt = :attempt, "
                                "execution_spec_hash = :spec_hash, "
                                "worker_model_policy_hash = :policy_hash, "
                                "evidence_bundle_version = :bundle_version, "
                                "source_slots = 1 "
                                "WHERE tenant_key = :tenant_key "
                                "AND reservation_id = :reservation_id"
                            ),
                            {
                                "operation_key": f"worker-model:{claim.worker_run_id}",
                                "work_item_id": claim.work_item_id,
                                "worker_run_id": claim.worker_run_id,
                                "attempt": claim.attempt,
                                "spec_hash": claim.payload_hash,
                                "policy_hash": spec.worker_model_policy_hash,
                                "bundle_version": spec.context_seed.evidence_bundle_version,
                                "tenant_key": tenant_key,
                                "reservation_id": legacy.reservation_id,
                            },
                        )
                assert getattr(promoted.value.orig, "sqlstate", None) == "55000"
            finally:
                await engine.dispose()

        asyncio.run(exercise())
