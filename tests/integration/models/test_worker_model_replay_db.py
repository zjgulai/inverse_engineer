from __future__ import annotations

import asyncio
import hashlib
import os
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

import httpx
import pytest
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from app.audit.service import AuditService
from app.core.types import ContractModel
from app.db.models.audit import AuditEvent
from app.db.models.evidence import ModelRun
from app.db.models.research import budget_reservations, worker_model_outputs
from app.db.session import create_session_factory
from app.models.audit import (
    DatabaseModelInvocationAuditSink,
    DatabaseTypedModelOutputReplay,
    ModelInvocationAudit,
    ModelOutputReplayConflict,
)
from app.models.contracts import (
    ModelBudget,
    ModelRequest,
    ModelRunRecord,
    canonical_typed_model_output,
)
from app.models.openai_compatible import (
    ModelGatewayError,
    OpenAICompatibleModelGateway,
)
from app.research.budget import PostgresWorkerModelBudgetAuthority
from app.workers.contracts import (
    WorkerExecutionContextSeed,
    WorkerExecutionSpec,
    WorkerInput,
    canonical_worker_execution_spec_hash,
    canonical_worker_execution_spec_json,
)
from tests.integration.database_utils import temporary_test_database_url
from tests.integration.models.test_model_audit_sink import (
    LOCAL_TEST_DATABASE_URL,
    _seed_task,
)
from tests.integration.research.test_orchestrator_execution_specs import (
    _seed_approved_execution_task,
)

NOW = datetime(2026, 8, 13, 20, tzinfo=UTC)


class WorkerDraft(ContractModel):
    label: str
    score: int


async def _seed_terminal_worker(
    database_url: str,
) -> tuple[object, str, UUID, UUID]:
    engine, tenant_key, task_id = await _seed_task(database_url)
    work_item_id = uuid4()
    worker_run_id = uuid4()
    lease_generation = uuid4()
    session_factory = create_session_factory(engine)
    async with session_factory() as session, session.begin():
        await session.execute(
            text(
                "INSERT INTO research_work_items "
                "(tenant_key, work_item_id, task_id, work_item_key, work_kind, "
                "state, payload_hash, attempt, max_attempts) VALUES "
                "(:tenant_key, :work_item_id, :task_id, :work_item_key, 'worker', "
                "'pending', :payload_hash, 1, 3)"
            ),
            {
                "tenant_key": tenant_key,
                "work_item_id": work_item_id,
                "task_id": task_id,
                "work_item_key": f"worker-{worker_run_id}",
                "payload_hash": "a" * 64,
            },
        )
        await session.execute(
            text(
                "UPDATE research_work_items SET state = 'running', "
                "lease_owner = 'channel_radar', lease_generation = :lease_generation, "
                "lease_expires_at = statement_timestamp() + interval '5 minutes', "
                "last_heartbeat_at = statement_timestamp(), "
                "started_at = statement_timestamp(), dispatch_ready_at = NULL "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                "AND work_item_id = :work_item_id"
            ),
            {
                "tenant_key": tenant_key,
                "task_id": task_id,
                "work_item_id": work_item_id,
                "lease_generation": lease_generation,
            },
        )
        await session.execute(
            text(
                "INSERT INTO research_worker_runs "
                "(tenant_key, worker_run_id, task_id, work_item_id, worker_name, "
                "attempt, status, input_hash) VALUES "
                "(:tenant_key, :worker_run_id, :task_id, :work_item_id, "
                "'channel_radar', 1, 'running', :input_hash)"
            ),
            {
                "tenant_key": tenant_key,
                "worker_run_id": worker_run_id,
                "task_id": task_id,
                "work_item_id": work_item_id,
                "input_hash": "a" * 64,
            },
        )
        await session.execute(
            text(
                "UPDATE research_work_items SET state = 'succeeded', "
                "lease_owner = NULL, lease_generation = NULL, lease_expires_at = NULL, "
                "finished_at = statement_timestamp(), result_hash = :result_hash "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                "AND work_item_id = :work_item_id"
            ),
            {
                "tenant_key": tenant_key,
                "task_id": task_id,
                "work_item_id": work_item_id,
                "result_hash": "b" * 64,
            },
        )
        await session.execute(
            text(
                "UPDATE research_worker_runs SET status = 'succeeded', "
                "output_hash = :output_hash, finished_at = statement_timestamp() "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                "AND worker_run_id = :worker_run_id"
            ),
            {
                "tenant_key": tenant_key,
                "task_id": task_id,
                "worker_run_id": worker_run_id,
                "output_hash": "b" * 64,
            },
        )
    return engine, tenant_key, task_id, worker_run_id


def _request(tenant_key: str, task_id: UUID, worker_run_id: UUID) -> ModelRequest:
    return ModelRequest(
        request_id=worker_run_id,
        tenant_key=tenant_key,
        task_id=task_id,
        model_name="approved-model",
        prompt_template_version="channel-radar@1",
        output_schema_version="worker-draft@1",
        input_hash="a" * 64,
        prompt=SecretStr("exact evidence-bound prompt"),
        input_source_ids=(UUID("00000000-0000-4800-8000-000000000001"),),
        credential_id=None,
        budget=ModelBudget(
            max_input_tokens=1_000,
            max_output_tokens=100,
            max_cost_usd=Decimal("1"),
            max_wall_seconds=15,
        ),
    )


def _audit(
    request: ModelRequest,
    *,
    execution_spec_hash: str | None = None,
    budget_reservation_id: UUID | None = None,
) -> ModelInvocationAudit:
    typed_output = canonical_typed_model_output(
        WorkerDraft(label="relevant", score=9),
        schema_version="worker-draft@1",
    )
    run = ModelRunRecord(
        model_run_id=uuid4(),
        request_id=request.request_id,
        tenant_key=request.tenant_key,
        task_id=request.task_id,
        provider="approved-provider",
        model_name=request.model_name,
        model_revision="approved-model@revision-a",
        status="succeeded",
        prompt_template_version=request.prompt_template_version,
        input_source_ids=request.input_source_ids,
        input_hash=request.input_hash,
        output_hash=typed_output.output_hash,
        input_tokens=10,
        output_tokens=4,
        cost_usd=Decimal("0.000014"),
        latency_ms=20,
        structured_output_valid=True,
        safe_error_code=None,
        started_at=NOW,
        finished_at=NOW,
    )
    return ModelInvocationAudit(
        run=run,
        latency_ms=20,
        structured_output_valid=True,
        safe_error_code=None,
        execution_spec_hash=execution_spec_hash,
        budget_reservation_id=budget_reservation_id,
        prompt_hash=hashlib.sha256(request.prompt.get_secret_value().encode("utf-8")).hexdigest(),
        typed_output=typed_output,
    )


async def _exercise_replay(database_url: str) -> None:
    (
        engine,
        tenant_key,
        task_id,
        work_item_id,
        worker_run_id,
        source_id,
        spec_hash,
    ) = await _seed_execution_spec_worker(database_url)
    request = _request(tenant_key, task_id, worker_run_id).model_copy(
        update={"input_source_ids": (source_id,)}
    )
    session_factory = create_session_factory(engine)
    sink = DatabaseModelInvocationAuditSink(
        session_factory,
        AuditService(session_factory),
    )
    audit = _audit(request, execution_spec_hash=spec_hash)
    authority = PostgresWorkerModelBudgetAuthority(
        session_factory,
        tenant_key=tenant_key,
    )
    reservation_id = await authority.reserve_worker_model(
        request,
        execution_spec_hash=spec_hash,
    )
    audit = audit.model_copy(update={"budget_reservation_id": reservation_id})

    await sink.record(audit)
    await sink.record(
        audit.model_copy(update={"run": audit.run.model_copy(update={"model_run_id": uuid4()})})
    )

    replay = DatabaseTypedModelOutputReplay(session_factory)
    provider_calls = 0

    def provider_must_not_run(_: httpx.Request) -> httpx.Response:
        nonlocal provider_calls
        provider_calls += 1
        raise AssertionError("exact replay/conflict must precede provider invocation")

    async with httpx.AsyncClient(
        base_url="https://approved-model.example.test",
        transport=httpx.MockTransport(provider_must_not_run),
    ) as client:
        gateway = OpenAICompatibleModelGateway(
            client=client,
            api_key=SecretStr("secret"),
            provider="approved-provider",
            input_cost_per_million_usd=Decimal("1"),
            output_cost_per_million_usd=Decimal("1"),
            audit_sink=sink,
            typed_output_replay=replay,
            budget_authority=authority,
        )
        assert await gateway.generate_structured(
            request,
            WorkerDraft,
            execution_spec_hash=spec_hash,
        ) == WorkerDraft(label="relevant", score=9)
        for changed in (
            request.model_copy(update={"input_hash": "c" * 64}),
            request.model_copy(update={"output_schema_version": "worker-draft@2"}),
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
    assert provider_calls == 0

    async with session_factory() as session:
        model_run_id = await session.scalar(
            select(ModelRun.model_run_id).where(
                ModelRun.tenant_key == tenant_key,
                ModelRun.request_id == worker_run_id,
                ModelRun.work_item_id == work_item_id,
            )
        )
        assert model_run_id == audit.run.model_run_id
        assert (
            await session.scalar(
                select(func.count())
                .select_from(worker_model_outputs)
                .where(
                    worker_model_outputs.c.tenant_key == tenant_key,
                    worker_model_outputs.c.task_id == task_id,
                    worker_model_outputs.c.work_item_id == work_item_id,
                    worker_model_outputs.c.execution_spec_hash == spec_hash,
                )
            )
            == 1
        )
        assert (
            await session.scalar(
                select(func.count())
                .select_from(AuditEvent)
                .where(
                    AuditEvent.tenant_key == tenant_key,
                    AuditEvent.model_run_id == model_run_id,
                )
            )
            == 1
        )

    async with session_factory() as session, session.begin():
        await session.execute(
            text(
                "ALTER TABLE worker_model_outputs DISABLE TRIGGER worker_model_outputs_append_only"
            )
        )
        await session.execute(
            text(
                "UPDATE worker_model_outputs SET "
                "output_schema_version = 'corrupt@1', "
                'output_payload = \'{"label":"relevant","score":"nine"}\'::jsonb, '
                "output_hash = :output_hash "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                "AND work_item_id = :work_item_id"
            ),
            {
                "output_hash": "d" * 64,
                "tenant_key": tenant_key,
                "task_id": task_id,
                "work_item_id": work_item_id,
            },
        )
        await session.execute(
            text("ALTER TABLE worker_model_outputs ENABLE TRIGGER worker_model_outputs_append_only")
        )
    with pytest.raises(ModelOutputReplayConflict, match="MODEL_REPLAY_CONFLICT"):
        await replay.load(
            request,
            WorkerDraft,
            execution_spec_hash=spec_hash,
        )
    await engine.dispose()


class FailingAuditService(AuditService):
    async def append_in_session(
        self,
        session: AsyncSession,
        draft: object,
    ) -> object:
        raise RuntimeError("simulated audit failure")


async def _exercise_atomic_failure(database_url: str) -> None:
    (
        engine,
        tenant_key,
        task_id,
        work_item_id,
        worker_run_id,
        source_id,
        spec_hash,
    ) = await _seed_execution_spec_worker(database_url)
    request = _request(tenant_key, task_id, worker_run_id).model_copy(
        update={"input_source_ids": (source_id,)}
    )
    session_factory = create_session_factory(engine)
    sink = DatabaseModelInvocationAuditSink(
        session_factory,
        FailingAuditService(session_factory),
    )
    authority = PostgresWorkerModelBudgetAuthority(
        session_factory,
        tenant_key=tenant_key,
    )
    reservation_id = await authority.reserve_worker_model(
        request,
        execution_spec_hash=spec_hash,
    )
    failed_audit = _audit(
        request,
        execution_spec_hash=spec_hash,
        budget_reservation_id=reservation_id,
    )
    with pytest.raises(RuntimeError, match="simulated audit failure"):
        await sink.record(failed_audit)

    async with session_factory() as session:
        assert (
            await session.scalar(
                select(func.count())
                .select_from(ModelRun)
                .where(
                    ModelRun.tenant_key == tenant_key,
                    ModelRun.request_id == worker_run_id,
                    ModelRun.work_item_id == work_item_id,
                )
            )
            == 0
        )
        assert (
            await session.scalar(
                select(func.count())
                .select_from(worker_model_outputs)
                .where(
                    worker_model_outputs.c.tenant_key == tenant_key,
                    worker_model_outputs.c.task_id == task_id,
                    worker_model_outputs.c.work_item_id == work_item_id,
                    worker_model_outputs.c.execution_spec_hash == spec_hash,
                )
            )
            == 0
        )
        assert (
            await session.scalar(
                select(func.count())
                .select_from(AuditEvent)
                .where(
                    AuditEvent.tenant_key == tenant_key,
                    AuditEvent.model_run_id == failed_audit.run.model_run_id,
                )
            )
            == 0
        )
        assert (
            await session.scalar(
                select(budget_reservations.c.status).where(
                    budget_reservations.c.tenant_key == tenant_key,
                    budget_reservations.c.task_id == task_id,
                    budget_reservations.c.reservation_id == reservation_id,
                )
            )
            == "reserved"
        )
    await engine.dispose()


async def _seed_execution_spec_worker(
    database_url: str,
) -> tuple[object, str, UUID, UUID, UUID, UUID, str]:
    seed, _ = await _seed_approved_execution_task(database_url, subquestion_count=1)
    engine = create_async_engine(database_url)
    session_factory = create_session_factory(engine)
    work_item_id = uuid4()
    worker_run_id = uuid4()
    lease_generation = uuid4()
    request = _request(seed.tenant_key, seed.task_id, worker_run_id).model_copy(
        update={"input_source_ids": (seed.source_id,)}
    )
    async with engine.connect() as connection:
        policy = (
            (
                await connection.execute(
                    text(
                        "SELECT policy_id, policy_hash FROM "
                        "research_worker_model_policies "
                        "WHERE tenant_key = :tenant_key "
                        "AND work_kind = 'channel_radar'"
                    ),
                    {"tenant_key": seed.tenant_key},
                )
            )
            .mappings()
            .one()
        )
    worker_input = WorkerInput(
        task_id=seed.task_id,
        subquestion_id=seed.subquestion_id,
        objective="Analyze the exact approved subquestion.",
        allowed_source_ids=(seed.source_id,),
        source_budget=1,
        model_budget=request.budget,
        required_output_claim_types=("fact",),
    )
    spec = WorkerExecutionSpec(
        schema_version="m1a-worker-execution-spec-v1",
        task_id=seed.task_id,
        work_item_id=work_item_id,
        work_kind="channel_radar",
        approved_subquestion_id=seed.subquestion_id,
        worker_model_policy_id=policy["policy_id"],
        worker_model_policy_hash=policy["policy_hash"],
        worker_input=worker_input,
        context_seed=WorkerExecutionContextSeed(
            market_country="US",
            market_locale="en-US",
            market_currency="USD",
            market_timezone="UTC",
            time_start=datetime(2026, 1, 1, tzinfo=UTC),
            time_end=datetime(2026, 2, 1, tzinfo=UTC),
            allowed_connectors=("web",),
            evidence_bundle_version=1,
            deadline=None,
        ),
    )
    spec_json = canonical_worker_execution_spec_json(spec)
    spec_hash = canonical_worker_execution_spec_hash(spec)
    async with session_factory() as session, session.begin():
        await session.execute(
            text(
                "INSERT INTO research_work_items "
                "(tenant_key, work_item_id, task_id, work_item_key, work_kind, "
                "state, payload_hash, attempt, max_attempts) VALUES "
                "(:tenant_key, :work_item_id, :task_id, :work_item_key, "
                "'channel_radar', 'pending', :spec_hash, 1, 3)"
            ),
            {
                "tenant_key": seed.tenant_key,
                "work_item_id": work_item_id,
                "task_id": seed.task_id,
                "work_item_key": f"r6-model-{work_item_id}",
                "spec_hash": spec_hash,
            },
        )
        await session.execute(
            text(
                "INSERT INTO research_worker_execution_specs "
                "(tenant_key, task_id, work_item_id, schema_version, work_kind, "
                "approved_subquestion_id, evidence_bundle_version, "
                "worker_model_policy_id, worker_model_policy_hash, "
                "spec_payload_json, spec_hash) VALUES "
                "(:tenant_key, :task_id, :work_item_id, "
                "'m1a-worker-execution-spec-v1', 'channel_radar', "
                ":subquestion_id, 1, :policy_id, :policy_hash, "
                ":spec_json, :spec_hash)"
            ),
            {
                "tenant_key": seed.tenant_key,
                "task_id": seed.task_id,
                "work_item_id": work_item_id,
                "subquestion_id": seed.subquestion_id,
                "policy_id": policy["policy_id"],
                "policy_hash": policy["policy_hash"],
                "spec_json": spec_json,
                "spec_hash": spec_hash,
            },
        )
        await session.execute(
            text(
                "UPDATE research_work_items SET state = 'running', "
                "lease_owner = 'channel_radar', lease_generation = :lease_generation, "
                "lease_expires_at = statement_timestamp() + interval '5 minutes', "
                "last_heartbeat_at = statement_timestamp(), "
                "started_at = statement_timestamp(), dispatch_ready_at = NULL "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                "AND work_item_id = :work_item_id"
            ),
            {
                "tenant_key": seed.tenant_key,
                "task_id": seed.task_id,
                "work_item_id": work_item_id,
                "lease_generation": lease_generation,
            },
        )
        await session.execute(
            text(
                "INSERT INTO research_worker_runs "
                "(tenant_key, worker_run_id, task_id, work_item_id, worker_name, "
                "attempt, status, input_hash) VALUES "
                "(:tenant_key, :worker_run_id, :task_id, :work_item_id, "
                "'channel_radar', 1, 'running', :spec_hash)"
            ),
            {
                "tenant_key": seed.tenant_key,
                "worker_run_id": worker_run_id,
                "task_id": seed.task_id,
                "work_item_id": work_item_id,
                "spec_hash": spec_hash,
            },
        )
    return (
        engine,
        seed.tenant_key,
        seed.task_id,
        work_item_id,
        worker_run_id,
        seed.source_id,
        spec_hash,
    )


async def _exercise_context_validator_atomicity(database_url: str) -> None:
    (
        engine,
        tenant_key,
        task_id,
        work_item_id,
        worker_run_id,
        source_id,
        spec_hash,
    ) = await _seed_execution_spec_worker(database_url)
    session_factory = create_session_factory(engine)
    sink = DatabaseModelInvocationAuditSink(
        session_factory,
        AuditService(session_factory),
    )
    request = _request(tenant_key, task_id, worker_run_id).model_copy(
        update={"input_source_ids": (source_id,)}
    )
    authority = PostgresWorkerModelBudgetAuthority(
        session_factory,
        tenant_key=tenant_key,
    )
    provider_calls = 0

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal provider_calls
        provider_calls += 1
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

    def accept(output: WorkerDraft) -> WorkerDraft:
        return output

    async with httpx.AsyncClient(
        base_url="https://approved-model.example.test",
        transport=httpx.MockTransport(handler),
    ) as client:
        gateway = OpenAICompatibleModelGateway(
            client=client,
            api_key=SecretStr("secret"),
            provider="approved-provider",
            input_cost_per_million_usd=Decimal("1"),
            output_cost_per_million_usd=Decimal("1"),
            audit_sink=sink,
            typed_output_replay=DatabaseTypedModelOutputReplay(session_factory),
            budget_authority=authority,
        )
        assert await gateway.generate_structured(
            request,
            WorkerDraft,
            execution_spec_hash=spec_hash,
            context_validator=accept,
        ) == WorkerDraft(label="relevant", score=9)

        def reject(_: WorkerDraft) -> WorkerDraft:
            raise ValueError("persisted payload violates current context")

        with pytest.raises(ModelOutputReplayConflict, match="MODEL_REPLAY_CONFLICT"):
            await gateway.generate_structured(
                request,
                WorkerDraft,
                execution_spec_hash=spec_hash,
                context_validator=reject,
            )
        with pytest.raises(ModelOutputReplayConflict, match="MODEL_REPLAY_CONFLICT"):
            await gateway.generate_structured(
                request,
                WorkerDraft,
                execution_spec_hash="f" * 64,
                context_validator=accept,
            )
        failed_request = request.model_copy(update={"request_id": uuid4()})
        with pytest.raises(
            ModelGatewayError,
            match="MODEL_BUDGET_BINDING_INVALID",
        ):
            await gateway.generate_structured(
                failed_request,
                WorkerDraft,
                execution_spec_hash=spec_hash,
                context_validator=reject,
            )
    assert provider_calls == 1
    async with session_factory() as session:
        model_run_id = await session.scalar(
            select(ModelRun.model_run_id).where(
                ModelRun.tenant_key == tenant_key,
                ModelRun.request_id == worker_run_id,
                ModelRun.work_item_id == work_item_id,
            )
        )
        assert model_run_id is not None
        failed_run = await session.scalar(
            select(ModelRun).where(
                ModelRun.tenant_key == tenant_key,
                ModelRun.request_id == failed_request.request_id,
            )
        )
        assert failed_run is None
        assert (
            await session.scalar(
                select(func.count())
                .select_from(worker_model_outputs)
                .where(
                    worker_model_outputs.c.tenant_key == tenant_key,
                    worker_model_outputs.c.task_id == task_id,
                    worker_model_outputs.c.work_item_id == work_item_id,
                    worker_model_outputs.c.execution_spec_hash == spec_hash,
                )
            )
            == 1
        )
        assert (
            await session.scalar(
                select(func.count())
                .select_from(AuditEvent)
                .where(
                    AuditEvent.tenant_key == tenant_key,
                    AuditEvent.model_run_id == model_run_id,
                )
            )
            == 1
        )
    await engine.dispose()


def test_worker_model_output_replays_exactly_and_conflicts_on_changed_input() -> None:
    with temporary_test_database_url(
        os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL),
        "gtm_worker_model_replay",
    ) as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        try:
            command.upgrade(Config("alembic.ini"), "head")
            asyncio.run(_exercise_replay(database_url))
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_worker_model_and_audit_failure_roll_back_together() -> None:
    with temporary_test_database_url(
        os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL),
        "gtm_worker_model_atomic",
    ) as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        try:
            command.upgrade(Config("alembic.ini"), "head")
            asyncio.run(_exercise_atomic_failure(database_url))
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_context_validator_precedes_atomic_persistence_and_replay() -> None:
    with temporary_test_database_url(
        os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL),
        "gtm_worker_context_validator",
    ) as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        try:
            command.upgrade(Config("alembic.ini"), "head")
            asyncio.run(_exercise_context_validator_atomicity(database_url))
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous
