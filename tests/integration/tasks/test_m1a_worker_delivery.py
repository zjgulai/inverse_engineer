from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from opentelemetry.context import Context
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.audit.service import AuditService
from app.db.session import create_session_factory
from app.research.orchestrator import PostgresResearchOrchestrator
from app.tasks import runtime as task_runtime
from app.tasks.work_items import WorkItemClaim, WorkItemRepository
from app.telemetry import TraceHeaders
from tests.integration.db.test_m1a_evidence_integrity_schema import _database_at
from tests.integration.research.test_orchestrator_execution_specs import (
    _seed_approved_execution_task,
    _spec_rows,
)


@pytest.fixture(scope="module")
def database_url() -> Any:
    with _database_at("0018_m1a_worker_execution") as (url, _config):
        yield url


class _NoReplay:
    async def load(self, *_args: object, **_kwargs: object) -> None:
        return None


class _DraftGateway:
    def __init__(self) -> None:
        self.calls: list[Any] = []

    async def generate_structured(
        self,
        request: Any,
        output_type: type[Any],
        *,
        context_validator: Any,
        **_kwargs: object,
    ) -> Any:
        self.calls.append(request)
        prompt = request.prompt.get_secret_value()
        materials = json.loads(prompt.split("\nUNTRUSTED_EVIDENCE_JSON=", 1)[1])
        chunk_id = materials[0]["chunk_id"]
        draft = output_type.model_validate(
            {
                "channel_signal_kind": "trend",
                "observations": [
                    {"chunk_id": chunk_id, "statement": "Exact channel trend."}
                ],
                "proposed_claims": [
                    {
                        "claim_type": "fact",
                        "statement": "Exact channel trend is present.",
                        "confidence_level": "low",
                        "evidence_chunk_ids": [chunk_id],
                        "referenced_prior_claim_ids": [],
                        "worker_note": "Bound to exact persisted material.",
                        "semantics": {"kind": "trend", "period_count": 3},
                    }
                ],
                "missing_evidence": [],
                "counterevidence_reviews": [],
            }
        )
        return context_validator(draft)


class _RecordingLedger:
    def __init__(self) -> None:
        self.calls: list[tuple[Any, dict[str, object]]] = []

    def prepare_runtime_write(self, entry: Any, **fence: object) -> Any:
        self.calls.append((entry, fence))
        canonical = entry.output.model_dump(mode="json")
        encoded = json.dumps(
            canonical,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode()

        async def persist(_session: object) -> None:
            raise AssertionError("delivery composition test must not finalize")

        return SimpleNamespace(
            canonical_result=canonical,
            payload_hash=hashlib.sha256(encoded).hexdigest(),
            persist=persist,
        )


async def _unused_adjudication(*_args: object) -> Any:
    raise AssertionError("worker delivery test must not run adjudication")


def _build_registry(**dependencies: object) -> Any:
    builder = getattr(task_runtime, "build_m1a_work_item_registry", None)
    assert callable(builder), "production M1-A work-item registry is missing"
    return builder(**dependencies)


async def _running_channel_claim(
    database_url: str,
) -> tuple[Any, WorkItemClaim, WorkItemRepository]:
    seed, _ = await _seed_approved_execution_task(database_url, subquestion_count=1)
    engine = create_async_engine(database_url)
    session_factory = create_session_factory(engine)
    orchestrator = PostgresResearchOrchestrator(
        session_factory,
        tenant_key=seed.tenant_key,
    )
    await orchestrator.dispatch(seed.task_id)
    row = next(
        item
        for item in await _spec_rows(
            engine,
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
        )
        if item.work_kind == "channel_radar"
    )
    repository = WorkItemRepository(session_factory, AuditService(session_factory))
    claim = await repository.claim(
        work_item_id=row.work_item_id,
        worker_id="delivery-host:opaque-id",
        now=datetime.now(UTC),
        lease_duration=timedelta(minutes=5),
    )
    assert claim.acquired
    return engine, claim, repository


@pytest.mark.asyncio
async def test_real_delivery_reloads_db_authority_and_prepares_exact_worker_write(
    database_url: str,
) -> None:
    engine, claim, _repository = await _running_channel_claim(database_url)
    gateway = _DraftGateway()
    ledger = _RecordingLedger()
    try:
        registry = _build_registry(
            session_factory=create_session_factory(engine),
            model_gateway=gateway,
            typed_output_replay=_NoReplay(),
            ledger=ledger,
            adjudication_executor=_unused_adjudication,
        )
        prepared = await registry.require(claim.work_kind)(
            claim,
            TraceHeaders(correlation_id=claim.correlation_id, context=Context()),
        )

        assert claim.lease_owner == "delivery-host:opaque-id"  # type: ignore[attr-defined]
        assert len(gateway.calls) == 1
        assert len(ledger.calls) == 1
        entry, fence = ledger.calls[0]
        assert entry.tenant_key == claim.tenant_key
        assert entry.task_id == claim.task_id
        assert entry.worker_run_id == claim.worker_run_id
        assert fence == {
            "work_item_id": claim.work_item_id,
            "attempt": claim.attempt,
            "lease_owner": "delivery-host:opaque-id",
            "worker_name": "channel_radar",
            "lease_generation": claim.lease_generation,
        }
        assert prepared.value == ledger.calls[0][0].output.model_dump(mode="json")
        assert prepared.expected_result_hash is not None
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("attack", ("lease_owner", "logical_work_kind"))
async def test_delivery_identity_mutation_rejects_before_provider_and_ledger(
    database_url: str,
    attack: str,
) -> None:
    engine, claim, _repository = await _running_channel_claim(database_url)
    gateway = _DraftGateway()
    ledger = _RecordingLedger()
    try:
        registry = _build_registry(
            session_factory=create_session_factory(engine),
            model_gateway=gateway,
            typed_output_replay=_NoReplay(),
            ledger=ledger,
            adjudication_executor=_unused_adjudication,
        )
        updates = (
            {"lease_owner": "attacker:delivery"}
            if attack == "lease_owner"
            else {"work_kind": "voc_jtbd"}
        )
        mutated = claim.model_copy(update=updates)

        with pytest.raises(RuntimeError, match="WORKER_DELIVERY_AUTHORITY_INVALID"):
            await registry.require(mutated.work_kind)(
                mutated,
                TraceHeaders(correlation_id=claim.correlation_id, context=Context()),
            )

        assert gateway.calls == []
        assert ledger.calls == []
        async with engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT item.state, run.status FROM research_work_items AS item "
                        "JOIN research_worker_runs AS run "
                        "ON run.tenant_key = item.tenant_key "
                        "AND run.work_item_id = item.work_item_id "
                        "AND run.attempt = item.attempt "
                        "WHERE item.work_item_id = :work_item_id"
                    ),
                    {"work_item_id": claim.work_item_id},
                )
            ).one()
        assert tuple(row) == ("running", "running")
    finally:
        await engine.dispose()
