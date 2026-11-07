"""Real-PostgreSQL contract for atomic WorkerOutput runtime finalization."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.evidence.contracts import (
    ClaimType,
    ConfidenceLevel,
    EvidenceGap,
    EvidenceRelation,
    Observation,
)
from app.evidence.ledger import (
    LedgerBindingError,
    PostgresEvidenceLedger,
    WorkerOutputLedgerEntry,
)
from app.tasks.work_items import (
    PreparedWorkItemResult,
    WorkItemIdentityConflict,
    WorkItemLeaseLost,
    WorkItemRepository,
    WorkItemRunner,
    WorkItemRunOutcome,
)
from app.workers.contracts import (
    ProposedClaim,
    ProposedEvidenceRef,
    WorkerExecutionSpec,
    WorkerOutput,
    WorkerRunContext,
)
from app.workers.projector import WorkerOutputProjector
from tests.integration.db.test_m1a_evidence_integrity_schema import (
    SeededEvidence,
    _database_at,
)
from tests.integration.db.test_m1a_worker_execution_integrity_schema import (
    _insert_bundle_member,
    _seed_bundle,
)

WORK_KIND = "channel_radar"
LEASE_OWNER = "runtime-host:delivery-id"


@pytest.fixture(scope="module")
def database_url() -> Any:
    with _database_at("0018_m1a_worker_execution") as (url, _config):
        yield url


@dataclass
class _Case:
    engine: AsyncEngine
    seed: SeededEvidence
    repository: WorkItemRepository
    runner: WorkItemRunner
    ledger: PostgresEvidenceLedger
    work_item_id: UUID
    spec: WorkerExecutionSpec
    spec_hash: str
    now: datetime


async def _new_case(
    database_url: str,
    *,
    lease_duration: timedelta = timedelta(minutes=5),
    insert_bundle_member: bool = True,
) -> _Case:
    # Import at fixture execution time.  The projection matrix imports the
    # Red Team helpers, which in turn import this module's shared runtime
    # helpers during collection.
    from tests.integration.workers.test_red_team_ledger_binding import (
        _seed_approved_budget,
    )
    from tests.integration.workers.test_worker_output_projection_matrix import (
        _build_case as _build_projection_case,
    )

    seed = await _seed_bundle(database_url)
    engine = create_async_engine(database_url)
    if insert_bundle_member:
        await _seed_approved_budget(engine, seed)
    async with engine.begin() as connection:
        if insert_bundle_member:
            await _insert_bundle_member(connection, seed)
    projection_case = await _build_projection_case(
        database_url,
        engine,
        seed,
        WORK_KIND,
        with_material=insert_bundle_member,
    )
    return _Case(
        engine=engine,
        seed=seed,
        repository=projection_case.repository,
        runner=WorkItemRunner(
            projection_case.repository,
            lease_duration=lease_duration,
            clock=lambda: projection_case.now,
        ),
        ledger=projection_case.ledger,
        work_item_id=projection_case.work_item_id,
        spec=projection_case.spec,
        spec_hash=projection_case.spec_hash,
        now=projection_case.now,
    )


async def _assert_running_pair(case: _Case, worker_run_id: UUID) -> None:
    async with case.engine.connect() as connection:
        row = (
            await connection.execute(
                text(
                    "SELECT w.state, w.result_hash, r.status, r.output_hash "
                    "FROM research_work_items AS w "
                    "JOIN research_worker_runs AS r "
                    "ON r.tenant_key = w.tenant_key AND r.task_id = w.task_id "
                    "AND r.work_item_id = w.work_item_id AND r.attempt = w.attempt "
                    "WHERE w.tenant_key = :tenant_key "
                    "AND w.work_item_id = :work_item_id "
                    "AND r.worker_run_id = :worker_run_id"
                ),
                {
                    "tenant_key": case.seed.tenant_key,
                    "work_item_id": case.work_item_id,
                    "worker_run_id": worker_run_id,
                },
            )
        ).one()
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
    assert row == ("running", None, "running", None)
    assert commit_count == 0


async def _insert_model_run(
    case: _Case,
    *,
    worker_run_id: UUID,
    status: Literal["succeeded", "failed"],
    source_ids: tuple[UUID, ...] | None = None,
) -> None:
    from tests.integration.workers.test_worker_output_projection_matrix import (
        _draft,
        _insert_failed_model_run,
        _insert_model_binding,
    )

    expected_sources = tuple(case.spec.worker_input.allowed_source_ids)
    if source_ids is not None and tuple(source_ids) != expected_sources:
        raise ValueError("model source IDs must match the execution spec")
    if status == "failed":
        await _insert_failed_model_run(case, worker_run_id, WORK_KIND)
        return
    await _insert_model_binding(
        case,
        worker_run_id,
        WORK_KIND,
        _draft(case, WORK_KIND),
        include_typed=True,
    )


async def _evidence_output(
    case: _Case,
    worker_run_id: UUID,
    *,
    chunk_id: UUID | None = None,
) -> WorkerOutput:
    if hasattr(case, "spec"):
        from tests.integration.workers.test_worker_output_projection_matrix import (
            _exact_projection,
        )

        _draft, output = await _exact_projection(case, worker_run_id, WORK_KIND)
        if chunk_id is None or chunk_id == case.seed.chunk_id:
            return output
        observation = output.observations[0].model_copy(
            update={"chunk_id": chunk_id}
        )
        evidence_ref = output.proposed_claims[0].evidence_refs[0].model_copy(
            update={"chunk_id": chunk_id}
        )
        proposed_claim = output.proposed_claims[0].model_copy(
            update={"evidence_refs": (evidence_ref,)}
        )
        return output.model_copy(
            update={
                "observations": (observation,),
                "proposed_claims": (proposed_claim,),
            }
        )

    async with case.engine.connect() as connection:
        row = (
            await connection.execute(
                text(
                    "SELECT source.source_locator, revision.event_time, "
                    "revision.captured_at FROM sources AS source "
                    "JOIN source_revisions AS revision "
                    "ON revision.tenant_key = source.tenant_key "
                    "AND revision.source_id = source.source_id "
                    "WHERE source.tenant_key = :tenant_key "
                    "AND source.source_id = :source_id "
                    "AND revision.source_revision_id = :source_revision_id"
                ),
                {
                    "tenant_key": case.seed.tenant_key,
                    "source_id": case.seed.source_id,
                    "source_revision_id": case.seed.source_revision_id,
                },
            )
        ).one()
    observation = Observation(
        observation_id=uuid4(),
        tenant_key=case.seed.tenant_key,
        task_id=case.seed.task_id,
        source_id=case.seed.source_id,
        chunk_id=chunk_id or case.seed.chunk_id,
        source_revision_id=case.seed.source_revision_id,
        source_locator=str(row.source_locator),
        statement="Exact runtime-owned evidence observation.",
        event_time=row.event_time,
        captured_at=row.captured_at,
    )
    return WorkerOutput(
        worker_run_id=worker_run_id,
        task_id=case.seed.task_id,
        subquestion_id=case.seed.subquestion_id,
        observations=(observation,),
        metric_requests=(),
        proposed_claims=(
            ProposedClaim(
                claim_type=ClaimType.FACT,
                statement="Exact runtime-owned evidence fact.",
                subject_entity_ids=[],
                metric_request_id=None,
                event_time_start=observation.event_time,
                event_time_end=observation.event_time,
                confidence_level=ConfidenceLevel.LOW,
                evidence_refs=(
                    ProposedEvidenceRef(
                        chunk_id=observation.chunk_id,
                        relation=EvidenceRelation.SUPPORTS,
                    ),
                ),
                window="P30D",
                grain="event",
                timezone="UTC",
            ),
        ),
        missing_evidence=(),
        contradictions=(),
        counterevidence_reviews=(),
        stop_reason="evidence_sufficient",
    )


def _gap_output(
    case: _Case,
    worker_run_id: UUID,
    *,
    caused_by: str,
) -> WorkerOutput:
    if hasattr(case, "spec"):
        description = (
            "No exact Evidence Bundle material is available."
            if caused_by == "NO_DATA"
            else "The structured model provider was unavailable."
        )
        context = WorkerRunContext(
            tenant_key=case.seed.tenant_key,
            worker_run_id=worker_run_id,
            execution_spec_hash=case.spec_hash,
            **case.spec.context_seed.model_dump(mode="python"),
        )
        return WorkerOutputProjector.for_work_kind(WORK_KIND).gap_output(
            worker_input=case.spec.worker_input,
            context=context,
            caused_by=caused_by,
            description=description,
        )

    return WorkerOutput(
        worker_run_id=worker_run_id,
        task_id=case.seed.task_id,
        subquestion_id=case.seed.subquestion_id,
        observations=(),
        metric_requests=(),
        proposed_claims=(),
        missing_evidence=(
            EvidenceGap(
                gap_id=uuid4(),
                tenant_key=case.seed.tenant_key,
                task_id=case.seed.task_id,
                subquestion_id=case.seed.subquestion_id,
                description="The exact worker run has no usable evidence output.",
                caused_by=caused_by,
            ),
        ),
        contradictions=(),
        counterevidence_reviews=(),
        stop_reason="no_data",
    )


def _prepare_result(
    case: _Case,
    claim: Any,
    output: WorkerOutput,
    *,
    mutate_expected_hash: bool = False,
    allowed_source_ids: frozenset[UUID] | None = None,
) -> tuple[PreparedWorkItemResult, Any]:
    assert claim.worker_run_id == output.worker_run_id
    assert claim.lease_generation is not None
    entry = WorkerOutputLedgerEntry(
        tenant_key=case.seed.tenant_key,
        task_id=case.seed.task_id,
        worker_run_id=claim.worker_run_id,
        evidence_bundle_version=1,
        output=output,
        allowed_source_ids=(
            allowed_source_ids
            if allowed_source_ids is not None
            else frozenset(case.spec.worker_input.allowed_source_ids)
        ),
    )
    prepared = case.ledger.prepare_runtime_write(
        entry,
        work_item_id=claim.work_item_id,
        attempt=claim.attempt,
        lease_owner=LEASE_OWNER,
        worker_name=WORK_KIND,
        lease_generation=claim.lease_generation,
    )
    expected_hash = prepared.payload_hash
    if mutate_expected_hash:
        expected_hash = "0" * 64 if expected_hash != "0" * 64 else "1" * 64
    return (
        PreparedWorkItemResult(
            value=prepared.canonical_result,
            persist_output=prepared.persist,
            expected_result_hash=expected_hash,
        ),
        prepared,
    )


async def _assert_success(
    case: _Case,
    *,
    worker_run_id: UUID,
    prepared: Any,
    evidence_output: bool,
) -> None:
    async with case.engine.connect() as connection:
        row = (
            await connection.execute(
                text(
                    "SELECT w.state, w.result_hash, r.status, r.output_hash, "
                    "output.output_hash, manifest.membership_payload "
                    "FROM research_work_items AS w "
                    "JOIN research_worker_runs AS r "
                    "ON r.tenant_key = w.tenant_key AND r.task_id = w.task_id "
                    "AND r.work_item_id = w.work_item_id AND r.attempt = w.attempt "
                    "JOIN worker_output_commits AS output "
                    "ON output.tenant_key = r.tenant_key "
                    "AND output.task_id = r.task_id "
                    "AND output.worker_run_id = r.worker_run_id "
                    "JOIN worker_output_commit_manifests_v2 AS manifest "
                    "ON manifest.tenant_key = output.tenant_key "
                    "AND manifest.task_id = output.task_id "
                    "AND manifest.worker_run_id = output.worker_run_id "
                    "WHERE w.tenant_key = :tenant_key "
                    "AND w.work_item_id = :work_item_id "
                    "AND r.worker_run_id = :worker_run_id"
                ),
                {
                    "tenant_key": case.seed.tenant_key,
                    "work_item_id": case.work_item_id,
                    "worker_run_id": worker_run_id,
                },
            )
        ).one()
        gap_count = await connection.scalar(
            text(
                "SELECT count(*) FROM evidence_gaps WHERE tenant_key = :tenant_key "
                "AND task_id = :task_id AND worker_run_id = :worker_run_id"
            ),
            {
                "tenant_key": case.seed.tenant_key,
                "task_id": case.seed.task_id,
                "worker_run_id": worker_run_id,
            },
        )
        worker_name = await connection.scalar(
            text(
                "SELECT worker_name FROM research_worker_runs "
                "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                "AND worker_run_id = :worker_run_id"
            ),
            {
                "tenant_key": case.seed.tenant_key,
                "task_id": case.seed.task_id,
                "worker_run_id": worker_run_id,
            },
        )
    assert row.state == "succeeded"
    assert row.status == "succeeded"
    assert row.result_hash == row.output_hash == row[4] == prepared.payload_hash
    membership = row.membership_payload
    assert len(membership["observation_ids"]) == (1 if evidence_output else 0)
    assert len(membership["claim_ids"]) == (1 if evidence_output else 0)
    assert len(membership["gap_ids"]) == (0 if evidence_output else 1)
    assert gap_count == (0 if evidence_output else 1)
    assert worker_name == LEASE_OWNER
    if evidence_output:
        async with case.engine.connect() as connection:
            created_by_worker = await connection.scalar(
                text(
                    "SELECT created_by_worker FROM claims "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND claim_id = CAST(:claim_id AS uuid)"
                ),
                {
                    "tenant_key": case.seed.tenant_key,
                    "task_id": case.seed.task_id,
                    "claim_id": membership["claim_ids"][0],
                },
            )
        assert created_by_worker == WORK_KIND


async def _assert_failed_atomic(
    case: _Case,
    *,
    worker_run_id: UUID,
    observation_id: UUID | None,
) -> None:
    async with case.engine.connect() as connection:
        row = (
            await connection.execute(
                text(
                    "SELECT w.state, w.result_hash, r.status, r.output_hash, "
                    "(SELECT count(*) FROM worker_output_commits AS output "
                    "WHERE output.tenant_key = r.tenant_key "
                    "AND output.task_id = r.task_id "
                    "AND output.worker_run_id = r.worker_run_id) AS commits, "
                    "(SELECT count(*) FROM worker_output_commit_manifests_v2 AS manifest "
                    "WHERE manifest.tenant_key = r.tenant_key "
                    "AND manifest.task_id = r.task_id "
                    "AND manifest.worker_run_id = r.worker_run_id) AS manifests, "
                    "(SELECT count(*) FROM evidence_gaps AS gap "
                    "WHERE gap.tenant_key = r.tenant_key AND gap.task_id = r.task_id "
                    "AND gap.worker_run_id = r.worker_run_id) AS gaps "
                    "FROM research_work_items AS w "
                    "JOIN research_worker_runs AS r "
                    "ON r.tenant_key = w.tenant_key AND r.task_id = w.task_id "
                    "AND r.work_item_id = w.work_item_id AND r.attempt = w.attempt "
                    "WHERE w.tenant_key = :tenant_key "
                    "AND w.work_item_id = :work_item_id "
                    "AND r.worker_run_id = :worker_run_id"
                ),
                {
                    "tenant_key": case.seed.tenant_key,
                    "work_item_id": case.work_item_id,
                    "worker_run_id": worker_run_id,
                },
            )
        ).one()
        observation_count = (
            await connection.scalar(
                text(
                    "SELECT count(*) FROM observations "
                    "WHERE tenant_key = :tenant_key AND observation_id = :observation_id"
                ),
                {
                    "tenant_key": case.seed.tenant_key,
                    "observation_id": observation_id,
                },
            )
            if observation_id is not None
            else 0
        )
    assert row == ("running", None, "running", None, 0, 0, 0)
    assert observation_count == 0


async def _insert_same_source_replacement_chunk(case: _Case) -> UUID:
    chunk_id = uuid4()
    async with case.engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO chunks "
                "(tenant_key, chunk_id, source_revision_id, status, locator, spans, "
                "locator_hash, content_hash, content_text, untrusted_content) "
                "VALUES (:tenant_key, :chunk_id, :source_revision_id, 'active', "
                "CAST(:locator AS jsonb), CAST(:spans AS jsonb), :locator_hash, "
                ":content_hash, 'replacement evidence', true)"
            ),
            {
                "tenant_key": case.seed.tenant_key,
                "chunk_id": chunk_id,
                "source_revision_id": case.seed.source_revision_id,
                "locator": '{"kind":"line","line":2}',
                "spans": '[{"start":2,"end":2}]',
                "locator_hash": "c" * 64,
                "content_hash": "d" * 64,
            },
        )
    return chunk_id


@pytest.mark.asyncio
async def test_succeeded_model_evidence_finalizes_from_running_pair(
    database_url: str,
) -> None:
    case = await _new_case(database_url)
    capture: dict[str, Any] = {}
    try:
        async def execute(claim: Any) -> PreparedWorkItemResult:
            assert claim.worker_run_id is not None
            await _assert_running_pair(case, claim.worker_run_id)
            await _insert_model_run(
                case,
                worker_run_id=claim.worker_run_id,
                status="succeeded",
            )
            output = await _evidence_output(case, claim.worker_run_id)
            result, prepared = _prepare_result(case, claim, output)
            capture.update(
                worker_run_id=claim.worker_run_id,
                prepared=prepared,
            )
            return result

        result = await case.runner.run(
            work_item_id=case.work_item_id,
            worker_id=LEASE_OWNER,
            now=case.now,
            execute=execute,
        )
        assert result.outcome is WorkItemRunOutcome.EXECUTED
        await _assert_success(
            case,
            worker_run_id=capture["worker_run_id"],
            prepared=capture["prepared"],
            evidence_output=True,
        )
    finally:
        await case.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("model_status", "caused_by"),
    [(None, "NO_DATA"), ("failed", "MODEL_PROVIDER_FAILED")],
    ids=["no-model", "failed-model"],
)
async def test_gap_finalizes_from_running_pair(
    database_url: str,
    model_status: Literal["failed"] | None,
    caused_by: str,
) -> None:
    case = await _new_case(
        database_url,
        insert_bundle_member=model_status is not None,
    )
    capture: dict[str, Any] = {}
    try:
        async def execute(claim: Any) -> PreparedWorkItemResult:
            assert claim.worker_run_id is not None
            await _assert_running_pair(case, claim.worker_run_id)
            if model_status is not None:
                await _insert_model_run(
                    case,
                    worker_run_id=claim.worker_run_id,
                    status=model_status,
                )
            output = _gap_output(case, claim.worker_run_id, caused_by=caused_by)
            result, prepared = _prepare_result(case, claim, output)
            capture.update(
                worker_run_id=claim.worker_run_id,
                prepared=prepared,
            )
            return result

        result = await case.runner.run(
            work_item_id=case.work_item_id,
            worker_id=LEASE_OWNER,
            now=case.now,
            execute=execute,
        )
        assert result.outcome is WorkItemRunOutcome.EXECUTED
        await _assert_success(
            case,
            worker_run_id=capture["worker_run_id"],
            prepared=capture["prepared"],
            evidence_output=False,
        )
    finally:
        await case.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "attack",
    ("missing-member", "same-source-replacement", "nonmember-allowed-source"),
)
async def test_runtime_finalize_rejects_nonmember_material_or_source_projection(
    database_url: str,
    attack: str,
) -> None:
    case = await _new_case(database_url)
    capture: dict[str, Any] = {}
    try:
        chunk_id = case.seed.chunk_id
        allowed_source_ids = frozenset({case.seed.source_id})
        if attack == "same-source-replacement":
            chunk_id = await _insert_same_source_replacement_chunk(case)
        elif attack == "nonmember-allowed-source":
            allowed_source_ids = frozenset(
                {case.seed.source_id, case.seed.other_source_id}
            )

        async def execute(claim: Any) -> PreparedWorkItemResult:
            assert claim.worker_run_id is not None
            await _insert_model_run(
                case,
                worker_run_id=claim.worker_run_id,
                status="succeeded",
            )
            if attack == "missing-member":
                async with case.engine.begin() as connection:
                    await connection.execute(
                        text(
                            "ALTER TABLE research_evidence_bundle_members "
                            "DISABLE TRIGGER "
                            "research_evidence_bundle_members_append_only"
                        )
                    )
                    await connection.execute(
                        text(
                            "DELETE FROM research_evidence_bundle_members "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                            "AND evidence_bundle_version = 1"
                        ),
                        {
                            "tenant_key": case.seed.tenant_key,
                            "task_id": case.seed.task_id,
                        },
                    )
            output = await _evidence_output(
                case,
                claim.worker_run_id,
                chunk_id=chunk_id,
            )
            result, _prepared = _prepare_result(
                case,
                claim,
                output,
                allowed_source_ids=allowed_source_ids,
            )
            capture.update(
                worker_run_id=claim.worker_run_id,
                observation_id=output.observations[0].observation_id,
            )
            return result

        with pytest.raises(LedgerBindingError):
            await case.runner.run(
                work_item_id=case.work_item_id,
                worker_id=LEASE_OWNER,
                now=case.now,
                execute=execute,
            )
        await _assert_failed_atomic(
            case,
            worker_run_id=capture["worker_run_id"],
            observation_id=capture["observation_id"],
        )
    finally:
        await case.engine.dispose()


@pytest.mark.asyncio
async def test_no_model_gap_rejects_nonempty_allowed_source_projection(
    database_url: str,
) -> None:
    case = await _new_case(database_url, insert_bundle_member=False)
    capture: dict[str, Any] = {}
    try:
        async def execute(claim: Any) -> PreparedWorkItemResult:
            assert claim.worker_run_id is not None
            output = _gap_output(case, claim.worker_run_id, caused_by="NO_DATA")
            result, _prepared = _prepare_result(
                case,
                claim,
                output,
                allowed_source_ids=frozenset({case.seed.source_id}),
            )
            capture["worker_run_id"] = claim.worker_run_id
            return result

        with pytest.raises(LedgerBindingError):
            await case.runner.run(
                work_item_id=case.work_item_id,
                worker_id=LEASE_OWNER,
                now=case.now,
                execute=execute,
            )
        await _assert_failed_atomic(
            case,
            worker_run_id=capture["worker_run_id"],
            observation_id=None,
        )
    finally:
        await case.engine.dispose()


@pytest.mark.asyncio
async def test_wrong_domain_prepared_fence_rolls_back_running_pair(
    database_url: str,
) -> None:
    case = await _new_case(database_url)
    try:
        claim = await case.repository.claim(
            work_item_id=case.work_item_id,
            worker_id=LEASE_OWNER,
            now=case.now,
            lease_duration=timedelta(minutes=5),
        )
        assert claim.acquired
        assert claim.worker_run_id is not None
        assert claim.lease_generation is not None
        output = _gap_output(case, claim.worker_run_id, caused_by="NO_DATA")
        entry = WorkerOutputLedgerEntry(
            tenant_key=case.seed.tenant_key,
            task_id=case.seed.task_id,
            worker_run_id=claim.worker_run_id,
            evidence_bundle_version=1,
            output=output,
            allowed_source_ids=frozenset(),
        )
        try:
            prepared = case.ledger.prepare_runtime_write(
                entry,
                work_item_id=claim.work_item_id,
                attempt=claim.attempt,
                lease_owner=LEASE_OWNER,
                worker_name="voc_jtbd",
                lease_generation=claim.lease_generation,
            )
        except TypeError as error:
            await _assert_failed_atomic(
                case,
                worker_run_id=claim.worker_run_id,
                observation_id=None,
            )
            raise AssertionError(
                "prepared Ledger fence lacks logical worker identity"
            ) from error

        with pytest.raises(LedgerBindingError):
            await case.repository.succeed(
                claim,
                worker_id=LEASE_OWNER,
                result_hash=prepared.payload_hash,
                now=case.now,
                persist_output=prepared.persist,
                expected_result_hash=prepared.payload_hash,
            )
        await _assert_failed_atomic(
            case,
            worker_run_id=claim.worker_run_id,
            observation_id=None,
        )
    finally:
        await case.engine.dispose()


@pytest.mark.asyncio
async def test_injected_ledger_mid_write_failure_rolls_back_running_pair(
    database_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = await _new_case(database_url)
    capture: dict[str, Any] = {}
    try:
        async def fail_before_manifest(*_args: object, **_kwargs: object) -> None:
            raise RuntimeError("injected ledger mid-write failure")

        monkeypatch.setattr(case.ledger, "_insert_output_manifest", fail_before_manifest)

        async def execute(claim: Any) -> PreparedWorkItemResult:
            assert claim.worker_run_id is not None
            await _insert_model_run(
                case,
                worker_run_id=claim.worker_run_id,
                status="succeeded",
            )
            output = await _evidence_output(case, claim.worker_run_id)
            result, _prepared = _prepare_result(case, claim, output)
            capture.update(
                worker_run_id=claim.worker_run_id,
                observation_id=output.observations[0].observation_id,
            )
            return result

        with pytest.raises(RuntimeError, match="injected ledger mid-write failure"):
            await case.runner.run(
                work_item_id=case.work_item_id,
                worker_id=LEASE_OWNER,
                now=case.now,
                execute=execute,
            )
        await _assert_failed_atomic(
            case,
            worker_run_id=capture["worker_run_id"],
            observation_id=capture["observation_id"],
        )
    finally:
        await case.engine.dispose()


@pytest.mark.asyncio
async def test_expected_hash_mutation_rolls_back_without_terminalization(
    database_url: str,
) -> None:
    case = await _new_case(database_url)
    capture: dict[str, Any] = {}
    try:
        async def execute(claim: Any) -> PreparedWorkItemResult:
            assert claim.worker_run_id is not None
            await _insert_model_run(
                case,
                worker_run_id=claim.worker_run_id,
                status="succeeded",
            )
            output = await _evidence_output(case, claim.worker_run_id)
            result, prepared = _prepare_result(
                case,
                claim,
                output,
                mutate_expected_hash=True,
            )
            capture.update(
                worker_run_id=claim.worker_run_id,
                observation_id=output.observations[0].observation_id,
                prepared=prepared,
            )
            return result

        with pytest.raises(
            WorkItemIdentityConflict,
            match="WORK_ITEM_RESULT_HASH_CONFLICT",
        ):
            await case.runner.run(
                work_item_id=case.work_item_id,
                worker_id=LEASE_OWNER,
                now=case.now,
                execute=execute,
            )
        await _assert_failed_atomic(
            case,
            worker_run_id=capture["worker_run_id"],
            observation_id=capture["observation_id"],
        )
    finally:
        await case.engine.dispose()
@pytest.mark.asyncio
async def test_lease_loss_prevents_ledger_write_and_leaves_pair_running(
    database_url: str,
) -> None:
    case = await _new_case(
        database_url,
        lease_duration=timedelta(milliseconds=100),
        insert_bundle_member=False,
    )
    capture: dict[str, Any] = {}
    try:
        async def execute(claim: Any) -> PreparedWorkItemResult:
            assert claim.worker_run_id is not None
            output = _gap_output(case, claim.worker_run_id, caused_by="NO_DATA")
            result, _prepared = _prepare_result(case, claim, output)
            capture["worker_run_id"] = claim.worker_run_id
            await asyncio.sleep(0.15)
            return result

        with pytest.raises(WorkItemLeaseLost, match="WORK_ITEM_LEASE_LOST"):
            await case.runner.run(
                work_item_id=case.work_item_id,
                worker_id=LEASE_OWNER,
                now=case.now,
                execute=execute,
            )
        await _assert_failed_atomic(
            case,
            worker_run_id=capture["worker_run_id"],
            observation_id=None,
        )
    finally:
        await case.engine.dispose()
