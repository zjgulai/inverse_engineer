"""Report staleness propagation against real 0019 lineage and outbox facts."""

from __future__ import annotations

import asyncio
import os
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal
from hashlib import sha256
from json import dumps
from typing import Any
from uuid import UUID, uuid4, uuid5

from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.audit.service import AuditService
from app.db.session import create_session_factory, require_test_database_url
from app.evidence.contracts import (
    ClaimEvidenceRecord,
    ClaimRecord,
    ClaimType,
    EvidenceRelation,
    ValidationState,
)
from app.reports.contracts import (
    ReportBundle,
    ReportClaim,
    ReportEvidence,
    ReportSection,
    ValidationSummary,
)
from app.reports.service import DatabaseReportService
from app.reports.storage import InMemoryArtifactStore
from app.research.budget import BudgetSnapshot
from app.research.contracts import (
    ConnectorKind,
    MarketScope,
    PlannedSubquestion,
    ResearchContract,
    StopCondition,
    TimeRange,
)
from app.research.dossier import (
    DossierClaimSummary,
    DossierStatus,
    ResearchDossier,
    _dossier_semantic_payload,
    _sha256,
)
from app.validation.staleness import (
    DatabaseStalenessService,
    StalenessCause,
    StalenessRejected,
    StalenessRequest,
)
from tests.integration.database_utils import temporary_test_database_url

DATA_CUTOFF_AT = datetime(2026, 8, 1, 9, 50, tzinfo=UTC)
GENERATED_AT = datetime(2026, 8, 1, 10, 0, tzinfo=UTC)
STALENESS_TARGETS = ["citations", "query_cache", "reports", "session_evidence"]


def _approved_database_url() -> str:
    if os.environ.get("M1A_EVIDENCE_TEST_DATABASE_APPROVED") != "approved":
        raise RuntimeError("M1A_EVIDENCE_TEST_DATABASE_APPROVED=approved is required")
    database_url = os.environ.get("M1A_EVIDENCE_TEST_DATABASE_URL")
    if database_url is None:
        raise RuntimeError("M1A_EVIDENCE_TEST_DATABASE_URL is required")
    return require_test_database_url(database_url)


@contextmanager
def _provisioned_database() -> Iterator[str]:
    """Provision a disposable database replayed from base to migration head."""

    base_url = _approved_database_url()
    with temporary_test_database_url(base_url, "report_staleness") as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        config = Config("alembic.ini")
        try:
            command.upgrade(config, "head")
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous
        yield database_url


def _run_scenario(scenario: Callable[[str], Awaitable[None]]) -> None:
    with _provisioned_database() as database_url:
        asyncio.run(scenario(database_url))


def _dt(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=UTC)


def _canonical(value: Any) -> str:
    return dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha(value: str) -> str:
    return sha256(value.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class StalenessSeed:
    tenant_key: str
    task_id: UUID
    session_id: UUID
    report_id: UUID
    claim_id: UUID
    side_claim_id: UUID
    model_run_id: UUID
    contract_id: UUID
    dossier_id: UUID
    source_id: UUID
    source_revision_id: UUID
    chunk_id: UUID
    claim_evidence_id: UUID
    side_claim_evidence_id: UUID


def _contract(task_id: UUID) -> ResearchContract:
    return ResearchContract.create(
        contract_id=uuid4(),
        task_id=task_id,
        revision=1,
        objective="Propagate staleness through real lineage",
        decision_context="m1a-r5-integration",
        markets=[MarketScope(country="US", locale="en-US", currency="USD", timezone="UTC")],
        time_range=TimeRange(
            start_at=_dt("2026-07-01T00:00:00+00:00"),
            end_at=_dt("2026-07-31T00:00:00+00:00"),
        ),
        subquestions=[
            PlannedSubquestion(
                subquestion_id=uuid4(),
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
        approver_user_ids={uuid4()},
        approval_expires_at=_dt("2026-12-31T23:59:59+00:00"),
    )


def _dossier(
    *,
    tenant_key: str,
    task_id: UUID,
    dossier_id: UUID,
    revision: int,
    claim_id: UUID,
    statement: str,
) -> ResearchDossier:
    return ResearchDossier(
        tenant_key=tenant_key,
        dossier_id=dossier_id,
        dossier_revision=revision,
        task_id=task_id,
        research_contract_revision=1,
        evidence_bundle_version=1,
        task_status=DossierStatus.COMPLETED,
        executive_summary_claim_ids=(claim_id,),
        body_claim_ids=(),
        excluded_claim_ids=(),
        claim_summaries=(
            DossierClaimSummary(
                claim_id=claim_id,
                statement=statement,
                confidence="high",
                validation_state="supported",
            ),
        ),
        missing_sources=(),
        gaps=(),
        unresolved_contradictions=(),
        budget=BudgetSnapshot(
            task_id=task_id,
            max_cost_usd=Decimal("5.00"),
            reserved_cost_usd=Decimal("0.00"),
            spent_cost_usd=Decimal("0.00"),
            remaining_cost_usd=Decimal("5.00"),
            source_limit=30,
            reserved_source_slots=0,
            consumed_source_slots=0,
            remaining_source_slots=30,
        ),
        stop_reason="evidence_sufficient",
        data_cutoff_at=DATA_CUTOFF_AT,
    )


def _claim_record(*, task_id: UUID, claim_id: UUID, statement: str) -> ClaimRecord:
    return ClaimRecord(
        claim_id=claim_id,
        task_id=task_id,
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
        model_run_id=uuid4(),
    )


def _bundle(
    *,
    tenant_key: str,
    task_id: UUID,
    report_id: UUID,
    contract: ResearchContract,
    dossier: ResearchDossier,
    claim_id: UUID,
    statement: str,
    seed: StalenessSeed,
) -> ReportBundle:
    claim = _claim_record(task_id=task_id, claim_id=claim_id, statement=statement)
    return ReportBundle(
        tenant_key=tenant_key,
        task_id=task_id,
        report_id=report_id,
        report_version=1,
        audit_id=uuid4(),
        research_contract=contract,
        generated_at=GENERATED_AT,
        data_cutoff_at=DATA_CUTOFF_AT,
        executive_claim_ids=(claim_id,),
        claims=(
            ReportClaim(
                claim=claim,
                section=ReportSection.EXECUTIVE_SUMMARY,
                order=0,
                evidence=(
                    ClaimEvidenceRecord(
                        claim_evidence_id=seed.claim_evidence_id,
                        tenant_key=tenant_key,
                        claim_id=claim_id,
                        chunk_id=seed.chunk_id,
                        relation=EvidenceRelation.SUPPORTS,
                        root_source_id=seed.source_id,
                        entailment_verified=True,
                        evidence_valid=True,
                        numeric_reproduced=None,
                    ),
                ),
            ),
        ),
        evidence_map=(
            ReportEvidence(
                claim_evidence_id=seed.claim_evidence_id,
                claim_id=claim_id,
                chunk_id=seed.chunk_id,
                source_id=seed.source_id,
                source_revision_id=seed.source_revision_id,
                root_source_id=seed.source_id,
                source_locator="https://example.test/source",
                locator_span="line-1",
                quote="Observed growth evidence quote",
            ),
        ),
        validation_summary=ValidationSummary(
            publishable_claims=1,
            supported_claims=1,
            contested_claims=0,
            insufficient_claims=0,
            rejected_claims=0,
            stale_claims=0,
            missing_sources=0,
        ),
    )


async def _insert_dossier_version(
    connection: Any,
    dossier: ResearchDossier,
    *,
    task_id: UUID,
    contract_id: UUID,
) -> None:
    await connection.execute(
        text(
            "INSERT INTO research_dossier_versions (tenant_key, task_id, version, dossier_id, "
            "contract_id, contract_revision, evidence_bundle_version, task_status, "
            "dossier_payload, dossier_hash, data_cutoff_at) "
            "VALUES (:t, :task, :version, :dossier, :contract, 1, 1, 'COMPLETED', "
            "CAST(:payload AS jsonb), :hash, :cutoff)"
        ),
        {
            "t": dossier.tenant_key,
            "task": task_id,
            "version": dossier.dossier_revision,
            "dossier": dossier.dossier_id,
            "contract": contract_id,
            "payload": _canonical(dossier.model_dump(mode="json")),
            "hash": _sha256(_dossier_semantic_payload(dossier)),
            "cutoff": dossier.data_cutoff_at,
        },
    )


async def _seed_scenario(
    engine: AsyncEngine,
    *,
    tenant_key: str,
) -> StalenessSeed:
    """Seed a published-report-ready tenant with one evidenced source."""

    task_id = uuid4()
    principal_id = uuid4()
    session_id = uuid4()
    claim_id = uuid4()
    side_claim_id = uuid4()
    report_id = uuid4()
    contract = _contract(task_id)
    dossier_id = uuid5(task_id, f"m1a-research-dossier:{tenant_key}")
    model_run_id = uuid4()
    source_id = uuid4()
    source_revision_id = uuid4()
    chunk_id = uuid4()
    claim_evidence_id = uuid4()
    side_claim_evidence_id = uuid4()
    dossier = _dossier(
        tenant_key=tenant_key,
        task_id=task_id,
        dossier_id=dossier_id,
        revision=1,
        claim_id=claim_id,
        statement="Observed growth in week 2",
    )

    async with engine.begin() as connection:
        await connection.execute(
            text("INSERT INTO tenants (tenant_key, display_name) VALUES (:t, :t)"),
            {"t": tenant_key},
        )
        await connection.execute(
            text(
                "INSERT INTO principals (tenant_key, principal_id, kind, external_key) "
                "VALUES (:t, :p, 'user', :ext)"
            ),
            {"t": tenant_key, "p": principal_id, "ext": f"user-{principal_id}"},
        )
        await connection.execute(
            text("INSERT INTO principal_acl_epochs (tenant_key, principal_id) VALUES (:t, :p)"),
            {"t": tenant_key, "p": principal_id},
        )
        await connection.execute(
            text(
                "INSERT INTO sessions (tenant_key, session_id, chat_id, thread_key, "
                "user_id, agent_profile) VALUES (:t, :s, 'chat', 'thread', :p, 'default')"
            ),
            {"t": tenant_key, "s": session_id, "p": principal_id},
        )
        await connection.execute(
            text(
                "INSERT INTO research_tasks (tenant_key, task_id, session_id, "
                "ingress_event_key, task_kind, state) "
                "VALUES (:t, :task, :s, :event, 'deep_research', 'COMPLETED')"
            ),
            {
                "t": tenant_key,
                "task": task_id,
                "s": session_id,
                "event": f"event-{task_id}",
            },
        )
        await connection.execute(
            text(
                "INSERT INTO model_runs (tenant_key, model_run_id, request_id, task_id, "
                "provider, model_name, status, prompt_template_version, input_hash, "
                "started_at, finished_at, latency_ms, model_revision, "
                "structured_output_valid, output_hash) "
                "VALUES (:t, :run, :request, :task, 'test', 'model', 'succeeded', "
                "'prompt@1', :input_hash, :started_at, :finished_at, 12, 'rev-1', true, "
                ":output_hash)"
            ),
            {
                "t": tenant_key,
                "run": model_run_id,
                "request": uuid4(),
                "task": task_id,
                "input_hash": _sha("prompt"),
                "started_at": _dt("2026-08-01T09:00:00+00:00"),
                "finished_at": _dt("2026-08-01T09:00:00+00:00"),
                "output_hash": _sha("model-output"),
            },
        )
        for current_claim_id in (claim_id, side_claim_id):
            await connection.execute(
                text(
                    "INSERT INTO claims (tenant_key, claim_id, task_id, claim_type, statement, "
                    "confidence_level, validation_state, created_by_worker, model_run_id) "
                    "VALUES (:t, :claim, :task, 'fact', :statement, 'high', 'supported', "
                    "'qa', :run)"
                ),
                {
                    "t": tenant_key,
                    "claim": current_claim_id,
                    "task": task_id,
                    "statement": f"Claim {current_claim_id}",
                    "run": model_run_id,
                },
            )
        await connection.execute(
            text(
                "INSERT INTO sources (tenant_key, source_id, connector_name, external_id, "
                "source_locator, source_tier, status) VALUES "
                "(:t, :source_id, 'web', :external_id, 'https://example.test/source', "
                "'T2', 'active')"
            ),
            {
                "t": tenant_key,
                "source_id": source_id,
                "external_id": f"web-{source_id}",
            },
        )
        await connection.execute(
            text(
                "INSERT INTO source_revisions (tenant_key, source_revision_id, source_id, "
                "revision_fingerprint, source_hash, captured_at, status, media_type) VALUES "
                "(:t, :revision_id, :source_id, :fingerprint, :source_hash, "
                "statement_timestamp(), 'active', 'text/html')"
            ),
            {
                "t": tenant_key,
                "revision_id": source_revision_id,
                "source_id": source_id,
                "fingerprint": _sha("native-revision-1"),
                "source_hash": _sha("source-body-1"),
            },
        )
        await connection.execute(
            text(
                "INSERT INTO chunks (tenant_key, chunk_id, source_revision_id, status, "
                "locator, spans, locator_hash, content_hash, content_text, untrusted_content) "
                "VALUES (:t, :chunk_id, :revision_id, 'active', CAST(:locator AS jsonb), "
                "CAST(:spans AS jsonb), :locator_hash, :content_hash, 'evidence text', true)"
            ),
            {
                "t": tenant_key,
                "chunk_id": chunk_id,
                "revision_id": source_revision_id,
                "locator": '{"kind":"line"}',
                "spans": '[{"start":1,"end":1}]',
                "locator_hash": _sha("locator-1"),
                "content_hash": _sha("chunk-body-1"),
            },
        )
        for current_claim_id, current_evidence_id in (
            (claim_id, claim_evidence_id),
            (side_claim_id, side_claim_evidence_id),
        ):
            await connection.execute(
                text(
                    "INSERT INTO claim_evidence (tenant_key, claim_evidence_id, claim_id, "
                    "chunk_id, relation, root_source_id, entailment_verified, evidence_valid) "
                    "VALUES (:t, :ce, :claim, :chunk, 'supports', :source_id, true, true)"
                ),
                {
                    "t": tenant_key,
                    "ce": current_evidence_id,
                    "claim": current_claim_id,
                    "chunk": chunk_id,
                    "source_id": source_id,
                },
            )
        await connection.execute(
            text(
                "INSERT INTO research_contracts (tenant_key, contract_id, task_id) "
                "VALUES (:t, :contract, :task)"
            ),
            {"t": tenant_key, "contract": contract.contract_id, "task": task_id},
        )
        contract_payload = _canonical(contract.model_dump(mode="json"))
        await connection.execute(
            text(
                "INSERT INTO research_contract_revisions (tenant_key, task_id, contract_id, "
                "revision, contract_hash, contract_payload) "
                "VALUES (:t, :task, :contract, 1, :hash, CAST(:payload AS jsonb))"
            ),
            {
                "t": tenant_key,
                "task": task_id,
                "contract": contract.contract_id,
                "hash": _sha(contract_payload),
                "payload": contract_payload,
            },
        )
        acl_run_id = uuid4()
        await connection.execute(
            text(
                "INSERT INTO acl_check_runs (tenant_key, acl_check_run_id, user_id, "
                "credential_id, acl_epoch, status, started_at) "
                "VALUES (:t, :run_id, :user_id, :credential_id, 0, 'running', :started_at)"
            ),
            {
                "t": tenant_key,
                "run_id": acl_run_id,
                "user_id": principal_id,
                "credential_id": uuid4(),
                "started_at": _dt("2026-08-01T09:30:00+00:00"),
            },
        )
        await connection.execute(
            text(
                "UPDATE acl_check_runs SET status = 'succeeded', fingerprint = :fingerprint, "
                "completed_at = :completed_at "
                "WHERE tenant_key = :t AND acl_check_run_id = :run_id"
            ),
            {
                "t": tenant_key,
                "run_id": acl_run_id,
                # No resources are seeded, so the allowed set is empty and the
                # snapshot trigger requires exactly its fingerprint.
                "fingerprint": _sha(""),
                "completed_at": _dt("2026-08-01T09:30:01+00:00"),
            },
        )
        await connection.execute(
            text(
                "INSERT INTO research_evidence_bundle_versions (tenant_key, task_id, "
                "evidence_bundle_version, bundle_hash, acl_snapshot_id, index_generation) "
                "VALUES (:t, :task, 1, :hash, :snapshot, 0)"
            ),
            {
                "t": tenant_key,
                "task": task_id,
                "hash": _sha("evidence-bundle"),
                "snapshot": acl_run_id,
            },
        )
        await _insert_dossier_version(
            connection, dossier, task_id=task_id, contract_id=contract.contract_id
        )
        await connection.execute(
            text(
                "INSERT INTO reports (tenant_key, report_id, task_id, title, status, "
                "current_version, row_version) "
                "VALUES (:t, :report, :task, 'R5 staleness test', 'draft', 0, 1)"
            ),
            {"t": tenant_key, "report": report_id, "task": task_id},
        )

    return StalenessSeed(
        tenant_key=tenant_key,
        task_id=task_id,
        session_id=session_id,
        report_id=report_id,
        claim_id=claim_id,
        side_claim_id=side_claim_id,
        model_run_id=model_run_id,
        contract_id=contract.contract_id,
        dossier_id=dossier_id,
        source_id=source_id,
        source_revision_id=source_revision_id,
        chunk_id=chunk_id,
        claim_evidence_id=claim_evidence_id,
        side_claim_evidence_id=side_claim_evidence_id,
    )


def _seed_for_publish(
    engine: AsyncEngine,
    seed: StalenessSeed,
    *,
    statement: str = "Observed growth in week 2",
) -> ReportBundle:
    dossier = _dossier(
        tenant_key=seed.tenant_key,
        task_id=seed.task_id,
        dossier_id=seed.dossier_id,
        revision=1,
        claim_id=seed.claim_id,
        statement=statement,
    )
    return _bundle(
        tenant_key=seed.tenant_key,
        task_id=seed.task_id,
        report_id=seed.report_id,
        contract=_contract(seed.task_id),
        dossier=dossier,
        claim_id=seed.claim_id,
        statement=statement,
        seed=seed,
    )


async def _publish_first_version(engine: AsyncEngine, seed: StalenessSeed) -> None:
    """Publish v1 through the real R4 service so lineage rows exist."""

    bundle = _seed_for_publish(engine, seed)
    session_factory = create_session_factory(engine)
    service = DatabaseReportService(
        session_factory=session_factory,
        artifact_store=InMemoryArtifactStore(),
        audit_service=AuditService(session_factory),
    )
    await service.publish(
        bundle=bundle,
        expected_report_row_version=1,
        idempotency_key="staleness-v1",
    )


async def _seed_invalidation_event(
    engine: AsyncEngine,
    seed: StalenessSeed,
    *,
    reason: str,
) -> tuple[UUID, UUID]:
    """Insert the upstream knowledge.source_invalidated outbox fact."""

    outbox_event_id = uuid4()
    correlation_id = uuid4()
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO outbox_events (tenant_key, outbox_event_id, correlation_id, "
                "aggregate_type, aggregate_id, event_type, idempotency_key, payload) "
                "VALUES (:t, :event_id, :correlation_id, 'source', :aggregate_id, "
                "'knowledge.source_invalidated', :idempotency_key, CAST(:payload AS jsonb))"
            ),
            {
                "t": seed.tenant_key,
                "event_id": outbox_event_id,
                "correlation_id": correlation_id,
                "aggregate_id": str(seed.source_id),
                "idempotency_key": f"source-invalidation:{seed.source_id}:{reason}",
                "payload": _canonical(
                    {
                        "reason": reason,
                        "source_id": str(seed.source_id),
                        "targets": STALENESS_TARGETS,
                    }
                ),
            },
        )
    return outbox_event_id, correlation_id


def _request(
    seed: StalenessSeed,
    *,
    cause: StalenessCause,
    outbox_event_id: UUID,
    correlation_id: UUID,
    tenant_key: str | None = None,
) -> StalenessRequest:
    return StalenessRequest(
        tenant_key=tenant_key or seed.tenant_key,
        source_id=seed.source_id,
        cause=cause,
        outbox_event_id=outbox_event_id,
        correlation_id=correlation_id,
        idempotency_key=f"staleness:{outbox_event_id}",
    )


def _make_staleness_service(
    engine: AsyncEngine,
) -> DatabaseStalenessService:
    session_factory = create_session_factory(engine)
    return DatabaseStalenessService(
        session_factory=session_factory,
        audit_service=AuditService(session_factory),
    )


async def _scalar(engine: AsyncEngine, sql: str, params: dict[str, Any]) -> Any:
    async with engine.connect() as connection:
        return await connection.scalar(text(sql), params)


async def _rows(engine: AsyncEngine, sql: str, params: dict[str, Any]) -> list[Any]:
    async with engine.connect() as connection:
        return (await connection.execute(text(sql), params)).all()


def _state_events_sql() -> str:
    return (
        "SELECT state, reason_code, superseding_report_id, superseding_report_version, "
        "source_id, source_revision_id FROM report_version_state_events "
        "WHERE tenant_key = :t AND report_id = :r ORDER BY occurred_at, state_event_id"
    )


async def _scenario_content_change_stales_but_stays_readable(database_url: str) -> None:
    engine = create_async_engine(database_url)
    seed = await _seed_scenario(engine, tenant_key=f"r5-content-{uuid4()}")
    await _publish_first_version(engine, seed)
    outbox_event_id, correlation_id = await _seed_invalidation_event(
        engine, seed, reason="content_changed"
    )
    service = _make_staleness_service(engine)
    try:
        result = await service.propagate_from_source(
            _request(seed, cause=StalenessCause.CONTENT_CHANGED,
                     outbox_event_id=outbox_event_id, correlation_id=correlation_id)
        )

        assert result.source_id == seed.source_id
        assert result.cause is StalenessCause.CONTENT_CHANGED
        assert result.invalidated_claim_evidence_count == 1
        assert result.staled_claim_ids == (seed.claim_id,)
        assert [
            (item.report_id, item.report_version, item.state)
            for item in result.affected_reports
        ] == [(seed.report_id, 1, "stale")]
        assert result.staled_session_ids == (seed.session_id,)

        events = await _rows(
            engine,
            _state_events_sql(),
            {"t": seed.tenant_key, "r": seed.report_id},
        )
        assert len(events) == 1
        assert events[0].state == "stale"
        assert events[0].reason_code == "content_changed"
        assert events[0].superseding_report_id is None
        assert events[0].superseding_report_version is None
        assert events[0].source_id == seed.source_id
        assert events[0].source_revision_id == seed.source_revision_id

        version_row = (
            await _rows(
                engine,
                "SELECT status, content_hash, summary FROM report_versions "
                "WHERE tenant_key = :t AND report_id = :r AND version = 1",
                {"t": seed.tenant_key, "r": seed.report_id},
            )
        )[0]
        assert version_row.status == "ready"
        assert version_row.summary == "Observed growth in week 2"

        published_evidence = await _scalar(
            engine,
            "SELECT evidence_valid FROM claim_evidence "
            "WHERE tenant_key = :t AND claim_evidence_id = :ce",
            {"t": seed.tenant_key, "ce": seed.claim_evidence_id},
        )
        assert published_evidence is False

        aggregate = (
            await _rows(
                engine,
                "SELECT status, row_version FROM reports "
                "WHERE tenant_key = :t AND report_id = :r",
                {"t": seed.tenant_key, "r": seed.report_id},
            )
        )[0]
        assert aggregate.status == "stale"
        assert aggregate.row_version == 3

        claim_state = await _scalar(
            engine,
            "SELECT validation_state FROM claims WHERE tenant_key = :t AND claim_id = :c",
            {"t": seed.tenant_key, "c": seed.claim_id},
        )
        assert claim_state == "stale"

        session_stale_at = await _scalar(
            engine,
            "SELECT stale_at IS NOT NULL FROM sessions "
            "WHERE tenant_key = :t AND session_id = :s",
            {"t": seed.tenant_key, "s": seed.session_id},
        )
        assert session_stale_at is True

        audit_count = await _scalar(
            engine,
            "SELECT count(*) FROM audit_events WHERE tenant_key = :t "
            "AND action = 'report.staleness'",
            {"t": seed.tenant_key},
        )
        assert audit_count == 1

        downstream = await _rows(
            engine,
            "SELECT event_type, payload FROM outbox_events WHERE tenant_key = :t "
            "AND event_type = 'report.staleness.propagated'",
            {"t": seed.tenant_key},
        )
        assert len(downstream) == 1
        assert downstream[0].payload["source_id"] == str(seed.source_id)
        assert downstream[0].payload["reason"] == "content_changed"

        completion_intents = await _scalar(
            engine,
            "SELECT count(*) FROM outbox_events WHERE tenant_key = :t "
            "AND event_type = 'report.publish.completed'",
            {"t": seed.tenant_key},
        )
        assert completion_intents == 1
    finally:
        await engine.dispose()


async def _scenario_revision_only_and_locator_change_stale(database_url: str) -> None:
    engine = create_async_engine(database_url)
    seed = await _seed_scenario(engine, tenant_key=f"r5-revision-{uuid4()}")
    await _publish_first_version(engine, seed)
    service = _make_staleness_service(engine)
    try:
        for reason, expected_cause in (
            ("revision_only", StalenessCause.REVISION_ONLY),
            ("locator_changed", StalenessCause.LOCATOR_CHANGED),
        ):
            outbox_event_id, correlation_id = await _seed_invalidation_event(
                engine, seed, reason=reason
            )
            result = await service.propagate_from_source(
                _request(seed, cause=expected_cause,
                         outbox_event_id=outbox_event_id, correlation_id=correlation_id)
            )
            assert result.cause is expected_cause

        events = await _rows(
            engine,
            _state_events_sql(),
            {"t": seed.tenant_key, "r": seed.report_id},
        )
        reasons = sorted(event.reason_code for event in events)
        assert reasons == ["locator_changed", "revision_only"]
        assert all(event.state == "stale" for event in events)
        assert all(event.source_id == seed.source_id for event in events)
        assert all(
            event.source_revision_id == seed.source_revision_id for event in events
        )

        version_row = (
            await _rows(
                engine,
                "SELECT status FROM report_versions "
                "WHERE tenant_key = :t AND report_id = :r AND version = 1",
                {"t": seed.tenant_key, "r": seed.report_id},
            )
        )[0]
        assert version_row.status == "ready"

        # Publish bumped row_version to 2; each new state event bumps it again.
        aggregate = (
            await _rows(
                engine,
                "SELECT row_version FROM reports WHERE tenant_key = :t AND report_id = :r",
                {"t": seed.tenant_key, "r": seed.report_id},
            )
        )[0]
        assert aggregate.row_version == 4
    finally:
        await engine.dispose()


async def _scenario_source_deleted_denies_immediately(database_url: str) -> None:
    engine = create_async_engine(database_url)
    seed = await _seed_scenario(engine, tenant_key=f"r5-deleted-{uuid4()}")
    await _publish_first_version(engine, seed)
    outbox_event_id, correlation_id = await _seed_invalidation_event(
        engine, seed, reason="deleted"
    )
    service = _make_staleness_service(engine)
    try:
        result = await service.propagate_from_source(
            _request(seed, cause=StalenessCause.SOURCE_DELETED,
                     outbox_event_id=outbox_event_id, correlation_id=correlation_id)
        )

        assert result.invalidated_claim_evidence_count == 2
        assert set(result.staled_claim_ids) == {seed.claim_id, seed.side_claim_id}

        side_evidence = await _scalar(
            engine,
            "SELECT evidence_valid FROM claim_evidence "
            "WHERE tenant_key = :t AND claim_evidence_id = :ce",
            {"t": seed.tenant_key, "ce": seed.side_claim_evidence_id},
        )
        assert side_evidence is False

        side_claim_state = await _scalar(
            engine,
            "SELECT validation_state FROM claims WHERE tenant_key = :t AND claim_id = :c",
            {"t": seed.tenant_key, "c": seed.side_claim_id},
        )
        assert side_claim_state == "stale"

        events = await _rows(
            engine,
            _state_events_sql(),
            {"t": seed.tenant_key, "r": seed.report_id},
        )
        assert len(events) == 1
        assert events[0].reason_code == "source_deleted"
    finally:
        await engine.dispose()


async def _scenario_source_forbidden_denies_immediately(database_url: str) -> None:
    engine = create_async_engine(database_url)
    seed = await _seed_scenario(engine, tenant_key=f"r5-forbidden-{uuid4()}")
    await _publish_first_version(engine, seed)
    outbox_event_id, correlation_id = await _seed_invalidation_event(
        engine, seed, reason="forbidden"
    )
    service = _make_staleness_service(engine)
    try:
        result = await service.propagate_from_source(
            _request(seed, cause=StalenessCause.SOURCE_FORBIDDEN,
                     outbox_event_id=outbox_event_id, correlation_id=correlation_id)
        )

        assert result.invalidated_claim_evidence_count == 2

        events = await _rows(
            engine,
            _state_events_sql(),
            {"t": seed.tenant_key, "r": seed.report_id},
        )
        assert len(events) == 1
        assert events[0].reason_code == "source_forbidden"

        aggregate = (
            await _rows(
                engine,
                "SELECT status FROM reports WHERE tenant_key = :t AND report_id = :r",
                {"t": seed.tenant_key, "r": seed.report_id},
            )
        )[0]
        assert aggregate.status == "stale"
    finally:
        await engine.dispose()


async def _scenario_acl_revoke_denies_immediately(database_url: str) -> None:
    engine = create_async_engine(database_url)
    seed = await _seed_scenario(engine, tenant_key=f"r5-acl-{uuid4()}")
    await _publish_first_version(engine, seed)
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "UPDATE principal_acl_epochs SET acl_epoch = acl_epoch + 1 "
                "WHERE tenant_key = :t"
            ),
            {"t": seed.tenant_key},
        )
    outbox_event_id, correlation_id = await _seed_invalidation_event(
        engine, seed, reason="acl_changed"
    )
    service = _make_staleness_service(engine)
    try:
        result = await service.propagate_from_source(
            _request(seed, cause=StalenessCause.ACL_CHANGED,
                     outbox_event_id=outbox_event_id, correlation_id=correlation_id)
        )

        assert result.invalidated_claim_evidence_count == 2
        assert result.staled_session_ids == (seed.session_id,)

        events = await _rows(
            engine,
            _state_events_sql(),
            {"t": seed.tenant_key, "r": seed.report_id},
        )
        assert len(events) == 1
        assert events[0].reason_code == "acl_changed"

        published_evidence = await _scalar(
            engine,
            "SELECT evidence_valid FROM claim_evidence "
            "WHERE tenant_key = :t AND claim_evidence_id = :ce",
            {"t": seed.tenant_key, "ce": seed.claim_evidence_id},
        )
        assert published_evidence is False
    finally:
        await engine.dispose()


async def _scenario_cross_tenant_request_is_rejected_without_writes(
    database_url: str,
) -> None:
    engine = create_async_engine(database_url)
    seed_a = await _seed_scenario(engine, tenant_key=f"r5-tenant-a-{uuid4()}")
    seed_b = await _seed_scenario(engine, tenant_key=f"r5-tenant-b-{uuid4()}")
    await _publish_first_version(engine, seed_a)
    outbox_event_id, correlation_id = await _seed_invalidation_event(
        engine, seed_a, reason="content_changed"
    )
    service = _make_staleness_service(engine)
    try:
        try:
            await service.propagate_from_source(
                _request(
                    seed_a,
                    cause=StalenessCause.CONTENT_CHANGED,
                    outbox_event_id=outbox_event_id,
                    correlation_id=correlation_id,
                    tenant_key=seed_b.tenant_key,
                )
            )
        except StalenessRejected as error:
            assert error.code == "STALENESS_REJECTED"
            assert error.reason_code == "OUTBOX_EVENT_NOT_FOUND"
        else:
            raise AssertionError("cross-tenant staleness request must fail closed")

        for seed, expected_status, expected_row_version in (
            (seed_a, "ready", 2),
            (seed_b, "draft", 1),
        ):
            state_events = await _scalar(
                engine,
                "SELECT count(*) FROM report_version_state_events WHERE tenant_key = :t",
                {"t": seed.tenant_key},
            )
            assert state_events == 0
            aggregate = (
                await _rows(
                    engine,
                    "SELECT status, row_version FROM reports "
                    "WHERE tenant_key = :t AND report_id = :r",
                    {"t": seed.tenant_key, "r": seed.report_id},
                )
            )[0]
            assert aggregate.status == expected_status
            assert aggregate.row_version == expected_row_version
            published_evidence = await _scalar(
                engine,
                "SELECT evidence_valid FROM claim_evidence "
                "WHERE tenant_key = :t AND claim_evidence_id = :ce",
                {"t": seed.tenant_key, "ce": seed.claim_evidence_id},
            )
            assert published_evidence is True

        try:
            await service.propagate_from_source(
                _request(
                    seed_a,
                    cause=StalenessCause.SOURCE_DELETED,
                    outbox_event_id=outbox_event_id,
                    correlation_id=correlation_id,
                )
            )
        except StalenessRejected as error:
            assert error.reason_code == "PAYLOAD_MISMATCH"
        else:
            raise AssertionError("cause that contradicts the event payload must fail closed")

        assert await _scalar(
            engine,
            "SELECT count(*) FROM report_version_state_events WHERE tenant_key = :t",
            {"t": seed_a.tenant_key},
        ) == 0
    finally:
        await engine.dispose()


async def _scenario_unknown_source_is_rejected(database_url: str) -> None:
    engine = create_async_engine(database_url)
    seed = await _seed_scenario(engine, tenant_key=f"r5-unknown-{uuid4()}")
    outbox_event_id, correlation_id = await _seed_invalidation_event(
        engine, seed, reason="content_changed"
    )
    service = _make_staleness_service(engine)
    try:
        await service.propagate_from_source(
            _request(seed, cause=StalenessCause.CONTENT_CHANGED,
                     outbox_event_id=outbox_event_id, correlation_id=correlation_id)
        )
        stranger = StalenessRequest(
            tenant_key=seed.tenant_key,
            source_id=uuid4(),
            cause=StalenessCause.CONTENT_CHANGED,
            outbox_event_id=outbox_event_id,
            correlation_id=correlation_id,
            idempotency_key="staleness:stranger",
        )
        try:
            await service.propagate_from_source(stranger)
        except StalenessRejected as error:
            assert error.reason_code == "PAYLOAD_MISMATCH"
        else:
            raise AssertionError("request source must match the outbox event payload")
    finally:
        await engine.dispose()


async def _scenario_unchanged_source_is_a_noop(database_url: str) -> None:
    engine = create_async_engine(database_url)
    seed = await _seed_scenario(engine, tenant_key=f"r5-noop-{uuid4()}")
    outbox_event_id, correlation_id = await _seed_invalidation_event(
        engine, seed, reason="content_changed"
    )
    service = _make_staleness_service(engine)
    try:
        result = await service.propagate_from_source(
            _request(seed, cause=StalenessCause.CONTENT_CHANGED,
                     outbox_event_id=outbox_event_id, correlation_id=correlation_id)
        )

        assert result.affected_reports == ()
        assert result.invalidated_claim_evidence_count == 0
        assert result.staled_claim_ids == ()
        assert result.staled_session_ids == ()

        assert await _scalar(
            engine,
            "SELECT count(*) FROM report_version_state_events WHERE tenant_key = :t",
            {"t": seed.tenant_key},
        ) == 0

        aggregate = (
            await _rows(
                engine,
                "SELECT status, row_version FROM reports "
                "WHERE tenant_key = :t AND report_id = :r",
                {"t": seed.tenant_key, "r": seed.report_id},
            )
        )[0]
        assert aggregate.status == "draft"
        assert aggregate.row_version == 1

        published_evidence = await _scalar(
            engine,
            "SELECT evidence_valid FROM claim_evidence "
            "WHERE tenant_key = :t AND claim_evidence_id = :ce",
            {"t": seed.tenant_key, "ce": seed.claim_evidence_id},
        )
        assert published_evidence is True

        downstream = await _scalar(
            engine,
            "SELECT count(*) FROM outbox_events WHERE tenant_key = :t "
            "AND event_type = 'report.staleness.propagated'",
            {"t": seed.tenant_key},
        )
        assert downstream == 1
    finally:
        await engine.dispose()


async def _scenario_duplicate_replay_produces_single_state_event(
    database_url: str,
) -> None:
    engine = create_async_engine(database_url)
    seed = await _seed_scenario(engine, tenant_key=f"r5-replay-{uuid4()}")
    await _publish_first_version(engine, seed)
    outbox_event_id, correlation_id = await _seed_invalidation_event(
        engine, seed, reason="content_changed"
    )
    request = _request(
        seed, cause=StalenessCause.CONTENT_CHANGED,
        outbox_event_id=outbox_event_id, correlation_id=correlation_id,
    )
    service = _make_staleness_service(engine)
    try:
        first = await service.propagate_from_source(request)
        replay = await service.propagate_from_source(request)

        assert [
            (item.report_id, item.report_version, item.state)
            for item in replay.affected_reports
        ] == [
            (item.report_id, item.report_version, item.state)
            for item in first.affected_reports
        ]
        assert replay.invalidated_claim_evidence_count == 0

        state_events = await _scalar(
            engine,
            "SELECT count(*) FROM report_version_state_events WHERE tenant_key = :t",
            {"t": seed.tenant_key},
        )
        assert state_events == 1

        aggregate = (
            await _rows(
                engine,
                "SELECT row_version FROM reports WHERE tenant_key = :t AND report_id = :r",
                {"t": seed.tenant_key, "r": seed.report_id},
            )
        )[0]
        assert aggregate.row_version == 3

        downstream = await _scalar(
            engine,
            "SELECT count(*) FROM outbox_events WHERE tenant_key = :t "
            "AND event_type = 'report.staleness.propagated'",
            {"t": seed.tenant_key},
        )
        assert downstream == 1
    finally:
        await engine.dispose()


async def _scenario_concurrent_races_produce_one_transition(database_url: str) -> None:
    engine = create_async_engine(database_url)
    seed = await _seed_scenario(engine, tenant_key=f"r5-race-{uuid4()}")
    await _publish_first_version(engine, seed)
    outbox_event_id, correlation_id = await _seed_invalidation_event(
        engine, seed, reason="content_changed"
    )
    request = _request(
        seed, cause=StalenessCause.CONTENT_CHANGED,
        outbox_event_id=outbox_event_id, correlation_id=correlation_id,
    )
    try:
        await asyncio.gather(
            *(_make_staleness_service(engine).propagate_from_source(request) for _ in range(2))
        )

        state_events = await _scalar(
            engine,
            "SELECT count(*) FROM report_version_state_events WHERE tenant_key = :t",
            {"t": seed.tenant_key},
        )
        assert state_events == 1

        aggregate = (
            await _rows(
                engine,
                "SELECT row_version, status FROM reports "
                "WHERE tenant_key = :t AND report_id = :r",
                {"t": seed.tenant_key, "r": seed.report_id},
            )
        )[0]
        assert aggregate.row_version == 3
        assert aggregate.status == "stale"

        downstream = await _scalar(
            engine,
            "SELECT count(*) FROM outbox_events WHERE tenant_key = :t "
            "AND event_type = 'report.staleness.propagated'",
            {"t": seed.tenant_key},
        )
        assert downstream == 1
    finally:
        await engine.dispose()


async def _scenario_superseded_requires_later_validated_publication(
    database_url: str,
) -> None:
    engine = create_async_engine(database_url)
    seed = await _seed_scenario(engine, tenant_key=f"r5-supersede-{uuid4()}")
    await _publish_first_version(engine, seed)
    first_event, first_correlation = await _seed_invalidation_event(
        engine, seed, reason="content_changed"
    )
    service = _make_staleness_service(engine)
    try:
        first = await service.propagate_from_source(
            _request(seed, cause=StalenessCause.CONTENT_CHANGED,
                     outbox_event_id=first_event, correlation_id=first_correlation)
        )
        assert [item.state for item in first.affected_reports] == ["stale"]
        assert await _scalar(
            engine,
            "SELECT count(*) FROM report_version_state_events "
            "WHERE tenant_key = :t AND state = 'superseded'",
            {"t": seed.tenant_key},
        ) == 0

        revised_statement = "Revised growth after source update"
        revised_claim_id = uuid4()
        revised_evidence_id = uuid4()
        revised_dossier = _dossier(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            dossier_id=seed.dossier_id,
            revision=2,
            claim_id=revised_claim_id,
            statement=revised_statement,
        )
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO claims (tenant_key, claim_id, task_id, claim_type, statement, "
                    "confidence_level, validation_state, created_by_worker, model_run_id) "
                    "VALUES (:t, :claim, :task, 'fact', :statement, 'high', 'supported', "
                    "'qa', :run)"
                ),
                {
                    "t": seed.tenant_key,
                    "claim": revised_claim_id,
                    "task": seed.task_id,
                    "statement": revised_statement,
                    "run": seed.model_run_id,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO claim_evidence (tenant_key, claim_evidence_id, claim_id, "
                    "chunk_id, relation, root_source_id, entailment_verified, evidence_valid) "
                    "VALUES (:t, :ce, :claim, :chunk, 'supports', :source_id, true, true)"
                ),
                {
                    "t": seed.tenant_key,
                    "ce": revised_evidence_id,
                    "claim": revised_claim_id,
                    "chunk": seed.chunk_id,
                    "source_id": seed.source_id,
                },
            )
            await _insert_dossier_version(
                connection,
                revised_dossier,
                task_id=seed.task_id,
                contract_id=seed.contract_id,
            )

        session_factory = create_session_factory(engine)
        report_service = DatabaseReportService(
            session_factory=session_factory,
            artifact_store=InMemoryArtifactStore(),
            audit_service=AuditService(session_factory),
        )
        revised_bundle = _bundle(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            report_id=seed.report_id,
            contract=_contract(seed.task_id),
            dossier=revised_dossier,
            claim_id=revised_claim_id,
            statement=revised_statement,
            seed=replace(seed, claim_evidence_id=revised_evidence_id),
        )
        published = await report_service.publish(
            bundle=revised_bundle,
            # v1 publish bumped row_version to 2 and the first propagation to 3.
            expected_report_row_version=3,
            idempotency_key="staleness-v2",
        )
        assert published.report_version == 2

        second_event, second_correlation = await _seed_invalidation_event(
            engine, seed, reason="locator_changed"
        )
        second = await service.propagate_from_source(
            _request(seed, cause=StalenessCause.LOCATOR_CHANGED,
                     outbox_event_id=second_event, correlation_id=second_correlation)
        )

        outcomes = {
            (item.report_version, item.state) for item in second.affected_reports
        }
        assert (1, "superseded") in outcomes
        assert (2, "stale") in outcomes

        events = await _rows(
            engine,
            _state_events_sql(),
            {"t": seed.tenant_key, "r": seed.report_id},
        )
        superseded = [
            event
            for event in events
            if event.state == "superseded"
            and event.reason_code == "locator_changed"
        ]
        assert len(superseded) == 1
        assert superseded[0].superseding_report_id == seed.report_id
        assert superseded[0].superseding_report_version == 2

        stale_after = [
            event
            for event in events
            if event.state == "stale"
            and event.reason_code == "locator_changed"
        ]
        assert len(stale_after) == 1
        assert stale_after[0].superseding_report_id is None
    finally:
        await engine.dispose()


def _noop_stage_executor() -> Any:
    from app.tasks.contracts import TaskStage
    from app.tasks.stages import StageRunOutcome, StageRunResult

    async def execute(
        _stage_run_id: UUID,
        _lease_owner: str,
        _trace_headers: Any,
    ) -> StageRunResult:
        return StageRunResult(
            outcome=StageRunOutcome.EXECUTED,
            task_id=uuid4(),
            correlation_id=uuid4(),
            stage_name=TaskStage.RENDER_REPORT,
            stage_revision=1,
            attempt=1,
            result_hash=None,
            safe_error_code=None,
        )

    return execute


def _noop_work_executor() -> Any:
    from app.tasks.work_items import WorkItemRunOutcome, WorkItemRunResult

    async def execute(
        _claim: Any,
        _trace_headers: Any,
    ) -> WorkItemRunResult:
        return WorkItemRunResult(
            outcome=WorkItemRunOutcome.EXECUTED,
            work_item_id=uuid4(),
            task_id=uuid4(),
            correlation_id=uuid4(),
            attempt=1,
            result_hash=None,
            safe_error_code=None,
            next_retry_at=None,
        )

    return execute


def _runtime_settings(database_url: str) -> Any:
    from secrets import token_urlsafe

    from app.config import Settings

    return Settings.model_construct(
        database_url=SecretStr(database_url),
        migration_database_url=SecretStr(database_url),
        test_database_url=SecretStr(database_url),
        redis_url=SecretStr("redis://127.0.0.1:56379/0"),
        report_token_active_key_id="r5-test-key",
        report_token_peppers={"r5-test-key": SecretStr(token_urlsafe(32))},
    )


def _test_invalidate_knowledge_consumer_propagates_staleness() -> None:
    """The registered gtm.invalidate_knowledge consumer drives real propagation."""

    from app.tasks.celery_app import TASK3_OUTBOX_TASK_NAMES
    from app.tasks.celery_tasks import (
        StageExecutorRegistry,
        WorkItemExecutorRegistry,
    )
    from app.tasks.contracts import TaskStage
    from app.tasks.runtime import create_task3_celery_runtime

    def scenario(database_url: str) -> None:
        async def seed_fixture() -> tuple[StalenessSeed, UUID]:
            engine = create_async_engine(database_url)
            try:
                seed = await _seed_scenario(engine, tenant_key=f"r5-consumer-{uuid4()}")
                await _publish_first_version(engine, seed)
                outbox_event_id, _correlation_id = await _seed_invalidation_event(
                    engine, seed, reason="content_changed"
                )
                return seed, outbox_event_id
            finally:
                await engine.dispose()

        seed, outbox_event_id = asyncio.run(seed_fixture())

        runtime = create_task3_celery_runtime(
            _runtime_settings(database_url),
            stage_registry=StageExecutorRegistry(
                {TaskStage.RENDER_REPORT: _noop_stage_executor()}
            ),
            work_item_registry=WorkItemExecutorRegistry(
                {"adjudication": _noop_work_executor()}
            ),
        )
        assert "gtm.invalidate_knowledge" in TASK3_OUTBOX_TASK_NAMES
        assert "gtm.invalidate_knowledge" in runtime.application.tasks
        delivery = runtime.application.tasks["gtm.invalidate_knowledge"].apply(
            kwargs={
                "tenant_key": seed.tenant_key,
                "outbox_event_id": str(outbox_event_id),
            }
        )
        assert delivery.successful(), delivery.result

        async def assert_state() -> None:
            engine = create_async_engine(database_url)
            try:
                events = await _rows(
                    engine,
                    _state_events_sql(),
                    {"t": seed.tenant_key, "r": seed.report_id},
                )
                assert len(events) == 1
                assert events[0].reason_code == "content_changed"
                aggregate = (
                    await _rows(
                        engine,
                        "SELECT status FROM reports WHERE tenant_key = :t AND report_id = :r",
                        {"t": seed.tenant_key, "r": seed.report_id},
                    )
                )[0]
                assert aggregate.status == "stale"
            finally:
                await engine.dispose()

        asyncio.run(assert_state())

    with _provisioned_database() as database_url:
        scenario(database_url)


def test_content_change_stales_but_stays_readable() -> None:
    _run_scenario(_scenario_content_change_stales_but_stays_readable)


def test_revision_only_and_locator_change_stale() -> None:
    _run_scenario(_scenario_revision_only_and_locator_change_stale)


def test_source_deleted_denies_immediately() -> None:
    _run_scenario(_scenario_source_deleted_denies_immediately)


def test_source_forbidden_denies_immediately() -> None:
    _run_scenario(_scenario_source_forbidden_denies_immediately)


def test_acl_revoke_denies_immediately() -> None:
    _run_scenario(_scenario_acl_revoke_denies_immediately)


def test_cross_tenant_request_is_rejected_without_writes() -> None:
    _run_scenario(_scenario_cross_tenant_request_is_rejected_without_writes)


def test_unknown_source_is_rejected() -> None:
    _run_scenario(_scenario_unknown_source_is_rejected)


def test_unchanged_source_is_a_noop() -> None:
    _run_scenario(_scenario_unchanged_source_is_a_noop)


def test_duplicate_replay_produces_single_state_event() -> None:
    _run_scenario(_scenario_duplicate_replay_produces_single_state_event)


def test_concurrent_races_produce_one_transition() -> None:
    _run_scenario(_scenario_concurrent_races_produce_one_transition)


def test_superseded_requires_later_validated_publication() -> None:
    _run_scenario(_scenario_superseded_requires_later_validated_publication)


def test_invalidate_knowledge_consumer_propagates_staleness() -> None:
    _test_invalidate_knowledge_consumer_propagates_staleness()
