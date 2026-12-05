"""Follow-up decisions against a disposable database at migration head.

Covers the R8 rules end to end: same-thread reuse gated on non-stale version,
current ACL epoch and valid evidence; revise creating a real task; cross-thread
explicit reuse retaining IDs only; cross-thread implicit rejection; forged
caller session identifiers; and the persisted-state proof that no report or
evidence body crosses a thread boundary.
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from hashlib import sha256
from json import dumps
from typing import Any
from uuid import UUID, uuid4, uuid5

from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.audit.service import AuditService
from app.channel.contracts import InboundCardAction
from app.channel.handlers import FeishuIngressHandler, IngressOutcome
from app.db.session import (
    create_isolated_database_engine,
    create_session_factory,
    require_test_database_url,
)
from app.evidence.contracts import (
    ClaimEvidenceRecord,
    ClaimRecord,
    ClaimType,
    EvidenceRelation,
    ValidationState,
)
from app.identity.service import DatabaseIdentityService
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
from app.sessions.contracts import SessionKey
from app.sessions.followups import (
    DatabaseReportFollowUpService,
    FollowUpDecision,
    FollowUpRequest,
    FollowUpResult,
)
from tests.integration.database_utils import temporary_test_database_url

DATA_CUTOFF_AT = datetime(2026, 8, 1, 9, 50, tzinfo=UTC)
GENERATED_AT = datetime(2026, 8, 1, 10, 0, tzinfo=UTC)
STATEMENT = "Observed growth in week 2"
QUOTE = "Observed growth evidence quote"
FORBIDDEN_BODY_STRINGS = (STATEMENT, QUOTE)


def _approved_database_url() -> str:
    if os.environ.get("M1A_EVIDENCE_TEST_DATABASE_APPROVED") != "approved":
        raise RuntimeError("M1A_EVIDENCE_TEST_DATABASE_APPROVED=approved is required")
    database_url = os.environ.get("M1A_EVIDENCE_TEST_DATABASE_URL")
    if database_url is None:
        raise RuntimeError("M1A_EVIDENCE_TEST_DATABASE_URL is required")
    return require_test_database_url(database_url)


@contextmanager
def _provisioned_database() -> Iterator[str]:
    base_url = _approved_database_url()
    with temporary_test_database_url(base_url, "report_followups") as database_url:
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
class FollowUpSeed:
    tenant_key: str
    principal_id: UUID
    session_a_id: UUID
    session_b_id: UUID
    task_id: UUID
    report_id: UUID
    claim_id: UUID
    contract_id: UUID
    dossier_id: UUID
    source_id: UUID
    source_revision_id: UUID
    chunk_id: UUID
    claim_evidence_id: UUID
    model_run_id: UUID


def _session_key(seed: FollowUpSeed, thread_key: str) -> SessionKey:
    return SessionKey(
        tenant_key=seed.tenant_key,
        chat_id="chat",
        thread_key=thread_key,
        user_id=seed.principal_id,
        agent_profile="default",
    )


def _request(
    seed: FollowUpSeed,
    *,
    thread_key: str = "thread-a",
    original_session_id: UUID | None = None,
    explicit_report_id: UUID | None = None,
    explicit_report_version: int | None = None,
    **flags: Any,
) -> FollowUpRequest:
    return FollowUpRequest(
        session_key=_session_key(seed, thread_key),
        original_session_id=(
            seed.session_a_id if original_session_id is None else original_session_id
        ),
        original_thread_key="thread-a",
        question="Explain the ROAS calculation in more detail",
        explicit_report_id=explicit_report_id,
        explicit_report_version=explicit_report_version,
        **flags,
    )


def _contract(task_id: UUID) -> ResearchContract:
    return ResearchContract.create(
        contract_id=uuid4(),
        task_id=task_id,
        revision=1,
        objective="Isolate report follow ups by thread",
        decision_context="m1a-r8-integration",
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
    seed: FollowUpSeed,
    claim_evidence_id: UUID | None = None,
) -> ReportBundle:
    evidence_id = seed.claim_evidence_id if claim_evidence_id is None else claim_evidence_id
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
                        claim_evidence_id=evidence_id,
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
                claim_evidence_id=evidence_id,
                claim_id=claim_id,
                chunk_id=seed.chunk_id,
                source_id=seed.source_id,
                source_revision_id=seed.source_revision_id,
                root_source_id=seed.source_id,
                source_locator="https://example.test/source",
                locator_span="line-1",
                quote=QUOTE,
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


async def _seed_scenario(engine: AsyncEngine, *, tenant_key: str) -> FollowUpSeed:
    """Seed one tenant with two threads, one evidenced task and a draft report."""

    task_id = uuid4()
    principal_id = uuid4()
    session_a_id = uuid4()
    session_b_id = uuid4()
    claim_id = uuid4()
    report_id = uuid4()
    contract = _contract(task_id)
    dossier_id = uuid5(task_id, f"m1a-research-dossier:{tenant_key}")
    model_run_id = uuid4()
    source_id = uuid4()
    source_revision_id = uuid4()
    chunk_id = uuid4()
    claim_evidence_id = uuid4()
    dossier = _dossier(
        tenant_key=tenant_key,
        task_id=task_id,
        dossier_id=dossier_id,
        revision=1,
        claim_id=claim_id,
        statement=STATEMENT,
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
        for session_id, thread_key in ((session_a_id, "thread-a"), (session_b_id, "thread-b")):
            await connection.execute(
                text(
                    "INSERT INTO sessions (tenant_key, session_id, chat_id, thread_key, "
                    "user_id, agent_profile) VALUES (:t, :s, 'chat', :thread, :p, 'default')"
                ),
                {"t": tenant_key, "s": session_id, "thread": thread_key, "p": principal_id},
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
                "s": session_a_id,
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
        await connection.execute(
            text(
                "INSERT INTO claims (tenant_key, claim_id, task_id, claim_type, statement, "
                "confidence_level, validation_state, created_by_worker, model_run_id) "
                "VALUES (:t, :claim, :task, 'fact', :statement, 'high', 'supported', "
                "'qa', :run)"
            ),
            {
                "t": tenant_key,
                "claim": claim_id,
                "task": task_id,
                "statement": STATEMENT,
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
            {"t": tenant_key, "source_id": source_id, "external_id": f"web-{source_id}"},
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
        await connection.execute(
            text(
                "INSERT INTO claim_evidence (tenant_key, claim_evidence_id, claim_id, "
                "chunk_id, relation, root_source_id, entailment_verified, evidence_valid) "
                "VALUES (:t, :ce, :claim, :chunk, 'supports', :source_id, true, true)"
            ),
            {
                "t": tenant_key,
                "ce": claim_evidence_id,
                "claim": claim_id,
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
                "VALUES (:t, :report, :task, 'R8 follow up test', 'draft', 0, 1)"
            ),
            {"t": tenant_key, "report": report_id, "task": task_id},
        )

    return FollowUpSeed(
        tenant_key=tenant_key,
        principal_id=principal_id,
        session_a_id=session_a_id,
        session_b_id=session_b_id,
        task_id=task_id,
        report_id=report_id,
        claim_id=claim_id,
        contract_id=contract.contract_id,
        dossier_id=dossier_id,
        source_id=source_id,
        source_revision_id=source_revision_id,
        chunk_id=chunk_id,
        claim_evidence_id=claim_evidence_id,
        model_run_id=model_run_id,
    )


async def _publish_version(
    engine: AsyncEngine,
    seed: FollowUpSeed,
    *,
    idempotency_key: str,
    statement: str = STATEMENT,
    dossier_revision: int = 1,
    expected_report_row_version: int = 1,
) -> int:
    """Publish through the real R4 service so lineage rows exist."""

    claim_id = uuid4() if dossier_revision > 1 else seed.claim_id
    claim_evidence_id = uuid4() if dossier_revision > 1 else seed.claim_evidence_id
    dossier = _dossier(
        tenant_key=seed.tenant_key,
        task_id=seed.task_id,
        dossier_id=seed.dossier_id,
        revision=dossier_revision,
        claim_id=claim_id,
        statement=statement,
    )
    if dossier_revision > 1:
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
                    "claim": claim_id,
                    "task": seed.task_id,
                    "statement": statement,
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
                    "ce": claim_evidence_id,
                    "claim": claim_id,
                    "chunk": seed.chunk_id,
                    "source_id": seed.source_id,
                },
            )
            await _insert_dossier_version(
                connection,
                dossier,
                task_id=seed.task_id,
                contract_id=seed.contract_id,
            )
    bundle = _bundle(
        tenant_key=seed.tenant_key,
        task_id=seed.task_id,
        report_id=seed.report_id,
        contract=_contract(seed.task_id),
        dossier=dossier,
        claim_id=claim_id,
        statement=statement,
        seed=seed,
        claim_evidence_id=claim_evidence_id,
    )
    session_factory = create_session_factory(engine)
    service = DatabaseReportService(
        session_factory=session_factory,
        artifact_store=InMemoryArtifactStore(),
        audit_service=AuditService(session_factory),
    )
    published = await service.publish(
        bundle=bundle,
        expected_report_row_version=expected_report_row_version,
        idempotency_key=idempotency_key,
    )
    return published.report_version


async def _grant_content(engine: AsyncEngine, seed: FollowUpSeed, *, epoch: int = 0) -> None:
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO report_grants (tenant_key, report_id, principal_id, scope, "
                "acl_epoch_at_issue) VALUES (:t, :r, :p, 'content', :epoch)"
            ),
            {"t": seed.tenant_key, "r": seed.report_id, "p": seed.principal_id, "epoch": epoch},
        )


async def _set_working_context(
    engine: AsyncEngine,
    seed: FollowUpSeed,
    session_id: UUID,
    context: dict[str, Any],
) -> None:
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "UPDATE sessions SET working_context = CAST(:ctx AS jsonb) "
                "WHERE tenant_key = :t AND session_id = :s"
            ),
            {
                "t": seed.tenant_key,
                "s": session_id,
                "ctx": _canonical(context),
            },
        )


async def _working_context(engine: AsyncEngine, seed: FollowUpSeed, session_id: UUID) -> Any:
    async with engine.connect() as connection:
        return (
            await connection.execute(
                text(
                    "SELECT working_context FROM sessions "
                    "WHERE tenant_key = :t AND session_id = :s"
                ),
                {"t": seed.tenant_key, "s": session_id},
            )
        ).scalar_one()


async def _scalar(engine: AsyncEngine, sql: str, params: dict[str, Any]) -> Any:
    async with engine.connect() as connection:
        return await connection.scalar(text(sql), params)


async def _rows(engine: AsyncEngine, sql: str, params: dict[str, Any]) -> list[Any]:
    async with engine.connect() as connection:
        return (await connection.execute(text(sql), params)).all()


async def _insert_state_event(
    engine: AsyncEngine,
    seed: FollowUpSeed,
    *,
    state: str,
    reason: str,
    report_version: int,
    superseding_version: int | None,
) -> None:
    """Mirror the state row R5's propagation writes once its guard passed."""

    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO report_version_state_events (tenant_key, report_id, "
                "report_version, state, reason_code, superseding_report_id, "
                "superseding_report_version, idempotency_key, correlation_id) "
                "VALUES (:t, :r, :v, :state, :reason, :sup_id, :sup_v, :idem, :corr)"
            ),
            {
                "t": seed.tenant_key,
                "r": seed.report_id,
                "v": report_version,
                "state": state,
                "reason": reason,
                "sup_id": seed.report_id if superseding_version is not None else None,
                "sup_v": superseding_version,
                "idem": f"test:{state}:{report_version}:{reason}",
                "corr": uuid4(),
            },
        )


def _make_followup_service(database_url: str) -> DatabaseReportFollowUpService:
    engine = create_isolated_database_engine(database_url)
    return DatabaseReportFollowUpService(session_factory=create_session_factory(engine))


async def _decision_values(engine: AsyncEngine, seed: FollowUpSeed) -> list[Any]:
    return await _rows(
        engine,
        "SELECT decision_value FROM session_decisions WHERE tenant_key = :t "
        "ORDER BY recorded_at, decision_id",
        {"t": seed.tenant_key},
    )


async def _assert_no_body_in_persisted_state(engine: AsyncEngine, seed: FollowUpSeed) -> None:
    contexts = await _rows(
        engine,
        "SELECT working_context FROM sessions WHERE tenant_key = :t",
        {"t": seed.tenant_key},
    )
    decisions = await _decision_values(engine, seed)
    for row in (*contexts, *decisions):
        serialized = _canonical(row[0] if not isinstance(row, str) else row)
        for forbidden in FORBIDDEN_BODY_STRINGS:
            assert forbidden not in serialized


async def _scenario_same_thread_explain_and_reformat_reuse(database_url: str) -> None:
    owner_engine = create_async_engine(database_url)
    seed = await _seed_scenario(owner_engine, tenant_key=f"r8-reuse-{uuid4()}")
    published_version = await _publish_version(
        owner_engine, seed, idempotency_key="reuse-v1"
    )
    assert published_version == 1
    await _grant_content(owner_engine, seed)
    await _set_working_context(
        owner_engine, seed, seed.session_a_id, {"report_ids": [str(seed.report_id)]}
    )
    service = _make_followup_service(database_url)
    try:
        result = await service.handle(_request(seed))
        assert result.decision.mode == "reuse"
        assert result.decision.reason_code == "explain"
        assert result.decision.report_id == seed.report_id
        assert result.decision.base_version == 1
        assert result.decision.requires_new_task is False
        assert result.new_task_id is None
        assert result.retained_report_ids == (seed.report_id,)
        assert result.original_session_id == seed.session_a_id

        reformat = await service.handle(_request(seed, wants_reformat=True))
        assert reformat.decision.mode == "reuse"
        assert reformat.decision.reason_code == "reformat"

        assert await _scalar(
            owner_engine,
            "SELECT count(*) FROM report_versions WHERE tenant_key = :t",
            {"t": seed.tenant_key},
        ) == 1
        assert await _scalar(
            owner_engine,
            "SELECT count(*) FROM report_version_state_events WHERE tenant_key = :t",
            {"t": seed.tenant_key},
        ) == 0
        assert await _scalar(
            owner_engine,
            "SELECT count(*) FROM research_tasks WHERE tenant_key = :t",
            {"t": seed.tenant_key},
        ) == 1
        context = await _working_context(owner_engine, seed, seed.session_a_id)
        assert context == {"report_ids": [str(seed.report_id)]}

        decisions = await _decision_values(owner_engine, seed)
        assert len(decisions) == 2
        assert decisions[0][0]["mode"] == "reuse"
        assert decisions[0][0]["reason_code"] == "explain"
        assert decisions[1][0]["reason_code"] == "reformat"
        await _assert_no_body_in_persisted_state(owner_engine, seed)
    finally:
        await owner_engine.dispose()


async def _scenario_stale_version_revises_and_creates_task(database_url: str) -> None:
    owner_engine = create_async_engine(database_url)
    seed = await _seed_scenario(owner_engine, tenant_key=f"r8-stale-{uuid4()}")
    await _publish_version(owner_engine, seed, idempotency_key="stale-v1")
    await _grant_content(owner_engine, seed)
    await _set_working_context(
        owner_engine, seed, seed.session_a_id, {"report_ids": [str(seed.report_id)]}
    )
    await _insert_state_event(
        owner_engine,
        seed,
        state="stale",
        reason="content_change",
        report_version=1,
        superseding_version=None,
    )
    service = _make_followup_service(database_url)
    try:
        result = await service.handle(_request(seed))
        assert result.decision.mode == "revise"
        assert result.decision.reason_code == "stale"
        assert result.decision.requires_new_task is True
        assert result.new_task_id is not None

        task_row = (
            await _rows(
                owner_engine,
                "SELECT session_id, task_kind, state, ingress_event_key FROM research_tasks "
                "WHERE tenant_key = :t AND task_id = :task",
                {"t": seed.tenant_key, "task": result.new_task_id},
            )
        )[0]
        assert str(task_row.session_id) == str(seed.session_a_id)
        assert task_row.task_kind == "deep_research"
        assert task_row.state == "RECEIVED"
        assert task_row.ingress_event_key == f"report-followup:{result.decision_id}"

        context = await _working_context(owner_engine, seed, seed.session_a_id)
        assert str(result.new_task_id) in context["task_ids"]

        assert await _scalar(
            owner_engine,
            "SELECT count(*) FROM report_version_state_events WHERE tenant_key = :t",
            {"t": seed.tenant_key},
        ) == 1
        superseded = await _scalar(
            owner_engine,
            "SELECT count(*) FROM report_version_state_events WHERE tenant_key = :t "
            "AND state = 'superseded'",
            {"t": seed.tenant_key},
        )
        assert superseded == 0
    finally:
        await owner_engine.dispose()


async def _scenario_superseded_only_after_validated_publication(database_url: str) -> None:
    owner_engine = create_async_engine(database_url)
    seed = await _seed_scenario(owner_engine, tenant_key=f"r8-supersede-{uuid4()}")
    await _publish_version(owner_engine, seed, idempotency_key="sup-v1")
    await _grant_content(owner_engine, seed)
    await _set_working_context(
        owner_engine, seed, seed.session_a_id, {"report_ids": [str(seed.report_id)]}
    )
    service = _make_followup_service(database_url)
    try:
        before = await service.handle(_request(seed))
        assert before.decision.mode == "reuse"
        assert before.decision.base_version == 1
        assert await _scalar(
            owner_engine,
            "SELECT count(*) FROM report_version_state_events WHERE tenant_key = :t",
            {"t": seed.tenant_key},
        ) == 0

        second_version = await _publish_version(
            owner_engine,
            seed,
            idempotency_key="sup-v2",
            statement="Revised growth after source update",
            dossier_revision=2,
            expected_report_row_version=2,
        )
        assert second_version == 2
        assert await _scalar(
            owner_engine,
            "SELECT count(*) FROM report_version_state_events WHERE tenant_key = :t "
            "AND state = 'superseded'",
            {"t": seed.tenant_key},
        ) == 0

        await _insert_state_event(
            owner_engine,
            seed,
            state="superseded",
            reason="content_change",
            report_version=1,
            superseding_version=2,
        )

        latest = await service.handle(_request(seed))
        assert latest.decision.mode == "reuse"
        assert latest.decision.base_version == 2

        pinned = await service.handle(
            _request(
                seed,
                explicit_report_id=seed.report_id,
                explicit_report_version=1,
            )
        )
        assert pinned.decision.mode == "revise"
        assert pinned.decision.reason_code == "stale"
        assert pinned.decision.requires_new_task is True
    finally:
        await owner_engine.dispose()


async def _scenario_cross_thread_explicit_reuse_retains_ids_only(database_url: str) -> None:
    owner_engine = create_async_engine(database_url)
    seed = await _seed_scenario(owner_engine, tenant_key=f"r8-cross-{uuid4()}")
    await _publish_version(owner_engine, seed, idempotency_key="cross-v1")
    await _grant_content(owner_engine, seed)
    context_a = {
        "report_ids": [str(seed.report_id)],
        "task_ids": [str(seed.task_id)],
    }
    await _set_working_context(owner_engine, seed, seed.session_a_id, context_a)
    await _set_working_context(owner_engine, seed, seed.session_b_id, {})
    service = _make_followup_service(database_url)
    try:
        result = await service.handle(
            _request(
                seed,
                thread_key="thread-b",
                original_session_id=seed.session_a_id,
                explicit_report_id=seed.report_id,
                explicit_report_version=1,
            )
        )
        assert result.decision.mode == "reuse"
        assert result.decision.reason_code == "cross_thread"
        assert result.decision.requires_new_task is False
        assert result.session_id == seed.session_b_id
        assert result.original_session_id == seed.session_a_id

        context_b = await _working_context(owner_engine, seed, seed.session_b_id)
        assert context_b == {"report_ids": [str(seed.report_id)]}
        assert await _working_context(owner_engine, seed, seed.session_a_id) == context_a

        for entry in context_b["report_ids"]:
            UUID(entry)
        await _assert_no_body_in_persisted_state(owner_engine, seed)
    finally:
        await owner_engine.dispose()


async def _scenario_cross_thread_implicit_reference_never_reuses(database_url: str) -> None:
    owner_engine = create_async_engine(database_url)
    seed = await _seed_scenario(owner_engine, tenant_key=f"r8-implicit-{uuid4()}")
    await _publish_version(owner_engine, seed, idempotency_key="implicit-v1")
    await _grant_content(owner_engine, seed)
    context_a = {"report_ids": [str(seed.report_id)]}
    await _set_working_context(owner_engine, seed, seed.session_a_id, context_a)
    await _set_working_context(owner_engine, seed, seed.session_b_id, {})
    service = _make_followup_service(database_url)
    try:
        result = await service.handle(
            _request(seed, thread_key="thread-b", original_session_id=seed.session_a_id)
        )
        assert result.decision.mode == "reject"
        assert result.decision.reason_code == "cross_thread"
        assert result.decision.requires_new_task is True
        assert result.new_task_id is None
        assert result.decision.report_id is None

        assert await _scalar(
            owner_engine,
            "SELECT count(*) FROM research_tasks WHERE tenant_key = :t",
            {"t": seed.tenant_key},
        ) == 1
        assert await _working_context(owner_engine, seed, seed.session_a_id) == context_a
        assert await _working_context(owner_engine, seed, seed.session_b_id) == {}
        decisions = await _decision_values(owner_engine, seed)
        assert decisions[-1][0]["mode"] == "reject"
    finally:
        await owner_engine.dispose()


async def _scenario_forged_original_session_id_fails_closed(database_url: str) -> None:
    owner_engine = create_async_engine(database_url)
    seed = await _seed_scenario(owner_engine, tenant_key=f"r8-forged-{uuid4()}")
    await _publish_version(owner_engine, seed, idempotency_key="forged-v1")
    await _grant_content(owner_engine, seed)
    await _set_working_context(
        owner_engine, seed, seed.session_a_id, {"report_ids": [str(seed.report_id)]}
    )
    other_tenant = f"r8-forged-other-{uuid4()}"
    other_engine = owner_engine
    other_principal_id = uuid4()
    other_session_id = uuid4()
    async with other_engine.begin() as connection:
        await connection.execute(
            text("INSERT INTO tenants (tenant_key, display_name) VALUES (:t, :t)"),
            {"t": other_tenant},
        )
        await connection.execute(
            text(
                "INSERT INTO principals (tenant_key, principal_id, kind, external_key) "
                "VALUES (:t, :p, 'user', :ext)"
            ),
            {"t": other_tenant, "p": other_principal_id, "ext": "other-user"},
        )
        await connection.execute(
            text(
                "INSERT INTO sessions (tenant_key, session_id, chat_id, thread_key, "
                "user_id, agent_profile) VALUES (:t, :s, 'chat', 'thread', :p, 'default')"
            ),
            {"t": other_tenant, "s": other_session_id, "p": other_principal_id},
        )
    service = _make_followup_service(database_url)
    try:
        unknown = await service.handle(
            _request(
                seed,
                thread_key="thread-b",
                original_session_id=uuid4(),
                explicit_report_id=seed.report_id,
                explicit_report_version=1,
            )
        )
        assert unknown.decision.mode == "reject"
        assert unknown.decision.reason_code == "uncertain"
        assert unknown.decision.requires_new_task is False
        assert unknown.original_session_id is None

        cross_tenant = await service.handle(
            _request(
                seed,
                thread_key="thread-b",
                original_session_id=other_session_id,
                explicit_report_id=seed.report_id,
                explicit_report_version=1,
            )
        )
        assert cross_tenant.decision.mode == "reject"
        assert cross_tenant.decision.reason_code == "uncertain"

        assert await _scalar(
            owner_engine,
            "SELECT count(*) FROM research_tasks WHERE tenant_key = :t",
            {"t": seed.tenant_key},
        ) == 1
        context_b = await _working_context(owner_engine, seed, seed.session_b_id)
        assert context_b == {}
    finally:
        await owner_engine.dispose()


async def _scenario_acl_and_evidence_gates(database_url: str) -> None:
    owner_engine = create_async_engine(database_url)
    seed = await _seed_scenario(owner_engine, tenant_key=f"r8-gates-{uuid4()}")
    await _publish_version(owner_engine, seed, idempotency_key="gates-v1")
    await _grant_content(owner_engine, seed, epoch=0)
    await _set_working_context(
        owner_engine, seed, seed.session_a_id, {"report_ids": [str(seed.report_id)]}
    )
    service = _make_followup_service(database_url)
    try:
        async with owner_engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE principal_acl_epochs SET acl_epoch = 1 "
                    "WHERE tenant_key = :t AND principal_id = :p"
                ),
                {"t": seed.tenant_key, "p": seed.principal_id},
            )
        moved = await service.handle(_request(seed))
        assert moved.decision.mode == "revise"
        assert moved.decision.reason_code == "stale"

        async with owner_engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE principal_acl_epochs SET acl_epoch = 0 "
                    "WHERE tenant_key = :t AND principal_id = :p"
                ),
                {"t": seed.tenant_key, "p": seed.principal_id},
            )
        restored = await service.handle(_request(seed))
        assert restored.decision.mode == "reuse"

        async with owner_engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE report_grants SET revoked_at = statement_timestamp() "
                    "WHERE tenant_key = :t AND report_id = :r"
                ),
                {"t": seed.tenant_key, "r": seed.report_id},
            )
        revoked = await service.handle(_request(seed))
        assert revoked.decision.mode == "reject"
        assert revoked.decision.reason_code == "uncertain"

        async with owner_engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE report_grants SET revoked_at = NULL "
                    "WHERE tenant_key = :t AND report_id = :r"
                ),
                {"t": seed.tenant_key, "r": seed.report_id},
            )
        async with owner_engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE claim_evidence SET evidence_valid = false "
                    "WHERE tenant_key = :t AND claim_evidence_id = :ce"
                ),
                {"t": seed.tenant_key, "ce": seed.claim_evidence_id},
            )
        invalidated = await service.handle(_request(seed))
        assert invalidated.decision.mode == "revise"
        assert invalidated.decision.reason_code == "stale"

        unknown = await service.handle(
            _request(seed, explicit_report_id=uuid4(), explicit_report_version=1)
        )
        assert unknown.decision.mode == "reject"
        assert unknown.decision.reason_code == "uncertain"

        async with owner_engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE sessions SET stale_at = statement_timestamp() "
                    "WHERE tenant_key = :t AND session_id = :s"
                ),
                {"t": seed.tenant_key, "s": seed.session_a_id},
            )
        staled_session = await service.handle(_request(seed))
        assert staled_session.decision.mode == "reject"
        assert staled_session.decision.reason_code == "uncertain"
    finally:
        await owner_engine.dispose()


async def _scenario_revision_classification_creates_tasks(database_url: str) -> None:
    owner_engine = create_async_engine(database_url)
    seed = await _seed_scenario(owner_engine, tenant_key=f"r8-revise-{uuid4()}")
    await _publish_version(owner_engine, seed, idempotency_key="revise-v1")
    await _grant_content(owner_engine, seed)
    await _set_working_context(
        owner_engine, seed, seed.session_a_id, {"report_ids": [str(seed.report_id)]}
    )
    service = _make_followup_service(database_url)
    cases = [
        {"new_source_count": 2},
        {"new_time_range": True},
        {"new_metric": True},
        {"uncertain": True},
        {"contradicts_prior": True},
    ]
    try:
        seen_task_ids: set[UUID] = set()
        for index, flags in enumerate(cases):
            result = await service.handle(_request(seed, **flags))
            assert result.decision.mode == "revise", flags
            expected_reason = "new_source" if (
                "contradicts_prior" in flags or "new_source_count" in flags
            ) else ("new_window" if flags.get("new_time_range") else (
                "new_metric" if flags.get("new_metric") else "uncertain"
            ))
            assert result.decision.reason_code == expected_reason, flags
            assert result.decision.requires_new_task is True
            assert result.new_task_id is not None
            assert result.new_task_id not in seen_task_ids
            seen_task_ids.add(result.new_task_id)
            task_state = await _scalar(
                owner_engine,
                "SELECT state FROM research_tasks WHERE tenant_key = :t AND task_id = :task",
                {"t": seed.tenant_key, "task": result.new_task_id},
            )
            assert task_state == "RECEIVED", index
        assert await _scalar(
            owner_engine,
            "SELECT count(*) FROM research_tasks WHERE tenant_key = :t",
            {"t": seed.tenant_key},
        ) == 1 + len(cases)
        context = await _working_context(owner_engine, seed, seed.session_a_id)
        assert len(context["task_ids"]) == len(cases)
        await _assert_no_body_in_persisted_state(owner_engine, seed)
    finally:
        await owner_engine.dispose()


class _RecordingFollowUpService:
    def __init__(self, result: FollowUpResult) -> None:
        self.result = result
        self.requests: list[FollowUpRequest] = []
        self.sessions: list[Any] = []

    async def handle_in_session(self, session: Any, request: FollowUpRequest) -> FollowUpResult:
        self.sessions.append(session)
        self.requests.append(request)
        return self.result


def _followup_result(seed: FollowUpSeed) -> FollowUpResult:
    return FollowUpResult(
        decision=FollowUpDecision(
            mode="reuse",
            reason_code="cross_thread",
            report_id=seed.report_id,
            base_version=1,
            requires_new_task=False,
        ),
        decision_id=uuid4(),
        session_id=seed.session_b_id,
        original_session_id=seed.session_a_id,
        base_task_id=seed.task_id,
        new_task_id=None,
        retained_report_ids=(seed.report_id,),
    )


async def _scenario_ingress_handler_routes_followup_actions(database_url: str) -> None:
    owner_engine = create_async_engine(database_url)
    seed = await _seed_scenario(owner_engine, tenant_key=f"r8-ingress-{uuid4()}")
    open_id = f"open-{uuid4()}"
    async with owner_engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO user_identities (tenant_key, principal_id, provider, "
                "app_scoped_open_id) VALUES (:t, :p, 'feishu', :open_id)"
            ),
            {"t": seed.tenant_key, "p": seed.principal_id, "open_id": open_id},
        )
    session_factory = create_session_factory(owner_engine)
    fake = _RecordingFollowUpService(_followup_result(seed))
    handler = FeishuIngressHandler(
        session_factory=session_factory,
        identity_service=DatabaseIdentityService(session_factory),
        handler_version="r8-test",
        follow_up_service=fake,
    )
    base_action = {
        "kind": "report_followup",
        "thread_key": "thread-b",
        "original_session_id": str(seed.session_a_id),
        "question": "Explain the ROAS calculation",
        "explicit_report_id": str(seed.report_id),
        "explicit_report_version": 1,
    }
    try:
        routed = await handler.handle(
            InboundCardAction(
                tenant_key=seed.tenant_key,
                ingress_event_key=f"followup-{uuid4()}",
                actor_open_id=open_id,
                event_at=_dt("2026-08-01T10:00:00+00:00"),
                event_kind="card_action",
                chat_id="chat",
                action_name="report_followup",
                action_value=dict(base_action),
            )
        )
        assert routed.outcome is IngressOutcome.ACCEPTED
        assert len(fake.requests) == 1
        assert fake.requests[0].session_key.thread_key == "thread-b"
        assert fake.requests[0].explicit_report_id == seed.report_id
        assert fake.sessions

        malformed = await handler.handle(
            InboundCardAction(
                tenant_key=seed.tenant_key,
                ingress_event_key=f"followup-{uuid4()}",
                actor_open_id=open_id,
                event_at=_dt("2026-08-01T10:00:00+00:00"),
                event_kind="card_action",
                chat_id="chat",
                action_name="report_followup",
                action_value={"kind": "report_followup", "question": "missing thread"},
            )
        )
        assert malformed.outcome is IngressOutcome.REJECTED
        assert len(fake.requests) == 1

        bare_handler = FeishuIngressHandler(
            session_factory=session_factory,
            identity_service=DatabaseIdentityService(session_factory),
            handler_version="r8-test",
        )
        unconfigured = await bare_handler.handle(
            InboundCardAction(
                tenant_key=seed.tenant_key,
                ingress_event_key=f"followup-{uuid4()}",
                actor_open_id=open_id,
                event_at=_dt("2026-08-01T10:00:00+00:00"),
                event_kind="card_action",
                chat_id="chat",
                action_name="report_followup",
                action_value=dict(base_action),
            )
        )
        assert unconfigured.outcome is IngressOutcome.REJECTED
    finally:
        await owner_engine.dispose()


def test_same_thread_explain_and_reformat_reuse() -> None:
    _run_scenario(_scenario_same_thread_explain_and_reformat_reuse)


def test_stale_version_revises_and_creates_task() -> None:
    _run_scenario(_scenario_stale_version_revises_and_creates_task)


def test_superseded_only_after_validated_publication() -> None:
    _run_scenario(_scenario_superseded_only_after_validated_publication)


def test_cross_thread_explicit_reuse_retains_ids_only() -> None:
    _run_scenario(_scenario_cross_thread_explicit_reuse_retains_ids_only)


def test_cross_thread_implicit_reference_never_reuses() -> None:
    _run_scenario(_scenario_cross_thread_implicit_reference_never_reuses)


def test_forged_original_session_id_fails_closed() -> None:
    _run_scenario(_scenario_forged_original_session_id_fails_closed)


def test_acl_and_evidence_gates() -> None:
    _run_scenario(_scenario_acl_and_evidence_gates)


def test_revision_classification_creates_tasks() -> None:
    _run_scenario(_scenario_revision_classification_creates_tasks)


def test_ingress_handler_routes_followup_actions() -> None:
    _run_scenario(_scenario_ingress_handler_routes_followup_actions)
