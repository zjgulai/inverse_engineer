"""Publish-path versioning tests against a disposable database at migration head."""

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
from app.core.errors import DomainError, ResourceNotFound
from app.db.session import (
    create_isolated_database_engine,
    create_session_factory,
    require_test_database_url,
)
from app.evidence.contracts import ClaimRecord, ClaimType, ValidationState
from app.reports.contracts import (
    ReportBundle,
    ReportClaim,
    ReportSection,
    ValidationSummary,
)
from app.reports.service import (
    DatabaseReportService,
    ReportPublishRejected,
    ReportRowVersionConflict,
    ReportVersionNotRevalidated,
    bundle_content_hash,
)
from app.reports.storage import ArtifactStore, InMemoryArtifactStore
from app.research.budget import BudgetSnapshot
from app.research.contracts import (
    ConnectorKind,
    MarketScope,
    PlannedSubquestion,
    ResearchContract,
    SourceFailure,
    SourceFailureCode,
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
from tests.integration.database_utils import temporary_test_database_url

DATA_CUTOFF_AT = datetime(2026, 8, 1, 9, 50, tzinfo=UTC)
GENERATED_AT = datetime(2026, 8, 1, 10, 0, tzinfo=UTC)


def _approved_database_url() -> str:
    if os.environ.get("M1A_EVIDENCE_TEST_DATABASE_APPROVED") != "approved":
        raise RuntimeError("M1A_EVIDENCE_TEST_DATABASE_APPROVED=approved is required")
    database_url = os.environ.get("M1A_EVIDENCE_TEST_DATABASE_URL")
    if database_url is None:
        raise RuntimeError("M1A_EVIDENCE_TEST_DATABASE_URL is required")
    return require_test_database_url(database_url)


@contextmanager
def _provisioned_database() -> Iterator[str]:
    """Provision a disposable database replayed from base to migration head.

    The previous provisioning upgraded whatever database the shared test URL
    pointed at; that made this suite order-dependent on foreign migration tests.
    A disposable replayed database is self-contained and runs the real 0019
    lineage triggers.
    """

    base_url = _approved_database_url()
    with temporary_test_database_url(base_url, "report_versioning") as database_url:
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


class CountingArtifactStore(InMemoryArtifactStore):
    def __init__(self) -> None:
        super().__init__()
        self.put_calls = 0
        self.get_calls = 0

    @property
    def stored_objects(self) -> int:
        return len(self._objects)

    async def put_once(self, **kwargs: Any) -> Any:
        self.put_calls += 1
        return await super().put_once(**kwargs)

    async def get(self, **kwargs: Any) -> Any:
        self.get_calls += 1
        return await super().get(**kwargs)


def _dt(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=UTC)


def _contract(task_id: UUID) -> ResearchContract:
    return ResearchContract.create(
        contract_id=uuid4(),
        task_id=task_id,
        revision=1,
        objective="Publish immutable report versions",
        decision_context="m1a-r4-integration",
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


@dataclass(frozen=True)
class PublishSeed:
    tenant_key: str
    task_id: UUID
    report_id: UUID
    claim_id: UUID
    contract_id: UUID
    dossier_id: UUID
    missing_source_id: UUID
    model_run_id: UUID
    contract: ResearchContract
    dossier: ResearchDossier
    bundle: ReportBundle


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


def _dossier(
    *,
    tenant_key: str,
    task_id: UUID,
    dossier_id: UUID,
    revision: int,
    claim_id: UUID,
    statement: str,
    missing_source_id: UUID,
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
        missing_sources=(
            SourceFailure(
                source_id=missing_source_id,
                source_locator="https://example.test/missing",
                connector_name=ConnectorKind.WEB_PAGE,
                code=SourceFailureCode.NETWORK,
                detail="timeout",
            ),
        ),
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


def _bundle_for(
    *,
    tenant_key: str,
    task_id: UUID,
    report_id: UUID,
    contract: ResearchContract,
    dossier: ResearchDossier,
    claim_id: UUID,
    statement: str,
    missing_source_id: UUID,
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
            ReportClaim(claim=claim, section=ReportSection.EXECUTIVE_SUMMARY, order=0),
        ),
        recommendations=(),
        evidence_map=(),
        missing_sources=dossier.missing_sources,
        validation_summary=ValidationSummary(
            publishable_claims=1,
            supported_claims=1,
            contested_claims=0,
            insufficient_claims=0,
            rejected_claims=0,
            stale_claims=0,
            missing_sources=1,
        ),
    )


def _canonical(value: Any) -> str:
    return dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


async def _seed_publish_scenario(
    engine: AsyncEngine,
    *,
    tenant_key: str,
    report_id: UUID | None = None,
    statement: str = "Observed growth in week 2",
) -> PublishSeed:
    task_id = uuid4()
    principal_id = uuid4()
    session_id = uuid4()
    claim_id = uuid4()
    contract = _contract(task_id)
    missing_source_id = uuid4()
    model_run_id = uuid4()
    resolved_report_id = report_id or uuid4()
    dossier_id = uuid5(task_id, f"m1a-research-dossier:{tenant_key}")
    dossier = _dossier(
        tenant_key=tenant_key,
        task_id=task_id,
        dossier_id=dossier_id,
        revision=1,
        claim_id=claim_id,
        statement=statement,
        missing_source_id=missing_source_id,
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
                "input_hash": sha256(b"prompt").hexdigest(),
                "started_at": _dt("2026-08-01T09:00:00+00:00"),
                "finished_at": _dt("2026-08-01T09:00:00+00:00"),
                "output_hash": sha256(b"model-output").hexdigest(),
            },
        )
        await connection.execute(
            text(
                "INSERT INTO claims (tenant_key, claim_id, task_id, claim_type, statement, "
                "confidence_level, validation_state, created_by_worker, model_run_id) "
                "VALUES (:t, :claim, :task, 'fact', :statement, 'high', 'supported', 'qa', :run)"
            ),
            {
                "t": tenant_key,
                "claim": claim_id,
                "task": task_id,
                "statement": statement,
                "run": model_run_id,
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
                "hash": sha256(contract_payload.encode("utf-8")).hexdigest(),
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
                "UPDATE acl_check_runs SET status = 'succeeded', "
                "fingerprint = :fingerprint, completed_at = :completed_at "
                "WHERE tenant_key = :t AND acl_check_run_id = :run_id"
            ),
            {
                "t": tenant_key,
                "run_id": acl_run_id,
                "fingerprint": sha256(b"").hexdigest(),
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
                "hash": sha256(b"evidence-bundle").hexdigest(),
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
                "VALUES (:t, :report, :task, 'R4 publish test', 'draft', 0, 1)"
            ),
            {"t": tenant_key, "report": resolved_report_id, "task": task_id},
        )

    bundle = _bundle_for(
        tenant_key=tenant_key,
        task_id=task_id,
        report_id=resolved_report_id,
        contract=contract,
        dossier=dossier,
        claim_id=claim_id,
        statement=statement,
        missing_source_id=missing_source_id,
    )
    return PublishSeed(
        tenant_key=tenant_key,
        task_id=task_id,
        report_id=bundle.report_id,
        claim_id=claim_id,
        contract_id=contract.contract_id,
        dossier_id=dossier_id,
        missing_source_id=missing_source_id,
        model_run_id=model_run_id,
        contract=contract,
        dossier=dossier,
        bundle=bundle,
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


def _make_service(
    database_url: str, store: ArtifactStore
) -> tuple[DatabaseReportService, AsyncEngine]:
    app_engine = create_isolated_database_engine(database_url)
    session_factory = create_session_factory(app_engine)
    service = DatabaseReportService(
        session_factory=session_factory,
        artifact_store=store,
        audit_service=AuditService(session_factory),
    )
    return service, app_engine


async def _scalar(engine: AsyncEngine, sql: str, params: dict[str, Any]) -> Any:
    async with engine.connect() as connection:
        return await connection.scalar(text(sql), params)


async def _rows(engine: AsyncEngine, sql: str, params: dict[str, Any]) -> list[Any]:
    async with engine.connect() as connection:
        return (await connection.execute(text(sql), params)).all()


def _publish_arguments(seed: PublishSeed, expected_row_version: int, key: str) -> dict[str, Any]:
    return {
        "bundle": seed.bundle,
        "expected_report_row_version": expected_row_version,
        "idempotency_key": key,
    }


async def _scenario_publish_is_idempotent_with_real_lineage(database_url: str) -> None:
    owner_engine = create_async_engine(database_url)
    seed = await _seed_publish_scenario(owner_engine, tenant_key=f"r4-idem-{uuid4()}")
    store = CountingArtifactStore()
    service, app_engine = _make_service(database_url, store)
    try:
        first = await service.publish(**_publish_arguments(seed, 1, "publish-1"))
        retry = await service.publish(**_publish_arguments(seed, 1, "publish-1-retry"))

        assert first.report_version == 1
        assert retry.report_version == 1
        assert retry.content_hash == first.content_hash
        assert retry.artifact_key == first.artifact_key
        assert retry.created_at == first.created_at
        assert first.summary == "Observed growth in week 2"
        assert first.summary != bundle_content_hash(seed.bundle)
        assert store.put_calls == 1

        version_rows = await _rows(
            owner_engine,
            "SELECT version, content_hash, status, summary FROM report_versions "
            "WHERE tenant_key = :t AND report_id = :r ORDER BY version",
            {"t": seed.tenant_key, "r": seed.report_id},
        )
        assert len(version_rows) == 1
        assert version_rows[0].version == 1
        assert version_rows[0].status == "ready"
        assert version_rows[0].summary == "Observed growth in week 2"

        manifests = await _rows(
            owner_engine,
            "SELECT bundle_hash, executive_summary, dossier_id, dossier_revision, "
            "contract_revision FROM report_version_manifests "
            "WHERE tenant_key = :t AND report_id = :r",
            {"t": seed.tenant_key, "r": seed.report_id},
        )
        assert len(manifests) == 1
        assert manifests[0].bundle_hash == bundle_content_hash(seed.bundle)
        assert manifests[0].executive_summary == "Observed growth in week 2"
        assert manifests[0].dossier_id == seed.dossier_id
        assert manifests[0].dossier_revision == 1
        assert manifests[0].contract_revision == 1

        completion_intents = await _rows(
            owner_engine,
            "SELECT aggregate_type, event_type, idempotency_key, payload FROM outbox_events "
            "WHERE tenant_key = :t",
            {"t": seed.tenant_key},
        )
        assert len(completion_intents) == 1
        assert completion_intents[0].event_type == "report.publish.completed"
        assert completion_intents[0].aggregate_type == "report"
        assert completion_intents[0].payload["report_version"] == 1

        publish_audits = await _scalar(
            owner_engine,
            "SELECT count(*) FROM audit_events WHERE tenant_key = :t AND action = 'report.publish'",
            {"t": seed.tenant_key},
        )
        assert publish_audits == 1

        aggregate = await _rows(
            owner_engine,
            "SELECT current_version, status, row_version FROM reports "
            "WHERE tenant_key = :t AND report_id = :r",
            {"t": seed.tenant_key, "r": seed.report_id},
        )
        assert aggregate[0].current_version == 1
        assert aggregate[0].status == "ready"
        assert aggregate[0].row_version == 2

        view = await service.get_version(
            tenant_key=seed.tenant_key, report_id=seed.report_id, report_version=1
        )
        assert "Observed growth in week 2" in view.html
        assert view.content_hash == first.content_hash
    finally:
        await app_engine.dispose()
        await owner_engine.dispose()


async def _scenario_changed_evidence_bumps_version_and_keeps_prior_immutable(
    database_url: str,
) -> None:
    owner_engine = create_async_engine(database_url)
    seed = await _seed_publish_scenario(owner_engine, tenant_key=f"r4-v2-{uuid4()}")
    store = CountingArtifactStore()
    service, app_engine = _make_service(database_url, store)
    try:
        first = await service.publish(**_publish_arguments(seed, 1, "v1"))
        assert first.report_version == 1
        prior_rows = await _rows(
            owner_engine,
            "SELECT * FROM report_versions WHERE tenant_key = :t AND report_id = :r "
            "AND version = 1",
            {"t": seed.tenant_key, "r": seed.report_id},
        )
        assert len(prior_rows) == 1

        revised_statement = "Revised growth after source update"
        revised_claim_id = uuid4()
        revised_dossier = _dossier(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            dossier_id=seed.dossier_id,
            revision=2,
            claim_id=revised_claim_id,
            statement=revised_statement,
            missing_source_id=seed.missing_source_id,
        )
        async with owner_engine.begin() as connection:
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
            await _insert_dossier_version(
                connection,
                revised_dossier,
                task_id=seed.task_id,
                contract_id=seed.contract_id,
            )

        revised_bundle = _bundle_for(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            report_id=seed.report_id,
            contract=seed.contract,
            dossier=revised_dossier,
            claim_id=revised_claim_id,
            statement=revised_statement,
            missing_source_id=seed.missing_source_id,
        )
        second = await service.publish(
            bundle=revised_bundle,
            expected_report_row_version=2,
            idempotency_key="v2",
        )

        assert second.report_version == 2
        assert second.content_hash != first.content_hash
        assert store.put_calls == 2
        assert second.summary == revised_statement

        current_rows = await _rows(
            owner_engine,
            "SELECT * FROM report_versions WHERE tenant_key = :t AND report_id = :r "
            "AND version = 1",
            {"t": seed.tenant_key, "r": seed.report_id},
        )
        assert current_rows == prior_rows
        versions = await _rows(
            owner_engine,
            "SELECT version FROM report_versions WHERE tenant_key = :t AND report_id = :r "
            "ORDER BY version",
            {"t": seed.tenant_key, "r": seed.report_id},
        )
        assert [row.version for row in versions] == [1, 2]
        manifests = await _rows(
            owner_engine,
            "SELECT report_version, bundle_hash FROM report_version_manifests "
            "WHERE tenant_key = :t AND report_id = :r ORDER BY report_version",
            {"t": seed.tenant_key, "r": seed.report_id},
        )
        assert [row.report_version for row in manifests] == [1, 2]
        assert manifests[0].bundle_hash != manifests[1].bundle_hash
        intentions = await _scalar(
            owner_engine,
            "SELECT count(*) FROM outbox_events WHERE tenant_key = :t "
            "AND event_type = 'report.publish.completed'",
            {"t": seed.tenant_key},
        )
        assert intentions == 2

        prior_view = await service.get_version(
            tenant_key=seed.tenant_key, report_id=seed.report_id, report_version=1
        )
        assert "Observed growth in week 2" in prior_view.html
        current_version = await _scalar(
            owner_engine,
            "SELECT current_version FROM reports WHERE tenant_key = :t AND report_id = :r",
            {"t": seed.tenant_key, "r": seed.report_id},
        )
        assert current_version == 2
    finally:
        await app_engine.dispose()
        await owner_engine.dispose()


async def _scenario_same_uuid_across_tenants_does_not_conflate(database_url: str) -> None:
    owner_engine = create_async_engine(database_url)
    shared_report_id = uuid4()
    seed_a = await _seed_publish_scenario(
        owner_engine,
        tenant_key=f"r4-tenant-a-{uuid4()}",
        report_id=shared_report_id,
        statement="Tenant A finding",
    )
    seed_b = await _seed_publish_scenario(
        owner_engine,
        tenant_key=f"r4-tenant-b-{uuid4()}",
        report_id=shared_report_id,
        statement="Tenant B finding",
    )
    store = CountingArtifactStore()
    service, app_engine = _make_service(database_url, store)
    try:
        published_a = await service.publish(**_publish_arguments(seed_a, 1, "tenant-a"))
        published_b = await service.publish(**_publish_arguments(seed_b, 1, "tenant-b"))

        assert published_a.report_version == 1
        assert published_b.report_version == 1
        assert published_a.content_hash != published_b.content_hash
        assert published_a.artifact_key != published_b.artifact_key
        assert store.put_calls == 2

        total = await _scalar(
            owner_engine,
            "SELECT count(*) FROM report_versions WHERE report_id = :r",
            {"r": shared_report_id},
        )
        assert total == 2

        view_a = await service.get_version(
            tenant_key=seed_a.tenant_key, report_id=shared_report_id, report_version=1
        )
        view_b = await service.get_version(
            tenant_key=seed_b.tenant_key, report_id=shared_report_id, report_version=1
        )
        assert "Tenant A finding" in view_a.html
        assert "Tenant B finding" in view_b.html
        assert view_a.html != view_b.html

        conflated = await _scalar(
            owner_engine,
            "SELECT count(*) FROM report_version_manifests WHERE report_id = :r "
            "AND bundle_hash = :h",
            {
                "r": shared_report_id,
                "h": bundle_content_hash(seed_a.bundle),
            },
        )
        assert conflated == 1
    finally:
        await app_engine.dispose()
        await owner_engine.dispose()


async def _scenario_wrong_row_version_is_rejected_without_writes(database_url: str) -> None:
    owner_engine = create_async_engine(database_url)
    seed = await _seed_publish_scenario(owner_engine, tenant_key=f"r4-cas-{uuid4()}")
    store = CountingArtifactStore()
    service, app_engine = _make_service(database_url, store)
    try:
        try:
            await service.publish(
                bundle=seed.bundle,
                expected_report_row_version=99,
                idempotency_key="stale-cas",
            )
        except ReportRowVersionConflict as error:
            assert error.code == "REPORT_ROW_VERSION_CONFLICT"
        else:
            raise AssertionError("stale expected row version must fail closed")

        # put_once precedes the CAS by design, so the artifact may be orphaned;
        # the orphan must be invisible and no lineage row may exist.
        assert store.put_calls == 1
        assert await _scalar(
            owner_engine,
            "SELECT count(*) FROM report_versions WHERE tenant_key = :t",
            {"t": seed.tenant_key},
        ) == 0
        assert await _scalar(
            owner_engine,
            "SELECT count(*) FROM report_version_manifests WHERE tenant_key = :t",
            {"t": seed.tenant_key},
        ) == 0
        assert await _scalar(
            owner_engine,
            "SELECT count(*) FROM outbox_events WHERE tenant_key = :t",
            {"t": seed.tenant_key},
        ) == 0
        try:
            await service.get_version(
                tenant_key=seed.tenant_key, report_id=seed.report_id, report_version=1
            )
        except ResourceNotFound:
            pass
        else:
            raise AssertionError("conflicted publish artifact must stay invisible")
        row_version = await _scalar(
            owner_engine,
            "SELECT row_version FROM reports WHERE tenant_key = :t AND report_id = :r",
            {"t": seed.tenant_key, "r": seed.report_id},
        )
        assert row_version == 1

        recovered = await service.publish(**_publish_arguments(seed, 1, "recovered"))
        assert recovered.report_version == 1
    finally:
        await app_engine.dispose()
        await owner_engine.dispose()


async def _scenario_stale_dossier_revision_fails_closed(database_url: str) -> None:
    owner_engine = create_async_engine(database_url)
    seed = await _seed_publish_scenario(
        owner_engine, tenant_key=f"r4-dossier-{uuid4()}", statement="Dossier v1 finding"
    )
    stale_bundle = seed.bundle
    current_statement = "Dossier v2 finding"
    current_claim_id = uuid4()
    current_dossier = _dossier(
        tenant_key=seed.tenant_key,
        task_id=seed.task_id,
        dossier_id=seed.dossier_id,
        revision=2,
        claim_id=current_claim_id,
        statement=current_statement,
        missing_source_id=seed.missing_source_id,
    )
    async with owner_engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO claims (tenant_key, claim_id, task_id, claim_type, statement, "
                "confidence_level, validation_state, created_by_worker, model_run_id) "
                "VALUES (:t, :claim, :task, 'fact', :statement, 'high', 'supported', 'qa', :run)"
            ),
            {
                "t": seed.tenant_key,
                "claim": current_claim_id,
                "task": seed.task_id,
                "statement": current_statement,
                "run": seed.model_run_id,
            },
        )
        await _insert_dossier_version(
            connection, current_dossier, task_id=seed.task_id, contract_id=seed.contract_id
        )
    store = CountingArtifactStore()
    service, app_engine = _make_service(database_url, store)
    try:
        try:
            await service.publish(
                bundle=stale_bundle,
                expected_report_row_version=1,
                idempotency_key="stale-dossier",
            )
        except ReportPublishRejected as error:
            assert error.reason_code == "DOSSIER_REVISION_MISMATCH"
            assert error.code == "REPORT_PUBLISH_REJECTED"
        else:
            raise AssertionError("bundle from a stale dossier revision must fail closed")

        assert store.put_calls == 0
        assert await _scalar(
            owner_engine,
            "SELECT count(*) FROM report_versions WHERE tenant_key = :t",
            {"t": seed.tenant_key},
        ) == 0
        assert await _scalar(
            owner_engine,
            "SELECT count(*) FROM report_version_manifests WHERE tenant_key = :t",
            {"t": seed.tenant_key},
        ) == 0

        current_bundle = _bundle_for(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            report_id=seed.report_id,
            contract=seed.contract,
            dossier=current_dossier,
            claim_id=current_claim_id,
            statement=current_statement,
            missing_source_id=seed.missing_source_id,
        )
        published = await service.publish(
            bundle=current_bundle,
            expected_report_row_version=1,
            idempotency_key="current-dossier",
        )
        assert published.report_version == 1
        manifest_revision = await _scalar(
            owner_engine,
            "SELECT dossier_revision FROM report_version_manifests "
            "WHERE tenant_key = :t AND report_id = :r",
            {"t": seed.tenant_key, "r": seed.report_id},
        )
        assert manifest_revision == 2
    finally:
        await app_engine.dispose()
        await owner_engine.dispose()


async def _seed_legacy_version(engine: AsyncEngine, seed: PublishSeed) -> None:
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO report_versions (tenant_key, report_id, version, content_hash, "
                "artifact_key, media_type, status, summary) "
                "VALUES (:t, :r, 1, :hash, :key, 'text/html; charset=utf-8', 'ready', "
                "'legacy display text')"
            ),
            {
                "t": seed.tenant_key,
                "r": seed.report_id,
                "hash": sha256(b"legacy-html").hexdigest(),
                "key": f"{seed.tenant_key}/sha256/{sha256(b'legacy-html').hexdigest()}",
            },
        )


async def _scenario_legacy_version_reads_fail_closed(database_url: str) -> None:
    owner_engine = create_async_engine(database_url)
    seed = await _seed_publish_scenario(owner_engine, tenant_key=f"r4-legacy-{uuid4()}")
    await _seed_legacy_version(owner_engine, seed)
    store = CountingArtifactStore()
    service, app_engine = _make_service(database_url, store)
    try:
        try:
            await service.get_version(
                tenant_key=seed.tenant_key, report_id=seed.report_id, report_version=1
            )
        except ReportVersionNotRevalidated as error:
            assert error.code == "LEGACY_NOT_REVALIDATED"
            assert isinstance(error, DomainError)
        else:
            raise AssertionError("legacy version without manifest must fail closed")
        assert store.get_calls == 0

        try:
            await service.get_version(
                tenant_key=seed.tenant_key, report_id=seed.report_id, report_version=7
            )
        except ResourceNotFound:
            pass
        else:
            raise AssertionError("missing version must be not found")
    finally:
        await app_engine.dispose()
        await owner_engine.dispose()


async def _scenario_publish_after_legacy_version_creates_revalidated_lineage(
    database_url: str,
) -> None:
    owner_engine = create_async_engine(database_url)
    seed = await _seed_publish_scenario(owner_engine, tenant_key=f"r4-heal-{uuid4()}")
    await _seed_legacy_version(owner_engine, seed)
    legacy_row = await _rows(
        owner_engine,
        "SELECT * FROM report_versions WHERE tenant_key = :t AND report_id = :r AND version = 1",
        {"t": seed.tenant_key, "r": seed.report_id},
    )
    store = CountingArtifactStore()
    service, app_engine = _make_service(database_url, store)
    try:
        published = await service.publish(**_publish_arguments(seed, 1, "after-legacy"))
        assert published.report_version == 2

        healed = await _rows(
            owner_engine,
            "SELECT * FROM report_versions WHERE tenant_key = :t AND report_id = :r "
            "AND version = 1",
            {"t": seed.tenant_key, "r": seed.report_id},
        )
        assert healed == legacy_row
        manifest_versions = await _rows(
            owner_engine,
            "SELECT report_version FROM report_version_manifests "
            "WHERE tenant_key = :t AND report_id = :r",
            {"t": seed.tenant_key, "r": seed.report_id},
        )
        assert [row.report_version for row in manifest_versions] == [2]
        view = await service.get_version(
            tenant_key=seed.tenant_key, report_id=seed.report_id, report_version=2
        )
        assert "Observed growth in week 2" in view.html
        try:
            await service.get_version(
                tenant_key=seed.tenant_key, report_id=seed.report_id, report_version=1
            )
        except ReportVersionNotRevalidated:
            pass
        else:
            raise AssertionError("legacy version must stay fail-closed after a new publish")
    finally:
        await app_engine.dispose()
        await owner_engine.dispose()


def test_publish_is_idempotent_with_real_lineage() -> None:
    _run_scenario(_scenario_publish_is_idempotent_with_real_lineage)


def test_changed_evidence_bumps_version_and_keeps_prior_immutable() -> None:
    _run_scenario(_scenario_changed_evidence_bumps_version_and_keeps_prior_immutable)


def test_same_uuid_across_tenants_does_not_conflate() -> None:
    _run_scenario(_scenario_same_uuid_across_tenants_does_not_conflate)


def test_wrong_row_version_is_rejected_without_writes() -> None:
    _run_scenario(_scenario_wrong_row_version_is_rejected_without_writes)


def test_stale_dossier_revision_fails_closed() -> None:
    _run_scenario(_scenario_stale_dossier_revision_fails_closed)


def test_legacy_version_reads_fail_closed() -> None:
    _run_scenario(_scenario_legacy_version_reads_fail_closed)


def test_publish_after_legacy_version_creates_revalidated_lineage() -> None:
    _run_scenario(_scenario_publish_after_legacy_version_creates_revalidated_lineage)
