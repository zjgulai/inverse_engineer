from __future__ import annotations

import asyncio
import os
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.audit.service import AuditService
from app.db.session import create_session_factory, require_test_database_url
from app.evidence.contracts import ClaimRecord, ClaimType, ConfidenceLevel, ValidationState
from app.reports.contracts import (
    ReportBundle,
    ReportClaim,
    ReportSection,
    SourceFailure,
    SourceFailureCode,
    ValidationSummary,
)
from app.reports.service import DatabaseReportService
from app.reports.storage import InMemoryArtifactStore
from app.research.contracts import (
    ConnectorKind,
    MarketScope,
    PlannedSubquestion,
    ResearchContract,
    StopCondition,
    TimeRange,
)

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)


class CountingInMemoryArtifactStore(InMemoryArtifactStore):
    def __init__(self) -> None:
        super().__init__()
        self.put_calls = 0

    async def put_once(self, *args: object, **kwargs: object) -> object:
        self.put_calls += 1
        return await super().put_once(*args, **kwargs)


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


def _dt(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=UTC)


def _contract(task_id: UUID) -> ResearchContract:
    return ResearchContract.create(
        contract_id=uuid4(),
        task_id=task_id,
        revision=1,
        objective="Validate campaign hypotheses",
        decision_context="pilot-check",
        markets=[MarketScope(country="US", locale="en-US", currency="USD", timezone="UTC")],
        time_range=TimeRange(
            start_at=_dt("2026-07-01T00:00:00+00:00"),
            end_at=_dt("2026-07-31T00:00:00+00:00"),
        ),
        subquestions=[
            PlannedSubquestion(
                subquestion_id=uuid4(),
                question="What worked in June?",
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


def _claim(*, claim_id: UUID, task_id: UUID, statement: str) -> ReportClaim:
    return ReportClaim(
        claim=ClaimRecord(
            claim_id=claim_id,
            task_id=task_id,
            claim_type=ClaimType.FACT,
            statement=statement,
            subject_entity_ids=[],
            metric_definition_id=None,
            event_time_start=None,
            event_time_end=None,
            valid_until=None,
            confidence_level=ConfidenceLevel.HIGH,
            validation_state=ValidationState.SUPPORTED,
            created_by_worker="qa",
            model_run_id=uuid4(),
        ),
        section=ReportSection.EXECUTIVE_SUMMARY,
        order=0,
    )


def _bundle(
    *,
    tenant_key: str,
    task_id: UUID,
    report_id: UUID,
    statement: str,
) -> ReportBundle:
    claim = _claim(
        claim_id=uuid4(),
        task_id=task_id,
        statement=f"Observed growth in week 2 {statement}",
    )
    return ReportBundle(
        tenant_key=tenant_key,
        task_id=task_id,
        report_id=report_id,
        report_version=1,
        audit_id=uuid4(),
        research_contract=_contract(task_id),
        generated_at=_dt("2026-08-01T10:00:00+00:00"),
        data_cutoff_at=_dt("2026-08-01T09:50:00+00:00"),
        executive_claim_ids=(claim.claim.claim_id,),
        claims=(claim,),
        recommendations=(),
        evidence_map=(
            {
                "claim_id": claim.claim.claim_id,
                "chunk_id": uuid4(),
                "source_id": uuid4(),
                "source_revision_id": uuid4(),
                "source_locator": "https://example.test/report",
                "locator_span": "p1",
                "quote": "Observed growth from source.",
                "citation_id": uuid4(),
            },
        ),
        missing_sources=(
            SourceFailure(
                source_id=uuid4(),
                source_locator="https://example.test/missing",
                connector_name=ConnectorKind.WEB_PAGE,
                code=SourceFailureCode.NETWORK,
                detail="timeout",
            ),
        ),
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


async def _seed_report(engine: AsyncEngine) -> tuple[str, UUID, UUID]:
    tenant_key = f"report-versioning-{uuid4()}"
    report_id = uuid4()
    task_id = uuid4()
    principal_id = uuid4()
    session_id = uuid4()
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO tenants (tenant_key, display_name) "
                "VALUES (:tenant_key, :tenant_key)"
            ),
            {"tenant_key": tenant_key},
        )
        await connection.execute(
            text(
                "INSERT INTO principals "
                "(tenant_key, principal_id, kind, external_key) "
                "VALUES (:tenant_key, :principal_id, 'user', :external_key)"
            ),
            {
                "tenant_key": tenant_key,
                "principal_id": principal_id,
                "external_key": f"user-{principal_id}",
            },
        )
        await connection.execute(
            text(
                "INSERT INTO principal_acl_epochs (tenant_key, principal_id) "
                "VALUES (:tenant_key, :principal_id)"
            ),
            {"tenant_key": tenant_key, "principal_id": principal_id},
        )
        await connection.execute(
            text(
                "INSERT INTO sessions "
                "(tenant_key, session_id, chat_id, thread_key, user_id, agent_profile) "
                "VALUES (:tenant_key, :session_id, 'chat', 'thread', :user_id, 'default')"
            ),
            {
                "tenant_key": tenant_key,
                "session_id": session_id,
                "user_id": principal_id,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO research_tasks "
                "(tenant_key, task_id, session_id, ingress_event_key, task_kind, state) "
                "VALUES (:tenant_key, :task_id, :session_id, :event_key, "
                "'deep_research', 'COMPLETED')"
            ),
            {
                "tenant_key": tenant_key,
                "task_id": task_id,
                "session_id": session_id,
                "event_key": f"event-{task_id}",
            },
        )
        await connection.execute(
            text(
                "INSERT INTO reports "
                "(tenant_key, report_id, task_id, title, status, current_version) "
                "VALUES (:tenant_key, :report_id, :task_id, 'Report publish test', 'ready', 0)"
            ),
            {
                "tenant_key": tenant_key,
                "report_id": report_id,
                "task_id": task_id,
            },
        )

    return tenant_key, report_id, task_id


async def _exercise_report_versioning() -> None:
    engine = create_async_engine(_test_database_url())
    try:
        tenant_key, report_id, task_id = await _seed_report(engine)
        session_factory = create_session_factory(engine)
        store = CountingInMemoryArtifactStore()
        service = DatabaseReportService(
            session_factory=session_factory,
            artifact_store=store,
            audit_service=AuditService(session_factory),
        )

        bundle = _bundle(
            tenant_key=tenant_key,
            task_id=task_id,
            report_id=report_id,
            statement="A",
        )
        first = await service.publish(bundle)
        second = await service.publish(bundle)

        updated_claim = _claim(
            claim_id=uuid4(),
            task_id=task_id,
            statement="Observed growth in week 3 B",
        )
        changed_bundle = bundle.model_copy(
            update={
                "claims": (updated_claim,),
                "executive_claim_ids": (updated_claim.claim.claim_id,),
            }
        )
        new_version = await service.publish(changed_bundle)

        assert first.report_version == 1
        assert second.report_version == 1
        assert new_version.report_version == 2
        assert first.report_id == str(report_id)
        assert second.report_id == str(report_id)
        assert first.summary == second.summary
        assert first.summary != new_version.summary
        assert store.put_calls == 2

        async with engine.connect() as connection:
            rows = (
                await connection.execute(
                    text(
                        "SELECT version, content_hash, status FROM report_versions "
                        "WHERE tenant_key = :tenant_key AND report_id = :report_id "
                        "ORDER BY version"
                    ),
                    {"tenant_key": tenant_key, "report_id": report_id},
                )
            ).all()
            assert [row.version for row in rows] == [1, 2]
            assert rows[0].status == "ready"
            assert rows[1].status == "ready"
            current_version = (
                await connection.scalar(
                    text(
                        "SELECT current_version FROM reports "
                        "WHERE tenant_key = :tenant_key AND report_id = :report_id"
                    ),
                    {"tenant_key": tenant_key, "report_id": report_id},
                )
            )
        assert current_version == 2
        assert rows[1].content_hash != rows[0].content_hash
    finally:
        await engine.dispose()


def test_report_versioning_is_idempotent_then_version_bumps_for_new_summary() -> None:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
        asyncio.run(_exercise_report_versioning())
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous
