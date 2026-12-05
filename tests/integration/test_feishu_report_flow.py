from __future__ import annotations

import asyncio
import json
import os
import re
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from json import dumps
from typing import Any
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.audit.service import AuditService
from app.channel.cards.completion import CompletionCard
from app.channel.cards.progress import TaskProgressCard
from app.channel.handlers import PepperedCardActionIssuer
from app.config import Settings
from app.db.session import create_session_factory, require_test_database_url
from app.evidence.contracts import EvidenceGap
from app.research.budget import BudgetSnapshot
from app.research.contracts import (
    ConnectorKind,
    SourceFailure,
    SourceFailureCode,
)
from app.research.dossier import (
    DossierClaimSummary,
    DossierStatus,
    ResearchDossier,
    _dossier_semantic_payload,
    _sha256,
)
from app.tasks.celery_tasks import (
    StageExecutorRegistry,
    WorkItemExecutorRegistry,
)
from app.tasks.contracts import TaskKind, TaskStage, TaskState
from app.tasks.repository import TaskRepository
from app.tasks.runtime import create_task3_celery_runtime
from app.tasks.stages import PreparedStageResult
from app.tasks.work_items import PreparedWorkItemResult

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)

MANIFEST_SUMMARY = "清单执行摘要：指标在边界内上涨。"
REPORT_ROW_SUMMARY = "Deep Research 结果摘要"


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


@pytest.fixture(scope="module", autouse=True)
def migration_environment() -> Iterator[None]:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    command.upgrade(Config("alembic.ini"), "head")
    try:
        yield
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous


def _runtime_settings(*, database_url: str | None = None) -> Any:
    return Settings.model_construct(
        database_url=SecretStr(database_url or _test_database_url()),
        redis_url=SecretStr("redis://127.0.0.1:1/0"),
        celery_stage_soft_time_limit_seconds=20,
        celery_stage_hard_time_limit_seconds=30,
        celery_stage_lease_seconds=40,
        celery_stage_max_retries=2,
        celery_publish_max_retries=2,
        celery_retry_base_seconds=1,
        celery_retry_max_seconds=4,
        celery_recovery_interval_seconds=1,
    )


def _card_action_issuer() -> PepperedCardActionIssuer:
    return PepperedCardActionIssuer(
        active_key_id="test",
        peppers={"test": SecretStr("p" * 32)},
    )


async def _seed_session(engine: AsyncEngine, tenant_key: str) -> UUID:
    user_id = uuid4()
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
                "VALUES (:tenant_key, :user_id, 'user', :external_key)"
            ),
            {
                "tenant_key": tenant_key,
                "user_id": user_id,
                "external_key": f"user-{user_id}",
            },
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
                "user_id": user_id,
            },
        )
    return session_id


async def _seed_task_with_report(engine: AsyncEngine) -> tuple[str, UUID, UUID]:
    tenant_key = f"feishu-report-flow-{uuid4()}"
    now = datetime.now(UTC)
    session_id = await _seed_session(engine, tenant_key)
    session_factory = create_session_factory(engine)
    repository = TaskRepository(session_factory, AuditService(session_factory))

    task = await repository.create_once(
        tenant_key=tenant_key,
        session_id=session_id,
        ingress_event_key="event-completion",
        task_kind=TaskKind.DEEP_RESEARCH,
        max_retries=0,
        deadline_at=now + timedelta(minutes=10),
    )
    queued = await repository.transition(
        tenant_key=tenant_key,
        task_id=task.task_id,
        expected_row_version=task.row_version,
        target_state=TaskState.QUEUED,
        now=now,
        retry_delay=timedelta(minutes=1),
    )
    await repository.transition(
        tenant_key=tenant_key,
        task_id=task.task_id,
        expected_row_version=queued.row_version,
        target_state=TaskState.RUNNING,
        now=now + timedelta(seconds=1),
        retry_delay=timedelta(minutes=1),
    )
    await repository.start_stage_once(
        tenant_key=tenant_key,
        task_id=task.task_id,
        stage_name=TaskStage.RETRIEVE_KNOWLEDGE,
        stage_revision=1,
        now=now + timedelta(seconds=2),
    )

    report_id = uuid4()
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO reports "
                "(tenant_key, report_id, task_id, title, status, current_version) "
                "VALUES (:tenant_key, :report_id, :task_id, 'Report for flow test', 'ready', 1)"
            ),
            {
                "tenant_key": tenant_key,
                "report_id": report_id,
                "task_id": task.task_id,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO report_versions "
                "(tenant_key, report_id, version, content_hash, artifact_key, "
                "media_type, status, summary) "
                "VALUES (:tenant_key, :report_id, 1, :content_hash, "
                "'reports/flow-report-v1.html', 'text/html', 'ready', :summary)"
            ),
            {
                "tenant_key": tenant_key,
                "report_id": report_id,
                "content_hash": "a" * 64,
                "summary": REPORT_ROW_SUMMARY,
            },
        )

    await asyncio.gather(
        *(
            repository.finish_stage_once(
                tenant_key=tenant_key,
                task_id=task.task_id,
                stage_name=TaskStage.RETRIEVE_KNOWLEDGE,
                stage_revision=1,
                final_state="succeeded",
                result_hash="b" * 64,
                now=now + timedelta(seconds=3),
                next_stage=None,
                emit_report_intent=False,
            )
            for _ in range(2)
        )
    )
    return tenant_key, task.task_id, report_id


class _CardFacts:
    """Identifiers shared between the seeded rows and the assertions."""

    def __init__(self, tenant_key: str, task_id: UUID, report_id: UUID) -> None:
        self.tenant_key = tenant_key
        self.task_id = task_id
        self.report_id = report_id
        self.contract_id = uuid4()
        self.approver_id = uuid4()
        self.model_run_id = uuid4()
        self.claim_supported_a = uuid4()
        self.claim_supported_b = uuid4()
        self.claim_excluded_c = uuid4()
        self.claim_contested_d = uuid4()
        self.claim_unevidenced_e = uuid4()
        self.source_id = uuid4()
        self.failed_source_id = uuid4()
        self.source_revision_id = uuid4()
        self.chunk_id = uuid4()
        self.dossier_id = uuid4()


def _canonical(value: Any) -> str:
    return dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha(value: str) -> str:
    return sha256(value.encode("utf-8")).hexdigest()


def _dossier(facts: _CardFacts) -> ResearchDossier:
    return ResearchDossier(
        tenant_key=facts.tenant_key,
        dossier_id=facts.dossier_id,
        dossier_revision=1,
        task_id=facts.task_id,
        research_contract_revision=1,
        evidence_bundle_version=1,
        task_status=DossierStatus.COMPLETED,
        executive_summary_claim_ids=(facts.claim_supported_a,),
        body_claim_ids=(
            facts.claim_supported_b,
            facts.claim_contested_d,
            facts.claim_unevidenced_e,
        ),
        excluded_claim_ids=(facts.claim_excluded_c,),
        claim_summaries=(
            DossierClaimSummary(
                claim_id=facts.claim_supported_a,
                statement=f"Claim {facts.claim_supported_a}",
                confidence="high",
                validation_state="supported",
            ),
            DossierClaimSummary(
                claim_id=facts.claim_supported_b,
                statement=f"Claim {facts.claim_supported_b}",
                confidence="high",
                validation_state="supported",
            ),
            DossierClaimSummary(
                claim_id=facts.claim_excluded_c,
                statement=f"Claim {facts.claim_excluded_c}",
                confidence="medium",
                validation_state="contested",
            ),
            DossierClaimSummary(
                claim_id=facts.claim_contested_d,
                statement=f"Claim {facts.claim_contested_d}",
                confidence="medium",
                validation_state="contested",
            ),
            DossierClaimSummary(
                claim_id=facts.claim_unevidenced_e,
                statement=f"Claim {facts.claim_unevidenced_e}",
                confidence="low",
                validation_state="supported",
            ),
        ),
        missing_sources=(
            SourceFailure(
                source_id=uuid4(),
                source_locator="https://blocked.example/feed",
                connector_name=ConnectorKind.WEB_PAGE,
                code=SourceFailureCode.FORBIDDEN,
                detail="ACL denied",
            ),
            SourceFailure(
                source_id=uuid4(),
                source_locator="https://blocked.example/news",
                connector_name=ConnectorKind.NEWS_GDELT,
                code=SourceFailureCode.SOURCE_UNAVAILABLE,
                detail="timeout",
            ),
        ),
        gaps=(
            EvidenceGap(
                gap_id=uuid4(),
                tenant_key=facts.tenant_key,
                task_id=facts.task_id,
                subquestion_id=uuid4(),
                description="pricing comparison gap",
                caused_by="source-budget",
            ),
        ),
        unresolved_contradictions=(),
        budget=BudgetSnapshot(
            task_id=facts.task_id,
            max_cost_usd=Decimal("5.00"),
            reserved_cost_usd=Decimal("0.00"),
            spent_cost_usd=Decimal("1.25"),
            remaining_cost_usd=Decimal("3.75"),
            source_limit=30,
            reserved_source_slots=0,
            consumed_source_slots=0,
            remaining_source_slots=30,
        ),
        stop_reason="budget_exhausted",
        data_cutoff_at=datetime(2026, 8, 1, 9, 50, tzinfo=UTC),
    )


async def _seed_report_facts(engine: AsyncEngine, facts: _CardFacts) -> None:
    """Seed exact manifest/claim/dossier/budget facts for one published version."""

    cutoff = datetime(2026, 8, 1, 9, 50, tzinfo=UTC)
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO principals (tenant_key, principal_id, kind, external_key) "
                "VALUES (:t, :p, 'user', :ext)"
            ),
            {"t": facts.tenant_key, "p": facts.approver_id, "ext": f"approver-{uuid4()}"},
        )
        await connection.execute(
            text(
                "INSERT INTO research_contracts (tenant_key, contract_id, task_id) "
                "VALUES (:t, :contract, :task)"
            ),
            {"t": facts.tenant_key, "contract": facts.contract_id, "task": facts.task_id},
        )
        await connection.execute(
            text(
                "INSERT INTO research_contract_revisions (tenant_key, task_id, contract_id, "
                "revision, contract_hash, contract_payload) "
                "VALUES (:t, :task, :contract, 1, :hash, CAST(:payload AS jsonb))"
            ),
            {
                "t": facts.tenant_key,
                "task": facts.task_id,
                "contract": facts.contract_id,
                "hash": _sha("flow-contract-v1"),
                "payload": _canonical({"revision": 1, "task_id": str(facts.task_id)}),
            },
        )
        await connection.execute(
            text(
                "INSERT INTO research_contract_approvals (tenant_key, task_id, contract_id, "
                "revision, approver_user_id, action_token_hash) "
                "VALUES (:t, :task, :contract, 1, :approver, :token_hash)"
            ),
            {
                "t": facts.tenant_key,
                "task": facts.task_id,
                "contract": facts.contract_id,
                "approver": facts.approver_id,
                "token_hash": _sha(f"approval-{facts.contract_id}"),
            },
        )
        await connection.execute(
            text(
                "INSERT INTO research_budgets (tenant_key, task_id, contract_id, "
                "contract_revision, max_cost_usd, reserved_cost_usd, spent_cost_usd, "
                "source_limit) "
                "VALUES (:t, :task, :contract, 1, '5.00', '0.00', '1.25', 30)"
            ),
            {"t": facts.tenant_key, "task": facts.task_id, "contract": facts.contract_id},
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
                "t": facts.tenant_key,
                "run": facts.model_run_id,
                "request": uuid4(),
                "task": facts.task_id,
                "input_hash": _sha("prompt"),
                "started_at": cutoff,
                "finished_at": cutoff,
                "output_hash": _sha("model-output"),
            },
        )
        claim_rows = [
            (facts.claim_supported_a, "fact", "high", "supported"),
            (facts.claim_supported_b, "fact", "high", "supported"),
            (facts.claim_excluded_c, "inference", "medium", "contested"),
            (facts.claim_contested_d, "inference", "medium", "contested"),
            (facts.claim_unevidenced_e, "fact", "low", "supported"),
        ]
        for claim_id, claim_type, confidence, validation_state in claim_rows:
            await connection.execute(
                text(
                    "INSERT INTO claims (tenant_key, claim_id, task_id, claim_type, statement, "
                    "confidence_level, validation_state, created_by_worker, model_run_id) "
                    "VALUES (:t, :claim, :task, :claim_type, :statement, :confidence, "
                    ":validation_state, 'qa', :run)"
                ),
                {
                    "t": facts.tenant_key,
                    "claim": claim_id,
                    "task": facts.task_id,
                    "claim_type": claim_type,
                    "statement": f"Claim {claim_id}",
                    "confidence": confidence,
                    "validation_state": validation_state,
                    "run": facts.model_run_id,
                },
            )
        for source_id in (facts.source_id, facts.failed_source_id):
            await connection.execute(
                text(
                    "INSERT INTO sources (tenant_key, source_id, connector_name, external_id, "
                    "source_locator, source_tier, status) VALUES "
                    "(:t, :source_id, 'web', :external_id, 'https://example.test/source', "
                    "'T2', 'active')"
                ),
                {
                    "t": facts.tenant_key,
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
                "t": facts.tenant_key,
                "revision_id": facts.source_revision_id,
                "source_id": facts.source_id,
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
                "t": facts.tenant_key,
                "chunk_id": facts.chunk_id,
                "revision_id": facts.source_revision_id,
                "locator": '{"kind":"line"}',
                "spans": '[{"start":1,"end":1}]',
                "locator_hash": _sha("locator-1"),
                "content_hash": _sha("chunk-body-1"),
            },
        )
        version_claim_rows = [
            (facts.claim_supported_a, "executive_summary", 0, True),
            (facts.claim_supported_b, "findings", 1, False),
            (facts.claim_contested_d, "findings", 2, False),
            (facts.claim_unevidenced_e, "findings", 3, False),
        ]
        for claim_id, section, order, is_executive in version_claim_rows:
            await connection.execute(
                text(
                    "INSERT INTO report_version_claims (tenant_key, report_id, report_version, "
                    "claim_id, section, claim_order, is_executive) "
                    "VALUES (:t, :report, 1, :claim, :section, :order, :is_executive)"
                ),
                {
                    "t": facts.tenant_key,
                    "report": facts.report_id,
                    "claim": claim_id,
                    "section": section,
                    "order": order,
                    "is_executive": is_executive,
                },
            )
        evidence_rows = [
            (uuid4(), facts.claim_supported_a, True),
            (uuid4(), facts.claim_supported_b, None),
            (uuid4(), facts.claim_excluded_c, False),
        ]
        for evidence_id, claim_id, numeric_reproduced in evidence_rows:
            await connection.execute(
                text(
                    "INSERT INTO claim_evidence (tenant_key, claim_evidence_id, claim_id, "
                    "chunk_id, relation, root_source_id, entailment_verified, evidence_valid, "
                    "numeric_reproduced) "
                    "VALUES (:t, :ce, :claim, :chunk, 'supports', :source_id, true, true, "
                    ":numeric)"
                ),
                {
                    "t": facts.tenant_key,
                    "ce": evidence_id,
                    "claim": claim_id,
                    "chunk": facts.chunk_id,
                    "source_id": facts.source_id,
                    "numeric": numeric_reproduced,
                },
            )
            if claim_id in (facts.claim_supported_a, facts.claim_supported_b):
                await connection.execute(
                    text(
                        "INSERT INTO report_version_evidence (tenant_key, report_id, "
                        "report_version, claim_evidence_id, claim_id, chunk_id, source_id, "
                        "source_revision_id, root_source_id) "
                        "VALUES (:t, :report, 1, :ce, :claim, :chunk, :source_id, "
                        ":revision_id, :source_id)"
                    ),
                    {
                        "t": facts.tenant_key,
                        "report": facts.report_id,
                        "ce": evidence_id,
                        "claim": claim_id,
                        "chunk": facts.chunk_id,
                        "source_id": facts.source_id,
                        "revision_id": facts.source_revision_id,
                    },
                )
        await connection.execute(
            text(
                "INSERT INTO source_lineage (tenant_key, task_id, parent_source_id, "
                "child_source_id, relation, resolver_version) "
                "VALUES (:t, :task, :parent, :child, 'cites', 'test-resolver')"
            ),
            {
                "t": facts.tenant_key,
                "task": facts.task_id,
                "parent": facts.source_id,
                "child": facts.failed_source_id,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO source_sync_state (tenant_key, source_id, "
                "current_source_revision_id, sync_status, last_attempt_at, last_succeeded_at) "
                "VALUES (:t, :source_id, :revision_id, 'succeeded', :attempt, :succeeded)"
            ),
            {
                "t": facts.tenant_key,
                "source_id": facts.source_id,
                "revision_id": facts.source_revision_id,
                "attempt": cutoff,
                "succeeded": cutoff,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO source_sync_state (tenant_key, source_id, sync_status, "
                "last_attempt_at, next_retry_at, last_error_code) "
                "VALUES (:t, :source_id, 'retryable_failed', :attempt, :retry, 'FETCH_TIMEOUT')"
            ),
            {
                "t": facts.tenant_key,
                "source_id": facts.failed_source_id,
                "attempt": cutoff,
                "retry": cutoff + timedelta(minutes=5),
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
                "t": facts.tenant_key,
                "run_id": acl_run_id,
                "user_id": facts.approver_id,
                "credential_id": uuid4(),
                "started_at": cutoff,
            },
        )
        await connection.execute(
            text(
                "UPDATE acl_check_runs SET status = 'succeeded', fingerprint = :fingerprint, "
                "completed_at = :completed_at "
                "WHERE tenant_key = :t AND acl_check_run_id = :run_id"
            ),
            {
                "t": facts.tenant_key,
                "run_id": acl_run_id,
                "fingerprint": _sha(""),
                "completed_at": cutoff,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO research_evidence_bundle_versions (tenant_key, task_id, "
                "evidence_bundle_version, bundle_hash, acl_snapshot_id, index_generation) "
                "VALUES (:t, :task, 1, :hash, :snapshot, 0)"
            ),
            {
                "t": facts.tenant_key,
                "task": facts.task_id,
                "hash": _sha("evidence-bundle"),
                "snapshot": acl_run_id,
            },
        )
        dossier = _dossier(facts)
        await connection.execute(
            text(
                "INSERT INTO research_dossier_versions (tenant_key, task_id, version, "
                "dossier_id, contract_id, contract_revision, evidence_bundle_version, "
                "task_status, dossier_payload, dossier_hash, data_cutoff_at) "
                "VALUES (:t, :task, 1, :dossier, :contract, 1, 1, 'COMPLETED', "
                "CAST(:payload AS jsonb), :hash, :cutoff)"
            ),
            {
                "t": facts.tenant_key,
                "task": facts.task_id,
                "dossier": facts.dossier_id,
                "contract": facts.contract_id,
                "payload": _canonical(dossier.model_dump(mode="json")),
                "hash": _sha256(_dossier_semantic_payload(dossier)),
                "cutoff": cutoff,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO report_version_manifests (tenant_key, report_id, report_version, "
                "bundle_hash, rendered_manifest_hash, executive_summary, dossier_id, "
                "dossier_revision, contract_revision) "
                "VALUES (:t, :report, 1, :bundle_hash, :rendered_hash, :summary, :dossier, 1, 1)"
            ),
            {
                "t": facts.tenant_key,
                "report": facts.report_id,
                "bundle_hash": "c" * 64,
                "rendered_hash": "d" * 64,
                "summary": MANIFEST_SUMMARY,
                "dossier": facts.dossier_id,
            },
        )


async def _completion_intent_id(engine: AsyncEngine, tenant_key: str) -> UUID:
    async with engine.begin() as connection:
        row = (
            await connection.execute(
                text(
                    "SELECT outbox_event_id FROM outbox_events "
                    "WHERE tenant_key = :tenant_key "
                    "AND event_type = 'completion-card.requested' "
                    "ORDER BY outbox_event_id LIMIT 1"
                ),
                {"tenant_key": tenant_key},
            )
        ).one_or_none()
    assert row is not None
    return row[0]


async def _progress_intent_id(engine: AsyncEngine, tenant_key: str) -> UUID:
    async with engine.begin() as connection:
        row = (
            await connection.execute(
                text(
                    "SELECT outbox_event_id FROM outbox_events "
                    "WHERE tenant_key = :tenant_key "
                    "AND event_type = 'progress-card.requested' "
                    "ORDER BY outbox_event_id LIMIT 1"
                ),
                {"tenant_key": tenant_key},
            )
        ).one_or_none()
    assert row is not None
    return row[0]


async def _receipt_rows(engine: AsyncEngine, tenant_key: str) -> list[Any]:
    async with engine.begin() as connection:
        return (
            await connection.execute(
                text(
                    "SELECT idempotency_key, payload FROM outbox_events "
                    "WHERE tenant_key = :tenant_key "
                    "AND event_type = 'report.completion_card.published'"
                ),
                {"tenant_key": tenant_key},
            )
        ).all()


class _CaptureCards:
    def __init__(self) -> None:
        self.progress_cards: list[object] = []
        self.completion_cards: list[object] = []

    async def publish_progress_card(self, card: object) -> None:
        self.progress_cards.append(card)

    async def publish_completion_card(self, card: object) -> None:
        self.completion_cards.append(card)


def _build_runtime(settings: Any, publisher: _CaptureCards) -> Any:
    async def _noop_work_item_executor(
        *_args: object, **_kwargs: object
    ) -> PreparedWorkItemResult:
        async def persist_output(_session: object) -> None:
            return None

        return PreparedWorkItemResult(
            value={"task3": "noop"},
            persist_output=persist_output,
        )

    async def _noop_stage_executor(
        *_args: object, **_kwargs: object
    ) -> PreparedStageResult:
        async def persist_output(_session: object) -> None:
            return None

        return PreparedStageResult(value={"task3": "noop"}, persist_output=persist_output)

    return create_task3_celery_runtime(
        settings,
        stage_registry=StageExecutorRegistry(
            {TaskStage.RETRIEVE_KNOWLEDGE: _noop_stage_executor}
        ),
        work_item_registry=WorkItemExecutorRegistry(
            {"task3-noop": _noop_work_item_executor}
        ),
        card_publisher=publisher,
        card_action_issuer=_card_action_issuer(),
    )


def _button_values(payload: dict[str, object]) -> list[dict[str, object]]:
    values: list[dict[str, object]] = []

    def walk(node: object) -> None:
        if isinstance(node, dict):
            value = node.get("value")
            if isinstance(value, dict):
                values.append(value)
            for child in node.values():
                walk(child)
        elif isinstance(node, list):
            for child in node:
                walk(child)

    walk(payload)
    return values


def _serialized(card: object) -> str:
    assert isinstance(card, (CompletionCard, TaskProgressCard))
    return json.dumps(card.payload, ensure_ascii=False)


def _texts(card: object) -> str:
    assert isinstance(card, (CompletionCard, TaskProgressCard))
    chunks: list[str] = []

    def walk(node: object) -> None:
        if isinstance(node, dict):
            if isinstance(node.get("text"), dict):
                inner = node["text"]
                if isinstance(inner, dict) and isinstance(inner.get("content"), str):
                    chunks.append(inner["content"])
            if isinstance(node.get("content"), str):
                chunks.append(node["content"])
            for child in node.values():
                walk(child)
        elif isinstance(node, list):
            for child in node:
                walk(child)

    walk(card.payload)
    return "\n".join(chunks)


def test_feishu_completion_card_renders_version_bound_facts_without_links() -> None:
    engine = create_async_engine(_test_database_url())

    async def _exercise() -> None:
        try:
            tenant_key, task_id, report_id = await _seed_task_with_report(engine)
            facts = _CardFacts(tenant_key, task_id, report_id)
            await _seed_report_facts(engine, facts)
            outbox_event_id = await _completion_intent_id(engine, tenant_key)

            publisher = _CaptureCards()
            runtime = _build_runtime(
                _runtime_settings(database_url=_test_database_url()), publisher
            )
            await asyncio.to_thread(
                runtime.application.tasks["gtm.publish_completion_card"].run,
                tenant_key,
                str(outbox_event_id),
            )

            assert len(publisher.completion_cards) == 1
            card = publisher.completion_cards[0]
            assert isinstance(card, CompletionCard)
            assert card.idempotency_key == f"completion-card:{task_id}:{report_id}:1"

            serialized = _serialized(card)
            card_text = _texts(card)
            assert MANIFEST_SUMMARY in card_text
            assert REPORT_ROW_SUMMARY not in card_text
            assert re.search(r"[0-9a-f]{64}", serialized) is None
            assert "引用覆盖：0.5" in card_text
            assert "高风险推断：1" in card_text
            assert "数值验证：部分验证" in card_text
            assert "缺失渠道：web_page, news_gdelt" in card_text
            assert "报告版本：1" in card_text
            assert "报告状态：ready" in card_text
            assert "预算消耗：USD 1.25" in card_text
            assert re.search(r"已运行：\d{2}:\d{2}:\d{2}", card_text) is not None
            assert "阶段状态：retrieve_knowledge/succeeded" in card_text
            assert "重新验证" in card_text
            assert "追问本报告" not in card_text
            assert "报告链接暂未开放" in card_text

            assert '"url"' not in serialized
            assert "/reports/" not in serialized
            assert "https://example.com" not in serialized
            revalidate_values = [
                value
                for value in _button_values(card.payload)
                if value.get("action") == "revalidate"
            ]
            assert len(revalidate_values) == 1
            action_token = revalidate_values[0]["action_token"]
            assert isinstance(action_token, str)
            assert action_token.startswith("rca1.test.")

            receipts = await _receipt_rows(engine, tenant_key)
            assert len(receipts) == 1
            receipt_key, receipt_payload = receipts[0]
            assert receipt_key == f"report.completion_card.published:{tenant_key}:{report_id}:1"
            if isinstance(receipt_payload, str):
                receipt_payload = json.loads(receipt_payload)
            assert receipt_payload["report_id"] == str(report_id)
            assert receipt_payload["report_version"] == 1
            assert receipt_payload["task_id"] == str(task_id)
        finally:
            await engine.dispose()

    asyncio.run(_exercise())


def test_feishu_progress_card_issues_signed_cancel_without_fake_url() -> None:
    engine = create_async_engine(_test_database_url())

    async def _exercise() -> None:
        try:
            tenant_key, task_id, report_id = await _seed_task_with_report(engine)
            facts = _CardFacts(tenant_key, task_id, report_id)
            await _seed_report_facts(engine, facts)
            outbox_event_id = await _progress_intent_id(engine, tenant_key)

            publisher = _CaptureCards()
            runtime = _build_runtime(
                _runtime_settings(database_url=_test_database_url()), publisher
            )
            await asyncio.to_thread(
                runtime.application.tasks["gtm.render_progress_card"].run,
                tenant_key,
                str(outbox_event_id),
            )

            assert len(publisher.progress_cards) == 1
            card = publisher.progress_cards[0]
            assert isinstance(card, TaskProgressCard)

            serialized = _serialized(card)
            card_text = _texts(card)
            assert "任务状态：RUNNING" in card_text
            assert "来源完成：1，来源失败：1" in card_text
            assert "预算消耗：USD 1.25" in card_text
            assert "取消任务" in card_text
            assert '"url"' not in serialized
            assert "https://example.com" not in serialized
            assert "/reports/" not in serialized

            cancel_values = [
                value
                for value in _button_values(card.payload)
                if value.get("action") == "cancel"
            ]
            assert len(cancel_values) == 1
            assert cancel_values[0]["kind"] == "report_card"
            assert cancel_values[0]["task_id"] == str(task_id)
            action_token = cancel_values[0]["action_token"]
            assert isinstance(action_token, str)
            assert action_token.startswith("rca1.test.")
        finally:
            await engine.dispose()

    asyncio.run(_exercise())


def test_feishu_duplicate_completion_intent_persists_one_receipt_and_one_effect() -> None:
    engine = create_async_engine(_test_database_url())

    async def _exercise() -> None:
        try:
            tenant_key, task_id, report_id = await _seed_task_with_report(engine)
            facts = _CardFacts(tenant_key, task_id, report_id)
            await _seed_report_facts(engine, facts)
            outbox_event_id = await _completion_intent_id(engine, tenant_key)

            publisher = _CaptureCards()
            runtime = _build_runtime(
                _runtime_settings(database_url=_test_database_url()), publisher
            )
            task = runtime.application.tasks["gtm.publish_completion_card"]
            await asyncio.to_thread(task.run, tenant_key, str(outbox_event_id))
            await asyncio.to_thread(task.run, tenant_key, str(outbox_event_id))

            assert len(publisher.completion_cards) == 1
            assert len({card.idempotency_key for card in publisher.completion_cards}) == 1

            receipts = await _receipt_rows(engine, tenant_key)
            assert len(receipts) == 1
            receipt_key, _payload = receipts[0]
            assert receipt_key == f"report.completion_card.published:{tenant_key}:{report_id}:1"
        finally:
            await engine.dispose()

    asyncio.run(_exercise())
