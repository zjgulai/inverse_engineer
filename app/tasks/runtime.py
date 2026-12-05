from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, Protocol
from uuid import UUID, uuid4

from celery import Celery
from pydantic import ValidationError
from sqlalchemy import exists, func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.audit.service import AuditService
from app.channel.cards.completion import (
    CompletionCard,
    CompletionView,
    SignedCardAction,
    build_completion_card,
)
from app.channel.cards.progress import TaskProgressCard, TaskProgressView, build_progress_card
from app.channel.handlers import CardActionIssuer
from app.config import Settings
from app.db.models import (
    Claim,
    ClaimEvidence,
    OutboxEvent,
    Report,
    ReportVersion,
    ReportVersionClaim,
    ReportVersionEvidence,
    ReportVersionManifest,
    ReportVersionStateEvent,
    ResearchTask,
    SourceSyncState,
    TaskStageRun,
    research_budgets,
    research_dossier_versions,
    source_lineage,
)
from app.db.session import create_isolated_database_engine, create_session_factory
from app.evidence.ledger import EvidenceLedger, WorkerOutputLedgerEntry
from app.models.gateway import ModelGateway, TypedModelOutputReplay
from app.research.dossier import ResearchDossier, _dossier_semantic_payload, _sha256
from app.research.orchestrator import OrchestratorError, PostgresResearchOrchestrator
from app.tasks.celery_app import (
    create_celery_app,
    register_maintenance_task,
    register_outbox_tasks,
    register_stage_task,
    register_work_item_task,
)
from app.tasks.celery_tasks import (
    PostgresStageTaskExecutor,
    PostgresWorkItemTaskExecutor,
    StageExecutorRegistry,
    WorkItemExecutorRegistry,
    WorkKindExecutor,
    full_jitter_retry_delay,
    postgres_stage_runtime_scope,
    postgres_work_item_runner_scope,
)
from app.tasks.contracts import TaskStage, TaskStageView, TaskState
from app.tasks.outbox import CeleryBrokerPublisher, OutboxDispatcher, OutboxReconciler
from app.tasks.recovery import WorkItemRecovery
from app.tasks.repository import TaskRepository
from app.tasks.work_items import (
    DurableOutputWriter,
    PreparedWorkItemResult,
    WorkItemClaim,
    WorkItemRepository,
)
from app.telemetry import TraceHeaders
from app.validation.staleness import (
    DatabaseStalenessService,
    staleness_request_from_event,
)
from app.workers.base import BaseWorker
from app.workers.channel_radar import ChannelRadarWorker
from app.workers.competitor_research import CompetitorResearchWorker
from app.workers.content_analysis import ContentAnalysisWorker
from app.workers.contracts import WorkerRunContext
from app.workers.dependencies import (
    DatabaseVerifiedMembershipClaimReader,
    DatabaseWorkerEvidenceReader,
)
from app.workers.opportunity_scoring import OpportunityScoringWorker
from app.workers.red_team import RedTeamWorker
from app.workers.voc_jtbd import VocJtbdWorker

_M1A_WORKER_TYPES: dict[str, type[BaseWorker]] = {
    "channel_radar": ChannelRadarWorker,
    "voc_jtbd": VocJtbdWorker,
    "competitor_research": CompetitorResearchWorker,
    "content_analysis": ContentAnalysisWorker,
    "opportunity_scoring": OpportunityScoringWorker,
    "red_team": RedTeamWorker,
}


@dataclass(frozen=True)
class _DurableWorkerOutputWriter(DurableOutputWriter):
    persist: Callable[[AsyncSession], Awaitable[None]]

    async def __call__(self, session: AsyncSession) -> None:
        await self.persist(session)


def build_m1a_work_item_registry(
    *,
    session_factory: async_sessionmaker[AsyncSession],
    model_gateway: ModelGateway,
    typed_output_replay: TypedModelOutputReplay,
    ledger: EvidenceLedger,
    adjudication_executor: WorkKindExecutor,
) -> WorkItemExecutorRegistry:
    """Build the closed per-delivery M1-A registry without provider I/O."""

    if any(
        dependency is None
        for dependency in (
            session_factory,
            model_gateway,
            typed_output_replay,
            ledger,
            adjudication_executor,
        )
    ):
        raise ValueError("M1A_WORKER_COMPOSITION_INCOMPLETE")
    expected_worker_kinds = {
        "channel_radar",
        "voc_jtbd",
        "competitor_research",
        "content_analysis",
        "opportunity_scoring",
        "red_team",
    }
    if set(_M1A_WORKER_TYPES) != expected_worker_kinds:
        raise RuntimeError("M1A_WORKER_REGISTRY_INCOMPLETE")

    evidence_reader = DatabaseWorkerEvidenceReader(session_factory)
    prior_claim_reader = DatabaseVerifiedMembershipClaimReader(session_factory)
    workers = {
        work_kind: worker_type(
            evidence_reader=evidence_reader,
            model_gateway=model_gateway,
            typed_output_replay=typed_output_replay,
            prior_claim_reader=prior_claim_reader,
        )
        for work_kind, worker_type in _M1A_WORKER_TYPES.items()
    }
    if {
        worker.worker_name for worker in workers.values()
    } != expected_worker_kinds:
        raise RuntimeError("M1A_WORKER_REGISTRY_INCOMPLETE")

    executors: dict[str, WorkKindExecutor] = {}
    for work_kind, worker in workers.items():

        async def execute_worker(
            claim: WorkItemClaim,
            _trace_headers: TraceHeaders,
            *,
            bound_work_kind: str = work_kind,
            bound_worker: BaseWorker = worker,
        ) -> PreparedWorkItemResult:
            try:
                spec = await PostgresResearchOrchestrator(
                    session_factory,
                    tenant_key=claim.tenant_key,
                ).load_worker_delivery_spec(claim)
            except OrchestratorError:
                raise RuntimeError("WORKER_DELIVERY_AUTHORITY_INVALID") from None
            if spec.work_kind != bound_work_kind or bound_worker.worker_name != bound_work_kind:
                raise RuntimeError("WORKER_DELIVERY_AUTHORITY_INVALID")
            if (
                claim.worker_run_id is None
                or claim.lease_owner is None
                or claim.lease_generation is None
            ):
                raise RuntimeError("WORKER_DELIVERY_AUTHORITY_INVALID")
            seed = spec.context_seed
            context = WorkerRunContext(
                tenant_key=claim.tenant_key,
                worker_run_id=claim.worker_run_id,
                execution_spec_hash=claim.payload_hash,
                market_country=seed.market_country,
                market_locale=seed.market_locale,
                market_currency=seed.market_currency,
                market_timezone=seed.market_timezone,
                time_start=seed.time_start,
                time_end=seed.time_end,
                allowed_connectors=seed.allowed_connectors,
                evidence_bundle_version=seed.evidence_bundle_version,
                deadline=seed.deadline,
                prior_claim_ids=seed.prior_claim_ids,
                high_impact_claim_ids=seed.high_impact_claim_ids,
            )
            output = await bound_worker.execute(spec.worker_input, context)
            prepared = ledger.prepare_runtime_write(
                WorkerOutputLedgerEntry(
                    tenant_key=claim.tenant_key,
                    task_id=claim.task_id,
                    worker_run_id=claim.worker_run_id,
                    evidence_bundle_version=seed.evidence_bundle_version,
                    output=output,
                    allowed_source_ids=frozenset(
                        spec.worker_input.allowed_source_ids
                    ),
                ),
                work_item_id=claim.work_item_id,
                attempt=claim.attempt,
                lease_owner=claim.lease_owner,
                worker_name=bound_work_kind,
                lease_generation=claim.lease_generation,
            )
            return PreparedWorkItemResult(
                value=prepared.canonical_result,
                persist_output=_DurableWorkerOutputWriter(prepared.persist),
                expected_result_hash=prepared.payload_hash,
            )

        executors[work_kind] = execute_worker
    executors["adjudication"] = adjudication_executor
    return WorkItemExecutorRegistry(executors)


class Task3MaintenanceExecutor:
    """One bounded recovery/reconcile/dispatch pass using PostgreSQL truth."""

    def __init__(
        self,
        application: Celery,
        settings: Settings,
        *,
        tenant_key: str | None = None,
    ) -> None:
        self._application = application
        self._settings = settings
        self._tenant_key = tenant_key

    async def __call__(self) -> dict[str, int]:
        engine = create_isolated_database_engine(self._settings.database_url)
        try:
            now = datetime.now(UTC)
            session_factory = create_session_factory(engine)
            audit_service = AuditService(session_factory)
            work_repository = WorkItemRepository(session_factory, audit_service)
            stage_repository = TaskRepository(
                session_factory,
                audit_service,
                stage_retry_delay=full_jitter_retry_delay(
                    base_seconds=self._settings.celery_retry_base_seconds,
                    max_seconds=self._settings.celery_retry_max_seconds,
                ),
            )
            recovery = await WorkItemRecovery(
                work_repository,
                tenant_key=self._tenant_key,
            ).reconcile(
                now=now,
                minimum_dispatch_age=timedelta(
                    seconds=self._settings.celery_recovery_interval_seconds
                ),
                limit=100,
            )
            stage_cancelled, tasks_cancelled = (
                await stage_repository.reconcile_cancelled_stages(
                    now=now,
                    limit=100,
                    tenant_key=self._tenant_key,
                )
            )
            stage_reconciler = OutboxReconciler(
                session_factory,
                audit_service,
                tenant_key=self._tenant_key,
            )
            stage_requeued = await stage_reconciler.requeue_unconsumed_stage_dispatches(
                now=now,
                minimum_age=timedelta(
                    seconds=self._settings.celery_recovery_interval_seconds
                ),
                limit=100,
            )
            dispatched = await OutboxDispatcher(
                session_factory=session_factory,
                audit_service=audit_service,
                publisher=CeleryBrokerPublisher(self._application),
                worker_id=f"maintenance:{uuid4()}",
                tenant_key=self._tenant_key,
                event_types=frozenset(
                    {
                        "task.stage.dispatch",
                        "research.work_item.dispatch",
                        "progress-card.requested",
                        "completion-card.requested",
                    }
                ),
                lease_duration=timedelta(
                    seconds=self._settings.celery_stage_lease_seconds
                ),
                retry_delay=timedelta(
                    seconds=self._settings.celery_retry_base_seconds
                ),
            ).dispatch_once(now=now, limit=100)
            stage_failed_final = (
                await stage_reconciler.finalize_dead_lettered_stage_dispatches(
                    store=stage_repository,
                    now=now,
                    limit=100,
                )
            )
            return {
                "work_requeued": recovery.requeued,
                "work_failed_final": recovery.failed_final,
                "work_skipped_cancelled": recovery.skipped_cancelled,
                "stage_cancelled": stage_cancelled,
                "tasks_cancelled": tasks_cancelled,
                "stage_requeued": stage_requeued,
                "stage_failed_final": stage_failed_final,
                "outbox_claimed": dispatched.claimed,
                "outbox_published": dispatched.published,
                "outbox_failed": dispatched.failed,
                "outbox_dead_lettered": dispatched.dead_lettered,
            }
        finally:
            await engine.dispose()


class Task3CardPublisher(Protocol):
    async def publish_progress_card(self, card: TaskProgressCard) -> None:
        ...

    async def publish_completion_card(self, card: CompletionCard) -> None:
        ...


_COMPLETION_RECEIPT_EVENT_TYPE = "report.completion_card.published"


@dataclass(frozen=True)
class ProgressProjection:
    """Task-runtime facts one progress card renders, read in one transaction."""

    tenant_key: str
    task_id: UUID
    task_state: TaskState
    stage_view: TaskStageView | None
    completed_sources: int
    failed_sources: int
    supported_claims: int
    contested_claims: int
    insufficient_claims: int
    evidence_gap_claim_ids: tuple[UUID, ...]
    elapsed_seconds: int
    budget_consumed_usd: Decimal

    @property
    def cancellable(self) -> bool:
        return self.task_state in {TaskState.RUNNING, TaskState.VERIFYING}

    def to_view(self, *, cancel_action: SignedCardAction | None) -> TaskProgressView:
        return TaskProgressView(
            tenant_key=self.tenant_key,
            task_id=self.task_id,
            task_state=self.task_state,
            current_stage=self.stage_view,
            completed_sources=self.completed_sources,
            failed_sources=self.failed_sources,
            supported_claims=self.supported_claims,
            contested_claims=self.contested_claims,
            insufficient_claims=self.insufficient_claims,
            evidence_gaps=tuple(str(claim_id) for claim_id in self.evidence_gap_claim_ids),
            elapsed_seconds=self.elapsed_seconds,
            budget_consumed_usd=self.budget_consumed_usd,
            cancel_action=cancel_action,
        )


@dataclass(frozen=True)
class CompletionFacts:
    """Version-bound report facts one completion card renders."""

    executive_summary: str
    report_status: str
    superseded_by_version: int | None
    high_risk_inferences: int
    missing_channels: tuple[str, ...]
    citation_coverage: Decimal
    numeric_verification_status: str
    cost_consumed_usd: Decimal
    duration_seconds: int
    stage_state: str | None

    def to_view(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        report_id: UUID,
        report_version: int,
        actions: tuple[SignedCardAction, ...],
    ) -> CompletionView:
        return CompletionView(
            tenant_key=tenant_key,
            task_id=task_id,
            report_id=report_id,
            report_version=report_version,
            executive_summary=self.executive_summary,
            high_risk_inferences=self.high_risk_inferences,
            missing_channels=tuple(self.missing_channels),
            citation_coverage=self.citation_coverage,
            numeric_verification_status=self.numeric_verification_status,
            report_status=self.report_status,
            superseded_by_version=self.superseded_by_version,
            cost_consumed_usd=self.cost_consumed_usd,
            duration_seconds=self.duration_seconds,
            stage_state=self.stage_state,
            # Decision gate RP-D1: no approved ReportLinkIssuer exists, so no
            # link is ever issued and the card renders the disabled state.
            report_link=None,
            actions=actions,
        )


def _numeric_verification_status(flags: list[bool | None]) -> str:
    if not flags:
        return "未涉及数值"
    if any(flag is False for flag in flags):
        return "未通过"
    if any(flag is True for flag in flags) and any(flag is None for flag in flags):
        return "部分验证"
    if any(flag is True for flag in flags):
        return "已验证"
    return "未验证"


class CardProjectionRepository:
    """Tenant-scoped card read model; every query runs on one live session."""

    def __init__(self, session: AsyncSession, *, tenant_key: str) -> None:
        if not tenant_key.strip():
            raise ValueError("tenant_key is required")
        self._session = session
        self._tenant_key = tenant_key

    async def load_progress(
        self,
        *,
        task_id: UUID,
        stage_name: str,
        stage_revision: int,
    ) -> ProgressProjection:
        task_row = (
            await self._session.execute(
                select(ResearchTask).where(
                    ResearchTask.tenant_key == self._tenant_key,
                    ResearchTask.task_id == task_id,
                )
            )
        ).scalar_one_or_none()
        if task_row is None:
            raise ValueError("task not found")
        try:
            task_state = TaskState(task_row.state)
        except ValueError as exc:
            raise ValueError("unsupported task state") from exc

        stage_row = (
            await self._session.execute(
                select(TaskStageRun).where(
                    TaskStageRun.tenant_key == self._tenant_key,
                    TaskStageRun.task_id == task_id,
                    TaskStageRun.stage_name == stage_name,
                    TaskStageRun.stage_revision == stage_revision,
                )
            )
        ).scalar_one_or_none()

        stage_view: TaskStageView | None = None
        elapsed_seconds = 0
        if stage_row is not None:
            elapsed_from = stage_row.started_at or task_row.created_at
            elapsed_to = stage_row.finished_at or datetime.now(UTC)
            stage_view = TaskStageView(
                task_id=stage_row.task_id,
                stage_name=TaskStage(stage_row.stage_name),
                stage_revision=stage_row.stage_revision,
                attempt=stage_row.attempt,
                state=stage_row.state,
                retryable=stage_row.retryable,
                cancel_requested_at=stage_row.cancel_requested_at,
                started_at=stage_row.started_at,
                finished_at=stage_row.finished_at,
            )
            elapsed_seconds = max(0, int((elapsed_to - elapsed_from).total_seconds()))

        claim_counts = (
            await self._session.execute(
                select(
                    func.count()
                    .filter(Claim.validation_state == "supported")
                    .label("supported_claims"),
                    func.count()
                    .filter(Claim.validation_state == "contested")
                    .label("contested_claims"),
                    func.count()
                    .filter(Claim.confidence_level == "insufficient")
                    .label("insufficient_claims"),
                )
                .where(
                    Claim.tenant_key == self._tenant_key,
                    Claim.task_id == task_id,
                )
                .select_from(Claim)
            )
        ).one()
        evidence_gap_claim_ids = (
            await self._session.execute(
                select(Claim.claim_id)
                .where(
                    Claim.tenant_key == self._tenant_key,
                    Claim.task_id == task_id,
                    ~exists(
                        select(ClaimEvidence.claim_evidence_id).where(
                            ClaimEvidence.tenant_key == self._tenant_key,
                            ClaimEvidence.claim_id == Claim.claim_id,
                        )
                    ),
                )
                .order_by(Claim.claim_id)
            )
        ).all()
        task_source_ids = (
            select(ClaimEvidence.root_source_id.label("source_id"))
            .where(
                ClaimEvidence.tenant_key == self._tenant_key,
                ClaimEvidence.claim_id.in_(
                    select(Claim.claim_id).where(
                        Claim.tenant_key == self._tenant_key,
                        Claim.task_id == task_id,
                    )
                ),
            )
            .union(
                select(source_lineage.c.parent_source_id.label("source_id")).where(
                    source_lineage.c.tenant_key == self._tenant_key,
                    source_lineage.c.task_id == task_id,
                ),
                select(source_lineage.c.child_source_id.label("source_id")).where(
                    source_lineage.c.tenant_key == self._tenant_key,
                    source_lineage.c.task_id == task_id,
                ),
            )
            .subquery()
        )
        source_counts = (
            await self._session.execute(
                select(
                    func.count()
                    .filter(SourceSyncState.sync_status == "succeeded")
                    .label("completed_sources"),
                    func.count()
                    .filter(
                        SourceSyncState.sync_status.in_(("retryable_failed", "blocked"))
                    )
                    .label("failed_sources"),
                ).where(
                    SourceSyncState.tenant_key == self._tenant_key,
                    SourceSyncState.source_id.in_(select(task_source_ids.c.source_id)),
                )
            )
        ).one()
        budget_spent = (
            await self._session.execute(
                select(research_budgets.c.spent_cost_usd).where(
                    research_budgets.c.tenant_key == self._tenant_key,
                    research_budgets.c.task_id == task_id,
                )
            )
        ).scalar_one_or_none()
        if budget_spent is None:
            raise ValueError("research budget not found")

        return ProgressProjection(
            tenant_key=self._tenant_key,
            task_id=task_id,
            task_state=task_state,
            stage_view=stage_view,
            completed_sources=source_counts.completed_sources,
            failed_sources=source_counts.failed_sources,
            supported_claims=claim_counts.supported_claims,
            contested_claims=claim_counts.contested_claims,
            insufficient_claims=claim_counts.insufficient_claims,
            evidence_gap_claim_ids=tuple(
                claim_id[0] for claim_id in evidence_gap_claim_ids if claim_id[0] is not None
            ),
            elapsed_seconds=elapsed_seconds,
            budget_consumed_usd=_decimal_or_zero(budget_spent),
        )

    async def load_completion(
        self,
        *,
        task_id: UUID,
        report_id: UUID,
        report_version: int,
    ) -> CompletionFacts:
        report_row = (
            await self._session.execute(
                select(Report).where(
                    Report.tenant_key == self._tenant_key,
                    Report.report_id == report_id,
                )
            )
        ).scalar_one_or_none()
        if report_row is None or report_row.task_id != task_id:
            raise ValueError("report not found")
        version_row = (
            await self._session.execute(
                select(ReportVersion).where(
                    ReportVersion.tenant_key == self._tenant_key,
                    ReportVersion.report_id == report_id,
                    ReportVersion.version == report_version,
                )
            )
        ).scalar_one_or_none()
        if version_row is None:
            raise ValueError("report version not found")
        manifest = (
            await self._session.execute(
                select(ReportVersionManifest).where(
                    ReportVersionManifest.tenant_key == self._tenant_key,
                    ReportVersionManifest.report_id == report_id,
                    ReportVersionManifest.report_version == report_version,
                )
            )
        ).scalar_one_or_none()
        if manifest is None:
            raise ValueError("report version manifest not found")

        state_event = (
            await self._session.execute(
                select(ReportVersionStateEvent)
                .where(
                    ReportVersionStateEvent.tenant_key == self._tenant_key,
                    ReportVersionStateEvent.report_id == report_id,
                    ReportVersionStateEvent.report_version == report_version,
                )
                .order_by(
                    ReportVersionStateEvent.occurred_at.desc(),
                    ReportVersionStateEvent.state_event_id.desc(),
                )
                .limit(1)
            )
        ).scalar_one_or_none()
        report_status = state_event.state if state_event is not None else version_row.status
        superseded_by_version = (
            state_event.superseding_report_version
            if state_event is not None and state_event.state == "superseded"
            else None
        )

        version_claims = (
            await self._session.execute(
                select(Claim.claim_id, Claim.claim_type, Claim.validation_state)
                .join(
                    ReportVersionClaim,
                    (ReportVersionClaim.tenant_key == Claim.tenant_key)
                    & (ReportVersionClaim.claim_id == Claim.claim_id),
                )
                .where(
                    ReportVersionClaim.tenant_key == self._tenant_key,
                    ReportVersionClaim.report_id == report_id,
                    ReportVersionClaim.report_version == report_version,
                )
            )
        ).all()
        high_risk_inferences = sum(
            1
            for _claim_id, claim_type, validation_state in version_claims
            if claim_type == "inference" and validation_state != "supported"
        )
        version_evidence = (
            await self._session.execute(
                select(
                    ClaimEvidence.claim_id,
                    ClaimEvidence.relation,
                    ClaimEvidence.entailment_verified,
                    ClaimEvidence.evidence_valid,
                    ClaimEvidence.numeric_reproduced,
                )
                .join(
                    ReportVersionEvidence,
                    (ReportVersionEvidence.tenant_key == ClaimEvidence.tenant_key)
                    & (
                        ReportVersionEvidence.claim_evidence_id
                        == ClaimEvidence.claim_evidence_id
                    ),
                )
                .where(
                    ReportVersionEvidence.tenant_key == self._tenant_key,
                    ReportVersionEvidence.report_id == report_id,
                    ReportVersionEvidence.report_version == report_version,
                )
                .distinct()
            )
        ).all()
        covered_claim_ids = {
            row.claim_id
            for row in version_evidence
            if row.relation == "supports"
            and row.entailment_verified
            and row.evidence_valid
        }
        citation_coverage = (
            Decimal(len(covered_claim_ids)) / Decimal(len(version_claims))
            if version_claims
            else Decimal("0")
        )

        dossier_row = (
            await self._session.execute(
                select(
                    research_dossier_versions.c.dossier_id,
                    research_dossier_versions.c.dossier_payload,
                    research_dossier_versions.c.dossier_hash,
                ).where(
                    research_dossier_versions.c.tenant_key == self._tenant_key,
                    research_dossier_versions.c.task_id == task_id,
                    research_dossier_versions.c.version == manifest.dossier_revision,
                )
            )
        ).one_or_none()
        if dossier_row is None:
            raise ValueError("dossier revision not found")
        try:
            dossier = ResearchDossier.model_validate(dossier_row.dossier_payload)
        except ValidationError as error:
            raise ValueError("dossier payload is invalid") from error
        if (
            dossier.dossier_id != manifest.dossier_id
            or dossier_row.dossier_hash
            != _sha256(_dossier_semantic_payload(dossier))
        ):
            raise ValueError("dossier revision does not match the report manifest")
        missing_channels: list[str] = []
        for failure in dossier.missing_sources:
            channel = failure.connector_name.value
            if channel not in missing_channels:
                missing_channels.append(channel)

        budget_spent = (
            await self._session.execute(
                select(research_budgets.c.spent_cost_usd).where(
                    research_budgets.c.tenant_key == self._tenant_key,
                    research_budgets.c.task_id == task_id,
                )
            )
        ).scalar_one_or_none()
        if budget_spent is None:
            raise ValueError("research budget not found")

        task_row = (
            await self._session.execute(
                select(ResearchTask.created_at, ResearchTask.updated_at).where(
                    ResearchTask.tenant_key == self._tenant_key,
                    ResearchTask.task_id == task_id,
                )
            )
        ).one_or_none()
        if task_row is None:
            raise ValueError("task not found")
        duration_seconds = max(
            0, int((task_row.updated_at - task_row.created_at).total_seconds())
        )
        stage_row = (
            await self._session.execute(
                select(TaskStageRun)
                .where(
                    TaskStageRun.tenant_key == self._tenant_key,
                    TaskStageRun.task_id == task_id,
                )
                .order_by(
                    TaskStageRun.started_at.desc().nulls_last(),
                    TaskStageRun.stage_run_id.desc(),
                )
                .limit(1)
            )
        ).scalar_one_or_none()

        return CompletionFacts(
            executive_summary=manifest.executive_summary,
            report_status=report_status,
            superseded_by_version=superseded_by_version,
            high_risk_inferences=high_risk_inferences,
            missing_channels=tuple(missing_channels),
            citation_coverage=citation_coverage,
            numeric_verification_status=_numeric_verification_status(
                [row.numeric_reproduced for row in version_evidence]
            ),
            cost_consumed_usd=_decimal_or_zero(budget_spent),
            duration_seconds=duration_seconds,
            stage_state=(
                f"{stage_row.stage_name}/{stage_row.state}"
                if stage_row is not None
                else None
            ),
        )

    async def claim_completion_publication(
        self,
        *,
        task_id: UUID,
        report_id: UUID,
        report_version: int,
        correlation_id: UUID,
    ) -> bool:
        """Persist the external publication receipt; True only for the first claim."""

        receipt_id = (
            await self._session.execute(
                pg_insert(OutboxEvent)
                .values(
                    tenant_key=self._tenant_key,
                    outbox_event_id=uuid4(),
                    correlation_id=correlation_id,
                    aggregate_type="report",
                    aggregate_id=str(report_id),
                    event_type=_COMPLETION_RECEIPT_EVENT_TYPE,
                    idempotency_key=(
                        f"report.completion_card.published:{self._tenant_key}:"
                        f"{report_id}:{report_version}"
                    ),
                    payload={
                        "report_id": str(report_id),
                        "report_version": report_version,
                        "task_id": str(task_id),
                        "card_idempotency_key": (
                            f"completion-card:{task_id}:{report_id}:{report_version}"
                        ),
                    },
                )
                .on_conflict_do_nothing(
                    index_elements=[OutboxEvent.tenant_key, OutboxEvent.idempotency_key]
                )
                .returning(OutboxEvent.outbox_event_id)
            )
        ).scalar_one_or_none()
        return receipt_id is not None


def _coerce_outbox_payload(
    payload: object,
    *,
    event_name: str,
) -> dict[str, Any]:
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except json.JSONDecodeError as exc:
            raise ValueError(f"invalid outbox payload for {event_name}") from exc
    if not isinstance(payload, Mapping):
        raise ValueError(f"invalid outbox payload for {event_name}")
    return dict(payload)


def _decimal_or_zero(value: object | None) -> Decimal:
    if value is None:
        return Decimal("0")
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


@dataclass(frozen=True)
class _NoopTask3CardPublisher:
    async def publish_progress_card(self, _card: TaskProgressCard) -> None:
        return None

    async def publish_completion_card(self, _card: CompletionCard) -> None:
        return None


@dataclass(frozen=True)
class Task3CeleryRuntime:
    application: Celery
    maintenance: Task3MaintenanceExecutor


def create_task3_celery_runtime(
    settings: Settings,
    *,
    stage_registry: StageExecutorRegistry,
    work_item_registry: WorkItemExecutorRegistry,
    card_publisher: Task3CardPublisher | None = None,
    card_action_issuer: CardActionIssuer | None = None,
    tenant_key: str | None = None,
) -> Task3CeleryRuntime:
    """Create the complete Task 3 worker + beat composition without connecting.

    Card actions are signed only through an approved injected issuer; without
    one, cards render the safe disabled state (no cancel/revalidate buttons).
    """

    application = create_celery_app(settings)
    lease_duration = timedelta(seconds=settings.celery_stage_lease_seconds)
    retry_delay = full_jitter_retry_delay(
        base_seconds=settings.celery_retry_base_seconds,
        max_seconds=settings.celery_retry_max_seconds,
    )

    card_publisher = card_publisher or _NoopTask3CardPublisher()

    async def _task3_outbox_consumer(
        task_name: str,
        tenant_key: str,
        outbox_event_id: UUID,
        _trace_headers: TraceHeaders,
    ) -> None:
        if not tenant_key.strip():
            raise ValueError("tenant_key is required")

        # Deferred consumers owned by the Knowledge QA and ACL streams stay
        # explicit no-ops until those streams land their executors.
        if task_name == "gtm.invalidate_acl":
            return
        if task_name == "gtm.sync_knowledge_source":
            return

        engine = create_isolated_database_engine(settings.database_url)
        try:
            session_factory = create_session_factory(engine)
            async with session_factory() as session:
                async with session.begin():
                    outbox_event = (
                        await session.execute(
                            select(OutboxEvent)
                            .where(
                                OutboxEvent.tenant_key == tenant_key,
                                OutboxEvent.outbox_event_id == outbox_event_id,
                            )
                        )
                    ).scalar_one_or_none()
            if outbox_event is None:
                raise ValueError("outbox event was not found")
            payload = outbox_event.payload

            if task_name == "gtm.invalidate_knowledge":
                payload = _coerce_outbox_payload(
                    payload,
                    event_name="knowledge invalidation",
                )
                staleness_request = staleness_request_from_event(
                    tenant_key=tenant_key,
                    outbox_event_id=outbox_event_id,
                    correlation_id=outbox_event.correlation_id,
                    payload=payload,
                )
                await DatabaseStalenessService(
                    session_factory,
                    AuditService(session_factory),
                ).propagate_from_source(staleness_request)
                return

            if task_name == "gtm.render_progress_card":
                payload = _coerce_outbox_payload(
                    payload,
                    event_name="progress card",
                )

                stage_name_value = payload.get("stage_name")
                stage_revision_value = payload.get("stage_revision")
                task_state_value = payload.get("task_state")

                if task_state_value is not None and not isinstance(task_state_value, str):
                    raise ValueError("task_state must be string")
                if isinstance(task_state_value, str):
                    try:
                        TaskState(task_state_value)
                    except ValueError as exc:
                        raise ValueError("unsupported task_state") from exc
                if not isinstance(stage_name_value, str) or not stage_name_value.strip():
                    raise ValueError("stage_name is required")

                try:
                    TaskStage(stage_name_value)
                except ValueError as exc:
                    raise ValueError("unsupported stage_name") from exc
                try:
                    stage_revision = int(stage_revision_value or 0)
                except (TypeError, ValueError) as exc:
                    raise ValueError("stage_revision must be integer") from exc
                if stage_revision < 1:
                    raise ValueError("stage_revision must be >= 1")

                try:
                    task = UUID(outbox_event.aggregate_id)
                except ValueError as exc:
                    raise ValueError("invalid task_id") from exc

                async with session_factory() as session:
                    async with session.begin():
                        projection = await CardProjectionRepository(
                            session,
                            tenant_key=tenant_key,
                        ).load_progress(
                            task_id=task,
                            stage_name=stage_name_value,
                            stage_revision=stage_revision,
                        )
                        cancel_action = (
                            card_action_issuer.issue(
                                tenant_key=tenant_key,
                                task_id=task,
                                action="cancel",
                            )
                            if projection.cancellable and card_action_issuer is not None
                            else None
                        )
                        progress_card = build_progress_card(
                            projection.to_view(cancel_action=cancel_action)
                        )

                await card_publisher.publish_progress_card(progress_card)
                return

            if task_name == "gtm.publish_completion_card":
                payload = _coerce_outbox_payload(
                    payload,
                    event_name="completion card",
                )
                report_id_value = payload.get("report_id")
                task_id_value = payload.get("task_id")
                version_value = payload.get("report_version")
                if not isinstance(report_id_value, str):
                    raise ValueError("report_id is required")
                if not isinstance(task_id_value, str):
                    raise ValueError("task_id is required")

                try:
                    task = UUID(task_id_value)
                    report_id = UUID(report_id_value)
                except ValueError as exc:
                    raise ValueError("invalid task/report id") from exc
                try:
                    version = int(version_value or 0)
                except (TypeError, ValueError) as exc:
                    raise ValueError("report_version must be integer") from exc
                if version < 1:
                    raise ValueError("report_version must be >= 1")

                completion_card: CompletionCard | None = None
                async with session_factory() as session:
                    async with session.begin():
                        repository = CardProjectionRepository(
                            session,
                            tenant_key=tenant_key,
                        )
                        facts = await repository.load_completion(
                            task_id=task,
                            report_id=report_id,
                            report_version=version,
                        )
                        claimed = await repository.claim_completion_publication(
                            task_id=task,
                            report_id=report_id,
                            report_version=version,
                            correlation_id=outbox_event.correlation_id,
                        )
                        if claimed:
                            revalidate_action = (
                                card_action_issuer.issue(
                                    tenant_key=tenant_key,
                                    task_id=task,
                                    action="revalidate",
                                    report_id=report_id,
                                    report_version=version,
                                )
                                if card_action_issuer is not None
                                else None
                            )
                            actions = (
                                (revalidate_action,) if revalidate_action else ()
                            )
                            completion_card = build_completion_card(
                                facts.to_view(
                                    tenant_key=tenant_key,
                                    task_id=task,
                                    report_id=report_id,
                                    report_version=version,
                                    actions=actions,
                                )
                            )

                if completion_card is not None:
                    await card_publisher.publish_completion_card(completion_card)
                return

            raise ValueError(f"unsupported task consumer: {task_name}")
        finally:
            await engine.dispose()

    register_stage_task(
        application,
        executor=PostgresStageTaskExecutor(
            postgres_stage_runtime_scope(
                database_url=settings.database_url,
                lease_duration=lease_duration,
                retry_delay=retry_delay,
            ),
            stage_registry,
        ),
        settings=settings,
    )
    register_work_item_task(
        application,
        executor=PostgresWorkItemTaskExecutor(
            postgres_work_item_runner_scope(
                database_url=settings.database_url,
                lease_duration=lease_duration,
                retry_delay=retry_delay,
            ),
            work_item_registry,
        ),
        settings=settings,
    )
    register_outbox_tasks(
        application,
        executor=_task3_outbox_consumer,
        settings=settings,
    )
    maintenance = Task3MaintenanceExecutor(
        application,
        settings,
        tenant_key=tenant_key,
    )
    register_maintenance_task(
        application,
        executor=maintenance,
        settings=settings,
    )
    application.conf.beat_schedule = {
        "task3-runtime-maintenance": {
            "task": "gtm.maintain_runtime",
            "schedule": settings.celery_recovery_interval_seconds,
        }
    }
    return Task3CeleryRuntime(application=application, maintenance=maintenance)
