from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Protocol
from uuid import UUID, uuid4

from celery import Celery
from sqlalchemy import exists, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.audit.service import AuditService
from app.channel.cards.completion import CompletionView, build_completion_card
from app.channel.cards.progress import TaskProgressView, build_progress_card
from app.config import Settings
from app.db.models import (
    Claim,
    ClaimEvidence,
    OutboxEvent,
    Report,
    ReportVersion,
    ResearchTask,
    SourceSyncState,
    TaskStageRun,
    research_budgets,
    source_lineage,
)
from app.db.session import create_isolated_database_engine, create_session_factory
from app.evidence.ledger import EvidenceLedger, WorkerOutputLedgerEntry
from app.models.gateway import ModelGateway, TypedModelOutputReplay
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
    async def publish_progress_card(self, card: TaskProgressView) -> None:
        ...

    async def publish_completion_card(self, card: CompletionView) -> None:
        ...


def _coerce_outbox_payload(
    payload: object,
    *,
    event_name: str,
) -> Mapping[str, object]:
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except json.JSONDecodeError as exc:
            raise ValueError(f"invalid outbox payload for {event_name}") from exc
    if not isinstance(payload, Mapping):
        raise ValueError(f"invalid outbox payload for {event_name}")
    return payload


def _decimal_or_zero(value: object | None) -> Decimal:
    if value is None:
        return Decimal("0")
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


@dataclass(frozen=True)
class _NoopTask3CardPublisher:
    async def publish_progress_card(self, _card: TaskProgressView) -> None:
        return None

    async def publish_completion_card(self, _card: CompletionView) -> None:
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
    tenant_key: str | None = None,
) -> Task3CeleryRuntime:
    """Create the complete Task 3 worker + beat composition without connecting."""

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

        if task_name == "gtm.invalidate_acl":
            return
        if task_name == "gtm.invalidate_knowledge":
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
                    stage_name = TaskStage(stage_name_value)
                except ValueError as exc:
                    raise ValueError("unsupported stage_name") from exc
                try:
                    stage_revision = int(stage_revision_value)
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
                        task_row = (
                            await session.execute(
                                select(ResearchTask).where(
                                    ResearchTask.tenant_key == tenant_key,
                                    ResearchTask.task_id == task,
                                )
                            )
                        ).scalar_one_or_none()
                        if task_row is None:
                            raise ValueError("task not found")
                        try:
                            task_state = TaskState(task_row.state)
                        except ValueError as exc:
                            raise ValueError("unsupported task state") from exc

                        current_stage = (
                            await session.execute(
                                select(TaskStageRun).where(
                                    TaskStageRun.tenant_key == tenant_key,
                                    TaskStageRun.task_id == task,
                                    TaskStageRun.stage_name == stage_name_value,
                                    TaskStageRun.stage_revision == stage_revision,
                                )
                            )
                        ).scalar_one_or_none()

                if current_stage is not None:
                    elapsed_from = current_stage.started_at or task_row.created_at
                    elapsed_to = current_stage.finished_at or datetime.now(UTC)
                    stage_view = TaskStageView(
                        task_id=current_stage.task_id,
                        stage_name=stage_name,
                        stage_revision=current_stage.stage_revision,
                        attempt=current_stage.attempt,
                        state=current_stage.state,
                        retryable=current_stage.retryable,
                        cancel_requested_at=current_stage.cancel_requested_at,
                        started_at=current_stage.started_at,
                        finished_at=current_stage.finished_at,
                    )
                    elapsed_seconds = max(
                        0,
                        int((elapsed_to - elapsed_from).total_seconds()),
                    )
                else:
                    elapsed_seconds = 0
                    stage_view = None

                task_claim_ids = (
                    select(Claim.claim_id)
                    .where(Claim.tenant_key == tenant_key, Claim.task_id == task)
                    .subquery()
                )
                task_source_ids = (
                    select(ClaimEvidence.root_source_id.label("source_id"))
                    .where(
                        ClaimEvidence.tenant_key == tenant_key,
                        ClaimEvidence.claim_id.in_(select(task_claim_ids.c.claim_id)),
                    )
                    .union(
                        select(source_lineage.c.parent_source_id.label("source_id"))
                        .where(
                            source_lineage.c.tenant_key == tenant_key,
                            source_lineage.c.task_id == task,
                        ),
                        select(source_lineage.c.child_source_id.label("source_id"))
                        .where(
                            source_lineage.c.tenant_key == tenant_key,
                            source_lineage.c.task_id == task,
                        ),
                    )
                    .subquery()
                )
                claim_counts = (
                    await session.execute(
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
                            Claim.tenant_key == tenant_key,
                            Claim.task_id == task,
                        )
                        .select_from(Claim)
                    )
                ).one()
                evidence_gap_claim_ids = (
                    await session.execute(
                        select(Claim.claim_id)
                        .where(
                            Claim.tenant_key == tenant_key,
                            Claim.task_id == task,
                            ~exists(
                                select(ClaimEvidence.claim_evidence_id).where(
                                    ClaimEvidence.tenant_key == tenant_key,
                                    ClaimEvidence.claim_id == Claim.claim_id,
                                )
                            ),
                        )
                        .order_by(Claim.claim_id)
                    )
                ).all()
                source_counts = (
                    await session.execute(
                        select(
                            func.count()
                            .filter(SourceSyncState.sync_status == "succeeded")
                            .label("completed_sources"),
                            func.count()
                            .filter(
                                SourceSyncState.sync_status.in_(
                                    ("retryable_failed", "blocked")
                                )
                            )
                            .label("failed_sources"),
                        ).where(
                            SourceSyncState.tenant_key == tenant_key,
                            SourceSyncState.source_id.in_(
                                select(task_source_ids.c.source_id)
                            ),
                        )
                    )
                ).one()
                budget_spent = (
                    await session.execute(
                        select(research_budgets.c.spent_cost_usd).where(
                            research_budgets.c.tenant_key == tenant_key,
                            research_budgets.c.task_id == task,
                        )
                    )
                ).scalar_one_or_none()

                await card_publisher.publish_progress_card(
                    build_progress_card(
                        TaskProgressView(
                            tenant_key=tenant_key,
                            task_id=task,
                            task_state=task_state,
                            current_stage=stage_view,
                            completed_sources=source_counts.completed_sources,
                            failed_sources=source_counts.failed_sources,
                            supported_claims=claim_counts.supported_claims,
                            contested_claims=claim_counts.contested_claims,
                            insufficient_claims=claim_counts.insufficient_claims,
                            evidence_gaps=tuple(
                                str(claim_id[0])
                                for claim_id in evidence_gap_claim_ids
                                if claim_id[0] is not None
                            ),
                            elapsed_seconds=elapsed_seconds,
                            budget_consumed_usd=_decimal_or_zero(budget_spent),
                            can_cancel=task_state
                            in {
                                TaskState.RUNNING,
                                TaskState.VERIFYING,
                            },
                        )
                    )
                )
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
                    version = int(version_value)
                except (TypeError, ValueError) as exc:
                    raise ValueError("report_version must be integer") from exc
                if version < 1:
                    raise ValueError("report_version must be >= 1")

                async with session_factory() as session:
                    async with session.begin():
                        report = (
                            await session.execute(
                                select(Report)
                                .where(
                                    Report.tenant_key == tenant_key,
                                    Report.report_id == report_id,
                                    Report.task_id == task,
                                )
                            )
                        ).scalar_one_or_none()
                        report_version = (
                            await session.execute(
                                select(ReportVersion)
                                .where(
                                    ReportVersion.tenant_key == tenant_key,
                                    ReportVersion.report_id == report_id,
                                    ReportVersion.version == version,
                                )
                            )
                        ).scalar_one_or_none()
                        task_claim_ids = (
                            select(Claim.claim_id)
                            .where(Claim.tenant_key == tenant_key, Claim.task_id == task)
                            .subquery()
                        )
                        total_claims = (
                            await session.execute(
                                select(func.count()).where(
                                    Claim.tenant_key == tenant_key,
                                    Claim.task_id == task,
                                ).select_from(Claim)
                            )
                        ).scalar_one()
                        cited_claims = (
                            await session.execute(
                                select(
                                    func.count(func.distinct(ClaimEvidence.claim_id)).label(
                                        "covered_claims"
                                    )
                                ).where(
                                    ClaimEvidence.tenant_key == tenant_key,
                                    ClaimEvidence.claim_id.in_(select(task_claim_ids.c.claim_id)),
                                    ClaimEvidence.relation == "supports",
                                    ClaimEvidence.entailment_verified.is_(True),
                                    ClaimEvidence.evidence_valid.is_(True),
                                )
                            )
                        ).scalar_one()
                        high_risk_inferences = (
                            await session.execute(
                                select(func.count())
                                .where(
                                    Claim.tenant_key == tenant_key,
                                    Claim.task_id == task,
                                    Claim.claim_type == "inference",
                                    Claim.validation_state != "supported",
                                ).select_from(Claim)
                            )
                        ).scalar_one()
                        numeric_flags = (
                            await session.execute(
                                select(ClaimEvidence.numeric_reproduced).where(
                                    ClaimEvidence.tenant_key == tenant_key,
                                    ClaimEvidence.claim_id.in_(select(task_claim_ids.c.claim_id)),
                                )
                            )
                        ).all()

                        has_true = any(flag[0] is True for flag in numeric_flags)
                        has_false = any(flag[0] is False for flag in numeric_flags)
                        if not numeric_flags:
                            numeric_verification_status = "未涉及数值"
                        elif has_false:
                            numeric_verification_status = "未通过"
                        elif has_true and any(flag[0] is None for flag in numeric_flags):
                            numeric_verification_status = "部分验证"
                        elif has_true:
                            numeric_verification_status = "已验证"
                        else:
                            numeric_verification_status = "未验证"
                        citation_coverage = (
                            _decimal_or_zero(cited_claims) / _decimal_or_zero(total_claims)
                            if total_claims
                            else Decimal("0")
                        )

                if report is None or report_version is None:
                    raise ValueError("report snapshot not found")

                await card_publisher.publish_completion_card(
                    build_completion_card(
                        CompletionView(
                            tenant_key=tenant_key,
                            task_id=task,
                            report_id=report.report_id,
                            report_version=version,
                            executive_summary=report_version.summary or "报告尚未生成摘要",
                            high_risk_inferences=high_risk_inferences,
                            missing_channels=(),
                            citation_coverage=citation_coverage,
                            numeric_verification_status=numeric_verification_status,
                            user_report_url=(f"/reports/{report.report_id}/versions/{version}"),
                        )
                    )
                )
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
