from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Protocol, cast
from uuid import UUID, uuid4

from celery import Celery
from kombu.exceptions import OperationalError
from opentelemetry.context import get_current
from pydantic import Field
from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.audit.contracts import AuditEventDraft, AuditOutcome
from app.audit.service import AuditService
from app.core.types import ContractModel, NonEmptyStr
from app.db.models.research import research_work_items
from app.db.models.runtime import OutboxEvent, ResearchTask, TaskStageRun
from app.tasks.contracts import TaskStage, TaskState
from app.tasks.state_machine import stage_is_executable
from app.telemetry import TraceHeaders, inject_trace_headers


class OutboxMessage(ContractModel):
    tenant_key: NonEmptyStr
    outbox_event_id: UUID
    correlation_id: UUID
    aggregate_type: NonEmptyStr
    aggregate_id: NonEmptyStr
    event_type: NonEmptyStr
    payload: dict[str, object]
    publish_attempts: int = Field(ge=0)
    max_publish_attempts: int = Field(ge=1)
    lease_generation: UUID = Field(default_factory=uuid4)


class DispatchStats(ContractModel):
    claimed: int = Field(ge=0)
    published: int = Field(ge=0)
    failed: int = Field(ge=0)
    dead_lettered: int = Field(ge=0)


class BrokerPublisher(Protocol):
    async def publish(self, message: OutboxMessage) -> None: ...


class StageDeadLetterStore(Protocol):
    async def finalize_dead_lettered_stage_dispatch(
        self,
        *,
        stage_run_id: UUID,
        now: datetime,
        safe_error_code: str = "STAGE_DISPATCH_EXHAUSTED",
    ) -> bool: ...


class BrokerPublishError(Exception):
    def __init__(self, safe_error_code: str) -> None:
        if not safe_error_code.strip():
            raise ValueError("safe_error_code is required")
        super().__init__(safe_error_code)
        self.safe_error_code = safe_error_code


class CeleryBrokerPublisher:
    """Publish bounded identifiers to Celery; workers reload payloads from Postgres."""

    def __init__(self, application: Celery) -> None:
        self._application = application

    async def publish(self, message: OutboxMessage) -> None:
        task_name, kwargs = self._task_message(message)
        registered_tasks = getattr(self._application, "tasks", None)
        if registered_tasks is not None and task_name not in registered_tasks:
            raise BrokerPublishError("OUTBOX_CONSUMER_UNREGISTERED")
        headers: dict[str, str] = {}
        inject_trace_headers(
            headers,
            TraceHeaders(
                correlation_id=message.correlation_id,
                context=get_current(),
            ),
        )
        try:
            await asyncio.to_thread(
                self._application.send_task,
                task_name,
                kwargs=kwargs,
                headers=headers,
                retry=True,
            )
        except OperationalError as exc:
            raise BrokerPublishError("REDIS_UNAVAILABLE") from exc
        except Exception as exc:
            raise BrokerPublishError("BROKER_PUBLISH_FAILED") from exc

    @staticmethod
    def _task_message(message: OutboxMessage) -> tuple[str, dict[str, object]]:
        if message.event_type == "task.stage.dispatch":
            try:
                stage_run_id = UUID(message.aggregate_id)
            except ValueError as exc:
                raise BrokerPublishError("OUTBOX_PAYLOAD_INVALID") from exc
            if message.aggregate_type != "task_stage_run" or message.payload != {}:
                raise BrokerPublishError("OUTBOX_PAYLOAD_INVALID")
            return (
                "gtm.run_stage",
                {"stage_run_id": str(stage_run_id)},
            )
        if message.event_type == "research.work_item.dispatch":
            try:
                work_item_id = UUID(message.aggregate_id)
            except ValueError as exc:
                raise BrokerPublishError("OUTBOX_PAYLOAD_INVALID") from exc
            if message.aggregate_type != "research_work_item" or message.payload != {}:
                raise BrokerPublishError("OUTBOX_PAYLOAD_INVALID")
            return "gtm.run_work_item", {"work_item_id": str(work_item_id)}
        task_names = {
            "inbound.route_requested": "gtm.route_inbound",
            "report.requested": "gtm.render_report",
            "acl.invalidated": "gtm.invalidate_acl",
            "knowledge.source_invalidated": "gtm.invalidate_knowledge",
            "knowledge.sync_requested": "gtm.sync_knowledge_source",
            "progress-card.requested": "gtm.render_progress_card",
            "completion-card.requested": "gtm.publish_completion_card",
        }
        task_name = task_names.get(message.event_type)
        if task_name is None:
            raise BrokerPublishError("OUTBOX_EVENT_UNSUPPORTED")
        return (
            task_name,
            {
                "tenant_key": message.tenant_key,
                "outbox_event_id": str(message.outbox_event_id),
            },
        )


class OutboxDispatcher:
    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        audit_service: AuditService,
        publisher: BrokerPublisher,
        worker_id: str,
        tenant_key: str | None = None,
        event_types: frozenset[str] | None = None,
        lease_duration: timedelta,
        retry_delay: timedelta,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if not worker_id.strip():
            raise ValueError("worker_id is required")
        if lease_duration <= timedelta(0):
            raise ValueError("lease_duration must be positive")
        if retry_delay < timedelta(0):
            raise ValueError("retry_delay cannot be negative")
        if event_types is not None and (
            not event_types or any(not event_type.strip() for event_type in event_types)
        ):
            raise ValueError("event_types must contain named event types")
        self._session_factory = session_factory
        self._audit_service = audit_service
        self._publisher = publisher
        self._worker_id = worker_id
        self._tenant_key = tenant_key
        self._event_types = event_types
        self._lease_duration = lease_duration
        self._retry_delay = retry_delay
        self._clock = clock or (lambda: datetime.now(UTC))

    async def dispatch_once(self, *, now: datetime, limit: int) -> DispatchStats:
        if limit < 1:
            raise ValueError("limit must be positive")
        messages = await self._claim(now=now, limit=limit)
        published = 0
        failed = 0
        dead_lettered = 0
        for message in messages:
            try:
                await self._publisher.publish(message)
            except BrokerPublishError as exc:
                failed += 1
                completed_at = max(now, self._clock())
                if await self._mark_failed(
                    message,
                    completed_at,
                    exc.safe_error_code,
                ):
                    dead_lettered += 1
            except Exception:
                failed += 1
                completed_at = max(now, self._clock())
                if await self._mark_failed(
                    message,
                    completed_at,
                    "BROKER_PUBLISH_FAILED",
                ):
                    dead_lettered += 1
            else:
                await self._mark_published(message, max(now, self._clock()))
                published += 1
        return DispatchStats(
            claimed=len(messages),
            published=published,
            failed=failed,
            dead_lettered=dead_lettered,
        )

    async def _claim(self, *, now: datetime, limit: int) -> list[OutboxMessage]:
        async with self._session_factory() as session, session.begin():
            database_now = await session.scalar(select(func.statement_timestamp()))
            if not isinstance(database_now, datetime):
                raise RuntimeError("DATABASE_CLOCK_UNAVAILABLE")
            statement = select(OutboxEvent).where(
                OutboxEvent.published_at.is_(None),
                OutboxEvent.dead_lettered_at.is_(None),
                OutboxEvent.cancelled_at.is_(None),
                OutboxEvent.publish_attempts < OutboxEvent.max_publish_attempts,
                OutboxEvent.available_at <= database_now,
                or_(
                    OutboxEvent.lease_expires_at.is_(None),
                    OutboxEvent.lease_expires_at <= database_now,
                ),
            )
            if self._tenant_key is not None:
                statement = statement.where(
                    OutboxEvent.tenant_key == self._tenant_key
                )
            if self._event_types is not None:
                statement = statement.where(
                    OutboxEvent.event_type.in_(self._event_types)
                )
            rows = (
                await session.scalars(
                    statement
                    .order_by(OutboxEvent.created_at, OutboxEvent.outbox_event_id)
                    .limit(limit)
                    .with_for_update(skip_locked=True)
                )
            ).all()
            lease_expires_at = database_now + self._lease_duration
            messages: list[OutboxMessage] = []
            for row in rows:
                lease_generation = uuid4()
                payload = row.payload
                if isinstance(payload, str):
                    payload = json.loads(payload)
                row.lease_owner = self._worker_id
                row.lease_generation = lease_generation
                row.lease_expires_at = lease_expires_at
                messages.append(
                    OutboxMessage(
                        tenant_key=row.tenant_key,
                        outbox_event_id=row.outbox_event_id,
                        correlation_id=row.correlation_id,
                        aggregate_type=row.aggregate_type,
                        aggregate_id=row.aggregate_id,
                        event_type=row.event_type,
                        payload=payload,
                        publish_attempts=row.publish_attempts,
                        max_publish_attempts=row.max_publish_attempts,
                        lease_generation=lease_generation,
                    )
                )
            return messages

    async def _mark_published(self, message: OutboxMessage, now: datetime) -> None:
        async with self._session_factory() as session, session.begin():
            database_now = await session.scalar(select(func.statement_timestamp()))
            if not isinstance(database_now, datetime):
                raise RuntimeError("DATABASE_CLOCK_UNAVAILABLE")
            changed = (
                await session.execute(
                    update(OutboxEvent)
                    .where(
                        OutboxEvent.tenant_key == message.tenant_key,
                        OutboxEvent.outbox_event_id == message.outbox_event_id,
                        OutboxEvent.lease_owner == self._worker_id,
                        OutboxEvent.lease_generation == message.lease_generation,
                        OutboxEvent.lease_expires_at
                        > func.statement_timestamp(),
                        OutboxEvent.published_at.is_(None),
                    )
                    .values(
                        published_at=database_now,
                        publish_attempts=OutboxEvent.publish_attempts + 1,
                        last_error_code=None,
                        lease_owner=None,
                        lease_generation=None,
                        lease_expires_at=None,
                    )
                    .returning(OutboxEvent.outbox_event_id)
                )
            ).scalar_one_or_none()
            if changed is None:
                raise RuntimeError("outbox publish lease was lost before commit")

    async def _mark_failed(
        self,
        message: OutboxMessage,
        now: datetime,
        safe_error_code: str,
    ) -> bool:
        async with self._session_factory() as session, session.begin():
            row = (
                await session.execute(
                    select(OutboxEvent)
                    .where(
                        OutboxEvent.tenant_key == message.tenant_key,
                        OutboxEvent.outbox_event_id == message.outbox_event_id,
                        OutboxEvent.lease_owner == self._worker_id,
                        OutboxEvent.lease_generation == message.lease_generation,
                        OutboxEvent.lease_expires_at
                        > func.statement_timestamp(),
                        OutboxEvent.published_at.is_(None),
                    )
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if row is None:
                raise RuntimeError("outbox failure lease was lost before commit")
            database_now = await session.scalar(select(func.statement_timestamp()))
            if not isinstance(database_now, datetime):
                raise RuntimeError("DATABASE_CLOCK_UNAVAILABLE")
            attempts = row.publish_attempts + 1
            dead_lettered = attempts >= row.max_publish_attempts
            row.publish_attempts = attempts
            row.last_error_code = safe_error_code
            row.available_at = database_now + self._retry_delay
            row.lease_owner = None
            row.lease_generation = None
            row.lease_expires_at = None
            if dead_lettered:
                row.dead_lettered_at = database_now
                task_id = await self._resolve_task_id(session, row)
                await self._audit_service.append_in_session(
                    session,
                    AuditEventDraft(
                        tenant_key=row.tenant_key,
                        correlation_id=row.correlation_id,
                        actor_principal_id=None,
                        action="outbox.dead_lettered",
                        object_type="outbox_event",
                        object_id=str(row.outbox_event_id),
                        task_id=task_id,
                        session_id=None,
                        model_run_id=None,
                        prompt_template_version=None,
                        input_source_ids=(),
                        parameters_summary_hash=None,
                        result_hash=None,
                        occurred_at=database_now,
                        outcome=AuditOutcome.FAILURE,
                        safe_error_code=safe_error_code,
                    ),
                )
            return dead_lettered

    @staticmethod
    async def _resolve_task_id(
        session: AsyncSession,
        row: OutboxEvent,
    ) -> UUID | None:
        try:
            aggregate_id = UUID(row.aggregate_id)
        except ValueError:
            return None
        if row.aggregate_type == "research_task":
            return aggregate_id
        if row.aggregate_type == "task_stage_run":
            return cast(
                UUID | None,
                await session.scalar(
                    select(TaskStageRun.task_id).where(
                        TaskStageRun.tenant_key == row.tenant_key,
                        TaskStageRun.stage_run_id == aggregate_id,
                    )
                )
            )
        if row.aggregate_type == "research_work_item":
            return cast(
                UUID | None,
                await session.scalar(
                    select(research_work_items.c.task_id).where(
                        research_work_items.c.tenant_key == row.tenant_key,
                        research_work_items.c.work_item_id == aggregate_id,
                    )
                )
            )
        return None


class OutboxReconciler:
    """Requeue published stage dispatches that have no durable consumer state."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        audit_service: AuditService,
        *,
        tenant_key: str | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._audit_service = audit_service
        self._tenant_key = tenant_key

    async def requeue_unconsumed_stage_dispatches(
        self,
        *,
        now: datetime,
        minimum_age: timedelta,
        limit: int,
    ) -> int:
        if minimum_age <= timedelta(0):
            raise ValueError("minimum_age must be positive")
        if limit < 1:
            raise ValueError("limit must be positive")
        requeued = 0
        async with self._session_factory() as session, session.begin():
            database_now = await session.scalar(select(func.statement_timestamp()))
            if not isinstance(database_now, datetime):
                raise RuntimeError("DATABASE_CLOCK_UNAVAILABLE")
            cutoff = database_now - minimum_age
            statement = (
                select(OutboxEvent)
                .join(
                    TaskStageRun,
                    (TaskStageRun.tenant_key == OutboxEvent.tenant_key)
                    & (
                        OutboxEvent.aggregate_id
                        == func.cast(
                            TaskStageRun.stage_run_id,
                            OutboxEvent.aggregate_id.type,
                        )
                    ),
                )
                .join(
                    ResearchTask,
                    (ResearchTask.tenant_key == TaskStageRun.tenant_key)
                    & (ResearchTask.task_id == TaskStageRun.task_id),
                )
                .where(
                    OutboxEvent.aggregate_type == "task_stage_run",
                    OutboxEvent.event_type == "task.stage.dispatch",
                    OutboxEvent.payload == {},
                    OutboxEvent.published_at.is_not(None),
                    OutboxEvent.published_at <= cutoff,
                    OutboxEvent.dead_lettered_at.is_(None),
                    OutboxEvent.cancelled_at.is_(None),
                    or_(
                        ResearchTask.state.in_(
                            (
                                TaskState.QUEUED.value,
                                TaskState.RUNNING.value,
                                TaskState.VERIFYING.value,
                            )
                        ),
                        and_(
                            ResearchTask.state
                            == TaskState.AWAITING_APPROVAL.value,
                            TaskStageRun.stage_name
                            == TaskStage.AWAIT_APPROVAL.value,
                        ),
                    ),
                    or_(
                        TaskStageRun.state == "pending",
                        and_(
                            TaskStageRun.state == "running",
                            TaskStageRun.lease_expires_at
                            <= func.statement_timestamp(),
                        ),
                        and_(
                            TaskStageRun.state == "failed",
                            TaskStageRun.retryable.is_(True),
                            TaskStageRun.next_retry_at <= database_now,
                        ),
                    ),
                )
            )
            if self._tenant_key is not None:
                statement = statement.where(
                    OutboxEvent.tenant_key == self._tenant_key
                )
            rows = (
                await session.scalars(
                    statement
                    .order_by(OutboxEvent.published_at, OutboxEvent.outbox_event_id)
                    .limit(limit)
                    .with_for_update(of=OutboxEvent, skip_locked=True)
                )
            ).all()
            for row in rows:
                try:
                    stage_run_id = UUID(row.aggregate_id)
                except ValueError:
                    continue
                if row.aggregate_type != "task_stage_run" or row.payload != {}:
                    continue
                consumer_row = (
                    await session.execute(
                        select(TaskStageRun, ResearchTask.state)
                        .join(
                            ResearchTask,
                            (ResearchTask.tenant_key == TaskStageRun.tenant_key)
                            & (ResearchTask.task_id == TaskStageRun.task_id),
                        )
                        .where(TaskStageRun.stage_run_id == stage_run_id)
                    )
                ).one_or_none()
                if consumer_row is None:
                    continue
                consumer, task_state = consumer_row
                if not stage_is_executable(task_state, consumer.stage_name):
                    continue
                if consumer.state in {"succeeded", "cancelled"}:
                    continue
                if consumer.state == "failed" and not consumer.retryable:
                    continue
                if (
                    consumer.state == "running"
                    and consumer.lease_expires_at is not None
                    and consumer.lease_expires_at > database_now
                ):
                    continue
                if (
                    consumer.state == "failed"
                    and consumer.retryable
                    and (
                        consumer.next_retry_at is None
                        or consumer.next_retry_at > database_now
                    )
                ):
                    continue
                if row.publish_attempts >= row.max_publish_attempts:
                    row.dead_lettered_at = database_now
                    row.last_error_code = "OUTBOX_REPLAY_EXHAUSTED"
                    task_id = await OutboxDispatcher._resolve_task_id(session, row)
                    await self._audit_service.append_in_session(
                        session,
                        AuditEventDraft(
                            tenant_key=row.tenant_key,
                            correlation_id=row.correlation_id,
                            actor_principal_id=None,
                            action="outbox.dead_lettered",
                            object_type="outbox_event",
                            object_id=str(row.outbox_event_id),
                            task_id=task_id,
                            session_id=None,
                            model_run_id=None,
                            prompt_template_version=None,
                            input_source_ids=(),
                            parameters_summary_hash=None,
                            result_hash=None,
                            occurred_at=database_now,
                            outcome=AuditOutcome.FAILURE,
                            safe_error_code="OUTBOX_REPLAY_EXHAUSTED",
                        ),
                    )
                    continue
                row.published_at = None
                row.available_at = database_now
                row.lease_owner = None
                row.lease_generation = None
                row.lease_expires_at = None
                requeued += 1
        return requeued

    async def finalize_dead_lettered_stage_dispatches(
        self,
        *,
        store: StageDeadLetterStore,
        now: datetime,
        limit: int,
    ) -> int:
        """Converge stage/task state after outbox delivery is exhausted."""

        if limit < 1:
            raise ValueError("limit must be positive")
        async with self._session_factory() as session:
            statement = (
                select(OutboxEvent.aggregate_id)
                .join(
                    TaskStageRun,
                    (TaskStageRun.tenant_key == OutboxEvent.tenant_key)
                    & (
                        OutboxEvent.aggregate_id
                        == func.cast(
                            TaskStageRun.stage_run_id,
                            OutboxEvent.aggregate_id.type,
                        )
                    ),
                )
                .join(
                    ResearchTask,
                    (ResearchTask.tenant_key == TaskStageRun.tenant_key)
                    & (ResearchTask.task_id == TaskStageRun.task_id),
                )
                .where(
                    OutboxEvent.aggregate_type == "task_stage_run",
                    OutboxEvent.event_type == "task.stage.dispatch",
                    OutboxEvent.dead_lettered_at.is_not(None),
                    OutboxEvent.cancelled_at.is_(None),
                    or_(
                        TaskStageRun.state.in_(("pending", "running")),
                        (TaskStageRun.state == "failed")
                        & TaskStageRun.retryable.is_(True),
                        (TaskStageRun.state == "failed")
                        & ResearchTask.state.in_(
                            (
                                "AWAITING_APPROVAL",
                                "QUEUED",
                                "RUNNING",
                                "VERIFYING",
                                "FAILED_RETRYABLE",
                            )
                        ),
                    ),
                )
            )
            if self._tenant_key is not None:
                statement = statement.where(
                    OutboxEvent.tenant_key == self._tenant_key
                )
            aggregate_ids = (
                await session.scalars(
                    statement
                    .order_by(OutboxEvent.dead_lettered_at, OutboxEvent.outbox_event_id)
                    .limit(limit)
                )
            ).all()
        finalized = 0
        for aggregate_id in aggregate_ids:
            try:
                stage_run_id = UUID(aggregate_id)
            except ValueError:
                continue
            if await store.finalize_dead_lettered_stage_dispatch(
                stage_run_id=stage_run_id,
                now=now,
            ):
                finalized += 1
        return finalized
