from __future__ import annotations

import secrets
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID

from pydantic import SecretStr

from app.audit.service import AuditService
from app.db.session import create_isolated_database_engine, create_session_factory
from app.tasks.contracts import TaskStage, TaskStageDispatch
from app.tasks.repository import TaskRepository
from app.tasks.stages import (
    FinalStageError,
    PreparedStageResult,
    StageRunner,
    StageRunResult,
)
from app.tasks.work_items import (
    FinalWorkItemError,
    PreparedWorkItemResult,
    WorkItemClaim,
    WorkItemRepository,
    WorkItemRunner,
    WorkItemRunResult,
)
from app.telemetry import TraceHeaders

WorkKindExecutor = Callable[
    [WorkItemClaim, TraceHeaders], Awaitable[PreparedWorkItemResult]
]
WorkItemRunnerScope = Callable[[], AbstractAsyncContextManager[WorkItemRunner]]
StageExecutor = Callable[
    [TaskStageDispatch, TraceHeaders], Awaitable[PreparedStageResult]
]
StageRuntime = tuple[TaskRepository, StageRunner]
StageRuntimeScope = Callable[[], AbstractAsyncContextManager[StageRuntime]]


def full_jitter_retry_delay(
    *,
    base_seconds: int,
    max_seconds: int,
    randbelow: Callable[[int], int] = secrets.randbelow,
) -> Callable[[int], timedelta]:
    """Return bounded exponential full-jitter delays for persisted retries."""

    if base_seconds < 1 or max_seconds < base_seconds:
        raise ValueError("retry bounds must be positive and ordered")

    def delay(attempt: int) -> timedelta:
        if attempt < 1:
            raise ValueError("attempt must be positive")
        cap = min(max_seconds, base_seconds * (2 ** (attempt - 1)))
        return timedelta(seconds=randbelow(cap + 1))

    return delay


class WorkItemExecutorRegistry:
    """Closed work-kind registry; a delivery reloads all business input from Postgres."""

    def __init__(self, executors: Mapping[str, WorkKindExecutor]) -> None:
        self._executors = dict(executors)
        if not self._executors or any(not name.strip() for name in self._executors):
            raise ValueError("at least one named work-item executor is required")

    def require(self, work_kind: str) -> WorkKindExecutor:
        executor = self._executors.get(work_kind)
        if executor is None:
            raise RuntimeError("WORK_ITEM_EXECUTOR_UNREGISTERED")
        return executor


def postgres_work_item_runner_scope(
    *,
    database_url: str | SecretStr,
    lease_duration: timedelta,
    retry_delay: Callable[[int], timedelta] | None = None,
) -> WorkItemRunnerScope:
    """Build one isolated asyncpg runtime per synchronous Celery delivery."""

    raw_url = (
        database_url.get_secret_value()
        if isinstance(database_url, SecretStr)
        else database_url
    )

    @asynccontextmanager
    async def scope() -> AsyncIterator[WorkItemRunner]:
        engine = create_isolated_database_engine(raw_url)
        try:
            session_factory = create_session_factory(engine)
            repository = WorkItemRepository(
                session_factory,
                AuditService(session_factory),
            )
            yield WorkItemRunner(
                repository,
                lease_duration=lease_duration,
                retry_delay=retry_delay,
            )
        finally:
            await engine.dispose()

    return scope


class PostgresWorkItemTaskExecutor:
    """Resolve an opaque work-item ID and execute through the fenced PG runtime."""

    def __init__(
        self,
        runner_scope: WorkItemRunnerScope,
        registry: WorkItemExecutorRegistry,
        *,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._runner_scope = runner_scope
        self._registry = registry
        self._clock = clock or (lambda: datetime.now(UTC))

    async def __call__(
        self,
        work_item_id: UUID,
        worker_id: str,
        trace_headers: TraceHeaders,
    ) -> WorkItemRunResult:
        async with self._runner_scope() as runner:

            async def execute(claim: WorkItemClaim) -> PreparedWorkItemResult:
                canonical_trace = TraceHeaders(
                    correlation_id=claim.correlation_id,
                    context=trace_headers.context,
                )
                prepared = await self._registry.require(claim.work_kind)(
                    claim,
                    canonical_trace,
                )
                if not isinstance(prepared, PreparedWorkItemResult):
                    raise FinalWorkItemError("WORK_ITEM_OUTPUT_NOT_PREPARED")
                return prepared

            return await runner.run(
                work_item_id=work_item_id,
                worker_id=worker_id,
                now=self._clock(),
                execute=execute,
            )


@dataclass(frozen=True)
class StageExecutionSpec:
    execute: StageExecutor
    next_stage: TaskStage | None = None
    emit_report_intent: bool = False


class StageExecutorRegistry:
    """Closed stage registry with explicit persisted stage-to-stage routing."""

    def __init__(
        self,
        executors: Mapping[TaskStage, StageExecutor | StageExecutionSpec],
    ) -> None:
        if not executors:
            raise ValueError("at least one stage executor is required")
        self._executors = {
            stage: (
                executor
                if isinstance(executor, StageExecutionSpec)
                else StageExecutionSpec(execute=executor)
            )
            for stage, executor in executors.items()
        }

    def require(self, stage_name: TaskStage) -> StageExecutionSpec:
        executor = self._executors.get(stage_name)
        if executor is None:
            raise RuntimeError("STAGE_EXECUTOR_UNREGISTERED")
        return executor


def postgres_stage_runtime_scope(
    *,
    database_url: str | SecretStr,
    lease_duration: timedelta,
    retry_delay: Callable[[int], timedelta] | None = None,
) -> StageRuntimeScope:
    """Build one isolated stage repository/runner per Celery delivery."""

    raw_url = (
        database_url.get_secret_value()
        if isinstance(database_url, SecretStr)
        else database_url
    )

    @asynccontextmanager
    async def scope() -> AsyncIterator[StageRuntime]:
        engine = create_isolated_database_engine(raw_url)
        try:
            session_factory = create_session_factory(engine)
            repository = TaskRepository(
                session_factory,
                AuditService(session_factory),
                stage_retry_delay=retry_delay,
            )
            yield repository, StageRunner(
                repository,
                lease_duration=lease_duration,
            )
        finally:
            await engine.dispose()

    return scope


class PostgresStageTaskExecutor:
    """Resolve opaque stage IDs and execute only persisted stage coordinates."""

    def __init__(
        self,
        runtime_scope: StageRuntimeScope,
        registry: StageExecutorRegistry,
        *,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._runtime_scope = runtime_scope
        self._registry = registry
        self._clock = clock or (lambda: datetime.now(UTC))

    async def __call__(
        self,
        stage_run_id: UUID,
        worker_id: str,
        trace_headers: TraceHeaders,
    ) -> StageRunResult:
        async with self._runtime_scope() as (repository, runner):
            dispatch = await repository.resolve_stage_run(stage_run_id)
            spec = self._registry.require(dispatch.stage_name)

            async def execute() -> PreparedStageResult:
                canonical_trace = TraceHeaders(
                    correlation_id=dispatch.correlation_id,
                    context=trace_headers.context,
                )
                prepared = await spec.execute(dispatch, canonical_trace)
                if not isinstance(prepared, PreparedStageResult):
                    raise FinalStageError("STAGE_OUTPUT_NOT_PREPARED")
                return prepared

            return await runner.run_stage(
                tenant_key=dispatch.tenant_key,
                task_id=dispatch.task_id,
                stage_name=dispatch.stage_name,
                stage_revision=dispatch.stage_revision,
                worker_id=worker_id,
                now=self._clock(),
                execute=execute,
                next_stage=spec.next_stage,
                emit_report_intent=spec.emit_report_intent,
            )
