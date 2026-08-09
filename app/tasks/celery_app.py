from __future__ import annotations

import asyncio
import secrets
from collections.abc import Callable, Coroutine
from typing import Any, cast
from uuid import UUID, uuid4

from celery import Celery, Task
from opentelemetry.context import attach, detach

from app.config import Settings
from app.tasks.stages import StageRunResult
from app.tasks.work_items import WorkItemRunResult
from app.telemetry import TraceHeaders, extract_trace_headers

StageTaskExecutor = Callable[
    [UUID, str, TraceHeaders],
    Coroutine[Any, Any, StageRunResult],
]
WorkItemTaskExecutor = Callable[
    [UUID, str, TraceHeaders],
    Coroutine[Any, Any, WorkItemRunResult],
]
OutboxTaskExecutor = Callable[
    [str, str, UUID, TraceHeaders],
    Coroutine[Any, Any, None],
]
MaintenanceTaskExecutor = Callable[[], Coroutine[Any, Any, dict[str, int]]]

TASK3_OUTBOX_TASK_NAMES = frozenset(
    {
        "gtm.invalidate_acl",
        "gtm.invalidate_knowledge",
        "gtm.sync_knowledge_source",
        "gtm.render_progress_card",
        "gtm.publish_completion_card",
    }
)


def create_celery_app(settings: Settings) -> Celery:
    """Build a broker-only Celery app; PostgreSQL remains the result authority."""

    application = Celery(
        f"gtm_research_agent-{uuid4()}",
        broker=settings.redis_url.get_secret_value(),
        backend=None,
        set_as_current=False,
    )
    application.conf.update(
        task_acks_late=True,
        task_reject_on_worker_lost=True,
        task_acks_on_failure_or_timeout=True,
        task_ignore_result=True,
        task_track_started=True,
        task_store_errors_even_if_ignored=False,
        worker_prefetch_multiplier=1,
        task_soft_time_limit=settings.celery_stage_soft_time_limit_seconds,
        task_time_limit=settings.celery_stage_hard_time_limit_seconds,
        task_publish_retry=True,
        task_publish_retry_policy={
            "max_retries": settings.celery_publish_max_retries,
            "interval_start": settings.celery_retry_base_seconds,
            "interval_step": settings.celery_retry_base_seconds,
            "interval_max": settings.celery_retry_max_seconds,
        },
        broker_connection_retry_on_startup=True,
        broker_transport_options={
            "visibility_timeout": settings.celery_stage_lease_seconds * 2,
        },
        result_backend=None,
        task_serializer="json",
        accept_content=["json"],
    )
    return application


def register_stage_task(
    application: Celery,
    *,
    executor: StageTaskExecutor,
    settings: Settings,
) -> Task:
    """Register the sync Celery boundary around an async per-invocation executor.

    The injected executor must construct and dispose its async database engine
    inside each invocation; sharing an event-loop-bound engine across Celery
    calls is unsupported.
    """

    @application.task(  # type: ignore[untyped-decorator]
        bind=True,
        name="gtm.run_stage",
        acks_late=True,
        reject_on_worker_lost=True,
        ignore_result=True,
        max_retries=settings.celery_stage_max_retries,
        lazy=False,
    )
    def run_stage_task(
        task: Task,
        stage_run_id: str,
    ) -> dict[str, Any]:
        request_id = str(getattr(task.request, "id", None) or "delivery")
        hostname = str(getattr(task.request, "hostname", None) or "worker")
        raw_headers = getattr(task.request, "headers", None) or {}
        trace_headers = extract_trace_headers(
            {str(key): str(value) for key, value in raw_headers.items()}
        )
        context_token = attach(trace_headers.context)
        try:
            result: StageRunResult = asyncio.run(
                executor(
                    UUID(stage_run_id),
                    f"{hostname}:{request_id}",
                    trace_headers,
                )
            )
        except Exception:
            retries = int(getattr(task.request, "retries", 0))
            raise task.retry(
                countdown=_retry_countdown(settings, retries),
                max_retries=settings.celery_stage_max_retries,
            ) from None
        finally:
            detach(context_token)
        return result.model_dump(mode="json")

    return cast(Task, run_stage_task)


def _retry_countdown(settings: Settings, retries: int) -> int:
    cap = min(
        settings.celery_retry_max_seconds,
        settings.celery_retry_base_seconds * (2**retries),
    )
    return secrets.randbelow(cap + 1)


def register_work_item_task(
    application: Celery,
    *,
    executor: WorkItemTaskExecutor,
    settings: Settings,
) -> Task:
    """Register an opaque-ID consumer; PostgreSQL owns all business state."""

    @application.task(  # type: ignore[untyped-decorator]
        bind=True,
        name="gtm.run_work_item",
        acks_late=True,
        reject_on_worker_lost=True,
        ignore_result=True,
        max_retries=settings.celery_stage_max_retries,
        lazy=False,
    )
    def run_work_item_task(task: Task, work_item_id: str) -> dict[str, Any]:
        request_id = str(getattr(task.request, "id", None) or "delivery")
        hostname = str(getattr(task.request, "hostname", None) or "worker")
        raw_headers = getattr(task.request, "headers", None) or {}
        trace_headers = extract_trace_headers(
            {str(key): str(value) for key, value in raw_headers.items()}
        )
        context_token = attach(trace_headers.context)
        try:
            result = asyncio.run(
                executor(
                    UUID(work_item_id),
                    f"{hostname}:{request_id}",
                    trace_headers,
                )
            )
        except Exception:
            retries = int(getattr(task.request, "retries", 0))
            raise task.retry(
                countdown=_retry_countdown(settings, retries),
                max_retries=settings.celery_stage_max_retries,
            ) from None
        finally:
            detach(context_token)
        return result.model_dump(mode="json")

    return cast(Task, run_work_item_task)


def register_maintenance_task(
    application: Celery,
    *,
    executor: MaintenanceTaskExecutor,
    settings: Settings,
) -> Task:
    """Register the periodic PostgreSQL recovery/outbox maintenance boundary."""

    @application.task(  # type: ignore[untyped-decorator]
        bind=True,
        name="gtm.maintain_runtime",
        acks_late=True,
        reject_on_worker_lost=True,
        ignore_result=True,
        max_retries=settings.celery_stage_max_retries,
        lazy=False,
    )
    def maintain_runtime_task(task: Task) -> dict[str, int]:
        try:
            return asyncio.run(executor())
        except Exception:
            retries = int(getattr(task.request, "retries", 0))
            raise task.retry(
                countdown=_retry_countdown(settings, retries),
                max_retries=settings.celery_stage_max_retries,
            ) from None

    return cast(Task, maintain_runtime_task)


def register_outbox_tasks(
    application: Celery,
    *,
    executor: OutboxTaskExecutor,
    settings: Settings,
) -> tuple[Task, ...]:
    """Register bounded-ID consumers; the executor reloads payloads from Postgres."""

    def register(task_name: str) -> Task:
        @application.task(  # type: ignore[untyped-decorator]
            bind=True,
            name=task_name,
            acks_late=True,
            reject_on_worker_lost=True,
            ignore_result=True,
            max_retries=settings.celery_stage_max_retries,
            lazy=False,
        )
        def consume_outbox_task(
            task: Task,
            tenant_key: str,
            outbox_event_id: str,
        ) -> dict[str, str]:
            request_id = str(getattr(task.request, "id", None) or "delivery")
            hostname = str(getattr(task.request, "hostname", None) or "worker")
            raw_headers = getattr(task.request, "headers", None) or {}
            trace_headers = extract_trace_headers(
                {str(key): str(value) for key, value in raw_headers.items()}
            )
            context_token = attach(trace_headers.context)
            try:
                asyncio.run(
                    executor(
                        task_name,
                        tenant_key,
                        UUID(outbox_event_id),
                        trace_headers,
                    )
                )
            except Exception:
                retries = int(getattr(task.request, "retries", 0))
                raise task.retry(
                    countdown=_retry_countdown(settings, retries),
                    max_retries=settings.celery_stage_max_retries,
                ) from None
            finally:
                detach(context_token)
            return {
                "consumer": task_name,
                "delivery": f"{hostname}:{request_id}",
                "outbox_event_id": outbox_event_id,
            }

        return cast(Task, consume_outbox_task)

    return tuple(register(name) for name in sorted(TASK3_OUTBOX_TASK_NAMES))
