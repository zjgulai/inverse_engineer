from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from pydantic import SecretStr

from app.tasks.contracts import TaskStage
from app.tasks.stages import (
    FinalStageError,
    RetryableStageError,
    StageClaim,
    StageClaimStatus,
    StageRunner,
    StageRunOutcome,
)

NOW = datetime(2026, 1, 1, tzinfo=UTC)


class _FakeStageStore:
    def __init__(self, claim: StageClaim) -> None:
        self.claim_result = claim
        self.succeeded: list[dict[str, object]] = []
        self.failed: list[dict[str, object]] = []

    async def claim_stage(self, **values: object) -> StageClaim:
        del values
        return self.claim_result

    async def succeed_stage(self, **values: object) -> None:
        self.succeeded.append(values)

    async def fail_stage(self, **values: object) -> None:
        self.failed.append(values)


def _claim(
    status: StageClaimStatus = StageClaimStatus.ACQUIRED,
    *,
    deadline_at: datetime | None = NOW + timedelta(minutes=5),
    result_hash: str | None = None,
) -> StageClaim:
    return StageClaim(
        status=status,
        tenant_key="tenant-a",
        task_id=uuid4(),
        stage_name=TaskStage.RETRIEVE_KNOWLEDGE,
        stage_revision=1,
        attempt=1,
        deadline_at=deadline_at,
        result_hash=result_hash,
        correlation_id=uuid4(),
    )


@pytest.mark.asyncio
async def test_stage_runner_executes_and_commits_result_before_return() -> None:
    store = _FakeStageStore(_claim())
    calls = 0

    async def execute() -> dict[str, object]:
        nonlocal calls
        calls += 1
        return {"evidence_ids": ["ev-1"], "count": 1}

    result = await StageRunner(
        store,
        lease_duration=timedelta(minutes=2),
        clock=lambda: NOW,
    ).run_stage(
        tenant_key="tenant-a",
        task_id=store.claim_result.task_id,
        stage_name=TaskStage.RETRIEVE_KNOWLEDGE,
        stage_revision=1,
        worker_id="worker-1",
        now=NOW,
        execute=execute,
        next_stage=TaskStage.VERIFY_ANSWER,
        emit_report_intent=False,
    )

    assert calls == 1
    assert result.outcome is StageRunOutcome.EXECUTED
    assert result.result_hash is not None
    assert len(store.succeeded) == 1
    assert store.succeeded[0]["result_hash"] == result.result_hash
    assert not store.failed


@pytest.mark.asyncio
async def test_stage_runner_does_not_repeat_an_already_finished_stage() -> None:
    existing_hash = "a" * 64
    store = _FakeStageStore(
        _claim(StageClaimStatus.SUCCEEDED, result_hash=existing_hash)
    )

    async def must_not_run() -> object:
        raise AssertionError("duplicate delivery repeated stage execution")

    result = await StageRunner(
        store,
        lease_duration=timedelta(minutes=2),
        clock=lambda: NOW,
    ).run_stage(
        tenant_key="tenant-a",
        task_id=store.claim_result.task_id,
        stage_name=TaskStage.RETRIEVE_KNOWLEDGE,
        stage_revision=1,
        worker_id="worker-2",
        now=NOW,
        execute=must_not_run,
    )

    assert result.outcome is StageRunOutcome.DUPLICATE
    assert result.result_hash == existing_hash
    assert not store.succeeded
    assert not store.failed


@pytest.mark.parametrize(
    ("error", "outcome", "retryable", "safe_error_code"),
    [
        (
            RetryableStageError("SOURCE_TEMPORARILY_UNAVAILABLE"),
            StageRunOutcome.RETRYABLE_FAILURE,
            True,
            "SOURCE_TEMPORARILY_UNAVAILABLE",
        ),
        (
            FinalStageError("INVALID_STAGE_INPUT"),
            StageRunOutcome.FINAL_FAILURE,
            False,
            "INVALID_STAGE_INPUT",
        ),
    ],
)
@pytest.mark.asyncio
async def test_stage_runner_persists_typed_failures_without_error_text(
    error: Exception,
    outcome: StageRunOutcome,
    retryable: bool,
    safe_error_code: str,
) -> None:
    store = _FakeStageStore(_claim())

    async def execute() -> object:
        raise error

    result = await StageRunner(
        store,
        lease_duration=timedelta(minutes=2),
        clock=lambda: NOW,
    ).run_stage(
        tenant_key="tenant-a",
        task_id=store.claim_result.task_id,
        stage_name=TaskStage.RETRIEVE_KNOWLEDGE,
        stage_revision=1,
        worker_id="worker-1",
        now=NOW,
        execute=execute,
    )

    assert result.outcome is outcome
    assert store.failed == [
        {
            "claim": store.claim_result,
            "worker_id": "worker-1",
            "now": NOW,
            "retryable": retryable,
            "safe_error_code": safe_error_code,
        }
    ]


@pytest.mark.parametrize(
    ("claim_status", "outcome"),
    [
        (StageClaimStatus.BUSY, StageRunOutcome.BUSY),
        (StageClaimStatus.CANCELLED, StageRunOutcome.CANCELLED),
        (StageClaimStatus.FAILED_FINAL, StageRunOutcome.FINAL_FAILURE),
    ],
)
@pytest.mark.asyncio
async def test_stage_runner_honors_non_executable_claim_states(
    claim_status: StageClaimStatus,
    outcome: StageRunOutcome,
) -> None:
    store = _FakeStageStore(_claim(claim_status))

    async def must_not_run() -> object:
        raise AssertionError("non-executable claim ran")

    result = await StageRunner(
        store,
        lease_duration=timedelta(minutes=2),
        clock=lambda: NOW,
    ).run_stage(
        tenant_key="tenant-a",
        task_id=store.claim_result.task_id,
        stage_name=TaskStage.RETRIEVE_KNOWLEDGE,
        stage_revision=1,
        worker_id="worker-1",
        now=NOW,
        execute=must_not_run,
    )

    assert result.outcome is outcome
    assert not store.succeeded
    assert not store.failed


@pytest.mark.asyncio
async def test_stage_runner_fails_closed_when_task_deadline_has_elapsed() -> None:
    store = _FakeStageStore(_claim(deadline_at=NOW - timedelta(seconds=1)))

    async def must_not_run() -> object:
        raise AssertionError("expired task ran")

    result = await StageRunner(
        store,
        lease_duration=timedelta(minutes=2),
        clock=lambda: NOW,
    ).run_stage(
        tenant_key="tenant-a",
        task_id=store.claim_result.task_id,
        stage_name=TaskStage.RETRIEVE_KNOWLEDGE,
        stage_revision=1,
        worker_id="worker-1",
        now=NOW,
        execute=must_not_run,
    )

    assert result.outcome is StageRunOutcome.FINAL_FAILURE
    assert store.failed[0]["safe_error_code"] == "TASK_DEADLINE_EXCEEDED"
    assert store.failed[0]["retryable"] is False


def test_celery_runtime_acks_only_after_runner_return_and_has_no_result_backend() -> None:
    from app.config import Settings
    from app.tasks.celery_app import create_celery_app

    settings = Settings.model_construct(
        redis_url=SecretStr("redis://127.0.0.1:56379/0"),
        celery_stage_soft_time_limit_seconds=120,
        celery_stage_hard_time_limit_seconds=150,
        celery_stage_lease_seconds=180,
        celery_stage_max_retries=3,
        celery_publish_max_retries=5,
        celery_retry_base_seconds=2,
        celery_retry_max_seconds=30,
    )

    celery_app = create_celery_app(settings)

    assert celery_app.conf.broker_url == "redis://127.0.0.1:56379/0"
    assert celery_app.conf.result_backend is None
    assert celery_app.conf.task_acks_late is True
    assert celery_app.conf.task_reject_on_worker_lost is True
    assert celery_app.conf.worker_prefetch_multiplier == 1
    assert celery_app.conf.task_ignore_result is True
    assert celery_app.conf.task_soft_time_limit == 120
    assert celery_app.conf.task_time_limit == 150
    assert celery_app.conf.task_publish_retry is True


@pytest.mark.asyncio
async def test_celery_broker_publisher_emits_only_bounded_stage_identifiers() -> None:
    from app.tasks.outbox import CeleryBrokerPublisher, OutboxMessage

    class _RecordingCelery:
        def __init__(self) -> None:
            self.calls: list[dict[str, object]] = []

        def send_task(self, name: str, **values: object) -> None:
            self.calls.append({"name": name, **values})

    celery = _RecordingCelery()
    publisher = CeleryBrokerPublisher(celery)  # type: ignore[arg-type]
    outbox_id = uuid4()
    stage_run_id = uuid4()
    correlation_id = uuid4()

    await publisher.publish(
        OutboxMessage(
            tenant_key="tenant-a",
            outbox_event_id=outbox_id,
            correlation_id=correlation_id,
            aggregate_type="task_stage_run",
            aggregate_id=str(stage_run_id),
            event_type="task.stage.dispatch",
            payload={},
            publish_attempts=0,
            max_publish_attempts=8,
        )
    )

    assert celery.calls == [
        {
            "name": "gtm.run_stage",
            "kwargs": {"stage_run_id": str(stage_run_id)},
            "headers": {
                "x-gtm-correlation-id": str(correlation_id),
            },
            "retry": True,
        }
    ]


@pytest.mark.asyncio
async def test_celery_broker_publisher_emits_only_work_item_id_and_rejects_body_leaks() -> None:
    from app.tasks.outbox import (
        BrokerPublishError,
        CeleryBrokerPublisher,
        OutboxMessage,
    )

    class _RecordingCelery:
        def __init__(self) -> None:
            self.calls: list[dict[str, object]] = []

        def send_task(self, name: str, **values: object) -> None:
            self.calls.append({"name": name, **values})

    celery = _RecordingCelery()
    publisher = CeleryBrokerPublisher(celery)  # type: ignore[arg-type]
    outbox_id = uuid4()
    work_item_id = uuid4()
    correlation_id = uuid4()
    base = {
        "tenant_key": "tenant-a",
        "outbox_event_id": outbox_id,
        "correlation_id": correlation_id,
        "aggregate_type": "research_work_item",
        "aggregate_id": str(work_item_id),
        "event_type": "research.work_item.dispatch",
        "publish_attempts": 0,
        "max_publish_attempts": 8,
    }

    await publisher.publish(OutboxMessage(**base, payload={}))

    assert celery.calls == [
        {
            "name": "gtm.run_work_item",
            "kwargs": {"work_item_id": str(work_item_id)},
            "headers": {
                "x-gtm-correlation-id": str(correlation_id),
            },
            "retry": True,
        }
    ]
    with pytest.raises(BrokerPublishError, match="OUTBOX_PAYLOAD_INVALID"):
        await publisher.publish(
            OutboxMessage(
                **base,
                payload={
                    "credential": "secret",
                    "source_body": "untrusted document",
                    "prompt": "hidden prompt",
                },
            )
        )
    assert len(celery.calls) == 1

    progress_outbox_id = uuid4()
    await publisher.publish(
        OutboxMessage(
            tenant_key="tenant-a",
            outbox_event_id=progress_outbox_id,
            correlation_id=correlation_id,
            aggregate_type="research_task",
            aggregate_id="task-id",
            event_type="progress-card.requested",
            payload={"stage_name": "render"},
            publish_attempts=0,
            max_publish_attempts=8,
        )
    )
    assert celery.calls == [
        {
            "name": "gtm.run_work_item",
            "kwargs": {"work_item_id": str(work_item_id)},
            "headers": {
                "x-gtm-correlation-id": str(correlation_id),
            },
            "retry": True,
        },
        {
            "name": "gtm.render_progress_card",
            "kwargs": {
                "tenant_key": "tenant-a",
                "outbox_event_id": str(progress_outbox_id),
            },
            "headers": {
                "x-gtm-correlation-id": str(correlation_id),
            },
            "retry": True,
        },
    ]

    completion_outbox_id = uuid4()
    await publisher.publish(
        OutboxMessage(
            tenant_key="tenant-a",
            outbox_event_id=completion_outbox_id,
            correlation_id=correlation_id,
            aggregate_type="research_task",
            aggregate_id="task-id",
            event_type="completion-card.requested",
            payload={"report_id": "report-id", "report_version": 1},
            publish_attempts=0,
            max_publish_attempts=8,
        )
    )
    assert celery.calls[-1] == {
        "name": "gtm.publish_completion_card",
        "kwargs": {
            "tenant_key": "tenant-a",
            "outbox_event_id": str(completion_outbox_id),
        },
        "headers": {
            "x-gtm-correlation-id": str(correlation_id),
        },
        "retry": True,
    }


@pytest.mark.asyncio
async def test_celery_publisher_refuses_an_unregistered_outbox_consumer() -> None:
    from app.config import Settings
    from app.tasks.outbox import (
        BrokerPublishError,
        CeleryBrokerPublisher,
        OutboxMessage,
    )

    settings = Settings.model_construct(
        redis_url=SecretStr("redis://127.0.0.1:56379/0"),
        celery_stage_soft_time_limit_seconds=120,
        celery_stage_hard_time_limit_seconds=150,
        celery_stage_lease_seconds=180,
        celery_stage_max_retries=3,
        celery_publish_max_retries=5,
        celery_retry_base_seconds=2,
        celery_retry_max_seconds=30,
    )
    class _NoopCelery:
        def __init__(self) -> None:
            self.tasks: dict[str, object] = {}

        def send_task(self, *_args: object, **_kwargs: object) -> None:
            raise AssertionError("send_task should not be called when consumer is unregistered")

    celery_app = _NoopCelery()
    publisher = CeleryBrokerPublisher(celery_app)

    with pytest.raises(BrokerPublishError) as captured:
        await publisher.publish(
            OutboxMessage(
                tenant_key="tenant-a",
                outbox_event_id=uuid4(),
                correlation_id=uuid4(),
                aggregate_type="resource",
                aggregate_id=str(uuid4()),
                event_type="acl.invalidated",
                payload={},
                publish_attempts=0,
                max_publish_attempts=8,
            )
        )

    assert captured.value.safe_error_code == "OUTBOX_CONSUMER_UNREGISTERED"


def test_task3_outbox_consumers_are_registered_with_bounded_identifiers() -> None:
    from app.config import Settings
    from app.tasks.celery_app import create_celery_app, register_outbox_tasks

    settings = Settings.model_construct(
        redis_url=SecretStr("redis://127.0.0.1:56379/0"),
        celery_stage_soft_time_limit_seconds=120,
        celery_stage_hard_time_limit_seconds=150,
        celery_stage_lease_seconds=180,
        celery_stage_max_retries=3,
        celery_publish_max_retries=5,
        celery_retry_base_seconds=2,
        celery_retry_max_seconds=30,
    )
    handled: list[tuple[str, str, str]] = []

    async def executor(
        task_name: str,
        tenant_key: str,
        outbox_event_id: UUID,
        _trace_headers: object,
    ) -> None:
        handled.append((task_name, tenant_key, str(outbox_event_id)))

    celery_app = create_celery_app(settings)
    register_outbox_tasks(celery_app, executor=executor, settings=settings)
    expected = {
        "gtm.invalidate_acl",
        "gtm.invalidate_knowledge",
        "gtm.sync_knowledge_source",
        "gtm.render_progress_card",
        "gtm.publish_completion_card",
    }
    assert expected.issubset(celery_app.tasks)

    outbox_event_id = uuid4()
    result = celery_app.tasks["gtm.invalidate_acl"].apply(
        kwargs={
            "tenant_key": "tenant-a",
            "outbox_event_id": str(outbox_event_id),
        }
    )
    assert result.successful()
    assert handled == [
        ("gtm.invalidate_acl", "tenant-a", str(outbox_event_id))
    ]
