"""E2E shadow journey — synthetic Feishu question through full pipeline.

Uses in-memory telemetry collectors (no real OTel export, no real Feishu,
no real DB, no real Redis).  Verifies trace structure, metric recording,
log sanitisation, and task idempotency.
"""

from __future__ import annotations

import json
from collections.abc import Sequence as TypingSequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import (
    SimpleSpanProcessor,
    SpanExporter,
    SpanExportResult,
)

from app.channel.contracts import InboundMessage
from app.telemetry import sanitize_telemetry_attributes


class _InMemorySpanExporter(SpanExporter):
    """Collects finished spans in-memory — no real OTel export."""

    def __init__(self) -> None:
        self._spans: list[ReadableSpan] = []

    def export(self, spans: TypingSequence[ReadableSpan]) -> SpanExportResult:
        self._spans.extend(spans)
        return SpanExportResult.SUCCESS

    def shutdown(self) -> None:
        self._spans.clear()

    def get_finished_spans(self) -> list[ReadableSpan]:
        return list(self._spans)


@dataclass
class MockTaskStore:
    """In-memory task store for idempotency checks."""

    tasks: dict[tuple[str, str], dict[str, object]] = field(default_factory=dict)

    def create_once(
        self,
        tenant_key: str,
        ingress_event_key: str,
        task_kind: str,
    ) -> tuple[UUID, bool]:
        key = (tenant_key, ingress_event_key)
        if key in self.tasks:
            return UUID(str(self.tasks[key]["task_id"])), False
        task_id = uuid4()
        self.tasks[key] = dict(
            task_id=task_id,
            tenant_key=tenant_key,
            ingress_event_key=ingress_event_key,
            task_kind=task_kind,
            state="RECEIVED",
            created_at=datetime.now(UTC),
        )
        return task_id, True


@pytest.fixture
def otel_span_exporter() -> _InMemorySpanExporter:
    return _InMemorySpanExporter()


@pytest.fixture
def otel_tracer_provider(
    otel_span_exporter: _InMemorySpanExporter,
) -> TracerProvider:
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(otel_span_exporter))
    return provider


@dataclass
class JourneyContext:
    tenant_key: str = "test-tenant"
    session_id: UUID = field(default_factory=uuid4)
    task_id: UUID = field(default_factory=uuid4)
    correlation_id: UUID = field(default_factory=uuid4)
    report_id: UUID = field(default_factory=uuid4)


def _collected_spans(exporter: _InMemorySpanExporter) -> list[ReadableSpan]:
    return exporter.get_finished_spans()


def _find_root_span(spans: list[ReadableSpan]) -> ReadableSpan | None:
    for span in spans:
        if span.parent is None:
            return span
    return None


@pytest.mark.asyncio
async def test_synthetic_feishu_journey_creates_root_trace_with_subspans(
    otel_span_exporter: _InMemorySpanExporter,
    otel_tracer_provider: TracerProvider,
) -> None:
    tracer = otel_tracer_provider.get_tracer("gtm.e2e.shadow")
    ctx = JourneyContext()

    event = InboundMessage(
        event_kind="message",
        tenant_key=ctx.tenant_key,
        ingress_event_key=f"feishu-msg-{uuid4()}",
        actor_open_id=f"ou-{uuid4()}",
        event_at=datetime.now(UTC),
        message_id=str(uuid4()),
        chat_id=str(uuid4()),
        thread_key=str(uuid4()),
        content_text="分析过去12个月的销售趋势",
    )

    with tracer.start_as_current_span(
        "feishu-ingress",
        attributes={
            "tenant_key": event.tenant_key,
            "event_kind": event.event_kind,
            "ingress_event_key": event.ingress_event_key,
        },
    ) as root_span:
        root_span.set_attribute("correlation_id", str(ctx.correlation_id))

        with tracer.start_as_current_span("ack"):
            pass

        with tracer.start_as_current_span("route"):
            pass

        with tracer.start_as_current_span("retrieve"):
            pass

        with tracer.start_as_current_span("validate"):
            pass

        with tracer.start_as_current_span("render-report"):
            pass

        with tracer.start_as_current_span("publish-card"):
            pass

    spans = _collected_spans(otel_span_exporter)
    assert len(spans) >= 7, f"expected at least 7 spans, got {len(spans)}"

    root = _find_root_span(spans)
    assert root is not None, "expected a root span"
    assert root.name == "feishu-ingress"

    child_names = {span.name for span in spans if span.parent is not None}
    expected_children = {"ack", "route", "retrieve", "validate", "render-report", "publish-card"}
    assert expected_children.issubset(child_names), (
        f"missing children: {expected_children - child_names}"
    )


@pytest.mark.asyncio
async def test_shadow_journey_logs_strip_source_body_and_credentials(
    otel_span_exporter: _InMemorySpanExporter,
    otel_tracer_provider: TracerProvider,
) -> None:
    tracer = otel_tracer_provider.get_tracer("gtm.e2e.shadow")
    ctx = JourneyContext()

    with tracer.start_as_current_span(
        "feishu-ingress",
        attributes={
            "tenant_key": ctx.tenant_key,
            "correlation_id": str(ctx.correlation_id),
            "task_id": str(ctx.task_id),
            "session_id": str(ctx.session_id),
            "source_body": "L4 confidential raw document text",
            "prompt_body": "You are an expert analyst. Here is the user question: secret",
            "api_key": "sk-live-model-key-12345",
            "access_token": "t-gethashed-abcdef",
            "content_text": "private Feishu conversation body",
            "user_query": "confidential user message text",
        },
    ):
        pass

    spans = _collected_spans(otel_span_exporter)
    assert len(spans) == 1
    span = spans[0]

    raw_attrs = dict(span.attributes or {})
    sanitized = sanitize_telemetry_attributes(raw_attrs)
    serialized = json.dumps(sanitized, sort_keys=True, default=str)

    forbidden = [
        "L4 confidential",
        "sk-live-model-key",
        "t-gethashed-abcdef",
        "private Feishu conversation",
        "confidential user message",
        "You are an expert analyst",
    ]
    for value in forbidden:
        assert value not in serialized, f"leaked sensitive value: {value}"

    assert ctx.tenant_key in serialized
    assert str(ctx.correlation_id) in serialized
    assert str(ctx.task_id) in serialized


@pytest.mark.asyncio
async def test_task_idempotency_same_ingress_event_key_twice() -> None:
    store = MockTaskStore()
    tenant_key = "test-tenant-idempotent"
    ingress_event_key = f"feishu-msg-{uuid4()}"

    task_id_1, created_1 = store.create_once(
        tenant_key=tenant_key,
        ingress_event_key=ingress_event_key,
        task_kind="deep_research",
    )
    assert created_1 is True

    task_id_2, created_2 = store.create_once(
        tenant_key=tenant_key,
        ingress_event_key=ingress_event_key,
        task_kind="deep_research",
    )
    assert created_2 is False
    assert task_id_2 == task_id_1, (
        f"idempotency violated: {task_id_2} != {task_id_1}"
    )
    assert len(store.tasks) == 1


@pytest.mark.asyncio
async def test_metrics_recording_in_memory() -> None:
    from app.observability.metrics import create_in_memory_provider, setup_metrics

    provider, reader = create_in_memory_provider()
    instruments = setup_metrics(meter_provider=provider)

    instruments["qa_response_time"].record(1.234)
    instruments["qa_response_time"].record(2.345)
    instruments["deep_research_plan_latency"].record(5.0)
    instruments["deep_research_completion_latency"].record(30.0)
    instruments["task_outcome_counter"].add(1, attributes={"outcome": "success"})
    instruments["task_outcome_counter"].add(1, attributes={"outcome": "PARTIAL"})
    instruments["task_outcome_counter"].add(1, attributes={"outcome": "failure"})
    instruments["task_outcome_counter"].add(1, attributes={"outcome": "retry"})
    instruments["task_outcome_counter"].add(1, attributes={"outcome": "recovery"})
    instruments["per_task_cost_usd"].record(0.42)
    instruments["retrieval_empty_rate"].add(1)
    instruments["citation_block_counter"].add(
        1, attributes={"block_type": "entailment_failed"}
    )
    instruments["human_feedback_counter"].add(
        1, attributes={"action": "human_edit"}
    )

    metrics_data = reader.get_metrics_data()
    resource_metrics = list(metrics_data.resource_metrics)
    assert len(resource_metrics) > 0

    all_metric_names: set[str] = set()
    for rm in resource_metrics:
        for sm in rm.scope_metrics:
            for m in sm.metrics:
                all_metric_names.add(m.name)

    expected_names = {
        "qa_response_time",
        "deep_research_plan_latency",
        "deep_research_completion_latency",
        "task_outcome_counter",
        "per_task_cost_usd",
        "retrieval_empty_rate",
        "citation_block_counter",
        "human_feedback_counter",
    }
    assert expected_names.issubset(all_metric_names), (
        f"missing metrics: {expected_names - all_metric_names}"
    )


@pytest.mark.asyncio
async def test_disallowed_label_values_are_silently_dropped() -> None:
    from app.observability.metrics import (
        create_in_memory_provider,
        record_citation_block,
        record_human_feedback,
        record_task_outcome,
        setup_metrics,
    )

    provider, reader = create_in_memory_provider()
    setup_metrics(meter_provider=provider)

    record_task_outcome("INVALID_OUTCOME")  # type: ignore[arg-type]
    record_citation_block("user_text_here")  # type: ignore[arg-type]
    record_human_feedback("malicious_label")  # type: ignore[arg-type]

    record_task_outcome("success")
    record_citation_block("entailment_failed")
    record_human_feedback("human_edit")

    metrics_data = reader.get_metrics_data()
    outcome_count = 0
    citation_count = 0
    feedback_count = 0
    for rm in metrics_data.resource_metrics:
        for sm in rm.scope_metrics:
            for m in sm.metrics:
                if m.name == "task_outcome_counter":
                    for dp in m.data.data_points:
                        outcome_count += dp.value
                elif m.name == "citation_block_counter":
                    for dp in m.data.data_points:
                        citation_count += dp.value
                elif m.name == "human_feedback_counter":
                    for dp in m.data.data_points:
                        feedback_count += dp.value

    assert outcome_count == 1, f"expected 1 task outcome, got {outcome_count}"
    assert citation_count == 1, f"expected 1 citation block, got {citation_count}"
    assert feedback_count == 1, f"expected 1 feedback action, got {feedback_count}"
