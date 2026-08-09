"""OpenTelemetry metrics for the GTM Research Agent.

Labels use ONLY IDs/status buckets (never user text, source body, tokens,
prompts, or credentials). Call ``setup_metrics()`` once at application
bootstrap; pass an optional ``meter_provider`` during tests to capture metrics
in-memory.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, TypedDict

from opentelemetry import metrics
from opentelemetry.metrics import Counter, Histogram, Meter
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

if TYPE_CHECKING:
    pass

# ── Metric name constants ──────────────────────────────────────────────────
METRIC_QA_RESPONSE_TIME = "qa_response_time"
METRIC_DEEP_RESEARCH_PLAN_LATENCY = "deep_research_plan_latency"
METRIC_DEEP_RESEARCH_COMPLETION_LATENCY = "deep_research_completion_latency"
METRIC_TASK_OUTCOME_COUNTER = "task_outcome_counter"
METRIC_PER_TASK_COST_USD = "per_task_cost_usd"
METRIC_RETRIEVAL_EMPTY_RATE = "retrieval_empty_rate"
METRIC_CITATION_BLOCK_COUNTER = "citation_block_counter"
METRIC_HUMAN_FEEDBACK_COUNTER = "human_feedback_counter"

# ── Allowed label value sets (closed buckets - no free-form text) ─────────

type OutcomeLabel = str  # One of _ALLOWED_OUTCOMES
type BlockTypeLabel = str  # One of _ALLOWED_BLOCK_TYPES
type FeedbackActionLabel = str  # One of _ALLOWED_FEEDBACK_ACTIONS

_ALLOWED_OUTCOMES = frozenset(
    {"success", "PARTIAL", "failure", "retry", "recovery"}
)
_ALLOWED_BLOCK_TYPES = frozenset(
    {
        "entailment_failed",
        "acl_denied",
        "source_stale",
        "numeric_mismatch",
        "locator_broken",
        "revision_changed",
        "span_missing",
    }
)
_ALLOWED_FEEDBACK_ACTIONS = frozenset(
    {"human_edit", "human_reject", "adopt"}
)


class MetricInstruments(TypedDict):
    """Named handles returned by ``setup_metrics()``."""

    qa_response_time: Histogram
    deep_research_plan_latency: Histogram
    deep_research_completion_latency: Histogram
    task_outcome_counter: Counter
    per_task_cost_usd: Histogram
    retrieval_empty_rate: Counter
    citation_block_counter: Counter
    human_feedback_counter: Counter


_instruments: MetricInstruments | None = None


def _build_meter(meter_provider: MeterProvider | None = None) -> Meter:
    provider: MeterProvider = meter_provider or metrics.get_meter_provider()  # type: ignore[assignment]
    return provider.get_meter(
        "gtm-research-agent",
        version="0.1.0",
    )


def setup_metrics(
    meter_provider: MeterProvider | None = None,
) -> MetricInstruments:
    """Create (or return cached) OpenTelemetry metric instruments.

    During tests, pass an ``MeterProvider`` backed by
    ``InMemoryMetricReader`` so no real export occurs.
    """
    global _instruments
    if _instruments is not None and meter_provider is None:
        return _instruments

    meter = _build_meter(meter_provider)

    _instruments = MetricInstruments(
        qa_response_time=meter.create_histogram(
            name=METRIC_QA_RESPONSE_TIME,
            description="QA end-to-end response time in seconds",
            unit="s",
        ),
        deep_research_plan_latency=meter.create_histogram(
            name=METRIC_DEEP_RESEARCH_PLAN_LATENCY,
            description="Deep Research plan creation latency in seconds",
            unit="s",
        ),
        deep_research_completion_latency=meter.create_histogram(
            name=METRIC_DEEP_RESEARCH_COMPLETION_LATENCY,
            description="Deep Research completion/cancellation latency in seconds",
            unit="s",
        ),
        task_outcome_counter=meter.create_counter(
            name=METRIC_TASK_OUTCOME_COUNTER,
            description="Task outcomes: success, PARTIAL, failure, retry, recovery",
            unit="1",
        ),
        per_task_cost_usd=meter.create_histogram(
            name=METRIC_PER_TASK_COST_USD,
            description="Per-task model + search + connector cost in USD",
            unit="USD",
        ),
        retrieval_empty_rate=meter.create_counter(
            name=METRIC_RETRIEVAL_EMPTY_RATE,
            description="Counter incremented when retrieval returns zero results",
            unit="1",
        ),
        citation_block_counter=meter.create_counter(
            name=METRIC_CITATION_BLOCK_COUNTER,
            description="Citation-block events by block_type",
            unit="1",
        ),
        human_feedback_counter=meter.create_counter(
            name=METRIC_HUMAN_FEEDBACK_COUNTER,
            description="Human feedback actions: edit, reject, adopt",
            unit="1",
        ),
    )
    return _instruments


def _resolve_instruments() -> MetricInstruments:
    if _instruments is None:
        raise RuntimeError(
            "observability metrics not initialised - call setup_metrics() at bootstrap"
        )
    return _instruments


def record_qa_response_time(duration_seconds: float) -> None:
    """Record a QA response-time observation."""
    _resolve_instruments()["qa_response_time"].record(duration_seconds)


def record_deep_research_plan_latency(duration_seconds: float) -> None:
    """Record plan-creation latency."""
    _resolve_instruments()["deep_research_plan_latency"].record(duration_seconds)


def record_deep_research_completion_latency(duration_seconds: float) -> None:
    """Record completion/cancellation latency."""
    _resolve_instruments()["deep_research_completion_latency"].record(
        duration_seconds
    )


def record_task_outcome(outcome: OutcomeLabel) -> None:
    """Increment the task-outcome counter.

    *outcome* must be one of ``success``, ``PARTIAL``, ``failure``,
    ``retry``, or ``recovery``.
    """
    if outcome not in _ALLOWED_OUTCOMES:
        return
    _resolve_instruments()["task_outcome_counter"].add(
        1, attributes={"outcome": outcome}
    )


def record_per_task_cost(cost_usd: float) -> None:
    """Record per-task cost in USD."""
    _resolve_instruments()["per_task_cost_usd"].record(cost_usd)


def record_retrieval_empty() -> None:
    """Increment counter when retrieval returns zero results."""
    _resolve_instruments()["retrieval_empty_rate"].add(1)


def record_citation_block(block_type: BlockTypeLabel) -> None:
    """Increment the citation-block counter.

    *block_type* must be one of the allowed block-type buckets.
    """
    if block_type not in _ALLOWED_BLOCK_TYPES:
        return
    _resolve_instruments()["citation_block_counter"].add(
        1, attributes={"block_type": block_type}
    )


def record_human_feedback(action: FeedbackActionLabel) -> None:
    """Increment the human-feedback counter.

    *action* must be ``human_edit``, ``human_reject``, or ``adopt``.
    """
    if action not in _ALLOWED_FEEDBACK_ACTIONS:
        return
    _resolve_instruments()["human_feedback_counter"].add(
        1, attributes={"action": action}
    )


def create_in_memory_provider() -> tuple[MeterProvider, InMemoryMetricReader]:
    """Return a MeterProvider + InMemoryMetricReader suitable for tests."""
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    return provider, reader
