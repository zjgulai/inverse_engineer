from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, MutableMapping
from dataclasses import dataclass
from uuid import UUID, uuid4

from opentelemetry.context import Context
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

TRACEPARENT_HEADER = "traceparent"
TRACESTATE_HEADER = "tracestate"
CORRELATION_HEADER = "x-gtm-correlation-id"

type TelemetryValue = str | bool | int | float

_SENSITIVE_KEY_FRAGMENTS = {
    "access_key",
    "api_key",
    "authorization",
    "body",
    "content",
    "cookie",
    "password",
    "prompt",
    "secret",
    "text",
    "token",
}
_SAFE_IDENTIFIER_KEYS = {
    "audit_event_id",
    "correlation_id",
    "event_kind",
    "model_run_id",
    "object_type",
    "outbox_event_id",
    "outcome",
    "report_id",
    "safe_error_code",
    "session_id",
    "stage_name",
    "task_id",
    "task_kind",
    "tenant_key",
}
_SAFE_NUMERIC_KEYS = {
    "attempt",
    "duration_ms",
    "evidence_count",
    "publish_attempts",
    "source_count",
    "stage_revision",
}
_SAFE_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:@/-]{0,127}$")
_TRACE_PROPAGATOR = TraceContextTextMapPropagator()


@dataclass(frozen=True)
class TraceHeaders:
    correlation_id: UUID
    context: Context


def bounded_summary_hash(value: object) -> str:
    if isinstance(value, str):
        canonical = value
    else:
        canonical = json.dumps(
            value,
            default=str,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )
    return hashlib.sha256(canonical.encode()).hexdigest()


def _is_sensitive_key(key: str) -> bool:
    normalized = key.casefold().replace("-", "_")
    return any(fragment in normalized for fragment in _SENSITIVE_KEY_FRAGMENTS)


def sanitize_telemetry_attributes(
    attributes: Mapping[str, object],
) -> dict[str, TelemetryValue]:
    sanitized: dict[str, TelemetryValue] = {}
    for key, value in attributes.items():
        if _is_sensitive_key(key):
            sanitized[key] = "[REDACTED]"
            continue
        if key in _SAFE_NUMERIC_KEYS and isinstance(value, (bool, int, float)):
            sanitized[key] = value
            continue
        if key in _SAFE_IDENTIFIER_KEYS:
            rendered = str(value)
            if _SAFE_IDENTIFIER_PATTERN.fullmatch(rendered):
                sanitized[key] = rendered
                continue
        sanitized[key] = f"sha256:{bounded_summary_hash(value)}"
    return sanitized


def extract_trace_headers(carrier: Mapping[str, str]) -> TraceHeaders:
    normalized = {str(key).lower(): str(value) for key, value in carrier.items()}
    raw_correlation_id = normalized.get(CORRELATION_HEADER)
    if raw_correlation_id is None:
        correlation_id = uuid4()
    else:
        try:
            correlation_id = UUID(raw_correlation_id)
        except ValueError as exc:
            raise ValueError("invalid correlation header") from exc
    return TraceHeaders(
        correlation_id=correlation_id,
        context=_TRACE_PROPAGATOR.extract(normalized),
    )


def inject_trace_headers(
    carrier: MutableMapping[str, str],
    trace_headers: TraceHeaders,
) -> None:
    _TRACE_PROPAGATOR.inject(carrier, context=trace_headers.context)
    carrier[CORRELATION_HEADER] = str(trace_headers.correlation_id)
