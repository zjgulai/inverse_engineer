import json
from uuid import uuid4

from app.telemetry import (
    TRACEPARENT_HEADER,
    bounded_summary_hash,
    extract_trace_headers,
    inject_trace_headers,
    sanitize_telemetry_attributes,
)


def test_telemetry_redacts_restricted_values_and_hashes_unknown_attributes() -> None:
    task_id = uuid4()
    correlation_id = uuid4()
    attributes = {
        "task_id": task_id,
        "correlation_id": correlation_id,
        "stage_name": "normalize_evidence",
        "outcome": "success",
        "source_count": 3,
        "authorization": "Bearer live-access-token",
        "cookie": "session=live-cookie",
        "feishu_app_secret": "feishu-secret-value",
        "model_api_key": "model-key-value",
        "raw_body": "L4 confidential source body",
        "prompt": "raw prompt with customer information",
        "content_text": "private Feishu conversation",
        "unregistered_dimension": "sensitive free-form value",
    }

    sanitized = sanitize_telemetry_attributes(attributes)
    serialized = json.dumps(sanitized, sort_keys=True)

    assert sanitized["task_id"] == str(task_id)
    assert sanitized["correlation_id"] == str(correlation_id)
    assert sanitized["stage_name"] == "normalize_evidence"
    assert sanitized["source_count"] == 3
    assert sanitized["authorization"] == "[REDACTED]"
    assert sanitized["raw_body"] == "[REDACTED]"
    assert str(sanitized["unregistered_dimension"]).startswith("sha256:")
    for forbidden in (
        "live-access-token",
        "live-cookie",
        "feishu-secret-value",
        "model-key-value",
        "L4 confidential source body",
        "raw prompt with customer information",
        "private Feishu conversation",
        "sensitive free-form value",
    ):
        assert forbidden not in serialized


def test_bounded_summary_hash_is_stable_and_never_returns_raw_text() -> None:
    raw = "confidential prompt and evidence body"

    first = bounded_summary_hash(raw)
    second = bounded_summary_hash(raw)

    assert first == second
    assert len(first) == 64
    assert raw not in first


def test_trace_context_round_trip_propagates_w3c_trace_and_correlation_without_baggage() -> None:
    correlation_id = uuid4()
    inbound = {
        TRACEPARENT_HEADER: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
        "tracestate": "vendor=value",
        "baggage": "authorization=Bearer-secret",
        "x-gtm-correlation-id": str(correlation_id),
    }

    extracted = extract_trace_headers(inbound)
    outbound: dict[str, str] = {}
    inject_trace_headers(outbound, extracted)

    assert extracted.correlation_id == correlation_id
    assert outbound[TRACEPARENT_HEADER] == inbound[TRACEPARENT_HEADER]
    assert outbound["tracestate"] == "vendor=value"
    assert outbound["x-gtm-correlation-id"] == str(correlation_id)
    assert "baggage" not in outbound
    assert "Bearer-secret" not in json.dumps(outbound)
