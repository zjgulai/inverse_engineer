"""Pure staleness decision coverage: cause, scope, payload and request contracts."""

from __future__ import annotations

from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError

from app.validation.staleness import (
    STALENESS_SCOPE,
    StalenessCause,
    StalenessRejected,
    StalenessRequest,
    StalenessScope,
    staleness_cause_for_reason,
    staleness_request_from_event,
    staleness_scope_for_cause,
    verify_staleness_payload,
)

_DENY_CAUSES = {
    StalenessCause.SOURCE_DELETED,
    StalenessCause.SOURCE_FORBIDDEN,
    StalenessCause.ACL_CHANGED,
}
_CONTENT_CAUSES = {
    StalenessCause.CONTENT_CHANGED,
    StalenessCause.REVISION_ONLY,
    StalenessCause.LOCATOR_CHANGED,
}


def test_every_cause_maps_to_exactly_one_scope() -> None:
    assert set(STALENESS_SCOPE) == set(StalenessCause)
    for cause in StalenessCause:
        assert staleness_scope_for_cause(cause) is STALENESS_SCOPE[cause]


def test_revocation_causes_kill_all_source_evidence() -> None:
    for cause in _DENY_CAUSES:
        assert staleness_scope_for_cause(cause) is StalenessScope.ENTIRE_SOURCE


def test_content_causes_keep_content_readable_but_stale() -> None:
    for cause in _CONTENT_CAUSES:
        assert staleness_scope_for_cause(cause) is StalenessScope.PUBLISHED_LINEAGE


@pytest.mark.parametrize(
    ("reason", "expected"),
    [
        ("content_changed", StalenessCause.CONTENT_CHANGED),
        ("revision_only", StalenessCause.REVISION_ONLY),
        ("locator_changed", StalenessCause.LOCATOR_CHANGED),
        ("deleted", StalenessCause.SOURCE_DELETED),
        ("forbidden", StalenessCause.SOURCE_FORBIDDEN),
        ("acl_changed", StalenessCause.ACL_CHANGED),
    ],
)
def test_producer_reason_maps_to_cause(reason: str, expected: StalenessCause) -> None:
    assert staleness_cause_for_reason(reason) is expected


def test_unknown_producer_reason_fails_closed() -> None:
    with pytest.raises(ValueError, match="unsupported staleness reason"):
        staleness_cause_for_reason("not_modified")
    with pytest.raises(ValueError, match="unsupported staleness reason"):
        staleness_cause_for_reason("")


def test_cause_string_values_are_frozen() -> None:
    assert StalenessCause("content_changed") is StalenessCause.CONTENT_CHANGED
    assert StalenessCause("acl_changed") is StalenessCause.ACL_CHANGED
    with pytest.raises(ValueError):
        StalenessCause("source_modified")


def _request(**overrides: object) -> StalenessRequest:
    values: dict[str, object] = {
        "tenant_key": "tenant-a",
        "source_id": uuid4(),
        "cause": StalenessCause.CONTENT_CHANGED,
        "outbox_event_id": uuid4(),
        "correlation_id": uuid4(),
        "idempotency_key": "staleness:event-1",
    }
    values.update(overrides)
    return StalenessRequest.model_validate(values)


def test_verify_accepts_matching_payload() -> None:
    request = _request(cause=StalenessCause.SOURCE_DELETED)
    payload = {"source_id": str(request.source_id), "reason": "deleted"}
    verify_staleness_payload(payload, request)


def test_verify_rejects_source_id_mismatch() -> None:
    request = _request()
    payload = {"source_id": str(uuid4()), "reason": "content_changed"}
    with pytest.raises(StalenessRejected):
        verify_staleness_payload(payload, request)


def test_verify_rejects_cause_reason_mismatch() -> None:
    request = _request(cause=StalenessCause.CONTENT_CHANGED)
    payload = {"source_id": str(request.source_id), "reason": "deleted"}
    with pytest.raises(StalenessRejected):
        verify_staleness_payload(payload, request)


def test_verify_rejects_non_string_coordinates() -> None:
    request = _request()
    with pytest.raises(StalenessRejected):
        verify_staleness_payload(
            {"source_id": request.source_id, "reason": "content_changed"}, request
        )
    with pytest.raises(StalenessRejected):
        verify_staleness_payload(
            {"source_id": str(request.source_id), "reason": 7}, request
        )
    with pytest.raises(StalenessRejected):
        verify_staleness_payload({}, request)


def test_request_from_event_builds_a_deterministic_idempotency_key() -> None:
    outbox_event_id = uuid4()
    correlation_id = uuid4()
    source_id = uuid4()
    payload = {"source_id": str(source_id), "reason": "content_changed"}
    first = staleness_request_from_event(
        tenant_key="tenant-a",
        outbox_event_id=outbox_event_id,
        correlation_id=correlation_id,
        payload=payload,
    )
    second = staleness_request_from_event(
        tenant_key="tenant-a",
        outbox_event_id=outbox_event_id,
        correlation_id=correlation_id,
        payload=payload,
    )
    assert first == second
    assert first.idempotency_key == f"gtm.invalidate_knowledge:{outbox_event_id}"
    assert first.source_id == source_id
    assert first.cause is StalenessCause.CONTENT_CHANGED
    assert isinstance(first.correlation_id, UUID)


def test_request_from_event_rejects_malformed_payload() -> None:
    outbox_event_id = uuid4()
    correlation_id = uuid4()
    with pytest.raises(ValueError, match="source_id is required"):
        staleness_request_from_event(
            tenant_key="tenant-a",
            outbox_event_id=outbox_event_id,
            correlation_id=correlation_id,
            payload={"reason": "content_changed"},
        )
    with pytest.raises(ValueError, match="source_id must be a UUID"):
        staleness_request_from_event(
            tenant_key="tenant-a",
            outbox_event_id=outbox_event_id,
            correlation_id=correlation_id,
            payload={"source_id": "not-a-uuid", "reason": "content_changed"},
        )
    with pytest.raises(ValueError, match="reason is required"):
        staleness_request_from_event(
            tenant_key="tenant-a",
            outbox_event_id=outbox_event_id,
            correlation_id=correlation_id,
            payload={"source_id": str(uuid4())},
        )
    with pytest.raises(ValueError, match="unsupported staleness reason"):
        staleness_request_from_event(
            tenant_key="tenant-a",
            outbox_event_id=outbox_event_id,
            correlation_id=correlation_id,
            payload={"source_id": str(uuid4()), "reason": "mystery"},
        )


def test_request_contract_rejects_blank_identifiers() -> None:
    with pytest.raises(ValidationError):
        _request(tenant_key="   ")
    with pytest.raises(ValidationError):
        _request(idempotency_key="")
    with pytest.raises(ValidationError):
        _request(cause="source_modified")
