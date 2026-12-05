import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest
from pydantic import TypeAdapter, ValidationError

from app.audit.contracts import AuditEventDraft, AuditOutcome
from app.channel.contracts import (
    InboundCardAction,
    InboundDocumentComment,
    InboundEvent,
    InboundMessage,
)
from app.connectors.contracts import RawArtifact, RevisionCursor, SourceRef, SourceTier
from app.core.errors import (
    AccessDenied,
    BudgetExceeded,
    DomainError,
    DuplicateEvent,
    InvalidTransition,
    ResourceNotFound,
    SourceUnavailable,
    StaleArtifact,
    ValidationBlocked,
)
from app.evidence.contracts import (
    ClaimEvidenceRecord,
    ClaimRecord,
    ClaimType,
    ConfidenceLevel,
    EvidenceRelation,
    MetricDefinition,
    Observation,
    ValidationState,
)
from app.identity.contracts import AccessContext
from app.models.contracts import ModelBudget, ModelRequest, ModelRunRecord
from app.sessions.contracts import SessionKey
from app.tasks.contracts import (
    ResearchTaskView,
    TaskStage,
    TaskStageView,
    TaskState,
)

TENANT_ID = UUID("00000000-0000-4000-8000-000000000001")
USER_ID = UUID("00000000-0000-4000-8000-000000000002")
TASK_ID = UUID("00000000-0000-4000-8000-000000000003")
SOURCE_ID = UUID("00000000-0000-4000-8000-000000000004")
REVISION_ID = UUID("00000000-0000-4000-8000-000000000005")
MODEL_RUN_ID = UUID("00000000-0000-4000-8000-000000000006")
RESOURCE_ID = UUID("00000000-0000-4000-8000-000000000007")
UTC_TEXT = "2026-07-29T12:00:00Z"
SHA256_A = "a" * 64
SHA256_B = "b" * 64
FIXTURE_PATH = Path(__file__).parent / "fixtures" / "shared_contracts.json"


def _message_payload(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "event_kind": "message",
        "tenant_key": "tenant-a",
        "ingress_event_key": "event-message-001",
        "actor_open_id": "ou_actor",
        "event_at": UTC_TEXT,
        "message_id": "om_shared",
        "chat_id": "oc_chat",
        "thread_key": "om_root",
        "content_text": "分析新品上市机会",
    }
    payload.update(overrides)
    return payload


def _source_ref(**overrides: Any) -> SourceRef:
    payload: dict[str, Any] = {
        "tenant_key": "tenant-a",
        "external_id": "doc_123",
        "source_id": SOURCE_ID,
        "connector_name": "feishu_docx",
        "source_locator": "docx://doc_123/block_7",
        "source_tier": SourceTier.T1,
        "resource_id": RESOURCE_ID,
        "root_source_id": None,
    }
    payload.update(overrides)
    return SourceRef.model_validate(payload)


def _claim(**overrides: Any) -> ClaimRecord:
    payload: dict[str, Any] = {
        "claim_id": UUID("00000000-0000-4000-8000-000000000010"),
        "task_id": TASK_ID,
        "claim_type": "fact",
        "statement": "目标市场在样本期内增长。",
        "subject_entity_ids": [UUID("00000000-0000-4000-8000-000000000011")],
        "metric_definition_id": None,
        "event_time_start": "2026-01-01T00:00:00Z",
        "event_time_end": "2026-06-30T23:59:59Z",
        "valid_until": "2026-09-30T00:00:00Z",
        "confidence_level": "high",
        "validation_state": "supported",
        "created_by_worker": "market_sizing",
        "model_run_id": MODEL_RUN_ID,
    }
    payload.update(overrides)
    return ClaimRecord.model_validate(payload)


def test_stable_json_fixture_deserializes_canonical_contracts() -> None:
    fixture = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))

    event = TypeAdapter(InboundEvent).validate_python(fixture["inbound_event"])
    claim = ClaimRecord.model_validate(fixture["claim"])
    task = ResearchTaskView.model_validate(fixture["research_task"])

    assert event.ingress_event_key == "event-message-001"
    assert claim.validation_state is ValidationState.SUPPORTED
    assert task.state is TaskState.RECEIVED


def test_session_and_access_context_are_tenant_scoped_and_frozen() -> None:
    session = SessionKey(
        tenant_key="tenant-a",
        chat_id="oc_chat",
        thread_key="om_root",
        user_id=USER_ID,
        agent_profile="gtm-default",
    )
    access = AccessContext(
        tenant_key="tenant-a",
        tenant_id=TENANT_ID,
        user_id=USER_ID,
        chat_principal_id=None,
        credential_id=None,
        acl_epoch=7,
    )

    assert session.model_dump(mode="json")["tenant_key"] == "tenant-a"
    assert access.acl_epoch == 7
    with pytest.raises(ValidationError, match="frozen"):
        session.chat_id = "oc_other"  # type: ignore[misc]
    with pytest.raises(ValidationError, match="Extra inputs"):
        AccessContext.model_validate({**access.model_dump(), "access_token": "secret"})


def test_inbound_event_discriminator_parses_all_supported_event_kinds() -> None:
    adapter = TypeAdapter(InboundEvent)
    message = adapter.validate_python(_message_payload())
    card = adapter.validate_python(
        {
            "event_kind": "card_action",
            "tenant_key": "tenant-a",
            "ingress_event_key": "event-card-001",
            "actor_open_id": "ou_actor",
            "event_at": UTC_TEXT,
            "message_id": "om_shared",
            "chat_id": "oc_chat",
            "action_name": "approve_research",
            "action_value": {"task_id": str(TASK_ID)},
        }
    )
    comment = adapter.validate_python(
        {
            "event_kind": "document_comment",
            "tenant_key": "tenant-a",
            "ingress_event_key": "event-comment-001",
            "actor_open_id": "ou_actor",
            "event_at": UTC_TEXT,
            "message_id": None,
            "document_id": "doc_123",
            "comment_id": "comment_123",
            "parent_comment_id": None,
            "content_text": "请补充该结论的数据口径",
        }
    )

    assert isinstance(message, InboundMessage)
    assert isinstance(card, InboundCardAction)
    assert isinstance(comment, InboundDocumentComment)
    assert {message.ingress_event_key, card.ingress_event_key, comment.ingress_event_key} == {
        "event-message-001",
        "event-card-001",
        "event-comment-001",
    }


def test_inbound_event_rejects_unknown_variant_and_missing_tenant() -> None:
    adapter = TypeAdapter(InboundEvent)

    with pytest.raises(ValidationError, match="union_tag_invalid"):
        adapter.validate_python(_message_payload(event_kind="reaction"))
    with pytest.raises(ValidationError, match="tenant_key"):
        adapter.validate_python(
            {
                key: value
                for key, value in _message_payload().items()
                if key != "tenant_key"
            }
        )


@pytest.mark.parametrize(
    "event_at",
    ["2026-07-29T12:00:00", "2026-07-29T20:00:00+08:00"],
)
def test_contracts_reject_naive_or_non_utc_datetimes(event_at: str) -> None:
    with pytest.raises(ValidationError, match="UTC"):
        InboundMessage.model_validate(_message_payload(event_at=event_at))


def test_source_and_raw_artifact_contract_is_state_safe() -> None:
    source = _source_ref()
    active = RawArtifact(
        source=source,
        state="active",
        revision=RevisionCursor(
            native_revision="42",
            modified_at=datetime(2026, 7, 29, 12, tzinfo=UTC),
            content_sha256=SHA256_A,
        ),
        media_type="text/plain",
        body=b"approved source content",
        captured_at=datetime(2026, 7, 29, 12, tzinfo=UTC),
        event_time=None,
        source_hash=SHA256_A,
    )

    assert active.body == b"approved source content"
    assert RawArtifact(
        source=source,
        state="forbidden",
        revision=RevisionCursor(
            native_revision=None,
            modified_at=None,
            content_sha256=None,
        ),
        media_type="application/octet-stream",
        body=None,
        captured_at=datetime(2026, 7, 29, 12, tzinfo=UTC),
        event_time=None,
        source_hash=None,
    ).body is None

    with pytest.raises(ValidationError, match="body must be absent"):
        RawArtifact.model_validate({**active.model_dump(), "state": "deleted"})
    with pytest.raises(ValidationError, match="source_locator"):
        _source_ref(source_locator="   ")


def test_claim_wire_values_and_validation_combinations_are_stable() -> None:
    claim = _claim()
    round_tripped = ClaimRecord.model_validate_json(claim.model_dump_json())

    assert round_tripped == claim
    assert [member.value for member in ClaimType] == [
        "fact",
        "calculation",
        "inference",
        "forecast",
        "recommendation",
    ]
    assert [member.value for member in ConfidenceLevel] == [
        "high",
        "medium",
        "low",
        "insufficient",
    ]
    assert [member.value for member in ValidationState] == [
        "draft",
        "supported",
        "contested",
        "rejected",
        "stale",
    ]
    with pytest.raises(ValidationError, match="supported claim"):
        _claim(confidence_level="insufficient")
    with pytest.raises(ValidationError, match="calculation claim"):
        _claim(claim_type="calculation", metric_definition_id=None)
    with pytest.raises(ValidationError):
        _claim(claim_type="opinion")


def test_evidence_metric_and_observation_contracts_round_trip() -> None:
    metric = MetricDefinition(
        metric_definition_id=UUID("00000000-0000-4000-8000-000000000020"),
        tenant_key="tenant-a",
        name="qualified_pipeline",
        unit="USD",
        grain="market_week",
        window="rolling_28d",
        formula="sum(opportunity_value where qualification_state = 'qualified')",
        created_at=datetime(2026, 7, 29, 12, tzinfo=UTC),
    )
    observation = Observation(
        observation_id=UUID("00000000-0000-4000-8000-000000000021"),
        tenant_key="tenant-a",
        task_id=TASK_ID,
        source_id=SOURCE_ID,
        chunk_id=UUID("00000000-0000-4000-8000-000000000023"),
        source_revision_id=REVISION_ID,
        source_locator="docx://doc_123/block_7",
        statement="样本中企业客户询盘增加。",
        event_time=None,
        captured_at=datetime(2026, 7, 29, 12, tzinfo=UTC),
    )
    edge = ClaimEvidenceRecord(
        claim_evidence_id=UUID("00000000-0000-4000-8000-000000000022"),
        tenant_key="tenant-a",
        claim_id=_claim().claim_id,
        chunk_id=UUID("00000000-0000-4000-8000-000000000023"),
        relation=EvidenceRelation.SUPPORTS,
        root_source_id=SOURCE_ID,
        entailment_verified=True,
        evidence_valid=True,
        numeric_reproduced=None,
    )

    assert metric.model_validate_json(metric.model_dump_json()) == metric
    assert observation.model_validate_json(observation.model_dump_json()) == observation
    assert edge.relation is EvidenceRelation.SUPPORTS


def test_task_state_and_stage_wire_values_are_stable() -> None:
    assert [state.value for state in TaskState] == [
        "RECEIVED",
        "AWAITING_APPROVAL",
        "QUEUED",
        "RUNNING",
        "VERIFYING",
        "COMPLETED",
        "CANCELLED",
        "PARTIAL",
        "FAILED_RETRYABLE",
        "FAILED_FINAL",
        "STALE",
    ]
    assert TaskStage.ROUTE_REQUEST.value == "route_request"
    task = ResearchTaskView(
        task_id=TASK_ID,
        tenant_key="tenant-a",
        session_id=UUID("00000000-0000-4000-8000-000000000030"),
        ingress_event_key="event-message-001",
        task_kind="knowledge_qa",
        state=TaskState.RECEIVED,
        row_version=1,
        retry_count=0,
        max_retries=3,
        next_retry_at=None,
        deadline_at=None,
        cancel_requested_at=None,
        created_at=datetime(2026, 7, 29, 12, tzinfo=UTC),
        updated_at=datetime(2026, 7, 29, 12, tzinfo=UTC),
    )
    stage = TaskStageView(
        task_id=TASK_ID,
        stage_name=TaskStage.ROUTE_REQUEST,
        stage_revision=1,
        attempt=1,
        state="running",
        retryable=False,
        cancel_requested_at=None,
        started_at=datetime(2026, 7, 29, 12, tzinfo=UTC),
        finished_at=None,
    )

    assert task.model_dump(mode="json")["state"] == "RECEIVED"
    assert stage.model_dump(mode="json")["stage_name"] == "route_request"
    with pytest.raises(ValidationError):
        ResearchTaskView.model_validate({**task.model_dump(), "state": "UNKNOWN"})


def test_model_request_masks_prompt_and_rejects_negative_budgets_or_keys() -> None:
    budget = ModelBudget(
        max_input_tokens=12_000,
        max_output_tokens=2_000,
        max_cost_usd=Decimal("2.50"),
        max_wall_seconds=90,
    )
    request = ModelRequest(
        request_id=UUID("00000000-0000-4000-8000-000000000040"),
        tenant_key="tenant-a",
        task_id=TASK_ID,
        model_name="enterprise-approved-model",
        prompt_template_version="gtm-route@1",
        prompt="confidential L4 prompt body",
        input_source_ids=(SOURCE_ID,),
        credential_id=None,
        budget=budget,
    )

    serialized = request.model_dump_json()
    assert "confidential L4 prompt body" not in serialized
    assert "**********" in serialized
    with pytest.raises(ValidationError):
        ModelBudget(
            max_input_tokens=-1,
            max_output_tokens=2_000,
            max_cost_usd=Decimal("2.50"),
            max_wall_seconds=90,
        )
    with pytest.raises(ValidationError, match="api_key"):
        ModelRequest.model_validate({**request.model_dump(), "api_key": "must-not-flow"})


def test_model_run_and_audit_contracts_store_hashes_not_raw_restricted_body() -> None:
    run = ModelRunRecord(
        model_run_id=MODEL_RUN_ID,
        request_id=UUID("00000000-0000-4000-8000-000000000040"),
        tenant_key="tenant-a",
        task_id=TASK_ID,
        provider="approved-gateway",
        model_name="enterprise-approved-model",
        model_revision="enterprise-approved-model@2026-07-30",
        status="succeeded",
        prompt_template_version="gtm-route@1",
        input_source_ids=(SOURCE_ID,),
        input_hash=SHA256_A,
        output_hash=SHA256_B,
        input_tokens=100,
        output_tokens=50,
        cost_usd=Decimal("0.10"),
        latency_ms=1_000,
        structured_output_valid=True,
        safe_error_code=None,
        started_at=datetime(2026, 7, 29, 12, tzinfo=UTC),
        finished_at=datetime(2026, 7, 29, 12, 0, 1, tzinfo=UTC),
    )
    draft = AuditEventDraft(
        tenant_key="tenant-a",
        actor_principal_id=USER_ID,
        action="report.access",
        object_type="report",
        object_id="00000000-0000-4000-8000-000000000050",
        task_id=TASK_ID,
        session_id=None,
        model_run_id=MODEL_RUN_ID,
        prompt_template_version="report-access@1",
        input_source_ids=(SOURCE_ID,),
        parameters_summary_hash=SHA256_A,
        result_hash=SHA256_B,
        occurred_at=datetime(2026, 7, 29, 12, tzinfo=UTC),
        outcome=AuditOutcome.ALLOW,
        safe_error_code=None,
    )

    assert run.output_hash == SHA256_B
    assert draft.outcome is AuditOutcome.ALLOW
    with pytest.raises(ValidationError, match="raw_body"):
        AuditEventDraft.model_validate({**draft.model_dump(), "raw_body": "restricted"})


@pytest.mark.parametrize(
    ("error_type", "code"),
    [
        (AccessDenied, "ACCESS_DENIED"),
        (ResourceNotFound, "RESOURCE_NOT_FOUND"),
        (DuplicateEvent, "DUPLICATE_EVENT"),
        (InvalidTransition, "INVALID_TRANSITION"),
        (BudgetExceeded, "BUDGET_EXCEEDED"),
        (SourceUnavailable, "SOURCE_UNAVAILABLE"),
        (ValidationBlocked, "VALIDATION_BLOCKED"),
        (StaleArtifact, "STALE_ARTIFACT"),
    ],
)
def test_domain_errors_have_stable_safe_public_payloads(
    error_type: type[DomainError], code: str
) -> None:
    audit_context_id = UUID("00000000-0000-4000-8000-000000000099")
    error = error_type(audit_context_id=audit_context_id)

    assert error.code == code
    assert error.audit_context_id == audit_context_id
    assert error.to_public() == {"code": code, "message": error.public_message}
    assert str(audit_context_id) not in repr(error)
