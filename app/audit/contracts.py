from enum import StrEnum
from typing import Annotated, Protocol
from uuid import UUID

from pydantic import Field, StringConstraints

from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr, SHA256Hex

AuditAction = Annotated[
    str,
    StringConstraints(
        strip_whitespace=True,
        min_length=1,
        max_length=128,
        pattern=r"^[a-z][a-z0-9_.-]*$",
    ),
]
AuditObjectType = Annotated[
    str,
    StringConstraints(
        strip_whitespace=True,
        min_length=1,
        max_length=128,
        pattern=r"^[a-z][a-z0-9_.-]*$",
    ),
]
AuditObjectID = Annotated[
    str,
    StringConstraints(
        strip_whitespace=True,
        min_length=1,
        max_length=512,
        pattern=r"^[A-Za-z0-9][A-Za-z0-9_.:/-]*$",
    ),
]
AuditVersion = Annotated[
    str,
    StringConstraints(
        strip_whitespace=True,
        min_length=1,
        max_length=128,
        pattern=r"^[A-Za-z0-9][A-Za-z0-9_.@/-]*$",
    ),
]
SafeErrorCode = Annotated[
    str,
    StringConstraints(
        strip_whitespace=True,
        min_length=1,
        max_length=128,
        pattern=r"^[A-Z][A-Z0-9_]*$",
    ),
]


class AuditOutcome(StrEnum):
    ALLOW = "allow"
    DENY = "deny"
    SUCCESS = "success"
    FAILURE = "failure"


class AuditEventDraft(ContractModel):
    tenant_key: NonEmptyStr
    correlation_id: UUID | None = None
    actor_principal_id: UUID | None
    action: AuditAction
    object_type: AuditObjectType
    object_id: AuditObjectID
    task_id: UUID | None
    session_id: UUID | None
    model_run_id: UUID | None
    prompt_template_version: AuditVersion | None
    input_source_ids: tuple[UUID, ...]
    parameters_summary_hash: SHA256Hex | None
    result_hash: SHA256Hex | None
    occurred_at: AwareUTCDateTime
    outcome: AuditOutcome
    safe_error_code: SafeErrorCode | None


class AuditEvent(AuditEventDraft):
    correlation_id: UUID
    audit_event_id: UUID
    tenant_sequence: int = Field(ge=1)
    prior_event_hash: SHA256Hex | None
    event_hash: SHA256Hex


class AuditSink(Protocol):
    async def append(self, event: AuditEventDraft) -> AuditEvent: ...
