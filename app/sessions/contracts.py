from typing import Any
from uuid import UUID

from pydantic import Field

from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr


class SessionKey(ContractModel):
    tenant_key: NonEmptyStr
    chat_id: NonEmptyStr
    thread_key: NonEmptyStr
    user_id: UUID
    agent_profile: NonEmptyStr


class SessionView(SessionKey):
    session_id: UUID
    working_context: dict[str, Any]
    row_version: int = Field(ge=1)
    stale_at: AwareUTCDateTime | None
    created_at: AwareUTCDateTime
    updated_at: AwareUTCDateTime


class SessionDecisionRecord(ContractModel):
    tenant_key: NonEmptyStr
    decision_id: UUID
    session_id: UUID
    decision_key: NonEmptyStr
    decision_value: dict[str, Any]
    recorded_at: AwareUTCDateTime
