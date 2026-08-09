from enum import StrEnum
from uuid import UUID

from pydantic import Field

from app.core.types import ContractModel, NonEmptyStr


class PrincipalKind(StrEnum):
    USER = "user"
    GROUP = "group"
    CHAT = "chat"
    SERVICE = "service"


class AccessContext(ContractModel):
    tenant_key: NonEmptyStr
    tenant_id: UUID
    user_id: UUID
    chat_principal_id: UUID | None
    credential_id: UUID | None
    acl_epoch: int = Field(ge=0)


class Principal(ContractModel):
    principal_id: UUID
    tenant_key: NonEmptyStr
    kind: PrincipalKind
    active: bool
