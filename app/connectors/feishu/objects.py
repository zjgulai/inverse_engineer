from typing import Protocol

from app.core.types import (
    AwareUTCDateTime,
    ContractModel,
    NonEmptyStr,
    SHA256Hex,
)
from app.identity.contracts import AccessContext


class FeishuObjectSnapshot(ContractModel):
    body: bytes
    media_type: NonEmptyStr
    native_revision: NonEmptyStr
    modified_at: AwareUTCDateTime | None
    captured_at: AwareUTCDateTime
    event_time: AwareUTCDateTime | None
    source_hash: SHA256Hex


class FeishuObjectReader(Protocol):
    async def read_object(
        self,
        external_id: str,
        access: AccessContext,
    ) -> FeishuObjectSnapshot: ...
