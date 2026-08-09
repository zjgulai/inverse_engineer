from enum import StrEnum
from typing import Protocol
from uuid import UUID

from pydantic import Field, model_validator

from app.core.types import (
    AwareUTCDateTime,
    ContractModel,
    NonEmptyStr,
    SHA256Hex,
)
from app.identity.contracts import AccessContext


class SourceTier(StrEnum):
    T0 = "T0"
    T1 = "T1"
    T2 = "T2"
    T3 = "T3"
    T4 = "T4"


class ConnectorKind(StrEnum):
    FEISHU_WIKI = "feishu_wiki"
    FEISHU_DOCX = "feishu_docx"
    FEISHU_BITABLE = "feishu_bitable"
    FEISHU_SHEETS = "feishu_sheets"
    WEB_PAGE = "web_page"
    OFFICIAL_FILING = "official_filing_sec"
    OFFICIAL_FILING_SEC = OFFICIAL_FILING
    NEWS = "news_gdelt"
    NEWS_GDELT = NEWS
    PUBLIC_SOCIAL = "public_social"


class ArtifactState(StrEnum):
    ACTIVE = "active"
    NOT_MODIFIED = "not_modified"
    DELETED = "deleted"
    FORBIDDEN = "forbidden"


class DiscoveredSource(ContractModel):
    tenant_key: NonEmptyStr
    external_id: NonEmptyStr
    connector_name: ConnectorKind
    source_locator: NonEmptyStr
    source_tier: SourceTier
    resource_external_id: NonEmptyStr
    root_external_id: NonEmptyStr | None


class SourceRef(ContractModel):
    tenant_key: NonEmptyStr
    external_id: NonEmptyStr
    source_id: UUID
    connector_name: ConnectorKind
    source_locator: NonEmptyStr
    source_tier: SourceTier
    resource_id: UUID | None
    root_source_id: UUID | None

    @model_validator(mode="after")
    def require_bound_feishu_resource(self) -> "SourceRef":
        if self.connector_name in {
            ConnectorKind.FEISHU_WIKI,
            ConnectorKind.FEISHU_DOCX,
            ConnectorKind.FEISHU_BITABLE,
            ConnectorKind.FEISHU_SHEETS,
        } and self.resource_id is None:
            raise ValueError("Feishu source resource_id must be resolved before use")
        return self


def require_resolved_source(value: object) -> SourceRef:
    if not isinstance(value, SourceRef):
        raise TypeError("connector fetch requires a resolved SourceRef")
    return value


class DiscoveryRequest(ContractModel):
    access: AccessContext
    query: NonEmptyStr
    connector_names: tuple[ConnectorKind, ...]
    approved_root_external_ids: tuple[NonEmptyStr, ...] = ()
    limit: int = Field(ge=1, le=100)


class RevisionCursor(ContractModel):
    native_revision: NonEmptyStr | None
    modified_at: AwareUTCDateTime | None
    content_sha256: SHA256Hex | None


class RawArtifact(ContractModel):
    source: SourceRef
    state: ArtifactState
    revision: RevisionCursor
    media_type: NonEmptyStr
    body: bytes | None
    captured_at: AwareUTCDateTime
    event_time: AwareUTCDateTime | None
    source_hash: SHA256Hex | None

    @model_validator(mode="after")
    def validate_body_for_state(self) -> "RawArtifact":
        if self.state is ArtifactState.ACTIVE and self.body is None:
            raise ValueError("active artifact body is required")
        if self.state is ArtifactState.ACTIVE and self.source_hash is None:
            raise ValueError("active artifact source_hash is required")
        if self.state is not ArtifactState.ACTIVE and self.body is not None:
            raise ValueError(
                f"body must be absent when artifact state is {self.state.value}"
            )
        if self.state is ArtifactState.NOT_MODIFIED and not any(
            (
                self.revision.native_revision,
                self.revision.modified_at,
                self.revision.content_sha256,
            )
        ):
            raise ValueError("not_modified artifact requires a revision cursor")
        return self


class SourceIdentityResolver(Protocol):
    async def resolve(
        self,
        source: DiscoveredSource,
        access: AccessContext,
    ) -> SourceRef: ...


class SourceIdentityVerifier(Protocol):
    async def verify(self, source: SourceRef, access: AccessContext) -> None: ...


class SourceConnector(Protocol):
    async def discover(self, request: DiscoveryRequest) -> list[DiscoveredSource]: ...

    async def fetch(self, source: SourceRef, access: AccessContext) -> RawArtifact: ...

    async def refresh(self, source: SourceRef, access: AccessContext) -> RawArtifact: ...
