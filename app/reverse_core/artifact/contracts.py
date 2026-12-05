"""ArtifactSnapshot contract (spec §6.3)."""

from __future__ import annotations

from datetime import datetime
from uuid import UUID

from pydantic import Field

from app.core.types import ContractModel, NonEmptyStr, SHA256Hex
from app.reverse_core.base import (
    ParserIdentity,
    RetentionClass,
    SensitivityLevel,
    SharingLevel,
    TrustLevel,
)


class ArtifactSnapshot(ContractModel):
    """Immutable artifact capture; same content at a different native revision
    keeps an independent lineage and never merges audit identity (spec §6.3)."""

    tenant_key: NonEmptyStr
    case_id: UUID
    artifact_snapshot_id: UUID
    content_sha256: SHA256Hex
    artifact_format: NonEmptyStr
    size_bytes: int = Field(gt=0)
    native_revision: NonEmptyStr
    captured_at: datetime
    source_locator: NonEmptyStr
    permission_snapshot_id: UUID | None = None
    license_classification: NonEmptyStr
    retention_class: RetentionClass
    sharing_level: SharingLevel
    trust_level: TrustLevel
    sensitivity_level: SensitivityLevel
    untrusted_content: bool
    object_storage_key: NonEmptyStr
    parser_name: NonEmptyStr
    parser_version: NonEmptyStr
    parser_schema_version: NonEmptyStr

    @property
    def parser_identity(self) -> ParserIdentity:
        return ParserIdentity(
            parser_name=self.parser_name,
            parser_version=self.parser_version,
            parser_schema_version=self.parser_schema_version,
        )
