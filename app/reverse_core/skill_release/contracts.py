"""SkillRelease contract (spec §13.2): manifest binds exact revisions."""

from __future__ import annotations

from datetime import datetime
from uuid import UUID

from pydantic import Field

from app.core.types import ContractModel, NonEmptyStr, SHA256Hex


class SkillRelease(ContractModel):
    tenant_key: NonEmptyStr
    case_id: UUID
    release_id: UUID
    skill_name: NonEmptyStr
    version: NonEmptyStr
    contract_revision: int = Field(ge=1)
    artifact_snapshot_ids: tuple[UUID, ...] = Field(min_length=1)
    methodology_revision: int = Field(ge=1)
    workflow_revision: int = Field(ge=1)
    evaluation_run_ids: tuple[UUID, ...] = Field(min_length=1)
    compiler_revision: NonEmptyStr
    package_sha256: SHA256Hex
    created_at: datetime | None = None
