"""EvidenceUnit contract (spec §6.4)."""

from __future__ import annotations

import hashlib
from enum import StrEnum
from uuid import UUID

from pydantic import model_validator

from app.core.types import ContractModel, NonEmptyStr
from app.reverse_core.base import ReverseSourceSpan, TrustLevel


class EvidenceKind(StrEnum):
    STRUCTURE = "structure"
    BEHAVIOR = "behavior"
    CLAIM = "claim"
    CALCULATION = "calculation"
    TEST = "test"
    FAILURE = "failure"
    TRACE = "trace"


class EvidenceUnit(ContractModel):
    """Exact provenance unit; model summaries never replace SourceSpan (§6.4)."""

    tenant_key: NonEmptyStr
    case_id: UUID
    evidence_unit_id: UUID
    artifact_snapshot_id: UUID
    span: ReverseSourceSpan
    normalized_content: NonEmptyStr | None = None
    controlled_reference: NonEmptyStr | None = None
    evidence_kind: EvidenceKind
    epistemic_status: str
    trust_level: TrustLevel
    lineage: tuple[UUID, ...] = ()

    @model_validator(mode="after")
    def _validate_content_binding(self) -> EvidenceUnit:
        if self.normalized_content is None and self.controlled_reference is None:
            raise ValueError(
                "evidence unit requires normalized content or a controlled reference"
            )
        if self.epistemic_status not in ("observed", "inferred"):
            raise ValueError("epistemic_status must be observed or inferred")
        if self.normalized_content is not None:
            digest = hashlib.sha256(self.normalized_content.encode("utf-8")).hexdigest()
            if digest != self.span.content_sha256:
                raise ValueError("normalized content does not match the span content hash")
        return self
