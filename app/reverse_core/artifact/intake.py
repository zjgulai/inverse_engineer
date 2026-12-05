"""Artifact intake: build immutable ArtifactSnapshots from raw content bytes."""

from __future__ import annotations

import hashlib
from datetime import datetime
from uuid import UUID, uuid4

from app.reverse_adapters.report.pbk_parser import (
    PARSER_NAME,
    PARSER_SCHEMA_VERSION,
    PARSER_VERSION,
)
from app.reverse_core.artifact.contracts import ArtifactSnapshot
from app.reverse_core.base import (
    RetentionClass,
    SensitivityLevel,
    SharingLevel,
    TrustLevel,
)


def build_artifact_snapshot(
    content: bytes,
    *,
    tenant_key: str,
    case_id: UUID,
    source_locator: str,
    native_revision: str,
    captured_at: str | datetime,
    object_storage_key: str,
    license_classification: str,
    artifact_format: str = "html",
    retention_class: RetentionClass = RetentionClass.TENANT_DEFAULT,
    sharing_level: SharingLevel = SharingLevel.PRIVATE,
    trust_level: TrustLevel = TrustLevel.UNTRUSTED,
    sensitivity_level: SensitivityLevel = SensitivityLevel.CONFIDENTIAL,
    untrusted_content: bool = True,
    permission_snapshot_id: UUID | None = None,
) -> ArtifactSnapshot:
    """Seal raw artifact bytes into an immutable snapshot identity.

    The content hash and parser identity are computed here so downstream
    evidence can only reference material that provably entered the case.
    """
    if not content:
        raise ValueError("artifact content is empty")
    if isinstance(captured_at, str):
        captured = datetime.fromisoformat(captured_at)
    else:
        captured = captured_at
    content_sha256 = hashlib.sha256(content).hexdigest()
    return ArtifactSnapshot(
        tenant_key=tenant_key,
        case_id=case_id,
        artifact_snapshot_id=uuid4(),
        content_sha256=content_sha256,
        artifact_format=artifact_format,
        size_bytes=len(content),
        native_revision=native_revision,
        captured_at=captured,
        source_locator=source_locator,
        permission_snapshot_id=permission_snapshot_id,
        license_classification=license_classification,
        retention_class=retention_class,
        sharing_level=sharing_level,
        trust_level=trust_level,
        sensitivity_level=sensitivity_level,
        untrusted_content=untrusted_content,
        object_storage_key=f"{object_storage_key}/{content_sha256[:16]}",
        parser_name=PARSER_NAME,
        parser_version=PARSER_VERSION,
        parser_schema_version=PARSER_SCHEMA_VERSION,
    )
