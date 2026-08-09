from __future__ import annotations

import hashlib
from uuid import UUID

from app.connectors.contracts import ArtifactState, RawArtifact
from app.normalization.bitable import normalize_bitable_artifact
from app.normalization.contracts import NormalizedChunk
from app.normalization.docx import normalize_docx_artifact
from app.normalization.sheets import normalize_sheets_artifact

_DOCX_MEDIA_TYPE = "application/vnd.feishu.docx+json"
_BITABLE_MEDIA_TYPE = "application/vnd.feishu.bitable+json"
_SHEETS_MEDIA_TYPE = "application/vnd.feishu.sheets+json"


def normalize_artifact(
    artifact: RawArtifact,
    source_revision_id: UUID,
) -> tuple[NormalizedChunk, ...]:
    if artifact.state is not ArtifactState.ACTIVE or artifact.body is None:
        raise ValueError("only active artifacts can be normalized")
    actual_hash = hashlib.sha256(artifact.body).hexdigest()
    if artifact.source_hash != actual_hash:
        raise ValueError("artifact source hash does not match body")
    if artifact.revision.content_sha256 not in {None, actual_hash}:
        raise ValueError("artifact revision content hash does not match body")
    normalizers = {
        _DOCX_MEDIA_TYPE: normalize_docx_artifact,
        _BITABLE_MEDIA_TYPE: normalize_bitable_artifact,
        _SHEETS_MEDIA_TYPE: normalize_sheets_artifact,
    }
    normalizer = normalizers.get(artifact.media_type)
    if normalizer is None:
        raise ValueError("artifact media type has no approved normalizer")
    return normalizer(artifact, source_revision_id)
