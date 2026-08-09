from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from uuid import UUID, uuid5

from app.normalization.contracts import SourceSpan


def canonical_locator_json(locator: Mapping[str, object]) -> str:
    try:
        return json.dumps(
            dict(locator),
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )
    except (TypeError, ValueError) as exc:
        raise ValueError("locator must contain only JSON values") from exc


def locator_for_spans(
    source_locator: str,
    spans: Sequence[SourceSpan],
) -> dict[str, object]:
    if not source_locator.strip():
        raise ValueError("source_locator is required")
    if not spans:
        raise ValueError("at least one source span is required")
    return {
        "source_locator": source_locator,
        "spans": [span.model_dump(mode="json") for span in spans],
    }


def locator_hash(locator: Mapping[str, object]) -> str:
    return hashlib.sha256(canonical_locator_json(locator).encode()).hexdigest()


def content_hash(text: str) -> str:
    if not text:
        raise ValueError("chunk text is required")
    return hashlib.sha256(text.encode()).hexdigest()


def stable_chunk_id(
    source_id: UUID,
    source_revision_id: UUID,
    canonical_locator: Mapping[str, object],
    *,
    ordinal: int,
) -> UUID:
    if ordinal < 0:
        raise ValueError("ordinal cannot be negative")
    name = json.dumps(
        {
            "locator": json.loads(canonical_locator_json(canonical_locator)),
            "ordinal": ordinal,
            "source_revision_id": str(source_revision_id),
        },
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    return uuid5(source_id, name)
