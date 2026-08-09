import hashlib
import json
from datetime import UTC, datetime
from uuid import UUID

import pytest

from app.connectors.contracts import (
    ArtifactState,
    ConnectorKind,
    RawArtifact,
    RevisionCursor,
    SourceRef,
    SourceTier,
)
from app.normalization.contracts import DocxSpan, WikiSpan
from app.normalization.docx import normalize_docx_artifact
from app.normalization.ids import stable_chunk_id
from app.normalization.pipeline import normalize_artifact

SOURCE_ID = UUID("00000000-0000-4000-8000-000000000701")
RESOURCE_ID = UUID("00000000-0000-4000-8000-000000000702")
REVISION_ID = UUID("00000000-0000-4000-8000-000000000703")
OTHER_REVISION_ID = UUID("00000000-0000-4000-8000-000000000704")
CAPTURED_AT = datetime(2026, 7, 30, 12, tzinfo=UTC)


def _text_block(block_id: str, parent_id: str, content: str) -> dict[str, object]:
    return {
        "block_id": block_id,
        "block_type": 2,
        "parent_id": parent_id,
        "text": {"elements": [{"text_run": {"content": content}}]},
    }


def _body() -> bytes:
    blocks: list[dict[str, object]] = [
        {
            "block_id": "doxcnNormalize",
            "block_type": 1,
            "children": ["heading", "paragraph", "table"],
            "page": {"elements": []},
        },
        {
            "block_id": "heading",
            "block_type": 3,
            "parent_id": "doxcnNormalize",
            "heading1": {
                "elements": [{"text_run": {"content": "Launch Plan"}}]
            },
        },
        _text_block(
            "paragraph",
            "doxcnNormalize",
            "Revenue grew 12.5%.",
        ),
        {
            "block_id": "table",
            "block_type": 31,
            "parent_id": "doxcnNormalize",
            "children": ["cell-1", "cell-2", "cell-3", "cell-4"],
            "table": {"property": {"row_size": 2, "column_size": 2}},
        },
        {
            "block_id": "cell-1",
            "block_type": 32,
            "parent_id": "table",
            "children": ["cell-1-text"],
            "table_cell": {},
        },
        {
            "block_id": "cell-2",
            "block_type": 32,
            "parent_id": "table",
            "children": ["cell-2-text"],
            "table_cell": {},
        },
        {
            "block_id": "cell-3",
            "block_type": 32,
            "parent_id": "table",
            "children": ["cell-3-text"],
            "table_cell": {},
        },
        {
            "block_id": "cell-4",
            "block_type": 32,
            "parent_id": "table",
            "children": ["cell-4-text"],
            "table_cell": {},
        },
        _text_block("cell-1-text", "cell-1", "Market"),
        _text_block("cell-2-text", "cell-2", "Value"),
        _text_block("cell-3-text", "cell-3", "US"),
        _text_block("cell-4-text", "cell-4", "0"),
    ]
    return json.dumps(
        {
            "blocks": blocks,
            "document_id": "doxcnNormalize",
            "title": "GTM Launch",
        },
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode()


def _artifact(
    *,
    connector_name: ConnectorKind = ConnectorKind.FEISHU_DOCX,
    external_id: str = "doxcnNormalize",
    source_locator: str = "docx://doxcnNormalize",
) -> RawArtifact:
    body = _body()
    source_hash = hashlib.sha256(body).hexdigest()
    return RawArtifact(
        source=SourceRef(
            tenant_key="tenant-a",
            external_id=external_id,
            source_id=SOURCE_ID,
            connector_name=connector_name,
            source_locator=source_locator,
            source_tier=SourceTier.T1,
            resource_id=RESOURCE_ID,
            root_source_id=None,
        ),
        state=ArtifactState.ACTIVE,
        revision=RevisionCursor(
            native_revision="7",
            modified_at=CAPTURED_AT,
            content_sha256=source_hash,
        ),
        media_type="application/vnd.feishu.docx+json",
        body=body,
        captured_at=CAPTURED_AT,
        event_time=CAPTURED_AT,
        source_hash=source_hash,
    )


def test_docx_groups_heading_content_preserves_table_and_exact_block_offsets() -> None:
    chunks = normalize_docx_artifact(_artifact(), REVISION_ID)

    assert len(chunks) == 2
    section, table = chunks
    assert section.title == "GTM Launch"
    assert section.heading == "Launch Plan"
    assert section.text == "Launch Plan\nRevenue grew 12.5%."
    assert table.heading == "Launch Plan"
    assert table.text == "Market\tValue\nUS\t0"
    assert table.untrusted_content is True

    for chunk in chunks:
        docx_spans = [span for span in chunk.spans if isinstance(span, DocxSpan)]
        assert docx_spans
        assert all(
            chunk.text[span.char_start : span.char_end]
            in {"Launch Plan", "Revenue grew 12.5%.", "Market", "Value", "US", "0"}
            for span in docx_spans
        )
        assert chunk.content_hash == hashlib.sha256(chunk.text.encode()).hexdigest()


def test_chunk_uuidv5_is_stable_but_changes_with_revision_or_locator() -> None:
    locator = {
        "block_ids": ["heading", "paragraph"],
        "source_locator": "docx://doxcnNormalize",
    }
    reordered = {
        "source_locator": "docx://doxcnNormalize",
        "block_ids": ["heading", "paragraph"],
    }

    first = stable_chunk_id(SOURCE_ID, REVISION_ID, locator, ordinal=0)
    assert first == stable_chunk_id(SOURCE_ID, REVISION_ID, reordered, ordinal=0)
    assert first != stable_chunk_id(SOURCE_ID, OTHER_REVISION_ID, locator, ordinal=0)
    assert first != stable_chunk_id(
        SOURCE_ID,
        REVISION_ID,
        {**locator, "source_locator": "docx://folder-b/doxcnNormalize"},
        ordinal=0,
    )


def test_wiki_routed_docx_keeps_wiki_node_and_underlying_block_spans() -> None:
    artifact = _artifact(
        connector_name=ConnectorKind.FEISHU_WIKI,
        external_id="space-a:node-a",
        source_locator="wiki://space-a/parent-a/node-a",
    )
    chunks = normalize_artifact(artifact, REVISION_ID)

    assert chunks
    assert all(any(isinstance(span, WikiSpan) for span in chunk.spans) for chunk in chunks)
    wiki = next(span for span in chunks[0].spans if isinstance(span, WikiSpan))
    assert wiki.space_id == "space-a"
    assert wiki.node_token == "node-a"
    assert wiki.obj_token == "doxcnNormalize"


def test_pipeline_rejects_body_that_no_longer_matches_source_hash() -> None:
    artifact = _artifact().model_copy(update={"body": _body() + b" "})

    with pytest.raises(ValueError, match="source hash"):
        normalize_artifact(artifact, REVISION_ID)
