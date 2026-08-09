from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from uuid import UUID

from app.connectors.contracts import ConnectorKind, RawArtifact
from app.normalization._json import (
    JsonObject,
    JsonValue,
    object_field,
    object_list,
    parse_json_object,
    string_field,
)
from app.normalization.contracts import (
    ChunkStatus,
    DocxSpan,
    NormalizedChunk,
    SourceSpan,
    WikiSpan,
)
from app.normalization.ids import (
    content_hash,
    locator_for_spans,
    locator_hash,
    stable_chunk_id,
)
from app.normalization.lexemes import tokenize_lexemes

_TEXT_KEYS = (
    "text",
    "heading1",
    "heading2",
    "heading3",
    "heading4",
    "heading5",
    "heading6",
    "heading7",
    "heading8",
    "heading9",
    "bullet",
    "ordered",
    "code",
    "quote",
    "todo",
)
_HEADING_KEYS = frozenset(f"heading{level}" for level in range(1, 10))


@dataclass(frozen=True)
class _RenderedPart:
    block_id: str
    text: str


def _children(block: JsonObject) -> tuple[str, ...]:
    raw = block.get("children")
    if raw is None:
        return ()
    if not isinstance(raw, list) or not all(
        isinstance(child, str) and child.strip() for child in raw
    ):
        raise ValueError("Docx children must contain block IDs")
    return tuple(child for child in raw if isinstance(child, str))


def _integer(value: JsonValue | None, name: str) -> int:
    if not isinstance(value, Decimal) or value != value.to_integral_value():
        raise ValueError(f"{name} must be an integer")
    integer = int(value)
    if integer < 1:
        raise ValueError(f"{name} must be positive")
    return integer


def _element_text(element: JsonObject) -> str:
    text_run = element.get("text_run")
    if isinstance(text_run, dict):
        content = text_run.get("content")
        if isinstance(content, str):
            return content
    equation = element.get("equation")
    if isinstance(equation, dict):
        content = equation.get("content")
        if isinstance(content, str):
            return content
    mention_doc = element.get("mention_doc")
    if isinstance(mention_doc, dict):
        title = mention_doc.get("title")
        if isinstance(title, str):
            return title
    raise ValueError("Docx text element cannot be mapped to an exact visible string")


def _block_text(block: JsonObject) -> tuple[str | None, bool]:
    selected_key: str | None = None
    selected: JsonObject | None = None
    for key in _TEXT_KEYS:
        value = block.get(key)
        if value is not None:
            if selected is not None:
                raise ValueError("Docx block has multiple text payloads")
            selected_key = key
            if not isinstance(value, dict):
                raise ValueError("Docx text payload must be an object")
            selected = value
    if selected is None or selected_key is None:
        return None, False
    elements = selected.get("elements")
    if not isinstance(elements, list):
        raise ValueError("Docx text elements must be a list")
    rendered = "".join(_element_text(object_field({"item": item}, "item")) for item in elements)
    return (rendered if rendered else None), selected_key in _HEADING_KEYS


def _wiki_span(artifact: RawArtifact, obj_token: str) -> WikiSpan | None:
    if artifact.source.connector_name is not ConnectorKind.FEISHU_WIKI:
        return None
    space_id, separator, node_token = artifact.source.external_id.partition(":")
    if not separator or not space_id or not node_token:
        raise ValueError("Wiki source identity must be '<space_id>:<node_token>'")
    return WikiSpan(
        span_kind="wiki",
        space_id=space_id,
        node_token=node_token,
        obj_token=obj_token,
    )


def _render_parts(
    parts: list[_RenderedPart],
    *,
    document_id: str,
    separator: str | tuple[str, ...],
) -> tuple[str, tuple[DocxSpan, ...]]:
    output: list[str] = []
    spans: list[DocxSpan] = []
    offset = 0
    for index, part in enumerate(parts):
        if index:
            current_separator = (
                separator[index - 1] if isinstance(separator, tuple) else separator
            )
            output.append(current_separator)
            offset += len(current_separator)
        start = offset
        output.append(part.text)
        offset += len(part.text)
        if part.text:
            spans.append(
                DocxSpan(
                    span_kind="docx",
                    document_id=document_id,
                    block_id=part.block_id,
                    char_start=start,
                    char_end=offset,
                )
            )
    return "".join(output), tuple(spans)


def normalize_docx_artifact(
    artifact: RawArtifact,
    source_revision_id: UUID,
) -> tuple[NormalizedChunk, ...]:
    if artifact.body is None:
        raise ValueError("Docx artifact body is required")
    payload = parse_json_object(artifact.body)
    document_id = string_field(payload, "document_id")
    title = string_field(payload, "title")
    blocks = object_list(payload, "blocks")
    by_id: dict[str, JsonObject] = {}
    for raw_block in blocks:
        block_id = string_field(raw_block, "block_id")
        if block_id in by_id:
            raise ValueError("Docx block IDs must be unique")
        by_id[block_id] = raw_block

    root = by_id.get(document_id)
    if root is not None:
        root_ids = _children(root)
    else:
        root_ids = tuple(
            string_field(block, "block_id")
            for block in blocks
            if block.get("parent_id") is None
        )
    if not root_ids:
        root_ids = tuple(
            string_field(block, "block_id")
            for block in blocks
            if string_field(block, "block_id") != document_id
        )

    chunks: list[NormalizedChunk] = []
    section_parts: list[_RenderedPart] = []
    section_heading: str | None = None
    wiki_span = _wiki_span(artifact, document_id)

    def build_chunk(
        parts: list[_RenderedPart],
        heading: str | None,
        *,
        separator: str | tuple[str, ...],
    ) -> None:
        if not parts:
            return
        text, docx_spans = _render_parts(
            parts,
            document_id=document_id,
            separator=separator,
        )
        spans: tuple[SourceSpan, ...] = (
            (*docx_spans, wiki_span) if wiki_span is not None else docx_spans
        )
        locator = locator_for_spans(artifact.source.source_locator, spans)
        ordinal = len(chunks)
        chunks.append(
            NormalizedChunk(
                tenant_key=artifact.source.tenant_key,
                chunk_id=stable_chunk_id(
                    artifact.source.source_id,
                    source_revision_id,
                    locator,
                    ordinal=ordinal,
                ),
                source_id=artifact.source.source_id,
                resource_id=artifact.source.resource_id,
                source_revision_id=source_revision_id,
                status=ChunkStatus.ACTIVE,
                title=title,
                heading=heading,
                text=text,
                source_locator=artifact.source.source_locator,
                spans=spans,
                title_lexemes=tokenize_lexemes(title),
                body_lexemes=tokenize_lexemes(text),
                content_hash=content_hash(text),
                locator_hash=locator_hash(locator),
                untrusted_content=True,
                created_at=artifact.captured_at,
            )
        )

    visited: set[str] = set()

    def descendant_parts(block_id: str) -> list[_RenderedPart]:
        if block_id in visited:
            raise ValueError("Docx block tree contains a cycle or repeated child")
        visited.add(block_id)
        try:
            block = by_id.get(block_id)
            if block is None:
                raise ValueError("Docx child references a missing block")
            text, _is_heading = _block_text(block)
            parts = [_RenderedPart(block_id, text)] if text else []
            for child_id in _children(block):
                parts.extend(descendant_parts(child_id))
            return parts
        finally:
            visited.remove(block_id)

    def render_table(
        block: JsonObject,
    ) -> tuple[list[_RenderedPart], tuple[str, ...]]:
        table = object_field(block, "table")
        property_value = object_field(table, "property")
        rows = _integer(property_value.get("row_size"), "row_size")
        columns = _integer(property_value.get("column_size"), "column_size")
        cell_ids = _children(block)
        if len(cell_ids) != rows * columns:
            raise ValueError("Docx table dimensions do not match cell children")
        rendered: list[_RenderedPart] = []
        separators: list[str] = []
        for row in range(rows):
            for column in range(columns):
                cell_id = cell_ids[row * columns + column]
                cell_parts = descendant_parts(cell_id)
                if not cell_parts:
                    cell_parts = [_RenderedPart(cell_id, "")]
                for part_index, part in enumerate(cell_parts):
                    if rendered:
                        if part_index:
                            separators.append("\n")
                        elif column:
                            separators.append("\t")
                        else:
                            separators.append("\n")
                    rendered.append(part)
        return rendered, tuple(separators)

    for block_id in root_ids:
        current_block = by_id.get(block_id)
        if current_block is None:
            raise ValueError("Docx root references a missing block")
        if current_block.get("table") is not None:
            build_chunk(section_parts, section_heading, separator="\n")
            section_parts = []
            table_parts, table_separators = render_table(current_block)
            build_chunk(table_parts, section_heading, separator=table_separators)
            continue
        text, is_heading = _block_text(current_block)
        if is_heading and text:
            build_chunk(section_parts, section_heading, separator="\n")
            section_parts = []
            section_heading = text
        if text:
            section_parts.append(_RenderedPart(block_id, text))
        for child_id in _children(current_block):
            section_parts.extend(descendant_parts(child_id))
    build_chunk(section_parts, section_heading, separator="\n")
    return tuple(chunks)
