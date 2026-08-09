from __future__ import annotations

import json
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
    BitableSpan,
    ChunkStatus,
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


def _render_decimal(value: Decimal) -> str:
    return format(value, "f")


def _render_value(value: JsonValue) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, Decimal):
        return _render_decimal(value)
    if isinstance(value, str):
        return value
    if isinstance(value, list):
        return " | ".join(_render_value(item) for item in value)
    text = value.get("text")
    if isinstance(text, str):
        return text
    return json.dumps(
        value,
        default=_render_decimal,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def _wiki_span(artifact: RawArtifact, app_token: str) -> WikiSpan | None:
    if artifact.source.connector_name is not ConnectorKind.FEISHU_WIKI:
        return None
    space_id, separator, node_token = artifact.source.external_id.partition(":")
    if not separator or not space_id or not node_token:
        raise ValueError("Wiki source identity must be '<space_id>:<node_token>'")
    return WikiSpan(
        span_kind="wiki",
        space_id=space_id,
        node_token=node_token,
        obj_token=app_token,
    )


def normalize_bitable_artifact(
    artifact: RawArtifact,
    source_revision_id: UUID,
) -> tuple[NormalizedChunk, ...]:
    if artifact.body is None:
        raise ValueError("Bitable artifact body is required")
    payload = parse_json_object(artifact.body)
    app_token = string_field(payload, "app_token")
    app_name = string_field(payload, "name")
    wiki_span = _wiki_span(artifact, app_token)
    chunks: list[NormalizedChunk] = []
    tables = sorted(object_list(payload, "tables"), key=lambda item: string_field(item, "table_id"))
    for table in tables:
        table_id = string_field(table, "table_id")
        table_name = string_field(table, "name")
        visible_fields: list[JsonObject] = []
        all_names: set[str] = set()
        all_ids: set[str] = set()
        seen_names: set[str] = set()
        seen_ids: set[str] = set()
        for field in object_list(table, "fields"):
            field_id = string_field(field, "field_id")
            field_name = string_field(field, "field_name")
            if field_id in all_ids or field_name in all_names:
                raise ValueError("Bitable field identity is ambiguous")
            all_ids.add(field_id)
            all_names.add(field_name)
            if field.get("is_hidden") is True:
                continue
            if field_id in seen_ids or field_name in seen_names:
                raise ValueError("Bitable visible field identity is ambiguous")
            seen_ids.add(field_id)
            seen_names.add(field_name)
            visible_fields.append(field)
        visible_fields.sort(key=lambda item: string_field(item, "field_id"))

        records = sorted(
            object_list(table, "records"),
            key=lambda item: string_field(item, "record_id"),
        )
        record_ids = [string_field(record, "record_id") for record in records]
        if len(record_ids) != len(set(record_ids)):
            raise ValueError("Bitable record IDs must be unique")
        for record in records:
            record_id = string_field(record, "record_id")
            values = object_field(record, "fields")
            lines: list[str] = []
            bitable_spans: list[BitableSpan] = []
            for field in visible_fields:
                field_id = string_field(field, "field_id")
                field_name = string_field(field, "field_name")
                if field_name not in values:
                    continue
                lines.append(f"{field_name}: {_render_value(values[field_name])}")
                bitable_spans.append(
                    BitableSpan(
                        span_kind="bitable",
                        app_token=app_token,
                        table_id=table_id,
                        record_id=record_id,
                        field_id=field_id,
                        field_name=field_name,
                    )
                )
            if not lines:
                continue
            text = "\n".join(lines)
            spans: tuple[SourceSpan, ...] = (
                (*bitable_spans, wiki_span)
                if wiki_span is not None
                else tuple(bitable_spans)
            )
            locator = locator_for_spans(artifact.source.source_locator, spans)
            ordinal = len(chunks)
            title = f"{app_name} / {table_name}"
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
                    heading=record_id,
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
    return tuple(chunks)
