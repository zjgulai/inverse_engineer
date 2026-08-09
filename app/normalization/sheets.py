from __future__ import annotations

import re
from decimal import Decimal
from uuid import UUID

from app.connectors.contracts import ConnectorKind, RawArtifact
from app.normalization._json import (
    JsonObject,
    JsonValue,
    object_list,
    parse_json_object,
    string_field,
)
from app.normalization.contracts import (
    ChunkStatus,
    NormalizedChunk,
    SheetSpan,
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

_A1 = re.compile(
    r"^(?P<sheet>[^!]+)!(?P<start_col>[A-Z]+)(?P<start_row>[1-9]\d*):"
    r"(?P<end_col>[A-Z]+)(?P<end_row>[1-9]\d*)$"
)


def _column_number(value: str) -> int:
    result = 0
    for character in value:
        result = result * 26 + ord(character) - ord("A") + 1
    return result


def _render_cell(value: JsonValue) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, str):
        return value
    raise ValueError("Sheets ToString response must contain scalar cell values")


def _row_is_blank(row: tuple[str, ...]) -> bool:
    return all(value == "" for value in row)


def _wiki_span(artifact: RawArtifact, spreadsheet_token: str) -> WikiSpan | None:
    if artifact.source.connector_name is not ConnectorKind.FEISHU_WIKI:
        return None
    space_id, separator, node_token = artifact.source.external_id.partition(":")
    if not separator or not space_id or not node_token:
        raise ValueError("Wiki source identity must be '<space_id>:<node_token>'")
    return WikiSpan(
        span_kind="wiki",
        space_id=space_id,
        node_token=node_token,
        obj_token=spreadsheet_token,
    )


def normalize_sheets_artifact(
    artifact: RawArtifact,
    source_revision_id: UUID,
) -> tuple[NormalizedChunk, ...]:
    if artifact.body is None:
        raise ValueError("Sheets artifact body is required")
    payload = parse_json_object(artifact.body)
    spreadsheet_token = string_field(payload, "spreadsheet_token")
    spreadsheet_title = string_field(payload, "title")
    sheet_metadata: dict[str, JsonObject] = {}
    for sheet in object_list(payload, "sheets"):
        sheet_id = string_field(sheet, "sheet_id")
        if sheet_id in sheet_metadata:
            raise ValueError("Sheet IDs must be unique")
        sheet_metadata[sheet_id] = sheet

    rows_by_sheet: dict[str, dict[int, tuple[str, ...]]] = {}
    widths: dict[str, int] = {}
    ranges = object_list(payload, "ranges")
    parsed_ranges: list[tuple[str, int, int, int, JsonObject]] = []
    for value_range in ranges:
        raw_range = string_field(value_range, "range")
        match = _A1.fullmatch(raw_range)
        if match is None:
            raise ValueError("Sheets range must be a bounded A1 range")
        sheet_id = match.group("sheet")
        if sheet_id not in sheet_metadata:
            raise ValueError("Sheets range references unknown sheet")
        if value_range.get("majorDimension") not in {None, "ROWS"}:
            raise ValueError("Sheets normalization requires row-major values")
        start_column = _column_number(match.group("start_col"))
        end_column_number = _column_number(match.group("end_col"))
        if start_column != 1 or end_column_number < start_column:
            raise ValueError("Sheets ranges must begin in column A")
        start_row = int(match.group("start_row"))
        end_row = int(match.group("end_row"))
        if end_row < start_row:
            raise ValueError("Sheets range end must follow start")
        parsed_ranges.append(
            (sheet_id, start_row, end_row, end_column_number, value_range)
        )

    for sheet_id, start_row, end_row, width, value_range in sorted(parsed_ranges):
        values = value_range.get("values")
        if not isinstance(values, list):
            raise ValueError("Sheets values must be a row list")
        if len(values) > end_row - start_row + 1:
            raise ValueError("Sheets values exceed their declared A1 range")
        sheet_rows = rows_by_sheet.setdefault(sheet_id, {})
        widths[sheet_id] = max(widths.get(sheet_id, 0), width)
        for offset, raw_row in enumerate(values):
            if not isinstance(raw_row, list) or len(raw_row) > width:
                raise ValueError("Sheets row exceeds its declared A1 width")
            row_number = start_row + offset
            if row_number in sheet_rows:
                raise ValueError("Sheets ranges overlap")
            rendered = tuple(_render_cell(cell) for cell in raw_row)
            sheet_rows[row_number] = rendered + ("",) * (width - len(rendered))

    chunks: list[NormalizedChunk] = []
    wiki_span = _wiki_span(artifact, spreadsheet_token)
    for sheet_id, rows in sorted(rows_by_sheet.items()):
        width = widths[sheet_id]
        header = rows.get(1)
        if header is None or _row_is_blank(header):
            raise ValueError(
                "Sheets normalization requires a non-blank row 1 header"
            )
        runs: list[list[tuple[int, tuple[str, ...]]]] = []
        current: list[tuple[int, tuple[str, ...]]] = []
        previous_row: int | None = None
        for row_number, row in sorted(rows.items()):
            if row_number == 1:
                continue
            if _row_is_blank(row):
                if current:
                    runs.append(current)
                    current = []
                previous_row = row_number
                continue
            if previous_row is not None and row_number != previous_row + 1 and current:
                runs.append(current)
                current = []
            current.append((row_number, row))
            previous_row = row_number
        if current:
            runs.append(current)

        sheet_title = string_field(sheet_metadata[sheet_id], "title")
        title = f"{spreadsheet_title} / {sheet_title}"
        last_column = _column_letters(width)
        for run in runs:
            text = "\n".join(
                ["\t".join(header), *("\t".join(row) for _, row in run)]
            )
            sheet_spans = (
                SheetSpan(
                    span_kind="sheet",
                    spreadsheet_token=spreadsheet_token,
                    sheet_id=sheet_id,
                    a1_range=f"{sheet_id}!A1:{last_column}1",
                ),
                SheetSpan(
                    span_kind="sheet",
                    spreadsheet_token=spreadsheet_token,
                    sheet_id=sheet_id,
                    a1_range=(
                        f"{sheet_id}!A{run[0][0]}:{last_column}{run[-1][0]}"
                    ),
                ),
            )
            spans: tuple[SourceSpan, ...] = (
                (*sheet_spans, wiki_span)
                if wiki_span is not None
                else sheet_spans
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
                    heading=sheet_title,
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


def _column_letters(column_number: int) -> str:
    if column_number < 1:
        raise ValueError("column number must be positive")
    result: list[str] = []
    current = column_number
    while current:
        current, remainder = divmod(current - 1, 26)
        result.append(chr(ord("A") + remainder))
    return "".join(reversed(result))
