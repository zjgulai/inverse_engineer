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
from app.normalization.contracts import SheetSpan
from app.normalization.sheets import normalize_sheets_artifact

SOURCE_ID = UUID("00000000-0000-4000-8000-000000000721")
RESOURCE_ID = UUID("00000000-0000-4000-8000-000000000722")
REVISION_ID = UUID("00000000-0000-4000-8000-000000000723")
CAPTURED_AT = datetime(2026, 7, 30, 14, tzinfo=UTC)


def _artifact() -> RawArtifact:
    payload = {
        "spreadsheet_token": "shtNormalize",
        "title": "Forecast Book",
        "sheets": [
            {
                "sheet_id": "sheetA",
                "title": "Forecast",
                "index": 0,
                "hidden": False,
                "grid_properties": {"row_count": 8, "column_count": 3},
            }
        ],
        "ranges": [
            {
                "range": "sheetA!A1:C5",
                "majorDimension": "ROWS",
                "values": [
                    ["Date", "Amount", "Note"],
                    ["2026-07-30", "12.50", ""],
                    ["", 0, "zero"],
                    ["", "", ""],
                    ["2026-08-01", "0.00", "tail"],
                ],
            },
            {
                "range": "sheetA!A6:C8",
                "majorDimension": "ROWS",
                "values": [
                    ["", "", ""],
                    ["2026-08-03", "19.95", "next"],
                    ["", "", ""],
                ],
            },
        ],
    }
    body = json.dumps(
        payload,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode()
    source_hash = hashlib.sha256(body).hexdigest()
    return RawArtifact(
        source=SourceRef(
            tenant_key="tenant-a",
            external_id="shtNormalize",
            source_id=SOURCE_ID,
            connector_name=ConnectorKind.FEISHU_SHEETS,
            source_locator="sheets://shtNormalize",
            source_tier=SourceTier.T1,
            resource_id=RESOURCE_ID,
            root_source_id=None,
        ),
        state=ArtifactState.ACTIVE,
        revision=RevisionCursor(
            native_revision="11",
            modified_at=None,
            content_sha256=source_hash,
        ),
        media_type="application/vnd.feishu.sheets+json",
        body=body,
        captured_at=CAPTURED_AT,
        event_time=None,
        source_hash=source_hash,
    )


def test_sheets_repeats_header_for_contiguous_runs_and_preserves_raw_values() -> None:
    chunks = normalize_sheets_artifact(_artifact(), REVISION_ID)

    assert len(chunks) == 3
    assert all(chunk.title == "Forecast Book / Forecast" for chunk in chunks)
    assert chunks[0].text == (
        "Date\tAmount\tNote\n"
        "2026-07-30\t12.50\t\n"
        "\t0\tzero"
    )
    assert chunks[1].text == "Date\tAmount\tNote\n2026-08-01\t0.00\ttail"
    assert chunks[2].text == "Date\tAmount\tNote\n2026-08-03\t19.95\tnext"
    assert "\t0\t" in chunks[0].text
    assert "12.50" in chunks[0].text
    assert "2026-07-30" in chunks[0].text

    first_spans = [span for span in chunks[0].spans if isinstance(span, SheetSpan)]
    assert [span.a1_range for span in first_spans] == [
        "sheetA!A1:C1",
        "sheetA!A2:C3",
    ]
    assert [
        next(span for span in chunk.spans if isinstance(span, SheetSpan)).sheet_id
        for chunk in chunks
    ] == ["sheetA", "sheetA", "sheetA"]
    assert all(chunk.untrusted_content is True for chunk in chunks)


def test_sheets_chunk_ids_and_a1_locators_are_deterministic() -> None:
    first = normalize_sheets_artifact(_artifact(), REVISION_ID)
    second = normalize_sheets_artifact(_artifact(), REVISION_ID)

    assert [(chunk.chunk_id, chunk.locator_hash) for chunk in first] == [
        (chunk.chunk_id, chunk.locator_hash) for chunk in second
    ]


def test_sheets_rejects_ranges_that_do_not_include_row_one_header() -> None:
    artifact = _artifact()
    payload = json.loads(artifact.body or b"{}")
    payload["ranges"] = [
        {
            "range": "sheetA!A3:C4",
            "majorDimension": "ROWS",
            "values": [["Date", "Amount", "Note"], ["2026-08-01", "9.50", "late"]],
        }
    ]
    body = json.dumps(
        payload,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode()
    source_hash = hashlib.sha256(body).hexdigest()
    offset_artifact = artifact.model_copy(
        update={
            "body": body,
            "source_hash": source_hash,
            "revision": artifact.revision.model_copy(
                update={"content_sha256": source_hash}
            ),
        }
    )

    with pytest.raises(ValueError, match="row 1 header"):
        normalize_sheets_artifact(offset_artifact, REVISION_ID)


def test_sheets_rejects_blank_row_one_header() -> None:
    artifact = _artifact()
    payload = json.loads(artifact.body or b"{}")
    payload["ranges"] = [
        {
            "range": "sheetA!A1:C2",
            "majorDimension": "ROWS",
            "values": [["", "", ""], ["2026-08-01", "9.50", "late"]],
        }
    ]
    body = json.dumps(
        payload,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode()
    source_hash = hashlib.sha256(body).hexdigest()
    blank_header_artifact = artifact.model_copy(
        update={
            "body": body,
            "source_hash": source_hash,
            "revision": artifact.revision.model_copy(
                update={"content_sha256": source_hash}
            ),
        }
    )

    with pytest.raises(ValueError, match="row 1 header"):
        normalize_sheets_artifact(blank_header_artifact, REVISION_ID)
