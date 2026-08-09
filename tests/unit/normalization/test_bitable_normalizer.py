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
from app.normalization.bitable import normalize_bitable_artifact
from app.normalization.contracts import BitableSpan

SOURCE_ID = UUID("00000000-0000-4000-8000-000000000711")
RESOURCE_ID = UUID("00000000-0000-4000-8000-000000000712")
REVISION_ID = UUID("00000000-0000-4000-8000-000000000713")
CAPTURED_AT = datetime(2026, 7, 30, 13, tzinfo=UTC)


def _artifact() -> RawArtifact:
    payload = {
        "app_token": "appNormalize",
        "name": "Launch Base",
        "tables": [
            {
                "table_id": "tblLaunch",
                "name": "Launches",
                "fields": [
                    {
                        "field_id": "fld03when",
                        "field_name": "When",
                        "type": 5,
                        "ui_type": "DateTime",
                        "is_hidden": False,
                    },
                    {
                        "field_id": "fld01name",
                        "field_name": "Name",
                        "type": 1,
                        "ui_type": "Text",
                        "is_hidden": False,
                    },
                    {
                        "field_id": "fld99hidden",
                        "field_name": "Hidden Notes",
                        "type": 1,
                        "ui_type": "Text",
                        "is_hidden": True,
                    },
                    {
                        "field_id": "fld02amount",
                        "field_name": "Amount",
                        "type": 2,
                        "ui_type": "Number",
                        "is_hidden": False,
                    },
                ],
                "records": [
                    {
                        "record_id": "rec2",
                        "last_modified_time": "1785438001000",
                        "fields": {
                            "Name": [{"type": "text", "text": "Beta"}],
                            "Amount": "1200.00",
                            "When": "2026-07-30T08:15:00-07:00",
                            "Hidden Notes": "must-not-leak",
                            "Unlisted": "must-not-leak",
                        },
                    },
                    {
                        "record_id": "rec1",
                        "last_modified_time": "1785438000000",
                        "fields": {
                            "Name": [{"type": "text", "text": "Alpha"}],
                            "Amount": "0",
                            "When": "2026-07-30T08:00:00-07:00",
                        },
                    },
                ],
            }
        ],
        "time_zone": "America/Los_Angeles",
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
            external_id="appNormalize",
            source_id=SOURCE_ID,
            connector_name=ConnectorKind.FEISHU_BITABLE,
            source_locator="bitable://appNormalize",
            source_tier=SourceTier.T1,
            resource_id=RESOURCE_ID,
            root_source_id=None,
        ),
        state=ArtifactState.ACTIVE,
        revision=RevisionCursor(
            native_revision="native-1",
            modified_at=CAPTURED_AT,
            content_sha256=source_hash,
        ),
        media_type="application/vnd.feishu.bitable+json",
        body=body,
        captured_at=CAPTURED_AT,
        event_time=CAPTURED_AT,
        source_hash=source_hash,
    )


def test_bitable_emits_one_record_chunk_in_stable_field_id_order() -> None:
    chunks = normalize_bitable_artifact(_artifact(), REVISION_ID)

    assert [chunk.heading for chunk in chunks] == ["rec1", "rec2"]
    assert all(chunk.title == "Launch Base / Launches" for chunk in chunks)
    assert chunks[0].text == (
        "Name: Alpha\nAmount: 0\nWhen: 2026-07-30T08:00:00-07:00"
    )
    assert chunks[1].text == (
        "Name: Beta\nAmount: 1200.00\nWhen: 2026-07-30T08:15:00-07:00"
    )
    assert all("must-not-leak" not in chunk.text for chunk in chunks)
    assert all("Hidden Notes" not in chunk.text for chunk in chunks)

    spans = [span for span in chunks[0].spans if isinstance(span, BitableSpan)]
    assert [(span.field_id, span.field_name) for span in spans] == [
        ("fld01name", "Name"),
        ("fld02amount", "Amount"),
        ("fld03when", "When"),
    ]
    assert all(span.record_id == "rec1" for span in spans)
    assert chunks[0].untrusted_content is True


def test_bitable_record_ids_are_deterministic_for_identical_artifact() -> None:
    first = normalize_bitable_artifact(_artifact(), REVISION_ID)
    second = normalize_bitable_artifact(_artifact(), REVISION_ID)

    assert [chunk.chunk_id for chunk in first] == [chunk.chunk_id for chunk in second]
    assert [chunk.locator_hash for chunk in first] == [
        chunk.locator_hash for chunk in second
    ]


def test_bitable_rejects_hidden_and_visible_fields_with_same_name() -> None:
    artifact = _artifact()
    payload = json.loads(artifact.body or b"{}")
    payload["tables"][0]["fields"][2]["field_name"] = "Name"
    body = json.dumps(
        payload,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode()
    source_hash = hashlib.sha256(body).hexdigest()
    ambiguous = artifact.model_copy(
        update={
            "body": body,
            "source_hash": source_hash,
            "revision": artifact.revision.model_copy(
                update={"content_sha256": source_hash}
            ),
        }
    )

    with pytest.raises(ValueError, match="field identity is ambiguous"):
        normalize_bitable_artifact(ambiguous, REVISION_ID)


def test_bitable_rejects_duplicate_field_ids_before_visibility_filtering() -> None:
    artifact = _artifact()
    payload = json.loads(artifact.body or b"{}")
    payload["tables"][0]["fields"][2]["field_id"] = "fld01name"
    body = json.dumps(
        payload,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode()
    source_hash = hashlib.sha256(body).hexdigest()
    ambiguous = artifact.model_copy(
        update={
            "body": body,
            "source_hash": source_hash,
            "revision": artifact.revision.model_copy(
                update={"content_sha256": source_hash}
            ),
        }
    )

    with pytest.raises(ValueError, match="field identity is ambiguous"):
        normalize_bitable_artifact(ambiguous, REVISION_ID)
