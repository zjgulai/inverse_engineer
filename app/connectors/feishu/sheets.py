from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from uuid import uuid4

from app.connectors.contracts import (
    ArtifactState,
    ConnectorKind,
    DiscoveredSource,
    DiscoveryRequest,
    RawArtifact,
    RevisionCursor,
    SourceIdentityVerifier,
    SourceRef,
    SourceTier,
    require_resolved_source,
)
from app.connectors.errors import (
    ConnectorError,
    ConnectorFailure,
    ConnectorFailureCode,
    malformed_connector_response,
)
from app.connectors.feishu.allowlist import require_requested_roots, require_source_root
from app.connectors.feishu.objects import FeishuObjectSnapshot
from app.connectors.feishu.transport import FeishuReadTransport, JsonObject
from app.identity.contracts import AccessContext


def _object(parent: JsonObject, key: str) -> JsonObject:
    value = parent.get(key)
    if not isinstance(value, dict):
        raise malformed_connector_response(ConnectorKind.FEISHU_SHEETS)
    return value


def _string(parent: JsonObject, key: str) -> str:
    value = parent.get(key)
    if not isinstance(value, str) or not value.strip():
        raise malformed_connector_response(ConnectorKind.FEISHU_SHEETS)
    return value


def _positive_int(parent: JsonObject, key: str, *, allow_zero: bool = False) -> int:
    value = parent.get(key)
    minimum = 0 if allow_zero else 1
    if not isinstance(value, int) or isinstance(value, bool) or value < minimum:
        raise malformed_connector_response(ConnectorKind.FEISHU_SHEETS)
    return value


def _object_items(parent: JsonObject, key: str) -> list[JsonObject]:
    value = parent.get(key)
    if not isinstance(value, list) or not all(isinstance(item, dict) for item in value):
        raise malformed_connector_response(ConnectorKind.FEISHU_SHEETS)
    return [item for item in value if isinstance(item, dict)]


def _canonical_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


def _column_name(column_count: int) -> str:
    if column_count < 1:
        raise ValueError("column_count must be positive")
    letters: list[str] = []
    current = column_count
    while current:
        current, remainder = divmod(current - 1, 26)
        letters.append(chr(ord("A") + remainder))
    return "".join(reversed(letters))


class FeishuSheetsConnector:
    kind = ConnectorKind.FEISHU_SHEETS

    def __init__(
        self,
        *,
        transport: FeishuReadTransport,
        approved_root_ids: frozenset[str],
        source_verifier: SourceIdentityVerifier,
        max_rows_per_range: int = 500,
        max_ranges_per_request: int = 10,
        max_consistency_attempts: int = 3,
    ) -> None:
        for name, value in {
            "max_rows_per_range": max_rows_per_range,
            "max_ranges_per_request": max_ranges_per_request,
            "max_consistency_attempts": max_consistency_attempts,
        }.items():
            if value < 1:
                raise ValueError(f"{name} must be positive")
        self._transport = transport
        self._approved_root_ids = approved_root_ids
        self._source_verifier = source_verifier
        self._max_rows_per_range = max_rows_per_range
        self._max_ranges_per_request = max_ranges_per_request
        self._max_consistency_attempts = max_consistency_attempts

    async def discover(self, request: DiscoveryRequest) -> list[DiscoveredSource]:
        if self.kind not in request.connector_names:
            return []
        require_requested_roots(
            connector_name=self.kind,
            configured=self._approved_root_ids,
            requested=request.approved_root_external_ids,
        )
        discovered: list[DiscoveredSource] = []
        query = request.query.casefold()
        seen: set[str] = set()
        for spreadsheet_token in request.approved_root_external_ids:
            if spreadsheet_token in seen:
                continue
            seen.add(spreadsheet_token)
            spreadsheet = _object(
                await self._transport.get_spreadsheet(
                    access=request.access,
                    spreadsheet_token=spreadsheet_token,
                ),
                "spreadsheet",
            )
            title = _string(spreadsheet, "title")
            if query != "*" and query not in title.casefold():
                continue
            external_id = _string(spreadsheet, "token")
            discovered.append(
                DiscoveredSource(
                    tenant_key=request.access.tenant_key,
                    external_id=external_id,
                    connector_name=self.kind,
                    source_locator=f"sheets://{external_id}",
                    source_tier=SourceTier.T1,
                    resource_external_id=f"sheets:{external_id}",
                    root_external_id=None,
                )
            )
            if len(discovered) >= request.limit:
                break
        return discovered

    async def fetch(self, source: SourceRef, access: AccessContext) -> RawArtifact:
        source = require_resolved_source(source)
        await self._source_verifier.verify(source, access)
        self._validate_source(source, access)
        require_source_root(
            connector_name=self.kind,
            configured=self._approved_root_ids,
            external_id=source.external_id,
            source_locator=source.source_locator,
        )
        snapshot = await self.read_object(source.external_id, access)
        return RawArtifact(
            source=source,
            state=ArtifactState.ACTIVE,
            revision=RevisionCursor(
                native_revision=snapshot.native_revision,
                modified_at=snapshot.modified_at,
                content_sha256=snapshot.source_hash,
            ),
            media_type=snapshot.media_type,
            body=snapshot.body,
            captured_at=snapshot.captured_at,
            event_time=snapshot.event_time,
            source_hash=snapshot.source_hash,
        )

    async def read_object(
        self,
        external_id: str,
        access: AccessContext,
    ) -> FeishuObjectSnapshot:
        for _ in range(self._max_consistency_attempts):
            spreadsheet = _object(
                await self._transport.get_spreadsheet(
                    access=access,
                    spreadsheet_token=external_id,
                ),
                "spreadsheet",
            )
            if _string(spreadsheet, "token") != external_id:
                raise malformed_connector_response(
                    self.kind,
                    f"sheets://{external_id}",
                )
            sheets_data = await self._transport.query_sheets(
                access=access,
                spreadsheet_token=external_id,
            )
            sheets = _object_items(sheets_data, "sheets")
            ranges = self._ranges_for_sheets(sheets)
            value_ranges: list[JsonObject] = []
            revision: int | None = None
            consistent = True
            for index in range(0, len(ranges), self._max_ranges_per_request):
                batch = tuple(ranges[index : index + self._max_ranges_per_request])
                data = await self._transport.get_sheet_values(
                    access=access,
                    spreadsheet_token=external_id,
                    ranges=batch,
                )
                if _string(data, "spreadsheetToken") != external_id:
                    raise malformed_connector_response(
                        self.kind,
                        f"sheets://{external_id}",
                    )
                batch_revision = _positive_int(data, "revision")
                if revision is None:
                    revision = batch_revision
                elif revision != batch_revision:
                    consistent = False
                returned = _object_items(data, "valueRanges")
                returned_ranges = [str(item.get("range")) for item in returned]
                if len(returned_ranges) != len(batch) or set(returned_ranges) != set(batch):
                    raise malformed_connector_response(
                        ConnectorKind.FEISHU_SHEETS,
                        f"sheets://{external_id}",
                    )
                for item in returned:
                    item_revision = _positive_int(item, "revision")
                    if item_revision != batch_revision:
                        consistent = False
                    value_ranges.append(
                        {
                            "majorDimension": item.get("majorDimension"),
                            "range": _string(item, "range"),
                            "values": item.get("values"),
                        }
                    )
            if not consistent:
                continue

            after_spreadsheet = _object(
                await self._transport.get_spreadsheet(
                    access=access,
                    spreadsheet_token=external_id,
                ),
                "spreadsheet",
            )
            after_sheets = _object_items(
                await self._transport.query_sheets(
                    access=access,
                    spreadsheet_token=external_id,
                ),
                "sheets",
            )
            if _string(after_spreadsheet, "token") != external_id:
                raise malformed_connector_response(
                    self.kind,
                    f"sheets://{external_id}",
                )
            metadata_changed = _canonical_bytes(spreadsheet) != _canonical_bytes(
                after_spreadsheet
            )
            sheet_grid_changed = _canonical_bytes(sheets) != _canonical_bytes(after_sheets)
            if metadata_changed or sheet_grid_changed:
                continue

            body_payload: dict[str, object] = {
                "ranges": sorted(value_ranges, key=lambda item: _string(item, "range")),
                "sheets": sorted(sheets, key=lambda item: _string(item, "sheet_id")),
                "spreadsheet_token": _string(spreadsheet, "token"),
                "title": _string(spreadsheet, "title"),
            }
            body = _canonical_bytes(body_payload)
            source_hash = hashlib.sha256(body).hexdigest()
            if revision is None:
                revision = int.from_bytes(
                    hashlib.sha256(body).digest()[:8], byteorder="big"
                )
            return FeishuObjectSnapshot(
                body=body,
                media_type="application/vnd.feishu.sheets+json",
                native_revision=str(revision),
                modified_at=None,
                captured_at=datetime.now(UTC),
                event_time=None,
                source_hash=source_hash,
            )
        raise ConnectorError(
            ConnectorFailure(
                connector_name=self.kind,
                code=ConnectorFailureCode.STALE_REVISION,
                source_locator=f"sheets://{external_id}",
                retryable=True,
                occurred_at=datetime.now(UTC),
                correlation_id=uuid4(),
            )
        )

    async def refresh(self, source: SourceRef, access: AccessContext) -> RawArtifact:
        return await self.fetch(source, access)

    def _ranges_for_sheets(self, sheets: list[JsonObject]) -> list[str]:
        ranges: list[str] = []
        for sheet in sorted(sheets, key=lambda item: _string(item, "sheet_id")):
            grid = _object(sheet, "grid_properties")
            row_count = _positive_int(grid, "row_count", allow_zero=True)
            column_count = _positive_int(grid, "column_count", allow_zero=True)
            if row_count == 0 or column_count == 0:
                continue
            sheet_id = _string(sheet, "sheet_id")
            final_column = _column_name(column_count)
            for start in range(1, row_count + 1, self._max_rows_per_range):
                end = min(start + self._max_rows_per_range - 1, row_count)
                ranges.append(f"{sheet_id}!A{start}:{final_column}{end}")
        return ranges

    def _validate_source(self, source: SourceRef, access: AccessContext) -> None:
        if source.connector_name is not self.kind:
            raise ValueError("source connector does not match FeishuSheetsConnector")
        if source.tenant_key != access.tenant_key:
            raise ValueError("source tenant does not match access tenant")
