from __future__ import annotations

import hashlib
import json
from collections.abc import Awaitable, Callable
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
from app.connectors.feishu.transport import FeishuReadTransport, JsonObject, JsonValue
from app.identity.contracts import AccessContext

_MAX_PAGES_PER_LISTING = 10_000


def _object(parent: JsonObject, key: str) -> JsonObject:
    value = parent.get(key)
    if not isinstance(value, dict):
        raise malformed_connector_response(ConnectorKind.FEISHU_BITABLE)
    return value


def _string(parent: JsonObject, key: str) -> str:
    value = parent.get(key)
    if not isinstance(value, str) or not value.strip():
        raise malformed_connector_response(ConnectorKind.FEISHU_BITABLE)
    return value


def _items(parent: JsonObject) -> list[JsonObject]:
    value = parent.get("items")
    if not isinstance(value, list) or not all(isinstance(item, dict) for item in value):
        raise malformed_connector_response(ConnectorKind.FEISHU_BITABLE)
    return [item for item in value if isinstance(item, dict)]


def _canonical_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


def _epoch_millis(value: JsonValue) -> datetime | None:
    if value is None:
        return None
    if not isinstance(value, (str, int)) or isinstance(value, bool):
        raise malformed_connector_response(ConnectorKind.FEISHU_BITABLE)
    try:
        milliseconds = int(value)
    except ValueError as exc:
        raise malformed_connector_response(ConnectorKind.FEISHU_BITABLE) from exc
    if milliseconds < 0:
        raise malformed_connector_response(ConnectorKind.FEISHU_BITABLE)
    return datetime.fromtimestamp(milliseconds / 1000, tz=UTC)


class FeishuBitableConnector:
    kind = ConnectorKind.FEISHU_BITABLE

    def __init__(
        self,
        *,
        transport: FeishuReadTransport,
        approved_root_ids: frozenset[str],
        source_verifier: SourceIdentityVerifier,
    ) -> None:
        self._transport = transport
        self._approved_root_ids = approved_root_ids
        self._source_verifier = source_verifier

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
        for app_token in request.approved_root_external_ids:
            if app_token in seen:
                continue
            seen.add(app_token)
            app = _object(
                await self._transport.get_bitable_app(
                    access=request.access,
                    app_token=app_token,
                ),
                "app",
            )
            name = _string(app, "name")
            if query != "*" and query not in name.casefold():
                continue
            external_id = _string(app, "app_token")
            discovered.append(
                DiscoveredSource(
                    tenant_key=request.access.tenant_key,
                    external_id=external_id,
                    connector_name=self.kind,
                    source_locator=f"bitable://{external_id}",
                    source_tier=SourceTier.T1,
                    resource_external_id=f"bitable:{external_id}",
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
        app = _object(
            await self._transport.get_bitable_app(
                access=access,
                app_token=external_id,
            ),
            "app",
        )
        if _string(app, "app_token") != external_id:
            raise malformed_connector_response(
                self.kind,
                f"bitable://{external_id}",
            )
        is_advanced = app.get("is_advanced")
        if not isinstance(is_advanced, bool):
            raise malformed_connector_response(
                self.kind,
                f"bitable://{external_id}",
            )
        tables = await self._read_tables(external_id, access)
        if is_advanced and not tables:
            raise self._ambiguous_empty(f"bitable://{external_id}")
        normalized_tables: list[dict[str, object]] = []
        latest_modified: datetime | None = None
        cursor_tables: list[JsonObject] = []

        for table in sorted(tables, key=lambda item: _string(item, "table_id")):
            table_id = _string(table, "table_id")
            fields = await self._read_fields(external_id, table_id, access)
            field_names = [_string(field, "field_name") for field in fields]
            if len(field_names) != len(set(field_names)):
                raise malformed_connector_response(
                    self.kind,
                    f"bitable://{external_id}/{table_id}",
                )
            visible_fields = [field for field in fields if field.get("is_hidden") is not True]
            visible_fields.sort(key=lambda item: _string(item, "field_id"))
            if is_advanced and not visible_fields:
                raise self._ambiguous_empty(f"bitable://{external_id}/{table_id}")
            visible_field_names = {
                _string(field, "field_name") for field in visible_fields
            }
            records = await self._read_records(external_id, table_id, access)
            if is_advanced and not records:
                raise self._ambiguous_empty(f"bitable://{external_id}")

            normalized_records: list[JsonObject] = []
            for record in records:
                record_fields = _object(record, "fields")
                safe_fields = {
                    key: value
                    for key, value in record_fields.items()
                    if key in visible_field_names
                }
                modified_at = _epoch_millis(record.get("last_modified_time"))
                if modified_at is not None and (
                    latest_modified is None or modified_at > latest_modified
                ):
                    latest_modified = modified_at
                normalized_records.append(
                    {
                        "fields": safe_fields,
                        "last_modified_time": record.get("last_modified_time"),
                        "record_id": _string(record, "record_id"),
                    }
                )
            normalized_records.sort(key=lambda item: _string(item, "record_id"))
            normalized_table: dict[str, object] = {
                "fields": visible_fields,
                "name": _string(table, "name"),
                "records": normalized_records,
                "revision": table.get("revision"),
                "table_id": table_id,
            }
            normalized_tables.append(normalized_table)
            cursor_tables.append(
                {
                    "field_metadata_hash": hashlib.sha256(
                        _canonical_bytes(visible_fields)
                    ).hexdigest(),
                    "revision": table.get("revision"),
                    "table_id": table_id,
                }
            )

        body_payload: dict[str, object] = {
            "app_token": _string(app, "app_token"),
            "name": _string(app, "name"),
            "tables": normalized_tables,
            "time_zone": app.get("time_zone"),
        }
        body = _canonical_bytes(body_payload)
        source_hash = hashlib.sha256(body).hexdigest()
        cursor = {
            "app_revision": app.get("revision"),
            "last_modified_at": latest_modified.isoformat() if latest_modified else None,
            "tables": cursor_tables,
        }
        native_revision = hashlib.sha256(_canonical_bytes(cursor)).hexdigest()
        captured_at = datetime.now(UTC)
        return FeishuObjectSnapshot(
            body=body,
            media_type="application/vnd.feishu.bitable+json",
            native_revision=native_revision,
            modified_at=latest_modified,
            captured_at=captured_at,
            event_time=latest_modified,
            source_hash=source_hash,
        )

    async def refresh(self, source: SourceRef, access: AccessContext) -> RawArtifact:
        return await self.fetch(source, access)

    async def _read_tables(
        self,
        app_token: str,
        access: AccessContext,
    ) -> list[JsonObject]:
        return await self._paginate(
            lambda page_token: self._transport.list_bitable_tables(
                access=access,
                app_token=app_token,
                page_size=100,
                page_token=page_token,
            )
        )

    async def _read_fields(
        self,
        app_token: str,
        table_id: str,
        access: AccessContext,
    ) -> list[JsonObject]:
        return await self._paginate(
            lambda page_token: self._transport.list_bitable_fields(
                access=access,
                app_token=app_token,
                table_id=table_id,
                page_size=100,
                page_token=page_token,
            )
        )

    async def _read_records(
        self,
        app_token: str,
        table_id: str,
        access: AccessContext,
    ) -> list[JsonObject]:
        return await self._paginate(
            lambda page_token: self._transport.search_bitable_records(
                access=access,
                app_token=app_token,
                table_id=table_id,
                page_size=500,
                page_token=page_token,
            )
        )

    async def _paginate(
        self,
        fetch_page: Callable[[str | None], Awaitable[JsonObject]],
    ) -> list[JsonObject]:
        items: list[JsonObject] = []
        page_token: str | None = None
        seen_page_tokens: set[str] = set()
        page_count = 0
        while True:
            page_count += 1
            if page_count > _MAX_PAGES_PER_LISTING:
                raise malformed_connector_response(ConnectorKind.FEISHU_BITABLE)
            data = await fetch_page(page_token)
            if not isinstance(data, dict):
                raise malformed_connector_response(ConnectorKind.FEISHU_BITABLE)
            items.extend(_items(data))
            if data.get("has_more") is not True:
                return items
            next_page = data.get("page_token")
            if not isinstance(next_page, str) or not next_page:
                raise malformed_connector_response(ConnectorKind.FEISHU_BITABLE)
            if next_page in seen_page_tokens:
                raise malformed_connector_response(ConnectorKind.FEISHU_BITABLE)
            seen_page_tokens.add(next_page)
            page_token = next_page

    def _validate_source(self, source: SourceRef, access: AccessContext) -> None:
        if source.connector_name is not self.kind:
            raise ValueError("source connector does not match FeishuBitableConnector")
        if source.tenant_key != access.tenant_key:
            raise ValueError("source tenant does not match access tenant")

    def _ambiguous_empty(self, source_locator: str) -> ConnectorError:
        return ConnectorError(
            ConnectorFailure(
                connector_name=self.kind,
                code=ConnectorFailureCode.AMBIGUOUS_EMPTY,
                source_locator=source_locator,
                retryable=False,
                occurred_at=datetime.now(UTC),
                correlation_id=uuid4(),
            )
        )
