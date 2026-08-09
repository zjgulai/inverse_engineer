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
from app.connectors.feishu.transport import FeishuReadTransport, JsonObject, JsonValue
from app.identity.contracts import AccessContext

_MAX_PAGES_PER_LISTING = 10_000


def _object(parent: JsonObject, key: str) -> JsonObject:
    value = parent.get(key)
    if not isinstance(value, dict):
        raise malformed_connector_response(ConnectorKind.FEISHU_DOCX)
    return value


def _string(parent: JsonObject, key: str) -> str:
    value = parent.get(key)
    if not isinstance(value, str) or not value.strip():
        raise malformed_connector_response(ConnectorKind.FEISHU_DOCX)
    return value


def _revision(parent: JsonObject) -> int:
    value = parent.get("revision_id")
    if not isinstance(value, int) or isinstance(value, bool) or value < 1:
        raise malformed_connector_response(ConnectorKind.FEISHU_DOCX)
    return value


def _items(parent: JsonObject) -> list[JsonValue]:
    value = parent.get("items")
    if not isinstance(value, list):
        raise malformed_connector_response(ConnectorKind.FEISHU_DOCX)
    return value


def _canonical_body(document: JsonObject, blocks: list[JsonValue]) -> bytes:
    payload = {
        "blocks": blocks,
        "document_id": _string(document, "document_id"),
        "title": _string(document, "title"),
    }
    return json.dumps(
        payload,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


class FeishuDocxConnector:
    kind = ConnectorKind.FEISHU_DOCX

    def __init__(
        self,
        *,
        transport: FeishuReadTransport,
        approved_root_ids: frozenset[str],
        source_verifier: SourceIdentityVerifier,
        max_consistency_attempts: int = 3,
    ) -> None:
        if max_consistency_attempts < 1:
            raise ValueError("max_consistency_attempts must be positive")
        self._transport = transport
        self._approved_root_ids = approved_root_ids
        self._source_verifier = source_verifier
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
        seen: set[str] = set()
        query = request.query.casefold()
        for document_id in request.approved_root_external_ids:
            if document_id in seen:
                continue
            seen.add(document_id)
            data = await self._transport.get_docx_document(
                access=request.access,
                document_id=document_id,
            )
            document = _object(data, "document")
            title = _string(document, "title")
            if query != "*" and query not in title.casefold():
                continue
            external_id = _string(document, "document_id")
            discovered.append(
                DiscoveredSource(
                    tenant_key=request.access.tenant_key,
                    external_id=external_id,
                    connector_name=self.kind,
                    source_locator=f"docx://{external_id}",
                    source_tier=SourceTier.T1,
                    resource_external_id=f"docx:{external_id}",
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
            before = _object(
                await self._transport.get_docx_document(
                    access=access,
                    document_id=external_id,
                ),
                "document",
            )
            if _string(before, "document_id") != external_id:
                raise malformed_connector_response(
                    self.kind,
                    f"docx://{external_id}",
                )
            blocks = await self._read_blocks(external_id, access)
            after = _object(
                await self._transport.get_docx_document(
                    access=access,
                    document_id=external_id,
                ),
                "document",
            )
            if _string(after, "document_id") != external_id:
                raise malformed_connector_response(
                    self.kind,
                    f"docx://{external_id}",
                )
            before_revision = _revision(before)
            after_revision = _revision(after)
            if before_revision != after_revision:
                continue
            body = _canonical_body(after, blocks)
            source_hash = hashlib.sha256(body).hexdigest()
            captured_at = datetime.now(UTC)
            return FeishuObjectSnapshot(
                body=body,
                media_type="application/vnd.feishu.docx+json",
                native_revision=str(after_revision),
                modified_at=None,
                captured_at=captured_at,
                event_time=None,
                source_hash=source_hash,
            )
        raise ConnectorError(
            ConnectorFailure(
                connector_name=self.kind,
                code=ConnectorFailureCode.STALE_REVISION,
                source_locator=f"docx://{external_id}",
                retryable=True,
                occurred_at=datetime.now(UTC),
                correlation_id=uuid4(),
            )
        )

    async def refresh(self, source: SourceRef, access: AccessContext) -> RawArtifact:
        return await self.fetch(source, access)

    async def _read_blocks(
        self,
        document_id: str,
        access: AccessContext,
    ) -> list[JsonValue]:
        blocks: list[JsonValue] = []
        page_token: str | None = None
        seen_page_tokens: set[str] = set()
        page_count = 0
        while True:
            page_count += 1
            if page_count > _MAX_PAGES_PER_LISTING:
                raise malformed_connector_response(
                    ConnectorKind.FEISHU_DOCX,
                    f"docx://{document_id}",
                )
            data = await self._transport.list_docx_blocks(
                access=access,
                document_id=document_id,
                page_size=500,
                page_token=page_token,
                document_revision_id=-1,
            )
            blocks.extend(_items(data))
            has_more = data.get("has_more")
            if has_more is not True:
                return blocks
            next_page = data.get("page_token")
            if not isinstance(next_page, str) or not next_page:
                raise malformed_connector_response(
                    ConnectorKind.FEISHU_DOCX,
                    f"docx://{document_id}",
                )
            if next_page in seen_page_tokens:
                raise malformed_connector_response(
                    ConnectorKind.FEISHU_DOCX,
                    f"docx://{document_id}",
                )
            seen_page_tokens.add(next_page)
            page_token = next_page

    def _validate_source(self, source: SourceRef, access: AccessContext) -> None:
        if source.connector_name is not self.kind:
            raise ValueError("source connector does not match FeishuDocxConnector")
        if source.tenant_key != access.tenant_key:
            raise ValueError("source tenant does not match access tenant")
