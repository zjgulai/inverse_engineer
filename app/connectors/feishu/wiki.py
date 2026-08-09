from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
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
from app.connectors.feishu.objects import FeishuObjectReader
from app.connectors.feishu.transport import FeishuReadTransport, JsonObject
from app.identity.contracts import AccessContext

_MAX_PAGES_PER_LISTING = 10_000


def _object(parent: JsonObject, key: str) -> JsonObject:
    value = parent.get(key)
    if not isinstance(value, dict):
        raise malformed_connector_response(ConnectorKind.FEISHU_WIKI)
    return value


def _string(parent: JsonObject, key: str) -> str:
    value = parent.get(key)
    if not isinstance(value, str) or not value.strip():
        raise malformed_connector_response(ConnectorKind.FEISHU_WIKI)
    return value


def _items(parent: JsonObject) -> list[JsonObject]:
    value = parent.get("items")
    if not isinstance(value, list) or not all(isinstance(item, dict) for item in value):
        raise malformed_connector_response(ConnectorKind.FEISHU_WIKI)
    return [item for item in value if isinstance(item, dict)]


def _canonical_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


def _event_time(node: JsonObject) -> datetime | None:
    raw = node.get("obj_edit_time")
    if raw is None:
        return None
    if not isinstance(raw, (str, int)) or isinstance(raw, bool):
        raise malformed_connector_response(ConnectorKind.FEISHU_WIKI)
    try:
        seconds = int(raw)
    except ValueError as exc:
        raise malformed_connector_response(ConnectorKind.FEISHU_WIKI) from exc
    if seconds < 0:
        raise malformed_connector_response(ConnectorKind.FEISHU_WIKI)
    return datetime.fromtimestamp(seconds, tz=UTC)


def _node_locator(space_id: str, node: JsonObject) -> str:
    node_token = _string(node, "node_token")
    parent = node.get("parent_node_token")
    if parent is None:
        return f"wiki://{space_id}/{node_token}"
    if not isinstance(parent, str) or not parent.strip():
        raise malformed_connector_response(ConnectorKind.FEISHU_WIKI)
    return f"wiki://{space_id}/{parent}/{node_token}"


class FeishuWikiConnector:
    kind = ConnectorKind.FEISHU_WIKI

    def __init__(
        self,
        *,
        transport: FeishuReadTransport,
        approved_root_ids: frozenset[str],
        source_verifier: SourceIdentityVerifier,
        object_readers: Mapping[str, FeishuObjectReader],
    ) -> None:
        self._transport = transport
        self._approved_root_ids = approved_root_ids
        self._source_verifier = source_verifier
        self._object_readers = dict(object_readers)

    async def discover(self, request: DiscoveryRequest) -> list[DiscoveredSource]:
        if self.kind not in request.connector_names or not request.approved_root_external_ids:
            return []
        require_requested_roots(
            connector_name=self.kind,
            configured=self._approved_root_ids,
            requested=request.approved_root_external_ids,
        )
        allowed_spaces = set(request.approved_root_external_ids)
        spaces = await self._read_spaces(request.access)
        discovered: list[DiscoveredSource] = []
        query = request.query.casefold()
        for space in spaces:
            space_id = _string(space, "space_id")
            if space_id not in allowed_spaces:
                continue
            nodes = await self._read_nodes(space_id, request.access)
            for node in nodes:
                title = _string(node, "title")
                if query != "*" and query not in title.casefold():
                    continue
                node_token = _string(node, "node_token")
                discovered.append(
                    DiscoveredSource(
                        tenant_key=request.access.tenant_key,
                        external_id=f"{space_id}:{node_token}",
                        connector_name=self.kind,
                        source_locator=_node_locator(space_id, node),
                        source_tier=SourceTier.T1,
                        resource_external_id=f"wiki:{space_id}:{node_token}",
                        root_external_id=f"wiki-space:{space_id}",
                    )
                )
                if len(discovered) >= request.limit:
                    return discovered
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
        space_id, separator, node_token = source.external_id.partition(":")
        if not separator or not space_id or not node_token:
            raise ValueError("Wiki external_id must be '<space_id>:<node_token>'")
        node = _object(
            await self._transport.get_wiki_node(
                access=access,
                token=node_token,
                obj_type=None,
            ),
            "node",
        )
        if _string(node, "space_id") != space_id or _string(node, "node_token") != node_token:
            raise malformed_connector_response(
                ConnectorKind.FEISHU_WIKI,
                source.source_locator,
            )
        obj_type = _string(node, "obj_type")
        reader = self._object_readers.get(obj_type)
        if reader is None:
            raise self._unavailable(source)
        snapshot = await reader.read_object(_string(node, "obj_token"), access)
        refreshed_source = source.model_copy(
            update={"source_locator": _node_locator(space_id, node)}
        )
        cursor_payload = {
            "child_revision": snapshot.native_revision,
            "has_child": node.get("has_child"),
            "node_token": node_token,
            "obj_edit_time": node.get("obj_edit_time"),
            "obj_token": _string(node, "obj_token"),
            "obj_type": obj_type,
            "parent_node_token": node.get("parent_node_token"),
            "space_id": space_id,
            "title": _string(node, "title"),
        }
        native_revision = hashlib.sha256(_canonical_bytes(cursor_payload)).hexdigest()
        node_event_time = _event_time(node)
        return RawArtifact(
            source=refreshed_source,
            state=ArtifactState.ACTIVE,
            revision=RevisionCursor(
                native_revision=native_revision,
                modified_at=node_event_time or snapshot.modified_at,
                content_sha256=snapshot.source_hash,
            ),
            media_type=snapshot.media_type,
            body=snapshot.body,
            captured_at=datetime.now(UTC),
            event_time=node_event_time or snapshot.event_time,
            source_hash=snapshot.source_hash,
        )

    async def refresh(self, source: SourceRef, access: AccessContext) -> RawArtifact:
        return await self.fetch(source, access)

    async def _read_spaces(self, access: AccessContext) -> list[JsonObject]:
        spaces: list[JsonObject] = []
        page_token: str | None = None
        seen_page_tokens: set[str] = set()
        page_count = 0
        while True:
            page_count += 1
            if page_count > _MAX_PAGES_PER_LISTING:
                raise malformed_connector_response(ConnectorKind.FEISHU_WIKI)
            data = await self._transport.list_wiki_spaces(
                access=access,
                page_size=50,
                page_token=page_token,
            )
            spaces.extend(_items(data))
            if data.get("has_more") is not True:
                return spaces
            next_page = data.get("page_token")
            if not isinstance(next_page, str) or not next_page:
                raise malformed_connector_response(ConnectorKind.FEISHU_WIKI)
            if next_page in seen_page_tokens:
                raise malformed_connector_response(ConnectorKind.FEISHU_WIKI)
            seen_page_tokens.add(next_page)
            page_token = next_page

    async def _read_nodes(
        self,
        space_id: str,
        access: AccessContext,
    ) -> list[JsonObject]:
        nodes: list[JsonObject] = []
        parents: list[str | None] = [None]
        seen_node_tokens: set[str] = set()
        while parents:
            parent_node_token = parents.pop(0)
            page_token: str | None = None
            seen_page_tokens: set[str] = set()
            page_count = 0
            while True:
                page_count += 1
                if page_count > _MAX_PAGES_PER_LISTING:
                    raise malformed_connector_response(
                        ConnectorKind.FEISHU_WIKI,
                        f"wiki://{space_id}",
                    )
                data = await self._transport.list_wiki_nodes(
                    access=access,
                    space_id=space_id,
                    parent_node_token=parent_node_token,
                    page_size=50,
                    page_token=page_token,
                )
                for node in _items(data):
                    if _string(node, "space_id") != space_id:
                        raise malformed_connector_response(
                            ConnectorKind.FEISHU_WIKI,
                            f"wiki://{space_id}",
                        )
                    node_token = _string(node, "node_token")
                    if node_token in seen_node_tokens:
                        continue
                    seen_node_tokens.add(node_token)
                    nodes.append(node)
                    if node.get("has_child") is True:
                        parents.append(node_token)
                if data.get("has_more") is not True:
                    break
                next_page = data.get("page_token")
                if not isinstance(next_page, str) or not next_page:
                    raise malformed_connector_response(
                        ConnectorKind.FEISHU_WIKI,
                        f"wiki://{space_id}",
                    )
                if next_page in seen_page_tokens:
                    raise malformed_connector_response(
                        ConnectorKind.FEISHU_WIKI,
                        f"wiki://{space_id}",
                    )
                seen_page_tokens.add(next_page)
                page_token = next_page
        return nodes

    def _validate_source(self, source: SourceRef, access: AccessContext) -> None:
        if source.connector_name is not self.kind:
            raise ValueError("source connector does not match FeishuWikiConnector")
        if source.tenant_key != access.tenant_key:
            raise ValueError("source tenant does not match access tenant")

    def _unavailable(self, source: SourceRef) -> ConnectorError:
        return ConnectorError(
            ConnectorFailure(
                connector_name=self.kind,
                code=ConnectorFailureCode.SOURCE_UNAVAILABLE,
                source_locator=source.source_locator,
                retryable=True,
                occurred_at=datetime.now(UTC),
                correlation_id=uuid4(),
            )
        )
