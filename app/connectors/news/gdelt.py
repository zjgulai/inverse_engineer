from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from urllib.parse import urlencode, urlparse

from app.connectors.contracts import (
    ArtifactState,
    ConnectorKind,
    DiscoveredSource,
    DiscoveryRequest,
    RawArtifact,
    RevisionCursor,
    SourceRef,
    SourceTier,
    require_resolved_source,
)
from app.connectors.errors import (
    ConnectorFailureCode,
    connector_failure_error,
    malformed_connector_response,
)
from app.connectors.http_policy import ExternalConnectorHTTPPolicy
from app.identity.contracts import AccessContext

_GDELT_ENDPOINT = "https://api.gdeltproject.org/api/v2/doc/doc"


def _is_http_url(raw: str) -> bool:
    try:
        parsed = urlparse(raw)
    except Exception:
        return False
    return parsed.scheme in {"http", "https"} and bool(parsed.netloc)


def _publisher_source_id(url: str) -> str:
    digest = hashlib.sha256(url.encode("utf-8")).hexdigest()[:24]
    return f"gdelt:{digest}"


def _parse_iso_datetime(value: str | None) -> datetime | None:
    if not isinstance(value, str):
        return None
    normalized = value.replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed


def _collect_records(payload: object) -> list[dict[str, object]]:
    if not isinstance(payload, dict):
        return []
    articles = payload.get("articles")
    if not isinstance(articles, list):
        return []
    return [item for item in articles if isinstance(item, dict)]


class NewsConnector:
    kind = ConnectorKind.NEWS

    def __init__(
        self,
        *,
        policy: ExternalConnectorHTTPPolicy,
        max_records: int = 20,
    ) -> None:
        if max_records < 1:
            raise ValueError("max_records must be positive")
        self._policy = policy
        self._max_records = max_records

    async def discover(self, request: DiscoveryRequest) -> list[DiscoveredSource]:
        if self.kind not in request.connector_names or not request.approved_root_external_ids:
            return []
        query = request.query.casefold()
        discovered: list[DiscoveredSource] = []
        for seed in request.approved_root_external_ids:
            if len(discovered) >= request.limit:
                break
            records = await self._search_news(seed, query)
            for record in records:
                if len(discovered) >= request.limit:
                    break
                url = record.get("url")
                if not isinstance(url, str) or not _is_http_url(url):
                    continue
                seen_at = record.get("seendate")
                _event_time = _parse_iso_datetime(
                    seen_at if isinstance(seen_at, str) else None
                )
                title = record.get("title")
                if query != "*" and isinstance(title, str):
                    if query not in title.casefold():
                        continue
                del _event_time
                source_id = _publisher_source_id(url)
                discovered.append(
                    DiscoveredSource(
                        tenant_key=request.access.tenant_key,
                        external_id=source_id,
                        connector_name=self.kind,
                        source_locator=url,
                        source_tier=SourceTier.T4,
                        resource_external_id=source_id,
                        root_external_id=f"gdelt:{seed}",
                    )
                )
                if len(discovered) >= self._max_records:
                    break
            if len(discovered) >= request.limit:
                break
        return discovered[: request.limit]

    async def fetch(self, source: SourceRef, access: AccessContext) -> RawArtifact:
        source = require_resolved_source(source)
        if source.connector_name is not self.kind:
            raise malformed_connector_response(self.kind, source.source_locator)
        if source.tenant_key != access.tenant_key:
            raise connector_failure_error(
                self.kind,
                ConnectorFailureCode.FORBIDDEN,
                source.source_locator,
            )
        return RawArtifact(
            source=source,
            state=ArtifactState.FORBIDDEN,
            revision=RevisionCursor(
                native_revision=None,
                modified_at=None,
                content_sha256=None,
            ),
            media_type="text/plain",
            body=None,
            captured_at=datetime.now(UTC),
            event_time=None,
            source_hash=None,
        )

    async def refresh(self, source: SourceRef, access: AccessContext) -> RawArtifact:
        return await self.fetch(source, access)

    async def _search_news(self, seed: str, query: str) -> list[dict[str, object]]:
        parts: list[str] = [seed] if seed else []
        if query != "*":
            parts.append(query)
        composed = " ".join(parts)
        query_args = {
            "query": composed,
            "mode": "ArtList",
            "format": "JSON",
            "maxrecords": self._max_records,
        }
        query_url = f"{_GDELT_ENDPOINT}?{urlencode(query_args)}"
        try:
            result = await self._policy.fetch(
                query_url,
                expected_content_types=("application/json",),
            )
        except Exception as exc:
            raise connector_failure_error(
                self.kind,
                ConnectorFailureCode.SOURCE_UNAVAILABLE,
                query_url,
            ) from exc
        try:
            payload = json.loads(result.body.decode("utf-8"))
        except json.JSONDecodeError as exc:
            raise malformed_connector_response(self.kind, query_url) from exc
        return _collect_records(payload)
