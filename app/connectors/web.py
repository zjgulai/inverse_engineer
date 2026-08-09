from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from urllib.parse import urljoin, urlsplit, urlunsplit
from xml.etree import ElementTree

import httpx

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
from app.connectors.errors import malformed_connector_response
from app.connectors.http_policy import ExternalConnectorHTTPPolicy, HttpPolicyResult
from app.identity.contracts import AccessContext

_SITEMAP_CANDIDATE_PATHS = ("/sitemap.xml", "/sitemap_index.xml")


def _normalize_host(raw: str) -> str:
    parsed = urlsplit(_normalize_url(raw))
    host = parsed.hostname
    if host is None:
        raise ValueError(f"seed must include host: {raw!r}")
    return host.casefold()


def _normalize_url(raw: str) -> str:
    value = raw.strip()
    if "://" not in value:
        value = f"https://{value}"
    parsed = urlsplit(value)
    if parsed.hostname is None or parsed.scheme not in {"http", "https"}:
        raise ValueError(f"unsupported URL: {raw!r}")
    path = parsed.path or "/"
    normalized = parsed._replace(path=path.rstrip("/") or "/", fragment="")
    return urlunsplit(
        (
            normalized.scheme,
            normalized.netloc,
            normalized.path,
            normalized.query,
            "",
        )
    )


def _canonical_url(raw: str) -> str:
    parsed = httpx.URL(raw)
    return str(
        parsed.copy_with(
            fragment=None,
            query=parsed.query.decode("utf-8"),
        )
    )


def _parse_http_timestamp(value: str | None) -> datetime | None:
    if value is None:
        return None
    parsed = parsedate_to_datetime(value)
    if parsed is None:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed


def _extract_loc_urls(xml_text: str) -> list[str]:
    try:
        root = ElementTree.fromstring(xml_text)
    except ElementTree.ParseError:
        return []
    locations: list[str] = []
    for element in root.iter():
        if element.tag.endswith("loc") and element.text:
            locations.append(element.text.strip())
    return locations


class WebPageConnector:
    kind = ConnectorKind.WEB_PAGE

    def __init__(
        self,
        *,
        http_policy: ExternalConnectorHTTPPolicy,
        max_discovery_links: int = 40,
    ) -> None:
        self._policy = http_policy
        self._max_discovery_links = max_discovery_links

    async def discover(self, request: DiscoveryRequest) -> list[DiscoveredSource]:
        if self.kind not in request.connector_names:
            return []
        if not request.approved_root_external_ids:
            return []
        query = request.query.casefold()
        discovered: list[DiscoveredSource] = []
        limit = request.limit
        for raw_root in request.approved_root_external_ids:
            if len(discovered) >= limit:
                break
            try:
                root_url = _normalize_url(raw_root)
            except ValueError:
                continue
            hosts = {_normalize_host(raw_root)}
            candidates = await self._discover_from_root(root_url, hosts)
            for locator in candidates:
                if len(discovered) >= limit:
                    break
                if self._matches_query(query, locator):
                    discovered.append(
                        DiscoveredSource(
                            tenant_key=request.access.tenant_key,
                            external_id=locator,
                            connector_name=self.kind,
                            source_locator=locator,
                            source_tier=SourceTier.T1,
                            resource_external_id=f"web:{locator}",
                            root_external_id=f"web:{httpx.URL(locator).host}",
                        )
                    )
        return discovered[:limit]

    async def fetch(self, source: SourceRef, access: AccessContext) -> RawArtifact:
        source = require_resolved_source(source)
        if source.connector_name is not self.kind:
            raise malformed_connector_response(self.kind, source.source_locator)
        result = await self._policy.fetch(
            source.source_locator,
            expected_content_types=(
                "text/html",
                "text/plain",
            ),
        )
        return self._to_artifact(source, result, access)

    async def refresh(self, source: SourceRef, access: AccessContext) -> RawArtifact:
        return await self.fetch(source, access)

    async def _discover_from_root(
        self,
        root_url: str,
        allowed_hosts: set[str],
    ) -> list[str]:
        discovered: list[str] = []
        seed = _discover_urls(root_url)
        for sitemap in _sitemap_urls(root_url):
            seed.append(sitemap)
        for location in seed[: self._max_discovery_links]:
            if _normalize_host(location) not in allowed_hosts:
                continue
            try:
                result = await self._policy.fetch(
                    location,
                    expected_content_types=("text/html", "text/plain"),
                )
            except Exception:
                continue
            discovered.extend(_collect_hrefs(result.body.decode("utf-8", errors="replace")))
            discovered.append(location)
        deduped: list[str] = []
        seen: set[str] = set()
        for item in discovered:
            if item in seen:
                continue
            host = _normalize_host(item)
            if host not in allowed_hosts:
                continue
            deduped.append(item)
            seen.add(item)
        return deduped[: self._max_discovery_links]

    def _to_artifact(
        self,
        source: SourceRef,
        result: HttpPolicyResult,
        access: AccessContext,
    ) -> RawArtifact:
        del access
        body = result.body
        source_hash = hashlib.sha256(body).hexdigest()
        revision_payload = {
            "content_type": result.content_type,
            "etag": result.etag,
            "final_url": result.final_url,
            "len": len(body),
            "status_code": result.status_code,
        }
        native_revision = hashlib.sha256(
            json.dumps(revision_payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
        ).hexdigest()
        modified_at = _parse_http_timestamp(
            result.headers.get("last-modified") if result.headers else None
        )
        return RawArtifact(
            source=source,
            state=ArtifactState.ACTIVE,
            revision=RevisionCursor(
                native_revision=native_revision,
                modified_at=modified_at,
                content_sha256=source_hash,
            ),
            media_type=result.content_type or "text/html",
            body=body,
            captured_at=datetime.now(UTC),
            event_time=modified_at,
            source_hash=source_hash,
        )

    @staticmethod
    def _matches_query(query: str, value: str) -> bool:
        return query == "*" or query in value.lower()


def _discover_urls(base_url: str) -> list[str]:
    result = []
    base = urlsplit(base_url)
    prefixes = [base.path.rstrip("/") or "/"]
    for path in prefixes:
        result.append(
            urlunsplit(
                (
                    base.scheme,
                    base.netloc,
                    path,
                    "",
                    "",
                )
            )
        )
    return result


def _sitemap_urls(base_url: str) -> list[str]:
    return [urljoin(base_url, path) for path in _SITEMAP_CANDIDATE_PATHS]


def _collect_hrefs(html: str) -> list[str]:
    values: list[str] = []
    lower = html.lower()
    start = 0
    while True:
        found = lower.find('href="', start)
        if found < 0:
            found = lower.find("href='", start)
            if found < 0:
                break
            quote = "'"
        else:
            quote = '"'
        start = found + len("href=") + 1
        end = lower.find(quote, start)
        if end < 0:
            break
        raw = html[start:end]
        if raw.startswith("mailto:") or raw.startswith("javascript:"):
            start = end + 1
            continue
        if raw.startswith("http://") or raw.startswith("https://"):
            values.append(raw)
        start = end + 1
    return values
