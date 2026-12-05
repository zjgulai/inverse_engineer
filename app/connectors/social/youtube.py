from __future__ import annotations

from app.connectors.contracts import DiscoveredSource, DiscoveryRequest, RawArtifact, SourceRef
from app.connectors.errors import malformed_connector_response
from app.connectors.social.base import PublicSocialConnector
from app.identity.contracts import AccessContext


class YouTubeConnector(PublicSocialConnector):
    platform = "youtube"

    async def discover(self, request: DiscoveryRequest) -> list[DiscoveredSource]:
        if self.kind not in request.connector_names:
            return []
        self._require_available("discover")

        discovered: list[DiscoveredSource] = []
        roots = request.approved_root_external_ids or ("global",)
        for root in roots:
            self._consume_quota(1)
            payload = await self._request_json(
                "/youtube/search",
                {"query": request.query, "root": root},
            )
            discovered.extend(
                await self._parse_discovery_payload(request, payload, root=root)
            )
            if len(discovered) >= request.limit:
                break
        return discovered[: request.limit]

    async def fetch(self, source: SourceRef, access: AccessContext) -> RawArtifact:
        source = await super()._prepare_fetch(source, access)
        post_id = self._post_id_from_source(source)
        payload = await self._request_json(
            f"/youtube/videos/{post_id}",
            {},
        )
        metrics = payload.get("metrics")
        if not isinstance(metrics, dict):
            raise malformed_connector_response(self.kind, source.source_locator)
        return self._to_artifact(
            source=source,
            payload={
                "metrics": metrics,
                "observed_at": payload.get("published_at"),
                "platform": self.platform,
                "window": payload.get("window"),
            },
            observed_at=self._parse_observed_at(payload.get("published_at")),
        )

    async def _parse_discovery_payload(
        self,
        request: DiscoveryRequest,
        payload: dict[str, object],
        *,
        root: str,
    ) -> list[DiscoveredSource]:
        items = payload.get("items")
        if not isinstance(items, list):
            return []
        discovered: list[DiscoveredSource] = []
        query = request.query.casefold()
        for item in items:
            if not isinstance(item, dict):
                continue
            item_id = item.get("video_id")
            if not isinstance(item_id, str) or not item_id.strip():
                continue
            post_id = item_id.strip()
            snippet = item.get("snippet")
            title = ""
            if isinstance(snippet, dict):
                title = self._read_string(snippet.get("title"), "")
            if query != "*" and query not in title.casefold():
                continue
            source_locator = self._read_string(
                item.get("url"),
                f"https://www.youtube.com/watch?v={post_id}",
            )
            discovered.append(
                self._discovered_source(
                    request,
                    post_id=post_id,
                    source_locator=source_locator,
                    root_external_id=f"{self.platform}:{root}" if root else None,
                )
            )
        return discovered
