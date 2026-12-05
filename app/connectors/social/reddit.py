from __future__ import annotations

from app.connectors.contracts import DiscoveredSource, DiscoveryRequest, RawArtifact, SourceRef
from app.connectors.errors import malformed_connector_response
from app.connectors.social.base import PublicSocialConnector
from app.identity.contracts import AccessContext


class RedditConnector(PublicSocialConnector):
    platform = "reddit"
    requires_commercial_access = True

    async def discover(self, request: DiscoveryRequest) -> list[DiscoveredSource]:
        if self.kind not in request.connector_names:
            return []
        self._require_available("discover")

        self._consume_quota(1)
        payload = await self._request_json(
            "/reddit/search",
            {"query": request.query},
        )
        posts = payload.get("posts")
        if not isinstance(posts, list):
            return []
        query = request.query.casefold()
        discovered: list[DiscoveredSource] = []
        for post in posts:
            if not isinstance(post, dict):
                continue
            post_id = self._read_string(post.get("id"), "")
            title = self._read_string(post.get("title"), post_id)
            if query != "*" and query not in title.casefold():
                continue
            discovered.append(
                self._discovered_source(
                    request,
                    post_id=post_id,
                    source_locator=self._read_string(
                        post.get("url"),
                        f"https://www.reddit.com/{post_id}",
                    ),
                )
            )
            if len(discovered) >= request.limit:
                break
        return discovered[: request.limit]

    async def fetch(self, source: SourceRef, access: AccessContext) -> RawArtifact:
        source = await super()._prepare_fetch(source, access)
        post_id = self._post_id_from_source(source)
        payload = await self._request_json(
            f"/reddit/posts/{post_id}",
            {},
        )
        metrics = payload.get("metrics")
        if not isinstance(metrics, dict):
            raise malformed_connector_response(self.kind, source.source_locator)
        return self._to_artifact(
            source=source,
            payload={
                "metrics": metrics,
                "platform": self.platform,
                "window": payload.get("window"),
            },
            observed_at=self._parse_observed_at(payload.get("published_at")),
        )
