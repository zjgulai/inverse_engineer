from __future__ import annotations

from app.connectors.contracts import DiscoveredSource, DiscoveryRequest, RawArtifact, SourceRef
from app.connectors.errors import malformed_connector_response
from app.connectors.social.base import PublicSocialConnector
from app.identity.contracts import AccessContext


class InstagramConnector(PublicSocialConnector):
    platform = "instagram"
    required_scopes = ("instagram.read_only",)

    async def discover(self, request: DiscoveryRequest) -> list[DiscoveredSource]:
        if self.kind not in request.connector_names:
            return []
        self._require_available("discover")

        valid_roots = tuple(
            root
            for root in request.approved_root_external_ids
            if self._is_boundary_root(root)
        )
        if not valid_roots:
            return []

        discovered: list[DiscoveredSource] = []
        query = request.query.casefold()
        for root in valid_roots:
            self._consume_quota(1)
            payload = await self._request_json(
                "/instagram/search",
                {"query": request.query, "account": root},
            )
            discovered.extend(
                await self._parse_instagram_payload(request, payload, root=root, query=query)
            )
            if len(discovered) >= request.limit:
                break
        return discovered[: request.limit]

    async def fetch(self, source: SourceRef, access: AccessContext) -> RawArtifact:
        source = await super()._prepare_fetch(source, access)
        post_id = self._post_id_from_source(source)
        payload = await self._request_json(
            f"/instagram/posts/{post_id}",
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
                "account_id": payload.get("account_id"),
                "window": payload.get("window"),
            },
            observed_at=self._parse_observed_at(payload.get("published_at")),
        )

    def _is_boundary_root(self, root: str) -> bool:
        prefix, separator, _ = root.partition(":")
        if not separator:
            return False
        return prefix in {"professional", "business"}

    async def _parse_instagram_payload(
        self,
        request: DiscoveryRequest,
        payload: dict[str, object],
        *,
        root: str,
        query: str,
    ) -> list[DiscoveredSource]:
        items = payload.get("items")
        if not isinstance(items, list):
            return []
        discovered: list[DiscoveredSource] = []
        for item in items:
            if not isinstance(item, dict):
                continue
            post_id = self._read_string(item.get("id"), "")
            if not post_id:
                continue
            title = self._read_string(item.get("title"), post_id)
            if query != "*" and query not in title.casefold():
                continue
            discovered.append(
                self._discovered_source(
                    request,
                    post_id=post_id,
                    source_locator=self._read_string(
                        item.get("url"),
                        f"https://www.instagram.com/p/{post_id}",
                    ),
                    root_external_id=f"{self.platform}:{root}",
                )
            )
        return discovered
