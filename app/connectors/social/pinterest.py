from __future__ import annotations

from app.connectors.contracts import DiscoveredSource, DiscoveryRequest, RawArtifact, SourceRef
from app.connectors.errors import malformed_connector_response
from app.connectors.social.base import PublicSocialConnector
from app.identity.contracts import AccessContext


class PinterestConnector(PublicSocialConnector):
    platform = "pinterest"
    required_account_scopes = ("pinterest.account",)

    async def discover(self, request: DiscoveryRequest) -> list[DiscoveredSource]:
        if self.kind not in request.connector_names:
            return []
        self._require_available("discover")
        if not request.approved_root_external_ids:
            return []

        discovered: list[DiscoveredSource] = []
        for root in request.approved_root_external_ids:
            self._consume_quota(1)
            payload = await self._request_json(
                "/pinterest/search",
                {"query": request.query, "account": root},
            )
            discovered.extend(await self._parse_payload(request, payload, root=root))
            if len(discovered) >= request.limit:
                break
        return discovered[: request.limit]

    async def fetch(self, source: SourceRef, access: AccessContext) -> RawArtifact:
        source = await super()._prepare_fetch(source, access)
        post_id = self._post_id_from_source(source)
        payload = await self._request_json(
            f"/pinterest/pins/{post_id}",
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

    async def _parse_payload(
        self,
        request: DiscoveryRequest,
        payload: dict[str, object],
        *,
        root: str,
    ) -> list[DiscoveredSource]:
        records = payload.get("pins")
        if not isinstance(records, list):
            return []
        discovered: list[DiscoveredSource] = []
        query = request.query.casefold()
        for item in records:
            if not isinstance(item, dict):
                continue
            post_id = self._read_string(item.get("id"), "")
            title = self._read_string(item.get("title"), post_id)
            if query != "*" and query not in title.casefold():
                continue
            discovered.append(
                self._discovered_source(
                    request,
                    post_id=post_id,
                    source_locator=self._read_string(
                        item.get("url"),
                        f"https://www.pinterest.com/pin/{post_id}",
                    ),
                    root_external_id=f"{self.platform}:{root}",
                )
            )
        return discovered
