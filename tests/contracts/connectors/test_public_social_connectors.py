from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from uuid import UUID

import httpx
import pytest

from app.connectors.contracts import (
    ArtifactState,
    ConnectorKind,
    DiscoveryRequest,
    SourceRef,
    SourceTier,
)
from app.connectors.errors import ConnectorError, ConnectorFailureCode
from app.connectors.social import (
    InstagramConnector,
    PinterestConnector,
    RedditConnector,
    TikTokConnector,
    YouTubeConnector,
)
from app.connectors.social.base import SocialCredential
from app.identity.contracts import AccessContext

TENANT_ID = UUID("00000000-0000-4000-8000-000000000401")
OTHER_TENANT_ID = UUID("00000000-0000-4000-8000-000000000402")
USER_ID = UUID("00000000-0000-4000-8000-000000000403")
SOURCE_ID = UUID("00000000-0000-4000-8000-000000000404")


def _access(tenant_key: str = "tenant-a") -> AccessContext:
    return AccessContext(
        tenant_key=tenant_key,
        tenant_id=TENANT_ID if tenant_key == "tenant-a" else OTHER_TENANT_ID,
        user_id=USER_ID,
        chat_principal_id=None,
        credential_id=None,
        acl_epoch=1,
    )


def _discovery_request(
    *,
    query: str,
    connector_kind=ConnectorKind.PUBLIC_SOCIAL,
    roots: tuple[str, ...] = (),
    limit: int = 10,
) -> DiscoveryRequest:
    return DiscoveryRequest(
        access=_access(),
        query=query,
        connector_names=(connector_kind,),
        approved_root_external_ids=roots,
        limit=limit,
    )


def _source(
    platform: str,
    post_id: str,
    *,
    tenant_key: str = "tenant-a",
) -> SourceRef:
    return SourceRef(
        tenant_key=tenant_key,
        external_id=f"{platform}:{post_id}",
        source_id=SOURCE_ID,
        connector_name=ConnectorKind.PUBLIC_SOCIAL,
        source_locator=f"https://{platform}.example.com/{post_id}",
        source_tier=SourceTier.T4,
        resource_id=None,
        root_source_id=None,
    )


def _social_client(
    handler: Callable[[httpx.Request], httpx.Response],
) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        base_url="https://social.api",
        transport=httpx.MockTransport(handler),
    )


def _default_credential(
    *,
    credential_present: bool = True,
    oauth_expires_at: datetime | None = None,
    scopes: frozenset[str] | None = None,
    account_scopes: frozenset[str] | None = None,
    authorized: bool = True,
    commercial_access: bool = False,
) -> SocialCredential:
    return SocialCredential(
        credential_present=credential_present,
        oauth_expires_at=oauth_expires_at,
        scopes=scopes if scopes is not None else frozenset(),
        account_scopes=account_scopes if account_scopes is not None else frozenset(),
        authorized=authorized,
        commercial_access=commercial_access,
    )


@pytest.mark.parametrize(
    "factory,credential,expected_detail",
    [
        (
            YouTubeConnector,
            SocialCredential(credential_present=False),
            "missing credentials",
        ),
        (
            InstagramConnector,
            SocialCredential(scopes=frozenset({"other"})),
            "missing scope: instagram.read_only",
        ),
        (
            TikTokConnector,
            SocialCredential(authorized=False),
            "connector is not authorized",
        ),
        (
            PinterestConnector,
            SocialCredential(account_scopes=frozenset({"other"})),
            "missing account scope: pinterest.account",
        ),
        (
            RedditConnector,
            SocialCredential(commercial_access=False),
            "commercial use is not approved",
        ),
    ],
)
@pytest.mark.asyncio
async def test_preflight_returns_expected_limitations(
    factory,
    credential: SocialCredential,
    expected_detail: str,
) -> None:
    def _handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={})

    client = _social_client(_handler)
    connector = factory(client=client, credential=credential)
    try:
        capability = connector.preflight()
        assert not capability.available
        assert any(item.detail == expected_detail for item in capability.limitations)
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_preflight_flags_policy_disabled_and_quota_exhaustion() -> None:
    def _handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={})

    client = _social_client(_handler)
    quota_connector = YouTubeConnector(
        client=client,
        credential=_default_credential(),
        quota_remaining=0,
    )
    policy_connector = YouTubeConnector(
        client=client,
        credential=_default_credential(),
        policy_enabled=False,
    )
    try:
        assert quota_connector.preflight().limitations[0].detail == "quota exhausted"
        assert (
            policy_connector.preflight().limitations[0].detail
            == "social connector policy is disabled"
        )
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_youtube_discovery_and_fetch_observe_quota_accounting() -> None:
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path == "/youtube/search":
            payload = {"items": [{"video_id": "v1", "snippet": {"title": "launch review"}}]}
            return httpx.Response(
                200,
                json=payload,
                headers={"content-type": "application/json"},
            )
        return httpx.Response(404, text="missing")

    client = _social_client(handler)
    connector = YouTubeConnector(
        client=client,
        credential=_default_credential(),
        quota_remaining=1,
    )
    try:
        found = await connector.discover(
            _discovery_request(query="launch", roots=("accountA",))
        )
        assert len(found) == 1
        assert len(calls) == 1

        source = _source("youtube", "v1")
        with pytest.raises(ConnectorError) as captured:
            await connector.fetch(source, _access())
        assert captured.value.failure.code is ConnectorFailureCode.SOURCE_UNAVAILABLE
        assert len(calls) == 1
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_instagram_discovery_respects_professional_business_roots() -> None:
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        payload = {"items": [{"id": "inst-1", "title": "update"}]}
        return httpx.Response(
            200,
            json=payload,
            headers={"content-type": "application/json"},
        )

    client = _social_client(handler)
    connector = InstagramConnector(
        client=client,
        credential=_default_credential(scopes=frozenset({"instagram.read_only"})),
    )
    try:
        found = await connector.discover(
            _discovery_request(
                query="update",
                roots=("user:abc", "business:alpha", "professional:brand"),
            )
        )
        assert len(found) == 2
        assert {value.root_external_id for value in found} == {
            "instagram:business:alpha",
            "instagram:professional:brand",
        }
        assert calls == [
            "https://social.api/instagram/search?query=update&account=business%3Aalpha",
            "https://social.api/instagram/search?query=update&account=professional%3Abrand",
        ]
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_tiktok_and_pinterest_require_auth_and_account_scope_preflight() -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={})

    client = _social_client(handler)
    tiktok = TikTokConnector(
        client=client,
        credential=_default_credential(authorized=False),
    )
    pinterest = PinterestConnector(
        client=client,
        credential=_default_credential(account_scopes=frozenset({"other"})),
    )
    try:
        tiktok_capability = tiktok.preflight()
        pinterest_capability = pinterest.preflight()
        assert not tiktok_capability.available
        assert tiktok_capability.limitations[0].detail == "connector is not authorized"
        assert not pinterest_capability.available
        assert (
            pinterest_capability.limitations[0].detail
            == "missing account scope: pinterest.account"
        )
        with pytest.raises(ConnectorError):
            await tiktok.discover(_discovery_request(query="tiktok"))
        with pytest.raises(ConnectorError):
            await pinterest.discover(_discovery_request(query="pin", roots=("acct1",)))
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_reddit_requires_commercial_access_for_discovery_and_fetch() -> None:
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path == "/reddit/search":
            return httpx.Response(
                200,
                json={"posts": [{"id": "post-1", "title": "market"}]},
                headers={"content-type": "application/json"},
            )
        if request.url.path == "/reddit/posts/post-1":
            return httpx.Response(
                200,
                json={
                    "metrics": {"score": 10},
                    "published_at": "2026-08-03T12:00:00Z",
                },
                headers={"content-type": "application/json"},
            )
        return httpx.Response(404, text="missing")

    client = _social_client(handler)
    disallowed = RedditConnector(
        client=client,
        credential=_default_credential(commercial_access=False),
    )
    allowed = RedditConnector(
        client=client,
        credential=_default_credential(commercial_access=True),
    )
    try:
        assert not disallowed.preflight().available
        with pytest.raises(ConnectorError):
            await disallowed.discover(_discovery_request(query="market", limit=5))

        found = await allowed.discover(_discovery_request(query="market", limit=5))
        assert len(found) == 1
        assert calls == ["/reddit/search"]

        source = _source("reddit", "post-1")
        artifact = await allowed.fetch(source, _access())
        assert artifact.state is ArtifactState.ACTIVE
        assert artifact.event_time == datetime(
            2026,
            8,
            3,
            12,
            0,
            0,
            tzinfo=UTC,
        )
    finally:
        await client.aclose()
