import json
from collections.abc import Awaitable, Callable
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
from app.connectors.filings.sec import OfficialFilingConnector
from app.connectors.http_policy import ExternalConnectorHTTPPolicy
from app.connectors.news.gdelt import NewsConnector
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


def _source(
    *,
    connector_name: ConnectorKind,
    external_id: str,
    source_locator: str,
    tenant_key: str = "tenant-a",
) -> SourceRef:
    return SourceRef(
        tenant_key=tenant_key,
        external_id=external_id,
        source_id=SOURCE_ID,
        connector_name=connector_name,
        source_locator=source_locator,
        source_tier=(
            SourceTier.T2 if connector_name is ConnectorKind.OFFICIAL_FILING else SourceTier.T4
        ),
        resource_id=None,
        root_source_id=None,
    )


async def _no_sleep(_: float) -> None:
    return None


def _policy(
    handler: Callable[[httpx.Request], httpx.Response],
    *,
    approved_hosts: frozenset[str],
    resolver: Callable[[str], list[tuple]] | None = None,
    sleep: Callable[[float], Awaitable[None]] = _no_sleep,
    max_redirects: int = 3,
    max_attempts: int = 2,
    max_body_bytes: int = 64,
    connector_name: ConnectorKind = ConnectorKind.WEB_PAGE,
    allowed_content_types: tuple[str, ...] = ("text/html",),
) -> tuple[ExternalConnectorHTTPPolicy, httpx.AsyncClient]:
    client = httpx.AsyncClient(
        base_url="https://web.example",
        transport=httpx.MockTransport(handler),
    )
    policy = ExternalConnectorHTTPPolicy(
        client=client,
        connector_name=connector_name,
        approved_hosts=approved_hosts,
        max_redirects=max_redirects,
        max_attempts=max_attempts,
        max_body_bytes=max_body_bytes,
        allowed_content_types=allowed_content_types,
        read_timeout_seconds=1.0,
        connect_timeout_seconds=1.0,
        sleep=sleep,
        resolver=resolver
        if resolver is not None
        else (lambda hostname: [(0, 0, 0, 0, ("8.8.8.8", 0))]),
    )
    return policy, client


def _official_filing_connector(
    handler: Callable[[httpx.Request], httpx.Response],
) -> tuple[OfficialFilingConnector, httpx.AsyncClient]:
    policy, client = _policy(
        handler,
        approved_hosts=frozenset({"data.sec.gov"}),
        max_body_bytes=128_000,
        connector_name=ConnectorKind.OFFICIAL_FILING,
        allowed_content_types=("application/json",),
    )
    return OfficialFilingConnector(policy=policy), client


def _news_connector(
    handler: Callable[[httpx.Request], httpx.Response],
) -> tuple[NewsConnector, httpx.AsyncClient]:
    policy, client = _policy(
        handler,
        approved_hosts=frozenset({"api.gdeltproject.org"}),
        max_body_bytes=128_000,
        connector_name=ConnectorKind.NEWS,
        allowed_content_types=("application/json",),
    )
    return NewsConnector(policy=policy), client


@pytest.mark.asyncio
async def test_fetch_rejects_unsupported_url_scheme_without_network() -> None:
    calls = 0

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, text="should not happen")

    policy, client = _policy(
        handler,
        approved_hosts=frozenset({"web.example"}),
    )
    try:
        with pytest.raises(ConnectorError) as captured:
            await policy.fetch("ftp://web.example/resource")
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.FORBIDDEN
    assert calls == 0


@pytest.mark.parametrize(
    "resolved_address",
    ["127.0.0.1", "::1"],
)
@pytest.mark.asyncio
async def test_fetch_rejects_private_dns_target_before_request(
    resolved_address: str,
) -> None:
    calls = 0

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(
            200,
            text="ok",
            headers={"content-type": "text/html"},
        )

    def resolver(_: str) -> list[tuple]:
        return [(0, 0, 0, 0, (resolved_address, 0))]

    policy, client = _policy(
        handler,
        approved_hosts=frozenset({"web.example"}),
        resolver=resolver,
    )
    try:
        with pytest.raises(ConnectorError) as captured:
            await policy.fetch("https://web.example/resource")
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.FORBIDDEN
    assert calls == 0


@pytest.mark.asyncio
async def test_fetch_rejects_redirect_to_private_host() -> None:
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        if request.url.path == "/robots.txt":
            return httpx.Response(
                200,
                headers={"content-type": "text/plain"},
                text="",
            )
        if request.url.path == "/start":
            return httpx.Response(
                302,
                headers={"Location": "https://private.internal/final"},
            )
        return httpx.Response(
            200,
            text="secret",
            headers={"content-type": "text/html"},
        )

    def resolver(host: str) -> list[tuple]:
        if host == "web.example":
            return [(0, 0, 0, 0, ("8.8.8.8", 0))]
        return [(0, 0, 0, 0, ("127.0.0.1", 0))]

    policy, client = _policy(
        handler,
        approved_hosts=frozenset({"web.example", "private.internal"}),
        resolver=resolver,
    )
    try:
        with pytest.raises(ConnectorError) as captured:
            await policy.fetch("https://web.example/start")
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.FORBIDDEN
    assert calls == ["https://web.example/robots.txt", "https://web.example/start"]


@pytest.mark.asyncio
async def test_fetch_rejects_redirect_loop() -> None:
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        if request.url.path == "/robots.txt":
            return httpx.Response(
                200,
                headers={"content-type": "text/plain"},
                text="",
            )
        if request.url.path == "/start":
            return httpx.Response(
                302,
                headers={"Location": "/step-one"},
            )
        if request.url.path == "/step-one":
            return httpx.Response(
                302,
                headers={"Location": "/step-two"},
            )
        return httpx.Response(
            302,
            headers={"Location": "/step-one"},
        )

    policy, client = _policy(
        handler,
        approved_hosts=frozenset({"web.example"}),
        max_redirects=8,
        resolver=lambda _: [(0, 0, 0, 0, ("8.8.8.8", 0))],
    )
    try:
        with pytest.raises(ConnectorError) as captured:
            await policy.fetch("https://web.example/start")
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.MALFORMED_RESPONSE
    assert calls == [
        "https://web.example/robots.txt",
        "https://web.example/start",
        "https://web.example/step-one",
        "https://web.example/step-two",
    ]


@pytest.mark.asyncio
async def test_fetch_uses_robots_disallow_to_fail_closed() -> None:
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        if request.url.path == "/robots.txt":
            return httpx.Response(
                200,
                text="User-agent: *\nDisallow: /forbidden",
            )
        return httpx.Response(
            200,
            text="forbidden",
            headers={"content-type": "text/html"},
        )

    policy, client = _policy(
        handler,
        approved_hosts=frozenset({"web.example"}),
        resolver=lambda _: [(0, 0, 0, 0, ("8.8.8.8", 0))],
    )
    try:
        with pytest.raises(ConnectorError) as captured:
            await policy.fetch("https://web.example/forbidden/area")
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.FORBIDDEN
    assert calls == ["https://web.example/robots.txt"]


@pytest.mark.asyncio
async def test_fetch_uses_robots_root_disallow_to_fail_closed() -> None:
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        if request.url.path == "/robots.txt":
            return httpx.Response(
                200,
                text="User-agent: *\nDisallow: /",
            )
        return httpx.Response(
            200,
            text="secret",
            headers={"content-type": "text/html"},
        )

    policy, client = _policy(
        handler,
        approved_hosts=frozenset({"web.example"}),
        resolver=lambda _: [(0, 0, 0, 0, ("8.8.8.8", 0))],
    )
    try:
        with pytest.raises(ConnectorError) as captured:
            await policy.fetch("https://web.example/any/path")
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.FORBIDDEN
    assert calls == ["https://web.example/robots.txt"]


@pytest.mark.asyncio
async def test_fetch_rejects_over_size_body() -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content=b"x" * 200,
            headers={"content-type": "text/html"},
        )

    policy, client = _policy(
        handler,
        approved_hosts=frozenset({"web.example"}),
    )
    try:
        with pytest.raises(ConnectorError) as captured:
            await policy.fetch("https://web.example/resource")
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.SOURCE_UNAVAILABLE


@pytest.mark.asyncio
async def test_fetch_rejects_content_type_mismatch() -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content=b"binary",
            headers={"content-type": "application/octet-stream"},
        )

    policy, client = _policy(
        handler,
        approved_hosts=frozenset({"web.example"}),
    )
    try:
        with pytest.raises(ConnectorError) as captured:
            await policy.fetch("https://web.example/resource")
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.MALFORMED_RESPONSE


@pytest.mark.asyncio
async def test_fetch_translates_timeout() -> None:
    calls = 0
    max_attempts = 2

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.TimeoutException("timeout", request=request)

    policy, client = _policy(
        handler,
        approved_hosts=frozenset({"web.example"}),
        max_attempts=max_attempts,
    )
    try:
        with pytest.raises(ConnectorError) as captured:
            await policy.fetch("https://web.example/timeout")
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.TIMEOUT
    assert calls == max_attempts


@pytest.mark.asyncio
async def test_fetch_retries_with_429_retry_after_before_retry() -> None:
    calls: list[str] = []
    sleeps: list[float] = []
    resource_calls: list[int] = []

    async def _record_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        if request.url.path == "/robots.txt":
            return httpx.Response(
                200,
                headers={"content-type": "text/plain"},
                text="",
            )
        if request.url.path == "/resource":
            resource_calls.append(len(resource_calls) + 1)
        if request.url.path == "/resource" and len(resource_calls) == 1:
            return httpx.Response(
                429,
                headers={"retry-after": "2"},
            )
        return httpx.Response(
            200,
            content=b"ok",
            headers={"content-type": "text/html"},
        )

    policy, client = _policy(
        handler,
        approved_hosts=frozenset({"web.example"}),
        max_attempts=2,
        sleep=_record_sleep,
    )
    try:
        result = await policy.fetch("https://web.example/resource")
    finally:
        await client.aclose()

    assert result.status_code == 200
    assert sleeps == [2.0, 1.0]
    assert len(calls) == 3


@pytest.mark.asyncio
async def test_fetch_returns_not_modified_for_matching_etag() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.headers.get("if-none-match") == '"etag-1"':
            return httpx.Response(
                304,
                headers={
                    "etag": '"etag-1"',
                },
            )
        return httpx.Response(
            200,
            content=b"payload",
            headers={"content-type": "text/html", "etag": '"etag-1"'},
        )

    policy, client = _policy(
        handler,
        approved_hosts=frozenset({"web.example"}),
        max_attempts=1,
    )
    try:
        result = await policy.fetch(
            "https://web.example/resource",
            if_none_match='"etag-1"',
        )
    finally:
        await client.aclose()

    assert result.status_code == 304
    assert result.not_modified is True
    assert result.body == b""
    assert result.final_url == "https://web.example/resource"
    assert result.etag == '"etag-1"'


@pytest.mark.asyncio
async def test_official_filing_discover_returns_expected_results() -> None:
    payload = json.dumps(
        {
            "filings": {
                "recent": {
                    "accessionNumber": ["0000123456-AB", "0000987654-CD"],
                    "form": ["10-K", "8-K"],
                    "filingDate": ["2026-07-31", "2026-07-30"],
                    "primaryDocument": ["annual-report.pdf", "secondary.txt"],
                }
            }
        }
    ).encode("utf-8")
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        return httpx.Response(
            200,
            content=payload,
            headers={"content-type": "application/json"},
        )

    connector, client = _official_filing_connector(handler)
    try:
        found = await connector.discover(
            DiscoveryRequest(
                access=_access(),
                query="10-k",
                connector_names=(ConnectorKind.OFFICIAL_FILING,),
                approved_root_external_ids=("123456",),
                limit=10,
            )
        )
    finally:
        await client.aclose()

    assert any("submissions/CIK0000123456.json" in value for value in calls)
    assert len(found) == 1
    assert found[0].external_id == "0000123456:0000123456-AB"
    assert found[0].connector_name is ConnectorKind.OFFICIAL_FILING
    assert found[0].resource_external_id == "sec:0000123456:0000123456-AB"


@pytest.mark.asyncio
async def test_official_filing_fetch_returns_active_artifact_with_utc_event_time() -> None:
    payload = json.dumps(
        {
            "filings": {
                "recent": {
                    "accessionNumber": ["0000123456-AB", "0000987654-CD"],
                    "form": ["10-K", "8-K"],
                    "filingDate": ["2026-07-31", "2026-07-30"],
                    "primaryDocument": ["annual-report.pdf", "secondary.txt"],
                }
            }
        }
    ).encode("utf-8")

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content=payload,
            headers={"content-type": "application/json"},
        )

    connector, client = _official_filing_connector(handler)
    source = _source(
        connector_name=ConnectorKind.OFFICIAL_FILING,
        external_id="123456:0000123456-AB",
        source_locator="https://www.sec.gov/Archives/edgar/data/123456/0000123456-AB/annual-report.pdf",
    )
    try:
        artifact = await connector.fetch(source, _access())
    finally:
        await client.aclose()

    assert artifact.state is ArtifactState.ACTIVE
    assert artifact.event_time == datetime(2026, 7, 31, tzinfo=UTC)
    assert artifact.revision.modified_at == datetime(2026, 7, 31, tzinfo=UTC)
    assert artifact.revision.content_sha256 is not None
    assert artifact.body is not None


@pytest.mark.asyncio
async def test_official_filing_fetch_raises_not_found_for_missing_accession() -> None:
    payload = json.dumps(
        {
            "filings": {
                "recent": {
                    "accessionNumber": ["0000123456-AB"],
                    "form": ["10-K"],
                    "filingDate": ["2026-07-31"],
                    "primaryDocument": ["annual-report.pdf"],
                }
            }
        }
    ).encode("utf-8")

    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content=payload,
            headers={"content-type": "application/json"},
        )

    connector, client = _official_filing_connector(handler)
    source = _source(
        connector_name=ConnectorKind.OFFICIAL_FILING,
        external_id="123456:9999999999-XX",
        source_locator="https://www.sec.gov/Archives/edgar/data/123456/9999999999-XX/missing.pdf",
    )
    try:
        with pytest.raises(ConnectorError) as captured:
            await connector.fetch(source, _access())
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.NOT_FOUND


@pytest.mark.asyncio
async def test_official_filing_fetch_is_forbidden_for_wrong_tenant() -> None:
    payload = json.dumps(
        {
            "filings": {
                "recent": {
                    "accessionNumber": ["0000123456-AB"],
                    "form": ["10-K"],
                    "filingDate": ["2026-07-31"],
                    "primaryDocument": ["annual-report.pdf"],
                }
            }
        }
    ).encode("utf-8")

    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content=payload,
            headers={"content-type": "application/json"},
        )

    connector, client = _official_filing_connector(handler)
    source = _source(
        connector_name=ConnectorKind.OFFICIAL_FILING,
        external_id="123456:0000123456-AB",
        source_locator="https://www.sec.gov/Archives/edgar/data/123456/0000123456-AB/annual-report.pdf",
    )
    try:
        with pytest.raises(ConnectorError) as captured:
            await connector.fetch(source, _access("tenant-b"))
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.FORBIDDEN


@pytest.mark.asyncio
async def test_news_discover_and_fetch_returns_forbidden_artifact() -> None:
    response_payload = json.dumps(
        {
            "articles": [
                {
                    "url": "https://news.example/market-watch",
                    "title": "Quarterly market update",
                    "seendate": "2026-07-31",
                }
            ]
        }
    ).encode("utf-8")
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        return httpx.Response(
            200,
            content=response_payload,
            headers={"content-type": "application/json"},
        )

    connector, client = _news_connector(handler)
    try:
        found = await connector.discover(
            DiscoveryRequest(
                access=_access(),
                query="market",
                connector_names=(ConnectorKind.NEWS,),
                approved_root_external_ids=("global",),
                limit=10,
            )
        )
    finally:
        await client.aclose()

    expected_query = "/api/v2/doc/doc?query=global+market&mode=ArtList&format=JSON&maxrecords=20"
    assert any(expected_query in value for value in calls)
    assert len(found) == 1
    assert found[0].connector_name is ConnectorKind.NEWS
    locator = found[0].source_locator
    source = _source(
        connector_name=ConnectorKind.NEWS,
        external_id=found[0].external_id,
        source_locator=locator,
    )
    connector, client = _news_connector(
        lambda _request: httpx.Response(
            200,
            content=b"",
            headers={"content-type": "application/json"},
        )
    )
    try:
        artifact = await connector.fetch(source, _access())
    finally:
        await client.aclose()

    assert artifact.state is ArtifactState.FORBIDDEN
    assert artifact.body is None


@pytest.mark.asyncio
async def test_news_fetch_is_forbidden_for_wrong_tenant() -> None:
    connector, client = _news_connector(
        lambda _request: httpx.Response(
            200,
            content=json.dumps({"articles": []}).encode("utf-8"),
            headers={"content-type": "application/json"},
        )
    )
    source = _source(
        connector_name=ConnectorKind.NEWS,
        external_id="gdelt:deadbeef",
        source_locator="https://news.example/market-watch",
        tenant_key="tenant-a",
    )
    try:
        with pytest.raises(ConnectorError) as captured:
            await connector.fetch(source, _access("tenant-b"))
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.FORBIDDEN
