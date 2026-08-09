from collections.abc import Awaitable, Callable, Mapping
from uuid import UUID

import httpx
import pytest
from pydantic import SecretStr

from app.connectors.errors import ConnectorError, ConnectorFailureCode
from app.connectors.feishu.transport import FeishuAccessCredential, FeishuCredentialSubject
from app.identity.contracts import AccessContext

CREDENTIAL_ID = UUID("00000000-0000-4000-8000-000000000201")
TENANT_ID = UUID("00000000-0000-4000-8000-000000000202")
USER_ID = UUID("00000000-0000-4000-8000-000000000203")


class FakeCredentialProvider:
    def __init__(self, token: str = "very-secret-access-token") -> None:
        self._token = token

    async def get_credential(self, credential_id: UUID) -> FeishuAccessCredential:
        assert credential_id == CREDENTIAL_ID
        return FeishuAccessCredential(
            token=SecretStr(self._token),
            tenant_key="tenant-a",
            subject=FeishuCredentialSubject.TENANT,
            user_id=None,
        )


def _access(*, credential_id: UUID | None = CREDENTIAL_ID) -> AccessContext:
    return AccessContext(
        tenant_key="tenant-a",
        tenant_id=TENANT_ID,
        user_id=USER_ID,
        chat_principal_id=None,
        credential_id=credential_id,
        acl_epoch=7,
    )


async def _no_sleep(_: float) -> None:
    return None


def _transport(
    handler: Callable[[httpx.Request], httpx.Response],
    *,
    event_sink: Callable[[Mapping[str, object]], None] | None = None,
    max_attempts: int = 3,
    sleep: Callable[[float], Awaitable[None]] = _no_sleep,
) -> tuple[object, httpx.AsyncClient]:
    from app.connectors.feishu.transport import FeishuReadTransport

    client = httpx.AsyncClient(
        base_url="https://private-feishu.example.test",
        transport=httpx.MockTransport(handler),
    )
    return (
        FeishuReadTransport(
            client=client,
            credentials=FakeCredentialProvider(),
            event_sink=event_sink,
            max_attempts=max_attempts,
            sleep=sleep,
        ),
        client,
    )


@pytest.mark.asyncio
async def test_transport_exposes_only_fixed_read_routes_and_redacts_audit() -> None:
    events: list[Mapping[str, object]] = []
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            200,
            json={
                "code": 0,
                "msg": "success",
                "data": {"items": [], "private": "response-body-marker"},
            },
        )

    transport, client = _transport(handler, event_sink=events.append)
    try:
        result = await transport.list_wiki_spaces(
            access=_access(), page_size=50, page_token=None
        )
        with pytest.raises(ValueError, match="space_id"):
            await transport.list_wiki_nodes(
                access=_access(),
                space_id="../admin",
                parent_node_token=None,
                page_size=50,
                page_token=None,
            )
        assert "request" not in dir(transport)
    finally:
        await client.aclose()

    assert result["items"] == []
    assert len(requests) == 1
    assert requests[0].method == "GET"
    assert requests[0].url.path == "/open-apis/wiki/v2/spaces"
    assert requests[0].headers["Authorization"] == "Bearer very-secret-access-token"
    audit_text = repr(events)
    assert "very-secret-access-token" not in audit_text
    assert "response-body-marker" not in audit_text
    assert "authorization" not in audit_text.casefold()


@pytest.mark.asyncio
async def test_private_dispatch_still_rejects_an_unregistered_route_before_network() -> None:
    calls = 0

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={"code": 0, "data": {}})

    transport, client = _transport(handler)
    try:
        from app.connectors.contracts import ConnectorKind
        from app.connectors.feishu.transport import _Route

        with pytest.raises(ValueError, match="allowlist"):
            await transport._request(
                route=_Route("DELETE", "/open-apis/drive/v1/files/{file_token}"),
                connector_name=ConnectorKind.FEISHU_DOCX,
                access=_access(),
                source_locator="docx://document1",
                path_values={"file_token": "document1"},
                params=[],
                json_body=None,
            )
    finally:
        await client.aclose()

    assert calls == 0


@pytest.mark.asyncio
async def test_transport_retries_documented_rate_limit_then_succeeds() -> None:
    attempts = 0
    delays: list[float] = []

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(
                400,
                headers={"Retry-After": "2"},
                json={"code": 99991400, "msg": "rate limited"},
            )
        return httpx.Response(
            200,
            json={"code": 0, "msg": "success", "data": {"document": {}}},
        )

    async def record_sleep(delay: float) -> None:
        delays.append(delay)

    transport, client = _transport(handler, sleep=record_sleep)
    try:
        result = await transport.get_docx_document(
            access=_access(), document_id="doxcnDocument1"
        )
    finally:
        await client.aclose()

    assert result == {"document": {}}
    assert attempts == 2
    assert delays == [2.0]


@pytest.mark.asyncio
async def test_transport_fails_closed_before_network_without_credential() -> None:
    calls = 0

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={"code": 0, "data": {}})

    transport, client = _transport(handler)
    try:
        with pytest.raises(ConnectorError) as captured:
            await transport.get_wiki_node(
                access=_access(credential_id=None), token="wikcnNode1", obj_type=None
            )
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.CONFIGURATION_MISSING
    assert calls == 0


@pytest.mark.asyncio
async def test_bitable_search_is_the_only_fixed_read_semantics_post() -> None:
    captured: list[tuple[str, str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append((request.method, request.url.path, request.read().decode()))
        return httpx.Response(
            200,
            json={"code": 0, "data": {"items": [], "has_more": False}},
        )

    transport, client = _transport(handler)
    try:
        result = await transport.search_bitable_records(
            access=_access(),
            app_token="appToken1",
            table_id="tblTable1",
            page_size=500,
            page_token=None,
        )
    finally:
        await client.aclose()

    assert result["items"] == []
    assert captured[0][0] == "POST"
    assert captured[0][1] == (
        "/open-apis/bitable/v1/apps/appToken1/tables/tblTable1/records/search"
    )
    assert '"automatic_fields":true' in captured[0][2]


@pytest.mark.parametrize(
    ("status_code", "payload", "expected"),
    [
        (403, {"code": 0, "data": {}}, ConnectorFailureCode.FORBIDDEN),
        (400, {"code": 1770003, "data": {}}, ConnectorFailureCode.DELETED),
        (429, {"code": 99991400, "data": {}}, ConnectorFailureCode.RATE_LIMITED),
        (429, {"code": 99991403, "data": {}}, ConnectorFailureCode.QUOTA_EXCEEDED),
        (200, {"code": 0, "data": []}, ConnectorFailureCode.MALFORMED_RESPONSE),
    ],
)
@pytest.mark.asyncio
async def test_transport_maps_status_and_payload_failures_to_typed_errors(
    status_code: int,
    payload: dict[str, object],
    expected: ConnectorFailureCode,
) -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(status_code, json=payload)

    transport, client = _transport(handler, max_attempts=1)
    try:
        with pytest.raises(ConnectorError) as captured:
            await transport.list_wiki_spaces(
                access=_access(),
                page_size=50,
                page_token=None,
            )
    finally:
        await client.aclose()

    assert captured.value.failure.code is expected
