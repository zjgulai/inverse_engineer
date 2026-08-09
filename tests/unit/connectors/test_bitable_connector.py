import json
from collections.abc import Callable
from datetime import UTC, datetime
from uuid import UUID

import httpx
import pytest
from pydantic import SecretStr

from app.connectors.contracts import ConnectorKind, DiscoveryRequest, SourceRef, SourceTier
from app.connectors.errors import ConnectorError, ConnectorFailureCode
from app.connectors.feishu.transport import FeishuAccessCredential, FeishuCredentialSubject
from app.identity.contracts import AccessContext

CREDENTIAL_ID = UUID("00000000-0000-4000-8000-000000000401")
TENANT_ID = UUID("00000000-0000-4000-8000-000000000402")
USER_ID = UUID("00000000-0000-4000-8000-000000000403")
RESOURCE_ID = UUID("00000000-0000-4000-8000-000000000404")
SOURCE_ID = UUID("00000000-0000-4000-8000-000000000405")


class FakeCredentialProvider:
    async def get_credential(self, credential_id: UUID) -> FeishuAccessCredential:
        assert credential_id == CREDENTIAL_ID
        return FeishuAccessCredential(
            token=SecretStr("offline-token"),
            tenant_key="tenant-a",
            subject=FeishuCredentialSubject.TENANT,
            user_id=None,
        )


class FakeSourceVerifier:
    async def verify(self, source: SourceRef, access: AccessContext) -> None:
        assert source.resource_id == RESOURCE_ID
        assert source.tenant_key == access.tenant_key


def _access() -> AccessContext:
    return AccessContext(
        tenant_key="tenant-a",
        tenant_id=TENANT_ID,
        user_id=USER_ID,
        chat_principal_id=None,
        credential_id=CREDENTIAL_ID,
        acl_epoch=5,
    )


def _source() -> SourceRef:
    return SourceRef(
        tenant_key="tenant-a",
        external_id="appToken1",
        source_id=SOURCE_ID,
        connector_name=ConnectorKind.FEISHU_BITABLE,
        source_locator="bitable://appToken1",
        source_tier=SourceTier.T1,
        resource_id=RESOURCE_ID,
        root_source_id=None,
    )


async def _no_sleep(_: float) -> None:
    return None


def _connector(
    handler: Callable[[httpx.Request], httpx.Response],
) -> tuple[object, httpx.AsyncClient]:
    from app.connectors.feishu.bitable import FeishuBitableConnector
    from app.connectors.feishu.transport import FeishuReadTransport

    client = httpx.AsyncClient(
        base_url="https://private-feishu.example.test",
        transport=httpx.MockTransport(handler),
    )
    transport = FeishuReadTransport(
        client=client,
        credentials=FakeCredentialProvider(),
        sleep=_no_sleep,
    )
    return (
        FeishuBitableConnector(
            transport=transport,
            approved_root_ids=frozenset({"appToken1"}),
            source_verifier=FakeSourceVerifier(),
        ),
        client,
    )


def _app_response(*, is_advanced: bool = False) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "code": 0,
            "data": {
                "app": {
                    "app_token": "appToken1",
                    "name": "Campaign Tracker",
                    "revision": 9,
                    "is_advanced": is_advanced,
                    "time_zone": "Asia/Shanghai",
                }
            },
        },
    )


@pytest.mark.asyncio
async def test_bitable_discovery_returns_only_approved_external_identity() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        assert request.url.path == "/open-apis/bitable/v1/apps/appToken1"
        return _app_response()

    connector, client = _connector(handler)
    try:
        found = await connector.discover(
            DiscoveryRequest(
                access=_access(),
                query="campaign",
                connector_names=(ConnectorKind.FEISHU_BITABLE,),
                approved_root_external_ids=("appToken1",),
                limit=10,
            )
        )
    finally:
        await client.aclose()

    assert calls == 1
    assert len(found) == 1
    assert found[0].external_id == "appToken1"
    assert found[0].resource_external_id == "bitable:appToken1"


@pytest.mark.asyncio
async def test_bitable_preserves_ids_raw_values_and_stable_field_mapping() -> None:
    record_page = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal record_page
        path = request.url.path
        if path == "/open-apis/bitable/v1/apps/appToken1":
            return _app_response()
        if path.endswith("/tables"):
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "items": [
                            {"table_id": "tblTable1", "name": "Launches", "revision": 4}
                        ],
                        "has_more": False,
                    },
                },
            )
        if path.endswith("/fields"):
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "items": [
                            {
                                "field_id": "fldName1",
                                "field_name": "Name",
                                "type": 1,
                                "ui_type": "Text",
                                "is_primary": True,
                                "is_hidden": False,
                            },
                            {
                                "field_id": "fldAmount1",
                                "field_name": "Amount",
                                "type": 2,
                                "ui_type": "Number",
                                "is_primary": False,
                                "is_hidden": False,
                            },
                            {
                                "field_id": "fldHidden1",
                                "field_name": "Hidden Notes",
                                "type": 1,
                                "ui_type": "Text",
                                "is_primary": False,
                                "is_hidden": True,
                            },
                        ],
                        "has_more": False,
                    },
                },
            )
        assert path.endswith("/records/search")
        record_page += 1
        if record_page == 1:
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "items": [
                            {
                                "record_id": "recRecord2",
                                "fields": {
                                    "Name": [{"type": "text", "text": "Beta"}],
                                    "Amount": "1200.00",
                                    "Hidden Notes": "must-not-leak",
                                    "Unlisted Field": "must-not-leak",
                                },
                                "last_modified_time": "1720000001000",
                            }
                        ],
                        "has_more": True,
                        "page_token": "next-page",
                    },
                },
            )
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {
                    "items": [
                        {
                            "record_id": "recRecord1",
                            "fields": {
                                "Name": [{"type": "text", "text": "Alpha"}],
                                "Amount": "0",
                            },
                            "last_modified_time": "1720000002000",
                        }
                    ],
                    "has_more": False,
                },
            },
        )

    connector, client = _connector(handler)
    try:
        artifact = await connector.fetch(_source(), _access())
    finally:
        await client.aclose()

    payload = json.loads(artifact.body or b"{}")
    table = payload["tables"][0]
    assert [field["field_id"] for field in table["fields"]] == [
        "fldAmount1",
        "fldName1",
    ]
    assert [record["record_id"] for record in table["records"]] == [
        "recRecord1",
        "recRecord2",
    ]
    assert table["records"][0]["fields"]["Amount"] == "0"
    assert table["records"][1]["fields"]["Amount"] == "1200.00"
    assert "Hidden Notes" not in table["records"][1]["fields"]
    assert "Unlisted Field" not in table["records"][1]["fields"]
    assert artifact.revision.modified_at == datetime(
        2024, 7, 3, 9, 46, 42, tzinfo=UTC
    )
    assert artifact.revision.content_sha256 == artifact.source_hash


@pytest.mark.asyncio
async def test_bitable_advanced_permission_empty_result_is_ambiguous_not_cleared() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/open-apis/bitable/v1/apps/appToken1":
            return _app_response(is_advanced=True)
        if path.endswith("/tables"):
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "items": [
                            {"table_id": "tblTable1", "name": "Private", "revision": 1}
                        ],
                        "has_more": False,
                    },
                },
            )
        if path.endswith("/fields"):
            return httpx.Response(
                200,
                json={"code": 0, "data": {"items": [], "has_more": False}},
            )
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {"items": [], "has_more": False, "total": 0},
            },
        )

    connector, client = _connector(handler)
    try:
        with pytest.raises(ConnectorError) as captured:
            await connector.fetch(_source(), _access())
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.AMBIGUOUS_EMPTY


@pytest.mark.asyncio
async def test_bitable_advanced_permission_empty_table_list_is_ambiguous() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/open-apis/bitable/v1/apps/appToken1":
            return _app_response(is_advanced=True)
        return httpx.Response(
            200,
            json={"code": 0, "data": {"items": [], "has_more": False}},
        )

    connector, client = _connector(handler)
    try:
        with pytest.raises(ConnectorError) as captured:
            await connector.fetch(_source(), _access())
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.AMBIGUOUS_EMPTY


@pytest.mark.asyncio
async def test_bitable_rejects_hidden_and_visible_fields_with_same_name() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/open-apis/bitable/v1/apps/appToken1":
            return _app_response()
        if path.endswith("/tables"):
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "items": [
                            {"table_id": "tblTable1", "name": "Private", "revision": 1}
                        ],
                        "has_more": False,
                    },
                },
            )
        if path.endswith("/fields"):
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "items": [
                            {
                                "field_id": "fldVisible",
                                "field_name": "Notes",
                                "is_hidden": False,
                            },
                            {
                                "field_id": "fldHidden",
                                "field_name": "Notes",
                                "is_hidden": True,
                            },
                        ],
                        "has_more": False,
                    },
                },
            )
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {
                    "items": [
                        {
                            "record_id": "recPrivate",
                            "fields": {"Notes": "must-not-be-attributed"},
                        }
                    ],
                    "has_more": False,
                },
            },
        )

    connector, client = _connector(handler)
    try:
        with pytest.raises(ConnectorError) as captured:
            await connector.fetch(_source(), _access())
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.MALFORMED_RESPONSE


@pytest.mark.asyncio
async def test_bitable_rejects_missing_permission_mode_or_wrong_app_identity() -> None:
    responses = (
        {
            "app_token": "appToken1",
            "name": "Missing mode",
            "revision": 1,
        },
        {
            "app_token": "differentApp",
            "name": "Wrong app",
            "revision": 1,
            "is_advanced": False,
        },
    )

    for app in responses:
        def handler(request: httpx.Request, app: dict[str, object] = app) -> httpx.Response:
            if request.url.path == "/open-apis/bitable/v1/apps/appToken1":
                return httpx.Response(
                    200,
                    json={"code": 0, "data": {"app": app}},
                )
            return httpx.Response(
                200,
                json={"code": 0, "data": {"items": [], "has_more": False}},
            )

        connector, client = _connector(handler)
        try:
            with pytest.raises(ConnectorError) as captured:
                await connector.fetch(_source(), _access())
        finally:
            await client.aclose()

        assert captured.value.failure.code is ConnectorFailureCode.MALFORMED_RESPONSE
