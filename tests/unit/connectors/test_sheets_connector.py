import json
from collections.abc import Callable
from uuid import UUID

import httpx
import pytest
from pydantic import SecretStr

from app.connectors.contracts import ConnectorKind, DiscoveryRequest, SourceRef, SourceTier
from app.connectors.errors import ConnectorError, ConnectorFailureCode
from app.connectors.feishu.transport import FeishuAccessCredential, FeishuCredentialSubject
from app.identity.contracts import AccessContext

CREDENTIAL_ID = UUID("00000000-0000-4000-8000-000000000501")
TENANT_ID = UUID("00000000-0000-4000-8000-000000000502")
USER_ID = UUID("00000000-0000-4000-8000-000000000503")
RESOURCE_ID = UUID("00000000-0000-4000-8000-000000000504")
SOURCE_ID = UUID("00000000-0000-4000-8000-000000000505")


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
        external_id="shtSpreadsheet1",
        source_id=SOURCE_ID,
        connector_name=ConnectorKind.FEISHU_SHEETS,
        source_locator="sheets://shtSpreadsheet1",
        source_tier=SourceTier.T1,
        resource_id=RESOURCE_ID,
        root_source_id=None,
    )


async def _no_sleep(_: float) -> None:
    return None


def _connector(
    handler: Callable[[httpx.Request], httpx.Response],
    *,
    max_ranges_per_request: int = 10,
    max_consistency_attempts: int = 3,
) -> tuple[object, httpx.AsyncClient]:
    from app.connectors.feishu.sheets import FeishuSheetsConnector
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
        FeishuSheetsConnector(
            transport=transport,
            approved_root_ids=frozenset({"shtSpreadsheet1"}),
            source_verifier=FakeSourceVerifier(),
            max_rows_per_range=500,
            max_ranges_per_request=max_ranges_per_request,
            max_consistency_attempts=max_consistency_attempts,
        ),
        client,
    )


def _metadata_response() -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "code": 0,
            "data": {
                "spreadsheet": {
                    "title": "Launch Forecast",
                    "owner_id": "ou_owner",
                    "token": "shtSpreadsheet1",
                    "url": "https://example.test/sheets/shtSpreadsheet1",
                }
            },
        },
    )


def _sheets_response() -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "code": 0,
            "data": {
                "sheets": [
                    {
                        "sheet_id": "sheetA",
                        "title": "Forecast",
                        "index": 0,
                        "hidden": False,
                        "grid_properties": {"row_count": 600, "column_count": 2},
                    }
                ]
            },
        },
    )


@pytest.mark.asyncio
async def test_sheets_discovery_is_allowlist_scoped() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        assert request.url.path == "/open-apis/sheets/v3/spreadsheets/shtSpreadsheet1"
        return _metadata_response()

    connector, client = _connector(handler)
    try:
        found = await connector.discover(
            DiscoveryRequest(
                access=_access(),
                query="forecast",
                connector_names=(ConnectorKind.FEISHU_SHEETS,),
                approved_root_external_ids=("shtSpreadsheet1",),
                limit=10,
            )
        )
    finally:
        await client.aclose()

    assert calls == 1
    assert len(found) == 1
    assert found[0].external_id == "shtSpreadsheet1"
    assert found[0].resource_external_id == "sheets:shtSpreadsheet1"


@pytest.mark.asyncio
async def test_sheets_chunks_a1_ranges_and_preserves_blank_vs_zero() -> None:
    ranges_seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/open-apis/sheets/v3/spreadsheets/shtSpreadsheet1":
            return _metadata_response()
        if path.endswith("/sheets/query"):
            return _sheets_response()
        assert path.endswith("/values_batch_get")
        ranges = request.url.params.get_list("ranges")
        assert len(ranges) == 1
        ranges_seen.extend(ranges)
        values = (
            [["Header", "Value"], ["", 0]]
            if ranges[0].endswith("A1:B500")
            else [["Tail", "12.50"]]
        )
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {
                    "revision": 5,
                    "spreadsheetToken": "shtSpreadsheet1",
                    "totalCells": 4,
                    "valueRanges": [
                        {
                            "range": ranges[0],
                            "majorDimension": "ROWS",
                            "values": values,
                            "revision": 5,
                        }
                    ],
                },
            },
        )

    connector, client = _connector(handler, max_ranges_per_request=1)
    try:
        artifact = await connector.fetch(_source(), _access())
    finally:
        await client.aclose()

    payload = json.loads(artifact.body or b"{}")
    assert ranges_seen == ["sheetA!A1:B500", "sheetA!A501:B600"]
    assert payload["ranges"][0]["values"][1] == ["", 0]
    assert artifact.revision.native_revision == "5"
    assert artifact.revision.content_sha256 == artifact.source_hash


@pytest.mark.asyncio
async def test_sheets_revision_drift_retries_the_whole_read() -> None:
    value_call = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal value_call
        path = request.url.path
        if path == "/open-apis/sheets/v3/spreadsheets/shtSpreadsheet1":
            return _metadata_response()
        if path.endswith("/sheets/query"):
            return _sheets_response()
        value_call += 1
        ranges = request.url.params.get_list("ranges")
        if value_call == 1:
            revisions = [5, 6]
        else:
            revisions = [7, 7]
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {
                    "revision": revisions[0],
                    "spreadsheetToken": "shtSpreadsheet1",
                    "valueRanges": [
                        {
                            "range": value_range,
                            "majorDimension": "ROWS",
                            "values": [["stable"]],
                            "revision": revisions[index],
                        }
                        for index, value_range in enumerate(ranges)
                    ],
                },
            },
        )

    connector, client = _connector(
        handler,
        max_ranges_per_request=10,
        max_consistency_attempts=2,
    )
    try:
        artifact = await connector.fetch(_source(), _access())
    finally:
        await client.aclose()

    assert value_call == 2
    assert artifact.revision.native_revision == "7"


@pytest.mark.asyncio
async def test_sheets_persistent_revision_drift_fails_closed() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/open-apis/sheets/v3/spreadsheets/shtSpreadsheet1":
            return _metadata_response()
        if path.endswith("/sheets/query"):
            return _sheets_response()
        ranges = request.url.params.get_list("ranges")
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {
                    "revision": 1,
                    "spreadsheetToken": "shtSpreadsheet1",
                    "valueRanges": [
                        {
                            "range": value_range,
                            "majorDimension": "ROWS",
                            "values": [],
                            "revision": index + 1,
                        }
                        for index, value_range in enumerate(ranges)
                    ],
                },
            },
        )

    connector, client = _connector(handler, max_consistency_attempts=2)
    try:
        with pytest.raises(ConnectorError) as captured:
            await connector.fetch(_source(), _access())
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.STALE_REVISION


@pytest.mark.asyncio
async def test_sheets_rejects_metadata_and_value_identity_mismatch() -> None:
    metadata_token = "differentSpreadsheet"

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/open-apis/sheets/v3/spreadsheets/shtSpreadsheet1":
            response = _metadata_response().json()
            response["data"]["spreadsheet"]["token"] = metadata_token
            return httpx.Response(200, json=response)
        if path.endswith("/sheets/query"):
            return _sheets_response()
        raise AssertionError("values must not be read after metadata identity mismatch")

    connector, client = _connector(handler)
    try:
        with pytest.raises(ConnectorError) as captured:
            await connector.fetch(_source(), _access())
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.MALFORMED_RESPONSE
