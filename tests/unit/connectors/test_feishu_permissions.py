from collections.abc import Callable
from uuid import UUID

import httpx
import pytest
from pydantic import SecretStr

from app.connectors.contracts import ConnectorKind
from app.connectors.errors import ConnectorError, ConnectorFailureCode
from app.connectors.feishu.permissions import FeishuCurrentUserPermissionChecker
from app.connectors.feishu.transport import (
    FeishuAccessCredential,
    FeishuCredentialSubject,
    FeishuReadTransport,
)
from app.identity.access_snapshot import PermissionTarget
from app.identity.contracts import AccessContext

CREDENTIAL_ID = UUID("00000000-0000-4000-8000-000000000311")
TENANT_ID = UUID("00000000-0000-4000-8000-000000000312")
USER_ID = UUID("00000000-0000-4000-8000-000000000313")


class FakeCredentialProvider:
    def __init__(self, subject: FeishuCredentialSubject) -> None:
        self.subject = subject

    async def get_credential(self, credential_id: UUID) -> FeishuAccessCredential:
        assert credential_id == CREDENTIAL_ID
        return FeishuAccessCredential(
            token=SecretStr("permission-secret"),
            tenant_key="tenant-a",
            subject=self.subject,
            user_id=USER_ID if self.subject is FeishuCredentialSubject.USER else None,
        )


class RecordingLimiter:
    def __init__(self) -> None:
        self.calls = 0
        self.tenant_keys: list[str] = []

    async def acquire(self, tenant_key: str) -> None:
        self.calls += 1
        self.tenant_keys.append(tenant_key)


def _access() -> AccessContext:
    return AccessContext(
        tenant_key="tenant-a",
        tenant_id=TENANT_ID,
        user_id=USER_ID,
        chat_principal_id=None,
        credential_id=CREDENTIAL_ID,
        acl_epoch=0,
    )


def _target() -> PermissionTarget:
    return PermissionTarget(
        resource_id=UUID("00000000-0000-4000-8000-000000000314"),
        connector_name=ConnectorKind.FEISHU_DOCX,
        resource_external_id="docx:doxcnPermission",
        token="doxcnPermission",
        file_type="docx",
    )


def _transport(
    handler: Callable[[httpx.Request], httpx.Response],
    *,
    subject: FeishuCredentialSubject,
    max_attempts: int = 1,
) -> tuple[FeishuReadTransport, httpx.AsyncClient]:
    client = httpx.AsyncClient(
        base_url="https://private-feishu.example.test",
        transport=httpx.MockTransport(handler),
    )
    return (
        FeishuReadTransport(
            client=client,
            credentials=FakeCredentialProvider(subject),
            max_attempts=max_attempts,
            retry_base_seconds=0.001,
        ),
        client,
    )


@pytest.mark.asyncio
async def test_current_user_view_check_uses_closed_official_endpoint_and_false_denies() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            200,
            json={"code": 0, "msg": "success", "data": {"auth_result": False}},
        )

    transport, client = _transport(handler, subject=FeishuCredentialSubject.USER)
    limiter = RecordingLimiter()
    checker = FeishuCurrentUserPermissionChecker(transport, rate_limiter=limiter)
    try:
        assert await checker.check_view(_target(), _access()) is False
    finally:
        await client.aclose()

    assert limiter.calls == 1
    assert limiter.tenant_keys == ["tenant-a"]
    assert len(requests) == 1
    assert requests[0].method == "GET"
    assert requests[0].url.path == (
        "/open-apis/drive/v1/permissions/doxcnPermission/members/auth"
    )
    assert dict(requests[0].url.params) == {"action": "view", "type": "docx"}
    assert requests[0].headers["Authorization"] == "Bearer permission-secret"


@pytest.mark.asyncio
async def test_current_user_check_rejects_tenant_credential_before_network() -> None:
    calls = 0

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(
            200,
            json={"code": 0, "msg": "success", "data": {"auth_result": True}},
        )

    transport, client = _transport(handler, subject=FeishuCredentialSubject.TENANT)
    checker = FeishuCurrentUserPermissionChecker(
        transport,
        rate_limiter=RecordingLimiter(),
    )
    try:
        with pytest.raises(ConnectorError) as captured:
            await checker.check_view(_target(), _access())
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.FORBIDDEN
    assert calls == 0


@pytest.mark.asyncio
async def test_current_user_check_rejects_malformed_auth_result() -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"code": 0, "msg": "success", "data": {"auth_result": "true"}},
        )

    transport, client = _transport(handler, subject=FeishuCredentialSubject.USER)
    checker = FeishuCurrentUserPermissionChecker(
        transport,
        rate_limiter=RecordingLimiter(),
    )
    try:
        with pytest.raises(ConnectorError) as captured:
            await checker.check_view(_target(), _access())
    finally:
        await client.aclose()

    assert captured.value.failure.code is ConnectorFailureCode.MALFORMED_RESPONSE


@pytest.mark.asyncio
async def test_each_permission_retry_is_paced_by_the_shared_tenant_limiter() -> None:
    attempts = 0

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(
                429,
                headers={"Retry-After": "0"},
                json={"code": 1063006, "msg": "rate limited", "data": {}},
            )
        return httpx.Response(
            200,
            json={"code": 0, "msg": "success", "data": {"auth_result": True}},
        )

    transport, client = _transport(
        handler,
        subject=FeishuCredentialSubject.USER,
        max_attempts=2,
    )
    limiter = RecordingLimiter()
    checker = FeishuCurrentUserPermissionChecker(transport, rate_limiter=limiter)
    try:
        assert await checker.check_view(_target(), _access()) is True
    finally:
        await client.aclose()

    assert attempts == 2
    assert limiter.tenant_keys == ["tenant-a", "tenant-a"]
