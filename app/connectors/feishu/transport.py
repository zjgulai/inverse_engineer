from __future__ import annotations

import asyncio
import math
import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Protocol
from uuid import UUID, uuid4

import httpx
from pydantic import SecretStr

from app.connectors.contracts import ConnectorKind
from app.connectors.errors import ConnectorError, ConnectorFailure, ConnectorFailureCode
from app.identity.contracts import AccessContext
from app.telemetry import TelemetryValue, sanitize_telemetry_attributes

type JsonValue = bool | int | float | str | list[JsonValue] | dict[str, JsonValue] | None
type JsonObject = dict[str, JsonValue]
type EventSink = Callable[[Mapping[str, object]], None]
type Sleep = Callable[[float], Awaitable[None]]
type BeforeAttempt = Callable[[], Awaitable[None]]

_PATH_TOKEN = re.compile(r"^[A-Za-z0-9_-]{1,999}$")
_WIKI_OBJECT_TYPES = {"wiki", "doc", "docx", "sheet", "mindnote", "bitable"}

_RATE_LIMIT_CODES = {99991400, 1254290}
_QUOTA_CODES = {99991403}
_FORBIDDEN_CODES = {131006, 1770032, 1254302, 1310213}
_DELETED_CODES = {1770003, 1310249}
_NOT_FOUND_CODES = {131005, 1770002, 1254040, 1254041, 1254043, 1254044, 1310214}


class FeishuCredentialSubject(StrEnum):
    TENANT = "tenant"
    USER = "user"


@dataclass(frozen=True, repr=False)
class FeishuAccessCredential:
    token: SecretStr
    tenant_key: str
    subject: FeishuCredentialSubject
    user_id: UUID | None

    def __post_init__(self) -> None:
        if not self.tenant_key.strip():
            raise ValueError("credential tenant_key is required")
        if self.subject is FeishuCredentialSubject.USER and self.user_id is None:
            raise ValueError("user credential requires user_id")
        if self.subject is FeishuCredentialSubject.TENANT and self.user_id is not None:
            raise ValueError("tenant credential cannot carry user_id")


class FeishuCredentialProvider(Protocol):
    async def get_credential(self, credential_id: UUID) -> FeishuAccessCredential: ...


@dataclass(frozen=True)
class _Route:
    method: str
    path: str


_WIKI_SPACES = _Route("GET", "/open-apis/wiki/v2/spaces")
_WIKI_NODES = _Route("GET", "/open-apis/wiki/v2/spaces/{space_id}/nodes")
_WIKI_NODE = _Route("GET", "/open-apis/wiki/v2/spaces/get_node")
_DOCX_DOCUMENT = _Route("GET", "/open-apis/docx/v1/documents/{document_id}")
_DOCX_BLOCKS = _Route("GET", "/open-apis/docx/v1/documents/{document_id}/blocks")
_BITABLE_APP = _Route("GET", "/open-apis/bitable/v1/apps/{app_token}")
_BITABLE_TABLES = _Route("GET", "/open-apis/bitable/v1/apps/{app_token}/tables")
_BITABLE_FIELDS = _Route(
    "GET",
    "/open-apis/bitable/v1/apps/{app_token}/tables/{table_id}/fields",
)
_BITABLE_RECORDS_SEARCH = _Route(
    "POST",
    "/open-apis/bitable/v1/apps/{app_token}/tables/{table_id}/records/search",
)
_SHEETS_SPREADSHEET = _Route(
    "GET",
    "/open-apis/sheets/v3/spreadsheets/{spreadsheet_token}",
)
_SHEETS_QUERY = _Route(
    "GET",
    "/open-apis/sheets/v3/spreadsheets/{spreadsheet_token}/sheets/query",
)
_SHEETS_VALUES_BATCH_GET = _Route(
    "GET",
    "/open-apis/sheets/v2/spreadsheets/{spreadsheet_token}/values_batch_get",
)
_DOCUMENT_PERMISSION_AUTH = _Route(
    "GET",
    "/open-apis/drive/v1/permissions/{token}/members/auth",
)
_ALLOWED_ROUTES = frozenset(
    {
        _WIKI_SPACES,
        _WIKI_NODES,
        _WIKI_NODE,
        _DOCX_DOCUMENT,
        _DOCX_BLOCKS,
        _BITABLE_APP,
        _BITABLE_TABLES,
        _BITABLE_FIELDS,
        _BITABLE_RECORDS_SEARCH,
        _SHEETS_SPREADSHEET,
        _SHEETS_QUERY,
        _SHEETS_VALUES_BATCH_GET,
        _DOCUMENT_PERMISSION_AUTH,
    }
)

_PERMISSION_FILE_TYPES = {
    ConnectorKind.FEISHU_WIKI: "wiki",
    ConnectorKind.FEISHU_DOCX: "docx",
    ConnectorKind.FEISHU_BITABLE: "bitable",
    ConnectorKind.FEISHU_SHEETS: "sheet",
}


def _as_json_value(value: object) -> JsonValue:
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, list):
        return [_as_json_value(item) for item in value]
    if isinstance(value, Mapping):
        converted: JsonObject = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise ValueError("response object keys must be strings")
            converted[key] = _as_json_value(item)
        return converted
    raise ValueError("response contains a non-JSON value")


def _as_json_object(value: object) -> JsonObject:
    converted = _as_json_value(value)
    if not isinstance(converted, dict):
        raise ValueError("response must be a JSON object")
    return converted


def _path_value(name: str, value: str) -> str:
    if not _PATH_TOKEN.fullmatch(value):
        raise ValueError(f"{name} contains unsupported characters")
    return value


def _page_size(name: str, value: int, maximum: int) -> int:
    if not 1 <= value <= maximum:
        raise ValueError(f"{name} must be between 1 and {maximum}")
    return value


class FeishuReadTransport:
    """Closed read-only OpenAPI surface; callers cannot supply methods or paths."""

    def __init__(
        self,
        *,
        client: httpx.AsyncClient,
        credentials: FeishuCredentialProvider,
        event_sink: EventSink | None = None,
        max_attempts: int = 3,
        retry_base_seconds: float = 0.25,
        sleep: Sleep = asyncio.sleep,
    ) -> None:
        if client.base_url.scheme not in {"http", "https"} or not client.base_url.host:
            raise ValueError("Feishu client requires an absolute HTTP(S) base URL")
        if max_attempts < 1:
            raise ValueError("max_attempts must be positive")
        if not math.isfinite(retry_base_seconds) or retry_base_seconds <= 0:
            raise ValueError("retry_base_seconds must be finite and positive")
        self._client = client
        self._credentials = credentials
        self._event_sink = event_sink
        self._max_attempts = max_attempts
        self._retry_base_seconds = retry_base_seconds
        self._sleep = sleep

    async def list_wiki_spaces(
        self,
        *,
        access: AccessContext,
        page_size: int,
        page_token: str | None,
    ) -> JsonObject:
        params = [("page_size", str(_page_size("page_size", page_size, 50)))]
        if page_token is not None:
            params.append(("page_token", page_token))
        return await self._request(
            route=_WIKI_SPACES,
            connector_name=ConnectorKind.FEISHU_WIKI,
            access=access,
            source_locator=None,
            path_values={},
            params=params,
            json_body=None,
        )

    async def list_wiki_nodes(
        self,
        *,
        access: AccessContext,
        space_id: str,
        parent_node_token: str | None,
        page_size: int,
        page_token: str | None,
    ) -> JsonObject:
        params = [("page_size", str(_page_size("page_size", page_size, 50)))]
        if parent_node_token is not None:
            params.append(("parent_node_token", parent_node_token))
        if page_token is not None:
            params.append(("page_token", page_token))
        return await self._request(
            route=_WIKI_NODES,
            connector_name=ConnectorKind.FEISHU_WIKI,
            access=access,
            source_locator=f"wiki://{space_id}",
            path_values={"space_id": _path_value("space_id", space_id)},
            params=params,
            json_body=None,
        )

    async def get_wiki_node(
        self,
        *,
        access: AccessContext,
        token: str,
        obj_type: str | None,
    ) -> JsonObject:
        params = [("token", token)]
        if obj_type is not None:
            if obj_type not in _WIKI_OBJECT_TYPES:
                raise ValueError("obj_type is not a supported Wiki object type")
            params.append(("obj_type", obj_type))
        return await self._request(
            route=_WIKI_NODE,
            connector_name=ConnectorKind.FEISHU_WIKI,
            access=access,
            source_locator=f"wiki://{token}",
            path_values={},
            params=params,
            json_body=None,
        )

    async def get_docx_document(
        self,
        *,
        access: AccessContext,
        document_id: str,
    ) -> JsonObject:
        return await self._request(
            route=_DOCX_DOCUMENT,
            connector_name=ConnectorKind.FEISHU_DOCX,
            access=access,
            source_locator=f"docx://{document_id}",
            path_values={"document_id": _path_value("document_id", document_id)},
            params=[],
            json_body=None,
        )

    async def list_docx_blocks(
        self,
        *,
        access: AccessContext,
        document_id: str,
        page_size: int,
        page_token: str | None,
        document_revision_id: int = -1,
    ) -> JsonObject:
        if document_revision_id != -1 and document_revision_id < 1:
            raise ValueError("document_revision_id must be -1 or positive")
        params = [
            ("page_size", str(_page_size("page_size", page_size, 500))),
            ("document_revision_id", str(document_revision_id)),
        ]
        if page_token is not None:
            params.append(("page_token", page_token))
        return await self._request(
            route=_DOCX_BLOCKS,
            connector_name=ConnectorKind.FEISHU_DOCX,
            access=access,
            source_locator=f"docx://{document_id}",
            path_values={"document_id": _path_value("document_id", document_id)},
            params=params,
            json_body=None,
        )

    async def search_bitable_records(
        self,
        *,
        access: AccessContext,
        app_token: str,
        table_id: str,
        page_size: int,
        page_token: str | None,
    ) -> JsonObject:
        params = [("page_size", str(_page_size("page_size", page_size, 500)))]
        if page_token is not None:
            params.append(("page_token", page_token))
        return await self._request(
            route=_BITABLE_RECORDS_SEARCH,
            connector_name=ConnectorKind.FEISHU_BITABLE,
            access=access,
            source_locator=f"bitable://{app_token}/{table_id}",
            path_values={
                "app_token": _path_value("app_token", app_token),
                "table_id": _path_value("table_id", table_id),
            },
            params=params,
            json_body={"automatic_fields": True},
        )

    async def get_bitable_app(
        self,
        *,
        access: AccessContext,
        app_token: str,
    ) -> JsonObject:
        return await self._request(
            route=_BITABLE_APP,
            connector_name=ConnectorKind.FEISHU_BITABLE,
            access=access,
            source_locator=f"bitable://{app_token}",
            path_values={"app_token": _path_value("app_token", app_token)},
            params=[],
            json_body=None,
        )

    async def get_spreadsheet(
        self,
        *,
        access: AccessContext,
        spreadsheet_token: str,
    ) -> JsonObject:
        return await self._request(
            route=_SHEETS_SPREADSHEET,
            connector_name=ConnectorKind.FEISHU_SHEETS,
            access=access,
            source_locator=f"sheets://{spreadsheet_token}",
            path_values={
                "spreadsheet_token": _path_value(
                    "spreadsheet_token", spreadsheet_token
                )
            },
            params=[],
            json_body=None,
        )

    async def query_sheets(
        self,
        *,
        access: AccessContext,
        spreadsheet_token: str,
    ) -> JsonObject:
        return await self._request(
            route=_SHEETS_QUERY,
            connector_name=ConnectorKind.FEISHU_SHEETS,
            access=access,
            source_locator=f"sheets://{spreadsheet_token}",
            path_values={
                "spreadsheet_token": _path_value(
                    "spreadsheet_token", spreadsheet_token
                )
            },
            params=[],
            json_body=None,
        )

    async def get_sheet_values(
        self,
        *,
        access: AccessContext,
        spreadsheet_token: str,
        ranges: tuple[str, ...],
    ) -> JsonObject:
        if not ranges:
            raise ValueError("ranges must not be empty")
        params = [("ranges", value) for value in ranges]
        params.extend(
            (
                ("valueRenderOption", "ToString"),
                ("dateTimeRenderOption", "FormattedString"),
            )
        )
        return await self._request(
            route=_SHEETS_VALUES_BATCH_GET,
            connector_name=ConnectorKind.FEISHU_SHEETS,
            access=access,
            source_locator=f"sheets://{spreadsheet_token}",
            path_values={
                "spreadsheet_token": _path_value(
                    "spreadsheet_token", spreadsheet_token
                )
            },
            params=params,
            json_body=None,
        )

    async def list_bitable_tables(
        self,
        *,
        access: AccessContext,
        app_token: str,
        page_size: int,
        page_token: str | None,
    ) -> JsonObject:
        params = [("page_size", str(_page_size("page_size", page_size, 100)))]
        if page_token is not None:
            params.append(("page_token", page_token))
        return await self._request(
            route=_BITABLE_TABLES,
            connector_name=ConnectorKind.FEISHU_BITABLE,
            access=access,
            source_locator=f"bitable://{app_token}",
            path_values={"app_token": _path_value("app_token", app_token)},
            params=params,
            json_body=None,
        )

    async def list_bitable_fields(
        self,
        *,
        access: AccessContext,
        app_token: str,
        table_id: str,
        page_size: int,
        page_token: str | None,
    ) -> JsonObject:
        params = [("page_size", str(_page_size("page_size", page_size, 100)))]
        if page_token is not None:
            params.append(("page_token", page_token))
        return await self._request(
            route=_BITABLE_FIELDS,
            connector_name=ConnectorKind.FEISHU_BITABLE,
            access=access,
            source_locator=f"bitable://{app_token}/{table_id}",
            path_values={
                "app_token": _path_value("app_token", app_token),
                "table_id": _path_value("table_id", table_id),
            },
            params=params,
            json_body=None,
        )

    async def check_document_view_permission(
        self,
        *,
        access: AccessContext,
        connector_name: ConnectorKind,
        token: str,
        file_type: str,
        before_attempt: BeforeAttempt | None = None,
    ) -> JsonObject:
        expected_file_type = _PERMISSION_FILE_TYPES.get(connector_name)
        if expected_file_type is None or file_type != expected_file_type:
            raise ValueError("permission token type does not match connector")
        token = _path_value("token", token)
        return await self._request(
            route=_DOCUMENT_PERMISSION_AUTH,
            connector_name=connector_name,
            access=access,
            source_locator=f"{file_type}://{token}",
            path_values={"token": token},
            params=[("action", "view"), ("type", file_type)],
            json_body=None,
            required_subject=FeishuCredentialSubject.USER,
            before_attempt=before_attempt,
        )

    async def _request(
        self,
        *,
        route: _Route,
        connector_name: ConnectorKind,
        access: AccessContext,
        source_locator: str | None,
        path_values: Mapping[str, str],
        params: list[tuple[str, str]],
        json_body: JsonObject | None,
        required_subject: FeishuCredentialSubject | None = None,
        before_attempt: BeforeAttempt | None = None,
    ) -> JsonObject:
        if route not in _ALLOWED_ROUTES:
            raise ValueError("Feishu route is not in the read-only allowlist")
        correlation_id = uuid4()
        credential_id = access.credential_id
        if credential_id is None:
            raise self._error(
                connector_name=connector_name,
                code=ConnectorFailureCode.CONFIGURATION_MISSING,
                source_locator=source_locator,
                correlation_id=correlation_id,
            )
        credential = await self._credentials.get_credential(credential_id)
        if credential.tenant_key != access.tenant_key or (
            required_subject is FeishuCredentialSubject.USER
            and (
                credential.subject is not FeishuCredentialSubject.USER
                or credential.user_id != access.user_id
            )
        ):
            raise self._error(
                connector_name=connector_name,
                code=ConnectorFailureCode.FORBIDDEN,
                source_locator=source_locator,
                correlation_id=correlation_id,
            )
        headers = {
            "Authorization": f"Bearer {credential.token.get_secret_value()}"
        }
        path = route.path.format_map(path_values)

        for attempt in range(1, self._max_attempts + 1):
            if before_attempt is not None:
                await before_attempt()
            try:
                response = await self._client.request(
                    route.method,
                    path,
                    params=httpx.QueryParams(tuple(params)),
                    json=json_body,
                    headers=headers,
                )
            except httpx.TimeoutException as exc:
                error = self._error(
                    connector_name=connector_name,
                    code=ConnectorFailureCode.TIMEOUT,
                    source_locator=source_locator,
                    correlation_id=correlation_id,
                )
                if attempt < self._max_attempts:
                    await self._sleep(self._retry_base_seconds * (2 ** (attempt - 1)))
                    continue
                self._emit(correlation_id, attempt, "error", error.failure.code)
                raise error from exc
            except httpx.RequestError as exc:
                error = self._error(
                    connector_name=connector_name,
                    code=ConnectorFailureCode.SOURCE_UNAVAILABLE,
                    source_locator=source_locator,
                    correlation_id=correlation_id,
                )
                if attempt < self._max_attempts:
                    await self._sleep(self._retry_base_seconds * (2 ** (attempt - 1)))
                    continue
                self._emit(correlation_id, attempt, "error", error.failure.code)
                raise error from exc

            payload: JsonObject | None
            try:
                payload = _as_json_object(response.json())
            except (ValueError, TypeError):
                payload = None
            code = payload.get("code") if payload is not None else None
            if response.is_success and payload is not None and code == 0:
                data = payload.get("data")
                if isinstance(data, dict):
                    self._emit(correlation_id, attempt, "success", None)
                    return data
                error = self._error(
                    connector_name=connector_name,
                    code=ConnectorFailureCode.MALFORMED_RESPONSE,
                    source_locator=source_locator,
                    correlation_id=correlation_id,
                )
            else:
                error = self._error(
                    connector_name=connector_name,
                    code=self._failure_code(response.status_code, code),
                    source_locator=source_locator,
                    correlation_id=correlation_id,
                )

            if error.failure.retryable and attempt < self._max_attempts:
                await self._sleep(
                    self._retry_delay(response.headers.get("Retry-After"), attempt)
                )
                continue
            self._emit(correlation_id, attempt, "error", error.failure.code)
            raise error

        raise AssertionError("unreachable retry loop")

    def _failure_code(self, status_code: int, raw_code: JsonValue) -> ConnectorFailureCode:
        code = raw_code if isinstance(raw_code, int) and not isinstance(raw_code, bool) else None
        if code in _QUOTA_CODES:
            return ConnectorFailureCode.QUOTA_EXCEEDED
        if status_code == 429 or code in _RATE_LIMIT_CODES:
            return ConnectorFailureCode.RATE_LIMITED
        if status_code == 403 or code in _FORBIDDEN_CODES:
            return ConnectorFailureCode.FORBIDDEN
        if code in _DELETED_CODES:
            return ConnectorFailureCode.DELETED
        if code == 1063005:
            return ConnectorFailureCode.DELETED
        if code == 1063006:
            return ConnectorFailureCode.RATE_LIMITED
        if status_code == 404 or code in _NOT_FOUND_CODES:
            return ConnectorFailureCode.NOT_FOUND
        if status_code >= 500 or code in {1066001, 1066002}:
            return ConnectorFailureCode.SOURCE_UNAVAILABLE
        return ConnectorFailureCode.MALFORMED_RESPONSE

    def _retry_delay(self, retry_after: str | None, attempt: int) -> float:
        if retry_after is not None:
            try:
                delay = float(retry_after)
            except ValueError:
                delay = -1
            if math.isfinite(delay) and delay >= 0:
                return delay
        return self._retry_base_seconds * float(2 ** (attempt - 1))

    @staticmethod
    def _error(
        *,
        connector_name: ConnectorKind,
        code: ConnectorFailureCode,
        source_locator: str | None,
        correlation_id: UUID,
    ) -> ConnectorError:
        return ConnectorError(
            ConnectorFailure(
                connector_name=connector_name,
                code=code,
                source_locator=source_locator,
                retryable=code
                in {
                    ConnectorFailureCode.RATE_LIMITED,
                    ConnectorFailureCode.QUOTA_EXCEEDED,
                    ConnectorFailureCode.SOURCE_UNAVAILABLE,
                    ConnectorFailureCode.TIMEOUT,
                    ConnectorFailureCode.STALE_REVISION,
                },
                occurred_at=datetime.now(UTC),
                correlation_id=correlation_id,
            )
        )

    def _emit(
        self,
        correlation_id: UUID,
        attempt: int,
        outcome: str,
        code: ConnectorFailureCode | None,
    ) -> None:
        if self._event_sink is None:
            return
        raw: dict[str, object] = {
            "event_kind": "feishu_openapi",
            "correlation_id": correlation_id,
            "attempt": attempt,
            "outcome": outcome,
        }
        if code is not None:
            raw["safe_error_code"] = code.value
        sanitized: dict[str, TelemetryValue] = sanitize_telemetry_attributes(raw)
        self._event_sink(sanitized)
