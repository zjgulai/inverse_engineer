from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from enum import StrEnum
from typing import Literal

from pydantic import Field

from app.connectors.contracts import ConnectorKind
from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr


class FeishuEventHintKind(StrEnum):
    CONTENT_CHANGED = "content_changed"
    ACL_CHANGED = "acl_changed"
    TRASHED = "trashed"
    DELETED = "deleted"


class FeishuEventHint(ContractModel):
    event_id: NonEmptyStr
    tenant_key: NonEmptyStr
    event_type: NonEmptyStr
    kind: FeishuEventHintKind
    connector_name: ConnectorKind
    resource_external_id: NonEmptyStr
    file_token: NonEmptyStr
    file_type: Literal["docx", "wiki", "bitable", "sheet"]
    occurred_at: AwareUTCDateTime
    changed_record_ids: tuple[NonEmptyStr, ...] = Field(default_factory=tuple)
    changed_field_ids: tuple[NonEmptyStr, ...] = Field(default_factory=tuple)
    authoritative: Literal[False] = False


_EVENT_KINDS = {
    "drive.file.edit_v1": FeishuEventHintKind.CONTENT_CHANGED,
    "drive.file.title_updated_v1": FeishuEventHintKind.CONTENT_CHANGED,
    "drive.file.bitable_record_changed_v1": FeishuEventHintKind.CONTENT_CHANGED,
    "drive.file.bitable_field_changed_v1": FeishuEventHintKind.CONTENT_CHANGED,
    "drive.file.permission_member_added_v1": FeishuEventHintKind.ACL_CHANGED,
    "drive.file.permission_member_removed_v1": FeishuEventHintKind.ACL_CHANGED,
    "drive.file.trashed_v1": FeishuEventHintKind.TRASHED,
    "drive.file.deleted_v1": FeishuEventHintKind.DELETED,
}

_FILE_TYPES = {
    "docx": (ConnectorKind.FEISHU_DOCX, "docx"),
    "wiki": (ConnectorKind.FEISHU_WIKI, "wiki"),
    "bitable": (ConnectorKind.FEISHU_BITABLE, "bitable"),
    "sheet": (ConnectorKind.FEISHU_SHEETS, "sheets"),
}


def _mapping(value: object, name: str) -> Mapping[str, object]:
    if not isinstance(value, Mapping) or any(not isinstance(key, str) for key in value):
        raise ValueError(f"{name} must be an object")
    return value


def _string(mapping: Mapping[str, object], name: str) -> str:
    value = mapping.get(name)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")
    return value.strip()


def _string_tuple(mapping: Mapping[str, object], name: str) -> tuple[str, ...]:
    value = mapping.get(name)
    if value is None:
        return ()
    if not isinstance(value, list):
        raise ValueError(f"{name} must be a list")
    result: list[str] = []
    for item in value:
        if not isinstance(item, str) or not item.strip():
            raise ValueError(f"{name} entries must be non-empty strings")
        result.append(item.strip())
    return tuple(result)


def normalize_feishu_document_event(payload: Mapping[str, object]) -> FeishuEventHint:
    if payload.get("schema") != "2.0":
        raise ValueError("only Feishu event schema 2.0 is supported")
    header = _mapping(payload.get("header"), "header")
    event = _mapping(payload.get("event"), "event")
    event_type = _string(header, "event_type")
    try:
        kind = _EVENT_KINDS[event_type]
    except KeyError as exc:
        raise ValueError("unsupported Feishu document event type") from exc
    file_type_value = _string(event, "file_type")
    try:
        connector_name, prefix = _FILE_TYPES[file_type_value]
    except KeyError as exc:
        raise ValueError("unsupported Feishu document file_type") from exc
    file_token = _string(event, "file_token")
    if connector_name is ConnectorKind.FEISHU_WIKI:
        space_id = _string(event, "space_id")
        resource_external_id = f"wiki:{space_id}:{file_token}"
    else:
        resource_external_id = f"{prefix}:{file_token}"
    create_time = _string(header, "create_time")
    try:
        create_time_ms = int(create_time)
    except ValueError as exc:
        raise ValueError("create_time must be Unix milliseconds") from exc
    if create_time_ms < 0:
        raise ValueError("create_time must be non-negative")
    occurred_at = datetime.fromtimestamp(create_time_ms / 1000, tz=UTC)
    return FeishuEventHint(
        event_id=_string(header, "event_id"),
        tenant_key=_string(header, "tenant_key"),
        event_type=event_type,
        kind=kind,
        connector_name=connector_name,
        resource_external_id=resource_external_id,
        file_token=file_token,
        file_type=file_type_value,
        occurred_at=occurred_at,
        changed_record_ids=_string_tuple(event, "record_ids"),
        changed_field_ids=_string_tuple(event, "field_ids"),
        authoritative=False,
    )
