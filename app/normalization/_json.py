from __future__ import annotations

import json
from decimal import Decimal

type JsonScalar = bool | Decimal | str | None
type JsonValue = JsonScalar | list[JsonValue] | dict[str, JsonValue]
type JsonObject = dict[str, JsonValue]


def parse_json_object(body: bytes) -> JsonObject:
    try:
        value: object = json.loads(
            body.decode("utf-8"),
            parse_float=Decimal,
            parse_int=Decimal,
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("artifact body must be valid UTF-8 JSON") from exc
    return as_object(value, "artifact body")


def as_object(value: object, name: str) -> JsonObject:
    if not isinstance(value, dict) or not all(isinstance(key, str) for key in value):
        raise ValueError(f"{name} must be an object")
    result: JsonObject = {}
    for key, item in value.items():
        if not isinstance(key, str):
            raise ValueError(f"{name} keys must be strings")
        result[key] = as_json_value(item, f"{name}.{key}")
    return result


def as_json_value(value: object, name: str) -> JsonValue:
    if value is None or isinstance(value, (bool, Decimal, str)):
        return value
    if isinstance(value, list):
        return [as_json_value(item, name) for item in value]
    if isinstance(value, dict):
        return as_object(value, name)
    raise ValueError(f"{name} contains an unsupported JSON value")


def object_field(parent: JsonObject, key: str) -> JsonObject:
    return as_object(parent.get(key), key)


def object_list(parent: JsonObject, key: str) -> list[JsonObject]:
    value = parent.get(key)
    if not isinstance(value, list):
        raise ValueError(f"{key} must be a list")
    return [as_object(item, key) for item in value]


def string_field(parent: JsonObject, key: str) -> str:
    value = parent.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{key} must be a non-empty string")
    return value
