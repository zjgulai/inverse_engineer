"""Shared deterministic logical-identity derivation for exact Evidence outputs.

The projector and the Ledger must derive the same Claim identities from the
same canonical ProposedClaim payload, so the derivation lives here instead of
duplicating the canonical form on both sides.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid5


def canonical_decimal_string(value: Decimal) -> str:
    if value.is_zero():
        return "0"
    rendered = format(value, "f")
    if "." in rendered:
        rendered = rendered.rstrip("0").rstrip(".")
    return "0" if rendered in {"", "-0"} else rendered


def canonical_logical_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return canonical_decimal_string(value)
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat(timespec="microseconds")
    if isinstance(value, StrEnum):
        return value.value
    if isinstance(value, dict):
        return {str(key): canonical_logical_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [canonical_logical_value(item) for item in value]
    if isinstance(value, (set, frozenset)):
        return sorted((canonical_logical_value(item) for item in value), key=str)
    return value


def canonical_logical_json(value: Any) -> str:
    return json.dumps(
        canonical_logical_value(value),
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def logical_hash(value: Any) -> str:
    return hashlib.sha256(canonical_logical_json(value).encode("utf-8")).hexdigest()


def derive_output_id(
    worker_run_id: UUID,
    *,
    output_class: str,
    ordinal: int,
    logical_value: Any,
) -> UUID:
    return uuid5(
        worker_run_id,
        f"m1a-evidence-ledger:{output_class}:{ordinal}:{logical_hash(logical_value)}",
    )
