"""Shared primitives for Reverse Core contracts (spec §6.3/§6.4/§14.1)."""

from __future__ import annotations

from enum import StrEnum
from typing import Annotated, Literal

from pydantic import Field

from app.core.types import ContractModel, NonEmptyStr, SHA256Hex


class SharingLevel(StrEnum):
    PRIVATE = "private"
    TENANT = "tenant"
    APPROVED_EXTERNAL = "approved_external"


class RetentionClass(StrEnum):
    TENANT_DEFAULT = "tenant_default"
    FIXED_PERIOD = "fixed_period"
    PERMANENT = "permanent"


class TrustLevel(StrEnum):
    UNTRUSTED = "untrusted"
    UNVERIFIED = "unverified"
    VERIFIED = "verified"


class SensitivityLevel(StrEnum):
    PUBLIC = "public"
    INTERNAL = "internal"
    CONFIDENTIAL = "confidential"


class EpistemicStatus(StrEnum):
    OBSERVED = "observed"
    INFERRED = "inferred"


class EvaluationStatus(StrEnum):
    PASS = "PASS"
    FAIL = "FAIL"
    NOT_EVALUATED = "NOT_EVALUATED"


class ParserIdentity(ContractModel):
    """Name/version/schema-version triple that must travel with every parse."""

    parser_name: NonEmptyStr
    parser_version: NonEmptyStr
    parser_schema_version: NonEmptyStr


class PageSpan(ContractModel):
    kind: Literal["page_range"] = "page_range"
    page_start: int = Field(ge=1)
    page_end: int = Field(ge=1)
    content_sha256: SHA256Hex


class FileLineSpan(ContractModel):
    kind: Literal["file_line"] = "file_line"
    path: NonEmptyStr
    line_start: int = Field(ge=1)
    line_end: int = Field(ge=1)
    content_sha256: SHA256Hex


class AstNodeSpan(ContractModel):
    kind: Literal["ast_node"] = "ast_node"
    path: NonEmptyStr
    node_id: NonEmptyStr
    content_sha256: SHA256Hex


class TraceSpan(ContractModel):
    kind: Literal["test_trace"] = "test_trace"
    test_id: NonEmptyStr
    event_index: int = Field(ge=0)
    content_sha256: SHA256Hex


ReverseSourceSpan = Annotated[
    PageSpan | FileLineSpan | AstNodeSpan | TraceSpan,
    Field(discriminator="kind"),
]

__all__ = [
    "AstNodeSpan",
    "EpistemicStatus",
    "EvaluationStatus",
    "FileLineSpan",
    "PageSpan",
    "ParserIdentity",
    "RetentionClass",
    "ReverseSourceSpan",
    "SensitivityLevel",
    "SharingLevel",
    "TraceSpan",
    "TrustLevel",
]
