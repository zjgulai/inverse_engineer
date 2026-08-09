from enum import StrEnum
from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import Field, model_validator

from app.core.types import (
    AwareUTCDateTime,
    ContractModel,
    NonEmptyStr,
    SHA256Hex,
)


class DocxSpan(ContractModel):
    span_kind: Literal["docx"]
    document_id: NonEmptyStr
    block_id: NonEmptyStr
    char_start: int = Field(ge=0)
    char_end: int = Field(gt=0)

    @model_validator(mode="after")
    def validate_offsets(self) -> Self:
        if self.char_end <= self.char_start:
            raise ValueError("char_end must be greater than char_start")
        return self


class WikiSpan(ContractModel):
    span_kind: Literal["wiki"]
    space_id: NonEmptyStr
    node_token: NonEmptyStr
    obj_token: NonEmptyStr


class BitableSpan(ContractModel):
    span_kind: Literal["bitable"]
    app_token: NonEmptyStr
    table_id: NonEmptyStr
    record_id: NonEmptyStr
    field_id: NonEmptyStr
    field_name: NonEmptyStr


class SheetSpan(ContractModel):
    span_kind: Literal["sheet"]
    spreadsheet_token: NonEmptyStr
    sheet_id: NonEmptyStr
    a1_range: NonEmptyStr


SourceSpan = Annotated[
    DocxSpan | WikiSpan | BitableSpan | SheetSpan,
    Field(discriminator="span_kind"),
]


class ChunkStatus(StrEnum):
    ACTIVE = "active"
    STALE = "stale"
    DELETED = "deleted"
    FORBIDDEN = "forbidden"


class NormalizedChunk(ContractModel):
    tenant_key: NonEmptyStr
    chunk_id: UUID
    source_id: UUID
    resource_id: UUID | None
    source_revision_id: UUID
    status: ChunkStatus
    title: NonEmptyStr | None
    heading: NonEmptyStr | None
    text: NonEmptyStr
    source_locator: NonEmptyStr
    spans: tuple[SourceSpan, ...] = Field(min_length=1)
    title_lexemes: tuple[NonEmptyStr, ...]
    body_lexemes: tuple[NonEmptyStr, ...]
    content_hash: SHA256Hex
    locator_hash: SHA256Hex
    untrusted_content: Literal[True] = True
    created_at: AwareUTCDateTime
