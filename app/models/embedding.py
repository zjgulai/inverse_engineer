from __future__ import annotations

import math
from decimal import Decimal
from typing import Protocol, Self
from uuid import UUID

from pydantic import Field, SecretStr, model_validator

from app.core.types import ContractModel, NonEmptyStr


class EmbeddingBudget(ContractModel):
    max_input_tokens: int = Field(gt=0)
    max_cost_usd: Decimal = Field(gt=0)
    max_wall_seconds: int = Field(gt=0)


class EmbeddingRequest(ContractModel):
    request_id: UUID
    tenant_key: NonEmptyStr
    task_id: UUID
    model_name: NonEmptyStr
    texts: tuple[SecretStr, ...] = Field(min_length=1, max_length=2048)
    input_source_ids: tuple[UUID, ...]
    credential_id: UUID | None
    expected_dimensions: int = Field(gt=0)
    budget: EmbeddingBudget

    @model_validator(mode="after")
    def validate_texts(self) -> Self:
        if any(not text.get_secret_value().strip() for text in self.texts):
            raise ValueError("embedding input text cannot be empty")
        return self


class EmbeddingResponse(ContractModel):
    request_id: UUID
    model_name: NonEmptyStr
    dimensions: int = Field(gt=0)
    vectors: tuple[tuple[float, ...], ...]
    input_tokens: int = Field(ge=0)
    cost_usd: Decimal = Field(ge=0)

    @model_validator(mode="after")
    def validate_vectors(self) -> Self:
        if not self.vectors:
            raise ValueError("embedding response requires vectors")
        if any(len(vector) != self.dimensions for vector in self.vectors):
            raise ValueError("embedding vector dimensions do not match")
        if any(not math.isfinite(value) for vector in self.vectors for value in vector):
            raise ValueError("embedding vectors must contain finite values")
        return self


class EmbeddingGateway(Protocol):
    async def embed(self, request: EmbeddingRequest) -> EmbeddingResponse: ...
