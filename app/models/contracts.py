from decimal import Decimal
from typing import Literal, Self
from uuid import UUID

from pydantic import Field, SecretStr, model_validator

from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr, SHA256Hex


class ModelBudget(ContractModel):
    max_input_tokens: int = Field(gt=0)
    max_output_tokens: int = Field(gt=0)
    max_cost_usd: Decimal = Field(gt=0)
    max_wall_seconds: int = Field(gt=0)


class ModelRequest(ContractModel):
    request_id: UUID
    tenant_key: NonEmptyStr
    task_id: UUID
    model_name: NonEmptyStr
    prompt_template_version: NonEmptyStr
    prompt: SecretStr
    input_source_ids: tuple[UUID, ...]
    credential_id: UUID | None
    budget: ModelBudget


class ModelRunRecord(ContractModel):
    model_run_id: UUID
    request_id: UUID
    tenant_key: NonEmptyStr
    task_id: UUID
    provider: NonEmptyStr
    model_name: NonEmptyStr
    model_revision: NonEmptyStr | None
    status: Literal["running", "succeeded", "failed", "cancelled"]
    prompt_template_version: NonEmptyStr
    input_source_ids: tuple[UUID, ...]
    input_hash: SHA256Hex
    output_hash: SHA256Hex | None
    input_tokens: int = Field(ge=0)
    output_tokens: int = Field(ge=0)
    cost_usd: Decimal = Field(ge=0)
    latency_ms: int | None = Field(default=None, ge=0)
    structured_output_valid: bool | None
    safe_error_code: NonEmptyStr | None
    started_at: AwareUTCDateTime
    finished_at: AwareUTCDateTime | None

    @model_validator(mode="after")
    def validate_timeline(self) -> Self:
        if self.finished_at is not None and self.finished_at < self.started_at:
            raise ValueError("finished_at cannot be earlier than started_at")
        if self.status == "running" and self.finished_at is not None:
            raise ValueError("running model run cannot have finished_at")
        if self.status != "running" and self.finished_at is None:
            raise ValueError("terminal model run requires finished_at")
        if self.status == "running":
            if any(
                value is not None
                for value in (
                    self.model_revision,
                    self.latency_ms,
                    self.structured_output_valid,
                    self.safe_error_code,
                )
            ):
                raise ValueError("running model run cannot have terminal audit fields")
        elif self.latency_ms is None:
            raise ValueError("terminal model run requires latency_ms")
        if self.status == "succeeded":
            if self.model_revision is None or self.output_hash is None:
                raise ValueError("successful model run requires revision and output hash")
            if self.structured_output_valid is not True or self.safe_error_code is not None:
                raise ValueError("successful model run requires valid structured output")
        elif self.status in {"failed", "cancelled"}:
            if self.structured_output_valid is not False or self.safe_error_code is None:
                raise ValueError("failed model run requires a safe error code")
            if self.output_hash is not None:
                raise ValueError("failed model run cannot have output hash")
        return self
