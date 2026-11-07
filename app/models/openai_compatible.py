from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Mapping
from datetime import UTC, datetime
from decimal import Decimal
from time import perf_counter
from typing import Any, Literal, TypeVar, cast
from uuid import UUID, uuid4

import httpx
from pydantic import SecretStr, ValidationError

from app.core.types import ContractModel, SHA256Hex
from app.models.audit import ModelInvocationAudit, ModelInvocationAuditSink
from app.models.contracts import (
    ModelRequest,
    ModelRunRecord,
    TypedModelOutputRecord,
    canonical_typed_model_output,
)
from app.models.embedding import EmbeddingRequest, EmbeddingResponse
from app.models.gateway import (
    ModelGatewayFailure,
    StructuredOutputValidator,
    TypedModelOutputReplay,
    WorkerModelBudgetAuthority,
)

OutputT = TypeVar("OutputT", bound=ContractModel)
_MILLION = Decimal(1_000_000)


class ModelGatewayError(ModelGatewayFailure):
    pass


def _sha256(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _object(value: Any) -> Mapping[str, Any]:
    if not isinstance(value, dict):
        raise ValueError("response must be an object")
    return cast(Mapping[str, Any], value)


def _nonnegative_integer(parent: Mapping[str, Any], key: str) -> int:
    value = parent.get(key)
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ValueError(f"{key} must be a nonnegative integer")
    return value


def _required_string(parent: Mapping[str, Any], key: str) -> str:
    value = parent.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{key} must be a non-empty string")
    return value.strip()


def _model_revision(payload: Mapping[str, Any]) -> str:
    model = _required_string(payload, "model")
    fingerprint = payload.get("system_fingerprint")
    if fingerprint is None:
        return model
    if not isinstance(fingerprint, str) or not fingerprint.strip():
        raise ValueError("system_fingerprint must be a non-empty string when present")
    return f"{model}@{fingerprint.strip()}"


def _cost(
    input_tokens: int,
    output_tokens: int,
    input_rate: Decimal,
    output_rate: Decimal,
) -> Decimal:
    return (Decimal(input_tokens) * input_rate + Decimal(output_tokens) * output_rate) / _MILLION


class _AuditRecorder:
    def __init__(
        self,
        *,
        provider: str,
        audit_sink: ModelInvocationAuditSink,
    ) -> None:
        if not provider.strip():
            raise ValueError("provider is required")
        self.provider = provider.strip()
        self.audit_sink = audit_sink

    async def record(
        self,
        *,
        request_id: Any,
        tenant_key: str,
        task_id: Any,
        model_name: str,
        model_revision: str | None,
        status: Literal["succeeded", "failed"],
        prompt_template_version: str,
        input_source_ids: tuple[Any, ...],
        input_hash: str,
        output_hash: str | None,
        input_tokens: int,
        output_tokens: int,
        cost_usd: Decimal,
        started_at: datetime,
        started_counter: float,
        safe_error_code: str | None,
        execution_spec_hash: SHA256Hex | None = None,
        budget_reservation_id: UUID | None = None,
        prompt_hash: SHA256Hex | None = None,
        typed_output: TypedModelOutputRecord | None = None,
    ) -> None:
        finished_at = datetime.now(UTC)
        latency_ms = max(0, int((perf_counter() - started_counter) * 1_000))
        valid = status == "succeeded"
        run = ModelRunRecord(
            model_run_id=uuid4(),
            request_id=request_id,
            tenant_key=tenant_key,
            task_id=task_id,
            provider=self.provider,
            model_name=model_name,
            model_revision=model_revision,
            status=status,
            prompt_template_version=prompt_template_version,
            input_source_ids=input_source_ids,
            input_hash=input_hash,
            output_hash=output_hash,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            cost_usd=cost_usd,
            latency_ms=latency_ms,
            structured_output_valid=valid,
            safe_error_code=safe_error_code,
            started_at=started_at,
            finished_at=finished_at,
        )
        await self.audit_sink.record(
            ModelInvocationAudit(
                run=run,
                latency_ms=latency_ms,
                structured_output_valid=valid,
                safe_error_code=safe_error_code,
                execution_spec_hash=execution_spec_hash,
                budget_reservation_id=budget_reservation_id,
                prompt_hash=prompt_hash,
                typed_output=typed_output,
            )
        )


class OpenAICompatibleModelGateway:
    def __init__(
        self,
        *,
        client: httpx.AsyncClient,
        api_key: SecretStr,
        provider: str,
        input_cost_per_million_usd: Decimal,
        output_cost_per_million_usd: Decimal,
        audit_sink: ModelInvocationAuditSink,
        typed_output_replay: TypedModelOutputReplay | None = None,
        budget_authority: WorkerModelBudgetAuthority | None = None,
        timeout_seconds: float = 30.0,
    ) -> None:
        if input_cost_per_million_usd < 0 or output_cost_per_million_usd < 0:
            raise ValueError("model prices cannot be negative")
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        self._client = client
        self._api_key = api_key
        self._input_rate = input_cost_per_million_usd
        self._output_rate = output_cost_per_million_usd
        self._audit = _AuditRecorder(provider=provider, audit_sink=audit_sink)
        self._typed_output_replay = typed_output_replay
        self._budget_authority = budget_authority
        self._timeout_seconds = timeout_seconds

    async def generate_structured(
        self,
        request: ModelRequest,
        output_type: type[OutputT],
        *,
        execution_spec_hash: SHA256Hex | None = None,
        context_validator: StructuredOutputValidator[OutputT] | None = None,
    ) -> OutputT:
        if not issubclass(output_type, ContractModel):
            raise TypeError("structured output type must inherit ContractModel")
        if execution_spec_hash is not None and (
            request.input_hash is None or request.output_schema_version is None
        ):
            raise ModelGatewayError("MODEL_TYPED_IDENTITY_REQUIRED")
        if self._typed_output_replay is not None:
            replay = await self._typed_output_replay.load(
                request,
                output_type,
                execution_spec_hash=execution_spec_hash,
                context_validator=context_validator,
            )
            if replay is not None:
                return replay
        budget_reservation_id: UUID | None = None
        if execution_spec_hash is not None and self._budget_authority is None:
            raise ModelGatewayError("MODEL_BUDGET_AUTHORITY_REQUIRED")
        if self._budget_authority is not None:
            if execution_spec_hash is None:
                raise ModelGatewayError("MODEL_BUDGET_BINDING_REQUIRED")
            try:
                budget_reservation_id = await self._budget_authority.reserve_worker_model(
                    request,
                    execution_spec_hash=execution_spec_hash,
                )
            except ModelGatewayFailure as error:
                raise ModelGatewayError(error.safe_error_code) from None
        started_at = datetime.now(UTC)
        started_counter = perf_counter()
        prompt = request.prompt.get_secret_value()
        prompt_hash = _sha256(prompt.encode("utf-8"))
        input_hash = request.input_hash or _sha256(prompt.encode("utf-8"))
        input_tokens = 0
        output_tokens = 0
        cost_usd = Decimal(0)
        revision: str | None = None
        try:
            try:
                response = await self._client.post(
                    "/v1/chat/completions",
                    headers={
                        "Authorization": f"Bearer {self._api_key.get_secret_value()}",
                        "Content-Type": "application/json",
                    },
                    json={
                        "model": request.model_name,
                        "messages": [{"role": "user", "content": prompt}],
                        "max_tokens": request.budget.max_output_tokens,
                        "response_format": {
                            "type": "json_schema",
                            "json_schema": {
                                "name": output_type.__name__[:64],
                                "strict": True,
                                "schema": output_type.model_json_schema(),
                            },
                        },
                    },
                    timeout=min(
                        self._timeout_seconds,
                        float(request.budget.max_wall_seconds),
                    ),
                )
            except httpx.TimeoutException:
                raise ModelGatewayError("MODEL_TIMEOUT") from None
            except httpx.HTTPError:
                raise ModelGatewayError("MODEL_PROVIDER_ERROR") from None
            if not response.is_success:
                raise ModelGatewayError("MODEL_PROVIDER_ERROR")
            try:
                payload = _object(response.json())
                revision = _model_revision(payload)
                usage = _object(payload.get("usage"))
                input_tokens = _nonnegative_integer(usage, "prompt_tokens")
                output_tokens = _nonnegative_integer(usage, "completion_tokens")
                total_tokens = _nonnegative_integer(usage, "total_tokens")
                if total_tokens != input_tokens + output_tokens:
                    raise ValueError("token usage total is inconsistent")
                cost_usd = _cost(
                    input_tokens,
                    output_tokens,
                    self._input_rate,
                    self._output_rate,
                )
                if (
                    input_tokens > request.budget.max_input_tokens
                    or output_tokens > request.budget.max_output_tokens
                    or cost_usd > request.budget.max_cost_usd
                ):
                    raise ModelGatewayError("MODEL_BUDGET_EXCEEDED")
                choices = payload.get("choices")
                if not isinstance(choices, list) or len(choices) != 1:
                    raise ValueError("response must contain one choice")
                choice = _object(choices[0])
                message = _object(choice.get("message"))
                if message.get("tool_calls") not in (None, []):
                    raise ValueError("tool calls are not accepted")
                if message.get("refusal") not in (None, ""):
                    raise ValueError("model refusal is not structured output")
                content = _required_string(message, "content")
                result = output_type.model_validate_json(content)
                if context_validator is not None:
                    result = context_validator(result)
                    if not isinstance(result, output_type):
                        raise TypeError("context validator returned the wrong output type")
                typed_output = (
                    canonical_typed_model_output(
                        result,
                        schema_version=request.output_schema_version,
                    )
                    if request.output_schema_version is not None
                    else None
                )
                output_hash = (
                    typed_output.output_hash
                    if typed_output is not None
                    else _sha256(result.model_dump_json().encode("utf-8"))
                )
            except ModelGatewayError:
                raise
            except (TypeError, ValueError, ValidationError, json.JSONDecodeError):
                raise ModelGatewayError("MODEL_OUTPUT_INVALID") from None
            await self._audit.record(
                request_id=request.request_id,
                tenant_key=request.tenant_key,
                task_id=request.task_id,
                model_name=request.model_name,
                model_revision=revision,
                status="succeeded",
                prompt_template_version=request.prompt_template_version,
                input_source_ids=request.input_source_ids,
                input_hash=input_hash,
                output_hash=output_hash,
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                cost_usd=cost_usd,
                started_at=started_at,
                started_counter=started_counter,
                safe_error_code=None,
                execution_spec_hash=execution_spec_hash,
                budget_reservation_id=budget_reservation_id,
                prompt_hash=prompt_hash,
                typed_output=typed_output,
            )
            return result
        except ModelGatewayError as error:
            await self._audit.record(
                request_id=request.request_id,
                tenant_key=request.tenant_key,
                task_id=request.task_id,
                model_name=request.model_name,
                model_revision=revision,
                status="failed",
                prompt_template_version=request.prompt_template_version,
                input_source_ids=request.input_source_ids,
                input_hash=input_hash,
                output_hash=None,
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                cost_usd=cost_usd,
                started_at=started_at,
                started_counter=started_counter,
                safe_error_code=error.safe_error_code,
                execution_spec_hash=execution_spec_hash,
                budget_reservation_id=budget_reservation_id,
                prompt_hash=prompt_hash,
            )
            raise


class OpenAICompatibleEmbeddingGateway:
    def __init__(
        self,
        *,
        client: httpx.AsyncClient,
        api_key: SecretStr,
        provider: str,
        input_cost_per_million_usd: Decimal,
        audit_sink: ModelInvocationAuditSink,
        timeout_seconds: float = 30.0,
    ) -> None:
        if input_cost_per_million_usd < 0:
            raise ValueError("embedding price cannot be negative")
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        self._client = client
        self._api_key = api_key
        self._input_rate = input_cost_per_million_usd
        self._audit = _AuditRecorder(provider=provider, audit_sink=audit_sink)
        self._timeout_seconds = timeout_seconds

    async def embed(self, request: EmbeddingRequest) -> EmbeddingResponse:
        started_at = datetime.now(UTC)
        started_counter = perf_counter()
        texts = tuple(text.get_secret_value() for text in request.texts)
        input_hash = _sha256(
            json.dumps(
                texts,
                ensure_ascii=False,
                separators=(",", ":"),
            ).encode("utf-8")
        )
        input_tokens = 0
        cost_usd = Decimal(0)
        revision: str | None = None
        try:
            try:
                response = await self._client.post(
                    "/v1/embeddings",
                    headers={
                        "Authorization": f"Bearer {self._api_key.get_secret_value()}",
                        "Content-Type": "application/json",
                    },
                    json={
                        "dimensions": request.expected_dimensions,
                        "encoding_format": "float",
                        "input": list(texts),
                        "model": request.model_name,
                    },
                    timeout=min(
                        self._timeout_seconds,
                        float(request.budget.max_wall_seconds),
                    ),
                )
            except httpx.TimeoutException:
                raise ModelGatewayError("EMBEDDING_TIMEOUT") from None
            except httpx.HTTPError:
                raise ModelGatewayError("EMBEDDING_PROVIDER_ERROR") from None
            if not response.is_success:
                raise ModelGatewayError("EMBEDDING_PROVIDER_ERROR")
            try:
                payload = _object(response.json())
                response_model = _required_string(payload, "model")
                if response_model != request.model_name:
                    raise ValueError("embedding response model mismatch")
                revision = _model_revision(payload)
                usage = _object(payload.get("usage"))
                input_tokens = _nonnegative_integer(usage, "prompt_tokens")
                total_tokens = _nonnegative_integer(usage, "total_tokens")
                if total_tokens != input_tokens:
                    raise ValueError("embedding token usage total is inconsistent")
                cost_usd = Decimal(input_tokens) * self._input_rate / _MILLION
                if (
                    input_tokens > request.budget.max_input_tokens
                    or cost_usd > request.budget.max_cost_usd
                ):
                    raise ModelGatewayError("MODEL_BUDGET_EXCEEDED")
                raw_data = payload.get("data")
                if not isinstance(raw_data, list) or len(raw_data) != len(texts):
                    raise ValueError("embedding response count mismatch")
                vectors: list[tuple[float, ...]] = []
                for expected_index, raw_item in enumerate(raw_data):
                    item = _object(raw_item)
                    if _nonnegative_integer(item, "index") != expected_index:
                        raise ValueError("embedding response order mismatch")
                    raw_vector = item.get("embedding")
                    if not isinstance(raw_vector, list):
                        raise ValueError("embedding vector must be a list")
                    vector: list[float] = []
                    for raw_value in raw_vector:
                        if not isinstance(raw_value, (int, float)) or isinstance(raw_value, bool):
                            raise ValueError("embedding vector value must be numeric")
                        value = float(raw_value)
                        if not math.isfinite(value):
                            raise ValueError("embedding vector value must be finite")
                        vector.append(value)
                    if len(vector) != request.expected_dimensions:
                        raise ValueError("embedding dimensions mismatch")
                    vectors.append(tuple(vector))
                result = EmbeddingResponse(
                    request_id=request.request_id,
                    model_name=request.model_name,
                    dimensions=request.expected_dimensions,
                    vectors=tuple(vectors),
                    input_tokens=input_tokens,
                    cost_usd=cost_usd,
                )
                output_hash = _sha256(
                    json.dumps(
                        result.vectors,
                        separators=(",", ":"),
                    ).encode("utf-8")
                )
            except ModelGatewayError:
                raise
            except (TypeError, ValueError, ValidationError, json.JSONDecodeError):
                raise ModelGatewayError("EMBEDDING_OUTPUT_INVALID") from None
            await self._audit.record(
                request_id=request.request_id,
                tenant_key=request.tenant_key,
                task_id=request.task_id,
                model_name=request.model_name,
                model_revision=revision,
                status="succeeded",
                prompt_template_version="embedding@1",
                input_source_ids=request.input_source_ids,
                input_hash=input_hash,
                output_hash=output_hash,
                input_tokens=input_tokens,
                output_tokens=0,
                cost_usd=cost_usd,
                started_at=started_at,
                started_counter=started_counter,
                safe_error_code=None,
            )
            return result
        except ModelGatewayError as error:
            await self._audit.record(
                request_id=request.request_id,
                tenant_key=request.tenant_key,
                task_id=request.task_id,
                model_name=request.model_name,
                model_revision=revision,
                status="failed",
                prompt_template_version="embedding@1",
                input_source_ids=request.input_source_ids,
                input_hash=input_hash,
                output_hash=None,
                input_tokens=input_tokens,
                output_tokens=0,
                cost_usd=cost_usd,
                started_at=started_at,
                started_counter=started_counter,
                safe_error_code=error.safe_error_code,
            )
            raise
