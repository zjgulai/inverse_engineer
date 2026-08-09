import json
from decimal import Decimal
from uuid import UUID

import httpx
import pytest
from pydantic import BaseModel, SecretStr

from app.core.types import ContractModel
from app.models.contracts import ModelBudget, ModelRequest
from app.models.embedding import EmbeddingBudget, EmbeddingRequest
from app.models.openai_compatible import (
    ModelGatewayError,
    ModelInvocationAudit,
    OpenAICompatibleEmbeddingGateway,
    OpenAICompatibleModelGateway,
)


class StructuredResult(ContractModel):
    label: str
    score: int


class NonContractResult(BaseModel):
    label: str


class RecordingSink:
    def __init__(self) -> None:
        self.audits: list[ModelInvocationAudit] = []

    async def record(self, audit: ModelInvocationAudit) -> None:
        self.audits.append(audit)


def _model_request() -> ModelRequest:
    return ModelRequest(
        request_id=UUID("00000000-0000-4300-8000-000000000001"),
        tenant_key="tenant-a",
        task_id=UUID("00000000-0000-4301-8000-000000000001"),
        model_name="approved-model",
        prompt_template_version="structured@1",
        prompt=SecretStr("L4 confidential prompt body"),
        input_source_ids=(UUID("00000000-0000-4302-8000-000000000001"),),
        credential_id=UUID("00000000-0000-4303-8000-000000000001"),
        budget=ModelBudget(
            max_input_tokens=1_000,
            max_output_tokens=100,
            max_cost_usd=Decimal("1.00"),
            max_wall_seconds=15,
        ),
    )


@pytest.mark.asyncio
async def test_structured_adapter_rejects_non_contract_schema_before_http() -> None:
    sink = RecordingSink()

    def handler(_: httpx.Request) -> httpx.Response:
        raise AssertionError("HTTP must not be called for a non-canonical schema")

    async with httpx.AsyncClient(
        base_url="https://approved-model.example.test",
        transport=httpx.MockTransport(handler),
    ) as client:
        gateway = OpenAICompatibleModelGateway(
            client=client,
            api_key=SecretStr("super-secret-key"),
            provider="approved-provider",
            input_cost_per_million_usd=Decimal("2.00"),
            output_cost_per_million_usd=Decimal("8.00"),
            audit_sink=sink,
        )
        with pytest.raises(TypeError, match="ContractModel"):
            await gateway.generate_structured(_model_request(), NonContractResult)

    assert sink.audits == []


@pytest.mark.asyncio
async def test_structured_adapter_uses_strict_schema_and_records_hash_only_audit() -> None:
    sink = RecordingSink()

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/chat/completions"
        assert request.headers["authorization"] == "Bearer super-secret-key"
        payload = json.loads(request.content)
        assert payload["model"] == "approved-model"
        assert payload["response_format"]["type"] == "json_schema"
        assert payload["response_format"]["json_schema"]["strict"] is True
        assert payload["max_tokens"] == 100
        return httpx.Response(
            200,
            json={
                "id": "completion-1",
                "model": "approved-model-2026-07-30",
                "system_fingerprint": "revision-a",
                "choices": [
                    {"message": {"content": '{"label":"relevant","score":9}'}}
                ],
                "usage": {
                    "prompt_tokens": 120,
                    "completion_tokens": 20,
                    "total_tokens": 140,
                },
            },
        )

    async with httpx.AsyncClient(
        base_url="https://approved-model.example.test",
        transport=httpx.MockTransport(handler),
    ) as client:
        gateway = OpenAICompatibleModelGateway(
            client=client,
            api_key=SecretStr("super-secret-key"),
            provider="approved-provider",
            input_cost_per_million_usd=Decimal("2.00"),
            output_cost_per_million_usd=Decimal("8.00"),
            audit_sink=sink,
        )
        result = await gateway.generate_structured(_model_request(), StructuredResult)

    assert result == StructuredResult(label="relevant", score=9)
    assert len(sink.audits) == 1
    audit = sink.audits[0]
    assert audit.run.status == "succeeded"
    assert audit.run.model_revision == "approved-model-2026-07-30@revision-a"
    assert audit.run.structured_output_valid is True
    assert audit.run.input_tokens == 120
    assert audit.run.output_tokens == 20
    assert audit.run.cost_usd == Decimal("0.000400")
    assert audit.latency_ms >= 0
    serialized = audit.model_dump_json()
    assert "L4 confidential prompt body" not in serialized
    assert "super-secret-key" not in serialized
    assert "relevant" not in serialized


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["provider", "malformed", "timeout"])
async def test_structured_adapter_fails_closed_and_redacts_provider_details(mode: str) -> None:
    sink = RecordingSink()

    def handler(request: httpx.Request) -> httpx.Response:
        if mode == "timeout":
            raise httpx.ReadTimeout(
                "L4 confidential prompt body super-secret-key",
                request=request,
            )
        if mode == "provider":
            return httpx.Response(
                500,
                json={"error": "L4 confidential prompt body super-secret-key"},
            )
        return httpx.Response(
            200,
            json={
                "model": "approved-model-rev",
                "choices": [{"message": {"content": "not-json"}}],
                "usage": {
                    "prompt_tokens": 10,
                    "completion_tokens": 3,
                    "total_tokens": 13,
                },
            },
        )

    async with httpx.AsyncClient(
        base_url="https://approved-model.example.test",
        transport=httpx.MockTransport(handler),
    ) as client:
        gateway = OpenAICompatibleModelGateway(
            client=client,
            api_key=SecretStr("super-secret-key"),
            provider="approved-provider",
            input_cost_per_million_usd=Decimal("2.00"),
            output_cost_per_million_usd=Decimal("8.00"),
            audit_sink=sink,
        )
        with pytest.raises(ModelGatewayError) as captured:
            await gateway.generate_structured(_model_request(), StructuredResult)

    assert captured.value.safe_error_code in {
        "MODEL_PROVIDER_ERROR",
        "MODEL_OUTPUT_INVALID",
        "MODEL_TIMEOUT",
    }
    assert "confidential" not in str(captured.value)
    assert "super-secret-key" not in str(captured.value)
    assert sink.audits[-1].run.status == "failed"
    assert sink.audits[-1].safe_error_code == captured.value.safe_error_code
    assert "confidential" not in sink.audits[-1].model_dump_json()


@pytest.mark.asyncio
async def test_embedding_adapter_validates_model_dimensions_order_and_usage() -> None:
    sink = RecordingSink()

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/embeddings"
        payload = json.loads(request.content)
        assert payload == {
            "dimensions": 3,
            "encoding_format": "float",
            "input": ["first confidential input", "second input"],
            "model": "approved-embedding",
        }
        return httpx.Response(
            200,
            json={
                "object": "list",
                "model": "approved-embedding",
                "data": [
                    {"object": "embedding", "index": 0, "embedding": [1.0, 0.0, 0.0]},
                    {"object": "embedding", "index": 1, "embedding": [0.0, 1.0, 0.0]},
                ],
                "usage": {"prompt_tokens": 9, "total_tokens": 9},
            },
        )

    request = EmbeddingRequest(
        request_id=UUID("00000000-0000-4400-8000-000000000001"),
        tenant_key="tenant-a",
        task_id=UUID("00000000-0000-4401-8000-000000000001"),
        model_name="approved-embedding",
        texts=(SecretStr("first confidential input"), SecretStr("second input")),
        input_source_ids=(UUID("00000000-0000-4402-8000-000000000001"),),
        credential_id=UUID("00000000-0000-4403-8000-000000000001"),
        expected_dimensions=3,
        budget=EmbeddingBudget(
            max_input_tokens=1_000,
            max_cost_usd=Decimal("1.00"),
            max_wall_seconds=10,
        ),
    )
    async with httpx.AsyncClient(
        base_url="https://approved-model.example.test",
        transport=httpx.MockTransport(handler),
    ) as client:
        gateway = OpenAICompatibleEmbeddingGateway(
            client=client,
            api_key=SecretStr("super-secret-key"),
            provider="approved-provider",
            input_cost_per_million_usd=Decimal("0.25"),
            audit_sink=sink,
        )
        result = await gateway.embed(request)

    assert result.model_name == "approved-embedding"
    assert result.dimensions == 3
    assert result.vectors == ((1.0, 0.0, 0.0), (0.0, 1.0, 0.0))
    assert result.input_tokens == 9
    assert sink.audits[-1].run.cost_usd == Decimal("0.00000225")
    assert "first confidential input" not in sink.audits[-1].model_dump_json()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "data",
    [
        [{"index": 1, "embedding": [1.0, 0.0, 0.0]}, {"index": 0, "embedding": [0.0, 1.0, 0.0]}],
        [{"index": 0, "embedding": [1.0, 0.0]}, {"index": 1, "embedding": [0.0, 1.0, 0.0]}],
        [
            {"index": 0, "embedding": [1.0, 0.0, float("nan")]},
            {"index": 1, "embedding": [0.0, 1.0, 0.0]},
        ],
    ],
)
async def test_embedding_adapter_rejects_index_dimension_and_nonfinite_vectors(
    data: list[dict[str, object]],
) -> None:
    sink = RecordingSink()

    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content=json.dumps(
                {
                    "object": "list",
                    "model": "approved-embedding",
                    "data": data,
                    "usage": {"prompt_tokens": 9, "total_tokens": 9},
                },
                allow_nan=True,
            ).encode(),
            headers={"content-type": "application/json"},
        )

    request = EmbeddingRequest(
        request_id=UUID("00000000-0000-4400-8000-000000000002"),
        tenant_key="tenant-a",
        task_id=UUID("00000000-0000-4401-8000-000000000001"),
        model_name="approved-embedding",
        texts=(SecretStr("first"), SecretStr("second")),
        input_source_ids=(),
        credential_id=None,
        expected_dimensions=3,
        budget=EmbeddingBudget(
            max_input_tokens=1_000,
            max_cost_usd=Decimal("1.00"),
            max_wall_seconds=10,
        ),
    )
    async with httpx.AsyncClient(
        base_url="https://approved-model.example.test",
        transport=httpx.MockTransport(handler),
    ) as client:
        gateway = OpenAICompatibleEmbeddingGateway(
            client=client,
            api_key=SecretStr("super-secret-key"),
            provider="approved-provider",
            input_cost_per_million_usd=Decimal("0.25"),
            audit_sink=sink,
        )
        with pytest.raises(ModelGatewayError, match="EMBEDDING_OUTPUT_INVALID"):
            await gateway.embed(request)

    assert sink.audits[-1].run.status == "failed"
