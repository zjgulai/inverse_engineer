from collections.abc import Callable
from typing import Protocol, TypeVar
from uuid import UUID

from app.core.types import ContractModel, SHA256Hex
from app.models.contracts import ModelRequest

OutputT = TypeVar("OutputT", bound=ContractModel)
StructuredOutputValidator = Callable[[OutputT], OutputT]


class ModelGatewayFailure(RuntimeError):
    def __init__(self, safe_error_code: str) -> None:
        if not safe_error_code.strip():
            raise ValueError("safe_error_code is required")
        super().__init__(safe_error_code)
        self.safe_error_code = safe_error_code


class ModelGateway(Protocol):
    async def generate_structured(
        self,
        request: ModelRequest,
        output_type: type[OutputT],
        *,
        execution_spec_hash: SHA256Hex | None = None,
        context_validator: StructuredOutputValidator[OutputT] | None = None,
    ) -> OutputT: ...


class TypedModelOutputReplay(Protocol):
    async def load(
        self,
        request: ModelRequest,
        output_type: type[OutputT],
        *,
        execution_spec_hash: SHA256Hex | None = None,
        context_validator: StructuredOutputValidator[OutputT] | None = None,
    ) -> OutputT | None: ...


class WorkerModelBudgetAuthority(Protocol):
    async def reserve_worker_model(
        self,
        request: ModelRequest,
        *,
        execution_spec_hash: SHA256Hex,
    ) -> UUID: ...
