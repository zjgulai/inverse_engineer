from typing import Protocol, TypeVar

from app.core.types import ContractModel
from app.models.contracts import ModelRequest

OutputT = TypeVar("OutputT", bound=ContractModel)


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
    ) -> OutputT: ...
