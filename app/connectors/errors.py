from datetime import UTC, datetime
from enum import StrEnum
from typing import Self
from uuid import UUID, uuid4

from pydantic import model_validator

from app.connectors.contracts import ConnectorKind
from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr


class ConnectorFailureCode(StrEnum):
    FORBIDDEN = "FORBIDDEN"
    NOT_FOUND = "NOT_FOUND"
    DELETED = "DELETED"
    RATE_LIMITED = "RATE_LIMITED"
    QUOTA_EXCEEDED = "QUOTA_EXCEEDED"
    SOURCE_UNAVAILABLE = "SOURCE_UNAVAILABLE"
    TIMEOUT = "TIMEOUT"
    AMBIGUOUS_EMPTY = "AMBIGUOUS_EMPTY"
    MALFORMED_RESPONSE = "MALFORMED_RESPONSE"
    STALE_REVISION = "STALE_REVISION"
    CONFIGURATION_MISSING = "CONFIGURATION_MISSING"


class ConnectorFailure(ContractModel):
    connector_name: ConnectorKind
    code: ConnectorFailureCode
    source_locator: NonEmptyStr | None
    retryable: bool
    occurred_at: AwareUTCDateTime
    correlation_id: UUID

    @model_validator(mode="after")
    def validate_retryability(self) -> Self:
        retryable_codes = {
            ConnectorFailureCode.RATE_LIMITED,
            ConnectorFailureCode.QUOTA_EXCEEDED,
            ConnectorFailureCode.SOURCE_UNAVAILABLE,
            ConnectorFailureCode.STALE_REVISION,
            ConnectorFailureCode.TIMEOUT,
        }
        expected = self.code in retryable_codes
        if self.retryable is not expected:
            raise ValueError(
                f"retryable must be {expected} for failure code {self.code.value}"
            )
        return self


class ConnectorError(RuntimeError):
    """Typed connector exception whose public representation is safe metadata."""

    def __init__(self, failure: ConnectorFailure) -> None:
        super().__init__(failure.code.value)
        self.failure = failure


def malformed_connector_response(
    connector_name: ConnectorKind,
    source_locator: str | None = None,
) -> ConnectorError:
    return ConnectorError(
        ConnectorFailure(
            connector_name=connector_name,
            code=ConnectorFailureCode.MALFORMED_RESPONSE,
            source_locator=source_locator,
            retryable=False,
            occurred_at=datetime.now(UTC),
            correlation_id=uuid4(),
        )
    )


def connector_failure_error(
    connector_name: ConnectorKind,
    code: ConnectorFailureCode,
    source_locator: str | None = None,
) -> ConnectorError:
    retryable = code in {
        ConnectorFailureCode.RATE_LIMITED,
        ConnectorFailureCode.QUOTA_EXCEEDED,
        ConnectorFailureCode.SOURCE_UNAVAILABLE,
        ConnectorFailureCode.TIMEOUT,
        ConnectorFailureCode.STALE_REVISION,
    }
    return ConnectorError(
        ConnectorFailure(
            connector_name=connector_name,
            code=code,
            source_locator=source_locator,
            retryable=retryable,
            occurred_at=datetime.now(UTC),
            correlation_id=uuid4(),
        )
    )
