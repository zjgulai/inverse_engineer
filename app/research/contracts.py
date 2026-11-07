import hashlib
import json
from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Any, Literal, Self
from uuid import UUID

from pydantic import AfterValidator, Field, PositiveInt, model_validator

from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr, SHA256Hex

_NUMERIC_24_12_INTEGER_BOUND = Decimal("1000000000000")


def require_numeric_24_12(value: Decimal) -> Decimal:
    """Reject values PostgreSQL NUMERIC(24,12) would round or overflow."""

    if not isinstance(value, Decimal) or not value.is_finite():
        raise ValueError("value must be exactly representable as NUMERIC(24,12)")
    if value == 0:
        return value
    digits = list(value.as_tuple().digits)
    exponent = value.as_tuple().exponent
    if not isinstance(exponent, int):
        raise ValueError("value must be exactly representable as NUMERIC(24,12)")
    while digits[-1] == 0:
        digits.pop()
        exponent += 1
    meaningful_scale = max(0, -exponent)
    if meaningful_scale > 12 or abs(value) >= _NUMERIC_24_12_INTEGER_BOUND:
        raise ValueError("value must be exactly representable as NUMERIC(24,12)")
    return value


PositiveDecimal = Annotated[
    Decimal,
    Field(gt=0, max_digits=24, decimal_places=12),
    AfterValidator(require_numeric_24_12),
]


class ConnectorKind(StrEnum):
    WEB_PAGE = "web_page"
    OFFICIAL_FILING_SEC = "official_filing_sec"
    NEWS_GDELT = "news_gdelt"
    YOUTUBE = "youtube"
    INSTAGRAM = "instagram"
    TIKTOK = "tiktok"
    PINTEREST = "pinterest"
    REDDIT = "reddit"


class SourceFailureCode(StrEnum):
    SOURCE_UNAVAILABLE = "SOURCE_UNAVAILABLE"
    FORBIDDEN = "FORBIDDEN"
    EMPTY = "EMPTY"
    NETWORK = "NETWORK"


class SourceFailure(ContractModel):
    source_id: UUID
    source_locator: NonEmptyStr
    connector_name: ConnectorKind
    code: SourceFailureCode
    detail: NonEmptyStr
    failed_at: AwareUTCDateTime | None = None


class StopCondition(StrEnum):
    EVIDENCE_SUFFICIENT = "evidence_sufficient"
    BUDGET_EXHAUSTED = "budget_exhausted"
    SOURCE_BUDGET_EXHAUSTED = "source_budget_exhausted"
    DEADLINE_REACHED = "deadline_reached"


class MarketScope(ContractModel):
    country: NonEmptyStr
    locale: NonEmptyStr
    currency: NonEmptyStr
    timezone: NonEmptyStr


class TimeRange(ContractModel):
    start_at: AwareUTCDateTime
    end_at: AwareUTCDateTime

    @model_validator(mode="after")
    def validate_order(self) -> Self:
        if self.end_at <= self.start_at:
            raise ValueError("time range end must be after start")
        return self


class PlannedSubquestion(ContractModel):
    subquestion_id: UUID
    question: NonEmptyStr


class AccessLimitation(ContractModel):
    connector: ConnectorKind
    code: NonEmptyStr
    detail: NonEmptyStr


class _ResearchContractPayload(ContractModel):
    contract_id: UUID
    task_id: UUID
    revision: PositiveInt
    objective: NonEmptyStr
    decision_context: NonEmptyStr
    markets: Annotated[list[MarketScope], Field(min_length=1)]
    time_range: TimeRange
    subquestions: Annotated[list[PlannedSubquestion], Field(min_length=1, max_length=8)]
    included_sources: Annotated[set[ConnectorKind], Field(min_length=1)]
    excluded_sources: set[ConnectorKind]
    estimated_minutes_low: PositiveInt
    estimated_minutes_high: PositiveInt
    max_cost_usd: PositiveDecimal
    max_wall_minutes: PositiveInt
    source_budget: PositiveInt
    max_expansion_rounds: Literal[1, 2]
    stop_conditions: Annotated[set[StopCondition], Field(min_length=1)]
    access_limitations: list[AccessLimitation]
    approver_user_ids: Annotated[set[UUID], Field(min_length=1)]
    approval_expires_at: AwareUTCDateTime

    @model_validator(mode="after")
    def validate_scope(self) -> Self:
        overlap = self.included_sources & self.excluded_sources
        if overlap:
            raise ValueError("included and excluded sources must be disjoint")
        if self.estimated_minutes_high < self.estimated_minutes_low:
            raise ValueError("estimated minute high bound cannot be below low bound")
        return self


def _canonical_value(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(key): _canonical_value(item) for key, item in value.items()}
    if isinstance(value, (set, frozenset)):
        normalized = [_canonical_value(item) for item in value]
        return sorted(
            normalized,
            key=lambda item: json.dumps(
                item, ensure_ascii=False, separators=(",", ":"), sort_keys=True
            ),
        )
    if isinstance(value, (list, tuple)):
        return [_canonical_value(item) for item in value]
    if isinstance(value, Decimal):
        normalized_decimal = value.normalize()
        return format(normalized_decimal, "f")
    if isinstance(value, datetime):
        return value.isoformat().replace("+00:00", "Z")
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, StrEnum):
        return value.value
    return value


def canonical_contract_json(payload: _ResearchContractPayload) -> str:
    normalized = _canonical_value(payload.model_dump(mode="python"))
    return json.dumps(
        normalized,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def contract_payload_hash(payload: _ResearchContractPayload) -> str:
    canonical = canonical_contract_json(payload)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class ResearchContract(_ResearchContractPayload):
    contract_hash: SHA256Hex

    @classmethod
    def create(cls, **values: Any) -> Self:
        payload = _ResearchContractPayload.model_validate(values)
        return cls.model_validate(
            {
                **payload.model_dump(mode="python"),
                "contract_hash": contract_payload_hash(payload),
            }
        )

    @model_validator(mode="after")
    def validate_contract_hash(self) -> Self:
        payload = _ResearchContractPayload.model_validate(
            self.model_dump(mode="python", exclude={"contract_hash"})
        )
        if self.contract_hash != contract_payload_hash(payload):
            raise ValueError("contract_hash does not match canonical contract payload")
        return self


class ResearchContractRevision(ContractModel):
    contract: ResearchContract
    approved_by_user_id: UUID | None = None
    approved_at: AwareUTCDateTime | None = None

    @model_validator(mode="after")
    def validate_approval(self) -> Self:
        if (self.approved_by_user_id is None) != (self.approved_at is None):
            raise ValueError("approved revision requires both actor and timestamp")
        return self
