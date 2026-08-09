"""Canonical worker contracts — wire model shared across all AgentWorkers."""

from __future__ import annotations

from enum import StrEnum
from typing import Protocol, Self
from uuid import UUID

from pydantic import Field, model_validator

from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr
from app.evidence.contracts import ClaimType, ConfidenceLevel, Observation
from app.models.contracts import ModelBudget

# ── Metric Request ────────────────────────────────────────────────────────


class MetricOperation(StrEnum):
    """Allow-listed deterministic metric operations.

    No free Python / SQL / eval — only these named operations are permitted.
    """

    COUNT = "count"
    COUNT_DISTINCT = "count_distinct"
    SUM = "sum"
    MEAN = "mean"
    MEDIAN = "median"
    RATIO = "ratio"
    PERCENT_CHANGE = "percent_change"
    SHARE = "share"
    TOP_K_SHARE = "top_k_share"


class MetricRequest(ContractModel):
    """A deterministic, verified metric operation request.

    Every request must carry its own window, grain, timezone and entity scope
    so the numeric engine can replay and verify the result.
    """

    metric_request_id: UUID
    task_id: UUID
    subquestion_id: UUID
    operation: MetricOperation
    label: NonEmptyStr
    unit: NonEmptyStr
    grain: NonEmptyStr
    window: NonEmptyStr
    timezone: NonEmptyStr
    entity_ids: tuple[UUID, ...]
    source_ids: tuple[UUID, ...]
    claim_id: UUID | None

    @model_validator(mode="after")
    def _validate_metric_semantics(self) -> Self:
        if self.operation is MetricOperation.RATIO and len(self.entity_ids) < 2:
            raise ValueError("ratio operation requires at least two entity references")
        if self.operation is MetricOperation.PERCENT_CHANGE and len(self.entity_ids) != 2:
            raise ValueError("percent_change requires exactly two period entity references")
        return self


# ── Proposed Claim ────────────────────────────────────────────────────────

ALLOWED_CLAIM_TYPES: frozenset[str] = frozenset(
    {ClaimType.FACT, ClaimType.CALCULATION, ClaimType.INFERENCE, ClaimType.RECOMMENDATION}
)


class ProposedClaim(ContractModel):
    """A claim a Worker proposes for evidence-ledger ingestion.

    The orchestrator must validate every proposed claim against the approved
    contract (allowed types, budgets, sources) before writing to the ledger.
    """

    claim_type: ClaimType
    statement: NonEmptyStr
    subject_entity_ids: list[UUID]
    metric_request_id: UUID | None
    event_time_start: AwareUTCDateTime | None
    event_time_end: AwareUTCDateTime | None
    confidence_level: ConfidenceLevel
    source_ids: list[UUID]
    window: NonEmptyStr
    grain: NonEmptyStr
    timezone: NonEmptyStr
    worker_note: str = ""

    @model_validator(mode="after")
    def _validate_proposed_claim(self) -> Self:
        if self.claim_type not in ALLOWED_CLAIM_TYPES:
            raise ValueError(
                f"proposed claim type must be one of {sorted(ALLOWED_CLAIM_TYPES)}; "
                f"received {self.claim_type.value}"
            )
        if self.claim_type is ClaimType.CALCULATION and self.metric_request_id is None:
            raise ValueError("calculation claim requires metric_request_id")
        if (
            self.confidence_level is ConfidenceLevel.HIGH
            and len(self.source_ids) < 2
        ):
            raise ValueError("HIGH confidence requires at least two source references")
        if (
            self.confidence_level is ConfidenceLevel.INSUFFICIENT
            and self.source_ids
        ):
            raise ValueError(
                "INSUFFICIENT confidence cannot cite source references"
            )
        if self.confidence_level is not ConfidenceLevel.INSUFFICIENT and not self.source_ids:
            raise ValueError(
                "non-INSUFFICIENT confidence must cite at least one source"
            )
        if (
            self.event_time_start is not None
            and self.event_time_end is not None
            and self.event_time_end < self.event_time_start
        ):
            raise ValueError("event_time_end cannot be earlier than event_time_start")
        return self


# ── Evidence Gap ───────────────────────────────────────────────────────────


class EvidenceGap(ContractModel):
    """A required piece of evidence the Worker could not obtain."""

    gap_id: UUID
    task_id: UUID
    subquestion_id: UUID
    description: NonEmptyStr
    caused_by: NonEmptyStr  # e.g. SOURCE_UNAVAILABLE, BUDGET_EXHAUSTED, NO_DATA


# ── Contradiction ─────────────────────────────────────────────────────────


class Contradiction(ContractModel):
    """Two claims that conflict on the same subject / metric / window."""

    contradiction_id: UUID
    task_id: UUID
    subquestion_id: UUID
    claim_id_a: UUID
    claim_id_b: UUID
    dimension: NonEmptyStr  # e.g. "revenue", "channel_mix", "market_share"
    detail: str = ""


# ── Worker I / O ──────────────────────────────────────────────────────────


class WorkerInput(ContractModel):
    """Wire-contract input for every Agent Worker (design-spec §9)."""

    task_id: UUID
    subquestion_id: UUID
    objective: NonEmptyStr
    allowed_source_ids: tuple[UUID, ...]
    source_budget: int = Field(ge=0)
    model_budget: ModelBudget
    required_output_claim_types: tuple[str, ...]

    @model_validator(mode="after")
    def _validate_input_contract(self) -> Self:
        for claim_type_str in self.required_output_claim_types:
            if claim_type_str not in ALLOWED_CLAIM_TYPES:
                raise ValueError(
                    f"required_output_claim_types contains unknown type "
                    f"'{claim_type_str}'; allowed: {sorted(ALLOWED_CLAIM_TYPES)}"
                )
        return self


class WorkerOutput(ContractModel):
    """Wire-contract output for every Agent Worker (design-spec §9)."""

    worker_run_id: UUID
    task_id: UUID
    subquestion_id: UUID
    observations: tuple[Observation, ...]
    metric_requests: tuple[MetricRequest, ...]
    proposed_claims: tuple[ProposedClaim, ...]
    missing_evidence: tuple[EvidenceGap, ...]
    contradictions: tuple[Contradiction, ...]
    stop_reason: NonEmptyStr

    @model_validator(mode="after")
    def _validate_output_sanity(self) -> Self:
        has_evidence = bool(
            self.observations
            or self.metric_requests
            or self.proposed_claims
        )
        no_stop = (
            not has_evidence
            and not self.missing_evidence
            and not self.contradictions
        )
        if no_stop:
            raise ValueError(
                "WorkerOutput must include at least one observation, metric_request, "
                "proposed_claim, gap, contradiction, or stop reason"
            )
        if (
            has_evidence
            and self.stop_reason not in _TERMINAL_STOP_REASONS
        ):
            raise ValueError(
                f"WorkerOutput with evidence requires one of {sorted(_TERMINAL_STOP_REASONS)} "
                f"stop_reason; received '{self.stop_reason}'"
            )
        return self

    @property
    def allowed_source_ids_from_input(self) -> frozenset[UUID]:
        """Derived when orchestrator has bound the input context."""
        return frozenset()


_TERMINAL_STOP_REASONS: frozenset[str] = frozenset(
    {"evidence_sufficient", "budget_exhausted", "deadline", "no_data", "cancelled"}
)


# ── Runtime Context (not part of wire contract) ────────────────────────────


class WorkerRunContext(ContractModel):
    """Per-run metadata injected by the orchestrator at dispatch time.

    This context is NOT part of the canonical WorkerInput/WorkerOutput wire
    contract.  It carries deployment-level scoping that the Worker needs but
    that does not change the logical research answer.
    """

    worker_run_id: UUID
    market_country: NonEmptyStr
    market_locale: NonEmptyStr
    market_currency: NonEmptyStr
    market_timezone: NonEmptyStr
    time_start: AwareUTCDateTime
    time_end: AwareUTCDateTime
    allowed_connectors: tuple[str, ...]
    evidence_bundle_version: int = Field(ge=1)
    deadline: AwareUTCDateTime | None


# ── Agent Worker protocol ─────────────────────────────────────────────────


class AgentWorker(Protocol):
    """Every analysis Worker implements this protocol.

    Workers receive a canonical WorkerInput + runtime WorkerRunContext and
    return a structured WorkerOutput.  They never directly import model
    vendors, connector implementations, ORM models or report templates.
    """

    async def execute(
        self,
        input: WorkerInput,
        context: WorkerRunContext,
    ) -> WorkerOutput: ...
