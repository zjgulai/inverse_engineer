"""Workflow IR contracts (spec §6.7)."""

from __future__ import annotations

from decimal import Decimal
from enum import StrEnum
from typing import Literal
from uuid import UUID

from pydantic import Field, model_validator

from app.core.types import ContractModel, NonEmptyStr


class SideEffectClass(StrEnum):
    PURE = "pure"
    IDEMPOTENT_EXTERNAL = "idempotent_external"
    NON_IDEMPOTENT = "non_idempotent"


class RetryPolicy(ContractModel):
    max_attempts: int = Field(ge=1)
    backoff_base_seconds: int = Field(default=1, ge=0)
    backoff_max_seconds: int = Field(default=60, ge=1)


class NetworkPolicy(ContractModel):
    """M1-B default boundary: network is deny-by-default (plan B-D2/B-D4)."""

    default: Literal["deny"] = "deny"
    allowlist: tuple[NonEmptyStr, ...] = ()


class SandboxPolicy(ContractModel):
    required: bool = False
    one_shot: bool = True


class WorkflowBudget(ContractModel):
    """Exact-decimal cost; non-representable inputs must be rejected pre-transaction."""

    max_cost_usd: Decimal
    max_wall_minutes: int = Field(gt=0)
    source_budget: int = Field(gt=0)

    @model_validator(mode="after")
    def _validate_cost(self) -> WorkflowBudget:
        if self.max_cost_usd <= 0:
            raise ValueError("max_cost_usd must be positive")
        return self


class WorkflowStep(ContractModel):
    step_id: NonEmptyStr
    kind: NonEmptyStr
    depends_on: tuple[NonEmptyStr, ...] = ()
    input_schema_ref: NonEmptyStr
    output_schema_ref: NonEmptyStr
    idempotency_key: NonEmptyStr | None = None
    side_effect_class: SideEffectClass
    retry: RetryPolicy
    lease_seconds: int = Field(gt=0)
    deadline_seconds: int = Field(gt=0)
    human_approval: bool = False
    cancellation_point: bool = False

    @model_validator(mode="after")
    def _validate_side_effect(self) -> WorkflowStep:
        if self.side_effect_class is not SideEffectClass.PURE and not self.idempotency_key:
            raise ValueError(
                f"step {self.step_id!r} with side effects requires an idempotency key"
            )
        return self


class WorkflowRevision(ContractModel):
    """Platform-neutral executable contract; the compiler accepts only typed steps."""

    tenant_key: NonEmptyStr
    case_id: UUID
    workflow_id: UUID
    revision: int = Field(ge=1)
    steps: tuple[WorkflowStep, ...] = Field(min_length=1)
    network: NetworkPolicy = NetworkPolicy()
    sandbox: SandboxPolicy = SandboxPolicy()
    budget: WorkflowBudget | None = None
    acceptance_test_refs: tuple[NonEmptyStr, ...] = ()
    release_gate_refs: tuple[NonEmptyStr, ...] = ()

    @model_validator(mode="after")
    def _validate_dag(self) -> WorkflowRevision:
        step_ids = [step.step_id for step in self.steps]
        if len(set(step_ids)) != len(step_ids):
            raise ValueError("workflow step ids must be unique")
        known = set(step_ids)
        for step in self.steps:
            unknown = set(step.depends_on) - known
            if unknown:
                raise ValueError(
                    f"step {step.step_id!r} depends on unknown steps: {sorted(unknown)}"
                )
        if self._has_cycle(step_ids):
            raise ValueError("workflow step graph contains a cycle")
        return self

    def _has_cycle(self, step_ids: list[str]) -> bool:
        depends = {step.step_id: set(step.depends_on) for step in self.steps}
        resolved: set[str] = set()
        while depends:
            ready = {step_id for step_id, deps in depends.items() if deps <= resolved}
            if not ready:
                return True
            resolved |= ready
            for step_id in ready:
                depends.pop(step_id)
        return False
