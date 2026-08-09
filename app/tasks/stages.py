from __future__ import annotations

import hashlib
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Protocol
from uuid import UUID

from pydantic import Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr, SHA256Hex
from app.tasks.contracts import TaskStage


class StageClaimStatus(StrEnum):
    ACQUIRED = "acquired"
    BUSY = "busy"
    SUCCEEDED = "succeeded"
    CANCELLED = "cancelled"
    FAILED_FINAL = "failed_final"


class StageRunOutcome(StrEnum):
    EXECUTED = "executed"
    DUPLICATE = "duplicate"
    BUSY = "busy"
    CANCELLED = "cancelled"
    RETRYABLE_FAILURE = "retryable_failure"
    FINAL_FAILURE = "final_failure"


class StageClaim(ContractModel):
    status: StageClaimStatus
    tenant_key: NonEmptyStr
    task_id: UUID
    correlation_id: UUID
    stage_name: TaskStage
    stage_revision: int = Field(ge=1)
    attempt: int = Field(ge=1)
    lease_generation: UUID | None = None
    deadline_at: AwareUTCDateTime | None
    result_hash: SHA256Hex | None


class StageRunResult(ContractModel):
    outcome: StageRunOutcome
    task_id: UUID
    correlation_id: UUID
    stage_name: TaskStage
    stage_revision: int = Field(ge=1)
    attempt: int = Field(ge=1)
    result_hash: SHA256Hex | None
    safe_error_code: NonEmptyStr | None


StageOutputWriter = Callable[[AsyncSession], Awaitable[None]]


@dataclass(frozen=True)
class PreparedStageResult:
    """Stage value plus writes that commit under the same fenced transaction."""

    value: object
    persist_output: StageOutputWriter


class StageStore(Protocol):
    async def claim_stage(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        stage_name: TaskStage,
        stage_revision: int,
        worker_id: str,
        now: datetime,
        lease_expires_at: datetime,
    ) -> StageClaim: ...

    async def succeed_stage(
        self,
        *,
        claim: StageClaim,
        worker_id: str,
        result_hash: str,
        now: datetime,
        persist_output: StageOutputWriter | None,
        next_stage: TaskStage | None,
        emit_report_intent: bool,
    ) -> None: ...

    async def fail_stage(
        self,
        *,
        claim: StageClaim,
        worker_id: str,
        now: datetime,
        retryable: bool,
        safe_error_code: str,
    ) -> None: ...


class RetryableStageError(Exception):
    def __init__(self, safe_error_code: str) -> None:
        if not safe_error_code.strip():
            raise ValueError("safe_error_code is required")
        super().__init__(safe_error_code)
        self.safe_error_code = safe_error_code


class FinalStageError(Exception):
    def __init__(self, safe_error_code: str) -> None:
        if not safe_error_code.strip():
            raise ValueError("safe_error_code is required")
        super().__init__(safe_error_code)
        self.safe_error_code = safe_error_code


def _result_hash(value: object) -> str:
    try:
        canonical = json.dumps(
            value,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )
    except (TypeError, ValueError) as exc:
        raise FinalStageError("STAGE_RESULT_NOT_SERIALIZABLE") from exc
    return hashlib.sha256(canonical.encode()).hexdigest()


class StageRunner:
    def __init__(
        self,
        store: StageStore,
        *,
        lease_duration: timedelta,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if lease_duration <= timedelta(0):
            raise ValueError("lease_duration must be positive")
        self._store = store
        self._lease_duration = lease_duration
        self._clock = clock or (lambda: datetime.now(UTC))

    async def run_stage(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        stage_name: TaskStage,
        stage_revision: int,
        worker_id: str,
        now: datetime,
        execute: Callable[[], Awaitable[object]],
        next_stage: TaskStage | None = None,
        emit_report_intent: bool = False,
    ) -> StageRunResult:
        claim = await self._store.claim_stage(
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=stage_name,
            stage_revision=stage_revision,
            worker_id=worker_id,
            now=now,
            lease_expires_at=now + self._lease_duration,
        )
        terminal = self._terminal_result(claim)
        if terminal is not None:
            return terminal
        if claim.deadline_at is not None and claim.deadline_at <= now:
            return await self._record_failure(
                claim,
                worker_id=worker_id,
                now=now,
                retryable=False,
                safe_error_code="TASK_DEADLINE_EXCEEDED",
            )

        persist_output: StageOutputWriter | None = None
        try:
            executed = await execute()
            if isinstance(executed, PreparedStageResult):
                result_value = executed.value
                persist_output = executed.persist_output
            else:
                result_value = executed
            result_hash = _result_hash(result_value)
        except RetryableStageError as exc:
            completed_at = max(now, self._clock())
            return await self._record_failure(
                claim,
                worker_id=worker_id,
                now=completed_at,
                retryable=True,
                safe_error_code=exc.safe_error_code,
            )
        except FinalStageError as exc:
            completed_at = max(now, self._clock())
            return await self._record_failure(
                claim,
                worker_id=worker_id,
                now=completed_at,
                retryable=False,
                safe_error_code=exc.safe_error_code,
            )
        except Exception:
            completed_at = max(now, self._clock())
            return await self._record_failure(
                claim,
                worker_id=worker_id,
                now=completed_at,
                retryable=True,
                safe_error_code="STAGE_EXECUTION_FAILED",
            )
        completed_at = max(now, self._clock())
        if claim.deadline_at is not None and claim.deadline_at <= completed_at:
            return await self._record_failure(
                claim,
                worker_id=worker_id,
                now=completed_at,
                retryable=False,
                safe_error_code="TASK_DEADLINE_EXCEEDED",
            )
        await self._store.succeed_stage(
            claim=claim,
            worker_id=worker_id,
            result_hash=result_hash,
            now=completed_at,
            persist_output=persist_output,
            next_stage=next_stage,
            emit_report_intent=emit_report_intent,
        )
        return StageRunResult(
            outcome=StageRunOutcome.EXECUTED,
            task_id=claim.task_id,
            correlation_id=claim.correlation_id,
            stage_name=claim.stage_name,
            stage_revision=claim.stage_revision,
            attempt=claim.attempt,
            result_hash=result_hash,
            safe_error_code=None,
        )

    @staticmethod
    def _terminal_result(claim: StageClaim) -> StageRunResult | None:
        outcomes = {
            StageClaimStatus.BUSY: StageRunOutcome.BUSY,
            StageClaimStatus.SUCCEEDED: StageRunOutcome.DUPLICATE,
            StageClaimStatus.CANCELLED: StageRunOutcome.CANCELLED,
            StageClaimStatus.FAILED_FINAL: StageRunOutcome.FINAL_FAILURE,
        }
        outcome = outcomes.get(claim.status)
        if outcome is None:
            return None
        return StageRunResult(
            outcome=outcome,
            task_id=claim.task_id,
            correlation_id=claim.correlation_id,
            stage_name=claim.stage_name,
            stage_revision=claim.stage_revision,
            attempt=claim.attempt,
            result_hash=claim.result_hash,
            safe_error_code=None,
        )

    async def _record_failure(
        self,
        claim: StageClaim,
        *,
        worker_id: str,
        now: datetime,
        retryable: bool,
        safe_error_code: str,
    ) -> StageRunResult:
        await self._store.fail_stage(
            claim=claim,
            worker_id=worker_id,
            now=now,
            retryable=retryable,
            safe_error_code=safe_error_code,
        )
        return StageRunResult(
            outcome=(
                StageRunOutcome.RETRYABLE_FAILURE
                if retryable
                else StageRunOutcome.FINAL_FAILURE
            ),
            task_id=claim.task_id,
            correlation_id=claim.correlation_id,
            stage_name=claim.stage_name,
            stage_revision=claim.stage_revision,
            attempt=claim.attempt,
            result_hash=None,
            safe_error_code=safe_error_code,
        )
