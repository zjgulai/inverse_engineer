from __future__ import annotations

import hashlib
from typing import Protocol
from uuid import UUID

from pydantic import Field, ValidationError, model_validator
from sqlalchemy import and_, func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.audit.contracts import AuditEventDraft, AuditOutcome
from app.audit.service import AuditService
from app.core.types import ContractModel, NonEmptyStr, SHA256Hex
from app.db.models.evidence import ModelRun
from app.db.models.research import (
    budget_reservations,
    research_work_items,
    research_worker_execution_specs,
    research_worker_runs,
    worker_model_output_uses,
    worker_model_outputs,
)
from app.db.models.runtime import ResearchTask
from app.models.contracts import (
    ModelRequest,
    ModelRunRecord,
    TypedModelOutputRecord,
    canonical_typed_model_output,
)
from app.models.gateway import OutputT, StructuredOutputValidator
from app.research.budget import settle_worker_model_reservation_in_session
from app.workers.contracts import WorkerExecutionSpec


class ModelInvocationAudit(ContractModel):
    run: ModelRunRecord
    latency_ms: int = Field(ge=0)
    structured_output_valid: bool
    safe_error_code: NonEmptyStr | None
    execution_spec_hash: SHA256Hex | None = None
    budget_reservation_id: UUID | None = None
    prompt_hash: SHA256Hex | None = None
    typed_output: TypedModelOutputRecord | None = Field(
        default=None,
        exclude=True,
        repr=False,
    )

    @model_validator(mode="after")
    def validate_run_projection(self) -> ModelInvocationAudit:
        if self.run.latency_ms != self.latency_ms:
            raise ValueError("audit latency must match the model run")
        if self.run.structured_output_valid is not self.structured_output_valid:
            raise ValueError("audit validity must match the model run")
        if self.run.safe_error_code != self.safe_error_code:
            raise ValueError("audit error code must match the model run")
        if self.typed_output is not None:
            if self.run.status != "succeeded":
                raise ValueError("only successful model runs may carry typed output")
            if self.run.output_hash != self.typed_output.output_hash:
                raise ValueError("typed output hash must match the model run")
        return self


class ModelInvocationAuditSink(Protocol):
    async def record(self, audit: ModelInvocationAudit) -> None: ...


class ModelInvocationAuditConflict(RuntimeError):
    safe_error_code = "MODEL_AUDIT_CONFLICT"

    def __init__(self) -> None:
        super().__init__(self.safe_error_code)


class ModelOutputReplayConflict(RuntimeError):
    safe_error_code = "MODEL_REPLAY_CONFLICT"

    def __init__(self) -> None:
        super().__init__(self.safe_error_code)


def _matches(row: ModelRun, run: ModelRunRecord) -> bool:
    return (
        row.request_id == run.request_id
        and row.task_id == run.task_id
        and row.provider == run.provider
        and row.model_name == run.model_name
        and row.model_revision == run.model_revision
        and row.status == run.status
        and row.prompt_template_version == run.prompt_template_version
        and tuple(row.input_source_ids) == run.input_source_ids
        and row.input_hash == run.input_hash
        and row.output_hash == run.output_hash
        and row.input_tokens == run.input_tokens
        and row.output_tokens == run.output_tokens
        and row.cost_usd == run.cost_usd
        and row.latency_ms == run.latency_ms
        and row.structured_output_valid is run.structured_output_valid
        and row.safe_error_code == run.safe_error_code
        and row.started_at == run.started_at
        and row.finished_at == run.finished_at
    )


async def _validate_persisted_typed_output(
    session: AsyncSession,
    audit: ModelInvocationAudit,
    model_run_id: object,
) -> None:
    row = (
        (
            await session.execute(
                select(worker_model_outputs).where(
                    worker_model_outputs.c.tenant_key == audit.run.tenant_key,
                    worker_model_outputs.c.task_id == audit.run.task_id,
                    worker_model_outputs.c.origin_worker_run_id == audit.run.request_id,
                )
            )
        )
        .mappings()
        .one_or_none()
    )
    if audit.typed_output is None or audit.execution_spec_hash is None:
        if row is not None:
            raise ModelInvocationAuditConflict
        return
    if row is None:
        raise ModelInvocationAuditConflict
    typed = audit.typed_output
    if not (
        row["model_run_id"] == model_run_id
        and row["request_id"] == audit.run.request_id
        and row["input_hash"] == audit.run.input_hash
        and row["prompt_hash"] == audit.prompt_hash
        and row["execution_spec_hash"] == audit.execution_spec_hash
        and row["prompt_template_version"] == audit.run.prompt_template_version
        and row["output_schema_name"] == typed.output_schema_name
        and row["output_schema_version"] == typed.output_schema_version
        and row["output_payload"] == typed.output_payload
        and row["output_hash"] == typed.output_hash
    ):
        raise ModelInvocationAuditConflict


class DatabaseTypedModelOutputReplay:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def load(
        self,
        request: ModelRequest,
        output_type: type[OutputT],
        *,
        execution_spec_hash: SHA256Hex | None = None,
        context_validator: StructuredOutputValidator[OutputT] | None = None,
    ) -> OutputT | None:
        async with self._session_factory() as session, session.begin():
            row = (
                (
                    await session.execute(
                        select(
                            worker_model_outputs.c.typed_output_id,
                            worker_model_outputs.c.work_item_id,
                            worker_model_outputs.c.origin_worker_run_id,
                            worker_model_outputs.c.input_hash,
                            worker_model_outputs.c.prompt_hash,
                            worker_model_outputs.c.execution_spec_hash,
                            worker_model_outputs.c.prompt_template_version,
                            worker_model_outputs.c.output_schema_name,
                            worker_model_outputs.c.output_schema_version,
                            worker_model_outputs.c.output_payload,
                            worker_model_outputs.c.output_hash,
                            ModelRun.request_id.label("run_request_id"),
                            ModelRun.model_name,
                            ModelRun.input_source_ids,
                            ModelRun.status,
                            ModelRun.structured_output_valid,
                            ModelRun.output_hash.label("run_output_hash"),
                            research_worker_runs.c.input_hash.label("worker_input_hash"),
                            research_worker_runs.c.status.label("worker_status"),
                            research_worker_runs.c.attempt.label("worker_attempt"),
                            research_work_items.c.state.label("work_item_state"),
                            research_work_items.c.attempt.label("work_item_attempt"),
                            (
                                research_work_items.c.lease_expires_at > func.statement_timestamp()
                            ).label("lease_live"),
                            research_worker_execution_specs.c.spec_payload_json,
                            research_worker_execution_specs.c.spec_hash,
                        )
                        .select_from(
                            research_worker_runs.join(
                                research_work_items,
                                and_(
                                    research_work_items.c.tenant_key
                                    == research_worker_runs.c.tenant_key,
                                    research_work_items.c.task_id == research_worker_runs.c.task_id,
                                    research_work_items.c.work_item_id
                                    == research_worker_runs.c.work_item_id,
                                ),
                            )
                            .join(
                                research_worker_execution_specs,
                                and_(
                                    research_worker_execution_specs.c.tenant_key
                                    == research_worker_runs.c.tenant_key,
                                    research_worker_execution_specs.c.task_id
                                    == research_worker_runs.c.task_id,
                                    research_worker_execution_specs.c.work_item_id
                                    == research_worker_runs.c.work_item_id,
                                ),
                            )
                            .join(
                                worker_model_outputs,
                                and_(
                                    worker_model_outputs.c.tenant_key
                                    == research_worker_runs.c.tenant_key,
                                    worker_model_outputs.c.task_id
                                    == research_worker_runs.c.task_id,
                                    worker_model_outputs.c.work_item_id
                                    == research_worker_runs.c.work_item_id,
                                ),
                            )
                            .join(
                                ModelRun,
                                and_(
                                    ModelRun.tenant_key == worker_model_outputs.c.tenant_key,
                                    ModelRun.task_id == worker_model_outputs.c.task_id,
                                    ModelRun.model_run_id == worker_model_outputs.c.model_run_id,
                                ),
                            )
                        )
                        .where(
                            research_worker_runs.c.tenant_key == request.tenant_key,
                            research_worker_runs.c.task_id == request.task_id,
                            research_worker_runs.c.worker_run_id == request.request_id,
                        )
                    )
                )
                .mappings()
                .one_or_none()
            )
        if row is None:
            return None
        try:
            spec = WorkerExecutionSpec.model_validate_json(row["spec_payload_json"])
        except (TypeError, ValueError, ValidationError):
            raise ModelOutputReplayConflict from None
        if not (
            request.input_hash is not None
            and request.output_schema_version is not None
            and execution_spec_hash is not None
            and row["input_hash"] == request.input_hash
            and row["prompt_hash"]
            == hashlib.sha256(request.prompt.get_secret_value().encode("utf-8")).hexdigest()
            and row["execution_spec_hash"] == execution_spec_hash
            and row["worker_input_hash"] == execution_spec_hash
            and row["worker_status"] == "running"
            and row["work_item_state"] == "running"
            and row["worker_attempt"] == row["work_item_attempt"]
            and row["lease_live"] is True
            and row["spec_hash"] == execution_spec_hash
            and row["prompt_template_version"] == request.prompt_template_version
            and row["output_schema_name"] == output_type.__name__
            and row["output_schema_version"] == request.output_schema_version
            and row["run_request_id"] == row["origin_worker_run_id"]
            and row["model_name"] == request.model_name
            and tuple(row["input_source_ids"]) == request.input_source_ids
            and tuple(sorted(spec.worker_input.allowed_source_ids, key=str))
            == request.input_source_ids
            and spec.worker_input.model_budget == request.budget
            and row["status"] == "succeeded"
            and row["structured_output_valid"] is True
            and row["run_output_hash"] == row["output_hash"]
        ):
            raise ModelOutputReplayConflict
        try:
            typed = TypedModelOutputRecord(
                output_schema_name=row["output_schema_name"],
                output_schema_version=row["output_schema_version"],
                output_payload=row["output_payload"],
                output_hash=row["output_hash"],
            )
            output = output_type.model_validate(typed.output_payload)
            if context_validator is not None:
                output = context_validator(output)
                if not isinstance(output, output_type):
                    raise TypeError("context validator returned the wrong output type")
            if (
                canonical_typed_model_output(
                    output,
                    schema_version=typed.output_schema_version,
                )
                != typed
            ):
                raise ValueError("persisted typed output is not canonical")
        except (TypeError, ValueError, ValidationError):
            raise ModelOutputReplayConflict from None
        try:
            async with self._session_factory() as session, session.begin():
                await session.execute(
                    pg_insert(worker_model_output_uses)
                    .values(
                        tenant_key=request.tenant_key,
                        task_id=request.task_id,
                        worker_run_id=request.request_id,
                        typed_output_id=row["typed_output_id"],
                        work_item_id=row["work_item_id"],
                        execution_spec_hash=execution_spec_hash,
                    )
                    .on_conflict_do_nothing(
                        index_elements=[
                            worker_model_output_uses.c.tenant_key,
                            worker_model_output_uses.c.task_id,
                            worker_model_output_uses.c.worker_run_id,
                        ]
                    )
                )
        except SQLAlchemyError:
            raise ModelOutputReplayConflict from None
        return output


class DatabaseModelInvocationAuditSink:
    """Persist one terminal ModelRun and its hash-chain event atomically."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        audit_service: AuditService,
    ) -> None:
        self._session_factory = session_factory
        self._audit_service = audit_service

    async def record(self, audit: ModelInvocationAudit) -> None:
        run = audit.run
        if run.status == "running":
            raise ValueError("model invocation audit must be terminal")
        async with self._session_factory() as session, session.begin():
            reservation = None
            if audit.budget_reservation_id is not None:
                reservation = (
                    (
                        await session.execute(
                            select(budget_reservations)
                            .where(
                                budget_reservations.c.tenant_key == run.tenant_key,
                                budget_reservations.c.task_id == run.task_id,
                                budget_reservations.c.reservation_id == audit.budget_reservation_id,
                            )
                            .with_for_update()
                        )
                    )
                    .mappings()
                    .one_or_none()
                )
                if reservation is None:
                    raise ModelInvocationAuditConflict
            inserted_id = await session.scalar(
                pg_insert(ModelRun)
                .values(
                    tenant_key=run.tenant_key,
                    model_run_id=run.model_run_id,
                    request_id=run.request_id,
                    task_id=run.task_id,
                    work_item_id=(None if reservation is None else reservation["work_item_id"]),
                    execution_spec_hash=audit.execution_spec_hash,
                    budget_reservation_id=audit.budget_reservation_id,
                    provider=run.provider,
                    model_name=run.model_name,
                    model_revision=run.model_revision,
                    status=run.status,
                    prompt_template_version=run.prompt_template_version,
                    input_source_ids=list(run.input_source_ids),
                    input_hash=run.input_hash,
                    output_hash=run.output_hash,
                    input_tokens=run.input_tokens,
                    output_tokens=run.output_tokens,
                    cost_usd=run.cost_usd,
                    latency_ms=run.latency_ms,
                    structured_output_valid=run.structured_output_valid,
                    safe_error_code=run.safe_error_code,
                    started_at=run.started_at,
                    finished_at=run.finished_at,
                )
                .on_conflict_do_nothing(index_elements=[ModelRun.tenant_key, ModelRun.request_id])
                .returning(ModelRun.model_run_id)
            )
            if inserted_id is None:
                existing = (
                    await session.execute(
                        select(ModelRun)
                        .where(
                            ModelRun.tenant_key == run.tenant_key,
                            ModelRun.request_id == run.request_id,
                        )
                        .with_for_update()
                    )
                ).scalar_one()
                if not _matches(existing, run):
                    raise ModelInvocationAuditConflict
                if (
                    existing.execution_spec_hash != audit.execution_spec_hash
                    or existing.budget_reservation_id != audit.budget_reservation_id
                ):
                    raise ModelInvocationAuditConflict
                await _validate_persisted_typed_output(
                    session,
                    audit,
                    existing.model_run_id,
                )
                return

            if audit.typed_output is not None and audit.execution_spec_hash is not None:
                if reservation is None:
                    raise ModelInvocationAuditConflict
                typed = audit.typed_output
                typed_output_id = await session.scalar(
                    pg_insert(worker_model_outputs)
                    .values(
                        tenant_key=run.tenant_key,
                        task_id=run.task_id,
                        work_item_id=reservation["work_item_id"],
                        origin_worker_run_id=run.request_id,
                        model_run_id=run.model_run_id,
                        request_id=run.request_id,
                        input_hash=run.input_hash,
                        prompt_hash=audit.prompt_hash,
                        execution_spec_hash=audit.execution_spec_hash,
                        prompt_template_version=run.prompt_template_version,
                        output_schema_name=typed.output_schema_name,
                        output_schema_version=typed.output_schema_version,
                        output_payload=typed.output_payload,
                        output_hash=typed.output_hash,
                    )
                    .returning(worker_model_outputs.c.typed_output_id)
                )
                if typed_output_id is None:
                    raise ModelInvocationAuditConflict
                await session.execute(
                    pg_insert(worker_model_output_uses).values(
                        tenant_key=run.tenant_key,
                        task_id=run.task_id,
                        worker_run_id=run.request_id,
                        typed_output_id=typed_output_id,
                        work_item_id=reservation["work_item_id"],
                        execution_spec_hash=audit.execution_spec_hash,
                    )
                )

            task = (
                await session.execute(
                    select(
                        ResearchTask.correlation_id,
                        ResearchTask.session_id,
                    ).where(
                        ResearchTask.tenant_key == run.tenant_key,
                        ResearchTask.task_id == run.task_id,
                    )
                )
            ).one()
            await self._audit_service.append_in_session(
                session,
                AuditEventDraft(
                    tenant_key=run.tenant_key,
                    correlation_id=task.correlation_id,
                    actor_principal_id=None,
                    action="model.invoke",
                    object_type="model_run",
                    object_id=str(run.model_run_id),
                    task_id=run.task_id,
                    session_id=task.session_id,
                    model_run_id=run.model_run_id,
                    prompt_template_version=run.prompt_template_version,
                    input_source_ids=run.input_source_ids,
                    parameters_summary_hash=run.input_hash,
                    result_hash=run.output_hash,
                    occurred_at=run.finished_at or run.started_at,
                    outcome=(
                        AuditOutcome.SUCCESS if run.status == "succeeded" else AuditOutcome.FAILURE
                    ),
                    safe_error_code=run.safe_error_code,
                ),
            )
            if audit.budget_reservation_id is not None:
                await settle_worker_model_reservation_in_session(
                    session,
                    tenant_key=run.tenant_key,
                    task_id=run.task_id,
                    reservation_id=audit.budget_reservation_id,
                    actual_cost_usd=run.cost_usd,
                )
