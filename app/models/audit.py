from __future__ import annotations

from typing import Protocol

from pydantic import Field, model_validator
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.audit.contracts import AuditEventDraft, AuditOutcome
from app.audit.service import AuditService
from app.core.types import ContractModel, NonEmptyStr
from app.db.models.evidence import ModelRun
from app.db.models.runtime import ResearchTask
from app.models.contracts import ModelRunRecord


class ModelInvocationAudit(ContractModel):
    run: ModelRunRecord
    latency_ms: int = Field(ge=0)
    structured_output_valid: bool
    safe_error_code: NonEmptyStr | None

    @model_validator(mode="after")
    def validate_run_projection(self) -> ModelInvocationAudit:
        if self.run.latency_ms != self.latency_ms:
            raise ValueError("audit latency must match the model run")
        if self.run.structured_output_valid is not self.structured_output_valid:
            raise ValueError("audit validity must match the model run")
        if self.run.safe_error_code != self.safe_error_code:
            raise ValueError("audit error code must match the model run")
        return self


class ModelInvocationAuditSink(Protocol):
    async def record(self, audit: ModelInvocationAudit) -> None: ...


class ModelInvocationAuditConflict(RuntimeError):
    safe_error_code = "MODEL_AUDIT_CONFLICT"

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
            inserted_id = await session.scalar(
                pg_insert(ModelRun)
                .values(
                    tenant_key=run.tenant_key,
                    model_run_id=run.model_run_id,
                    request_id=run.request_id,
                    task_id=run.task_id,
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
                .on_conflict_do_nothing(
                    index_elements=[ModelRun.tenant_key, ModelRun.request_id]
                )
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
                return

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
                        AuditOutcome.SUCCESS
                        if run.status == "succeeded"
                        else AuditOutcome.FAILURE
                    ),
                    safe_error_code=run.safe_error_code,
                ),
            )
