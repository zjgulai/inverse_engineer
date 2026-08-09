import asyncio
import os
from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import func, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine

from app.audit.service import AuditService
from app.db.models.audit import AuditEvent
from app.db.models.evidence import ModelRun
from app.db.models.identity import Principal, Tenant
from app.db.models.runtime import ResearchTask, Session
from app.db.session import create_session_factory, require_test_database_url
from app.models.audit import (
    DatabaseModelInvocationAuditSink,
    ModelInvocationAudit,
    ModelInvocationAuditConflict,
)
from app.models.contracts import ModelRunRecord
from tests.integration.database_utils import temporary_test_database_url

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)
NOW = datetime(2026, 7, 30, 20, tzinfo=UTC)


def _test_database_url() -> str:
    return require_test_database_url(
        os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL)
    )


async def _seed_task(database_url: str) -> tuple[object, str, object]:
    engine = create_async_engine(database_url)
    session_factory = create_session_factory(engine)
    suffix = uuid4().hex[:10]
    tenant_key = f"model-audit-{suffix}"
    principal_id = uuid4()
    session_id = uuid4()
    task_id = uuid4()
    async with session_factory() as session, session.begin():
        session.add(
            Tenant(
                tenant_id=uuid4(),
                tenant_key=tenant_key,
                display_name="Model audit tenant",
                active=True,
            )
        )
        await session.flush()
        session.add(
            Principal(
                tenant_key=tenant_key,
                principal_id=principal_id,
                kind="user",
                external_key=f"user-{suffix}",
                active=True,
                row_version=1,
            )
        )
        await session.flush()
        session.add(
            Session(
                tenant_key=tenant_key,
                session_id=session_id,
                chat_id=f"chat-{suffix}",
                thread_key=f"thread-{suffix}",
                user_id=principal_id,
                agent_profile="default",
                working_context={},
                row_version=1,
            )
        )
        await session.flush()
        session.add(
            ResearchTask(
                tenant_key=tenant_key,
                task_id=task_id,
                session_id=session_id,
                ingress_event_key=f"event-{suffix}",
                task_kind="knowledge_qa",
                state="RUNNING",
                row_version=1,
                retry_count=0,
                max_retries=0,
            )
        )
    return engine, tenant_key, task_id


def _audit(tenant_key: str, task_id: object) -> ModelInvocationAudit:
    run = ModelRunRecord(
        model_run_id=uuid4(),
        request_id=uuid4(),
        tenant_key=tenant_key,
        task_id=task_id,
        provider="approved-provider",
        model_name="approved-embedding",
        model_revision="approved-embedding@revision-a",
        status="succeeded",
        prompt_template_version="embedding@1",
        input_source_ids=(uuid4(),),
        input_hash="a" * 64,
        output_hash="b" * 64,
        input_tokens=9,
        output_tokens=0,
        cost_usd=Decimal("0.00000225"),
        latency_ms=25,
        structured_output_valid=True,
        safe_error_code=None,
        started_at=NOW,
        finished_at=NOW,
    )
    return ModelInvocationAudit(
        run=run,
        latency_ms=25,
        structured_output_valid=True,
        safe_error_code=None,
    )


async def _exercise_sink_and_constraints(database_url: str) -> None:
    engine, tenant_key, task_id = await _seed_task(database_url)
    session_factory = create_session_factory(engine)
    sink = DatabaseModelInvocationAuditSink(
        session_factory,
        AuditService(session_factory),
    )
    audit = _audit(tenant_key, task_id)

    await sink.record(audit)
    duplicate = audit.model_copy(
        update={
            "run": audit.run.model_copy(update={"model_run_id": uuid4()}),
        }
    )
    await sink.record(duplicate)

    async with session_factory() as session:
        row = (
            await session.execute(
                select(ModelRun).where(
                    ModelRun.tenant_key == tenant_key,
                    ModelRun.request_id == audit.run.request_id,
                )
            )
        ).scalar_one()
        event_count = await session.scalar(
            select(func.count())
            .select_from(AuditEvent)
            .where(
                AuditEvent.tenant_key == tenant_key,
                AuditEvent.action == "model.invoke",
            )
        )
    assert row.model_run_id == audit.run.model_run_id
    assert row.cost_usd == Decimal("0.00000225")
    assert event_count == 1

    conflict = audit.model_copy(
        update={
            "run": audit.run.model_copy(
                update={
                    "model_run_id": uuid4(),
                    "output_hash": "c" * 64,
                }
            ),
        }
    )
    with pytest.raises(ModelInvocationAuditConflict, match="MODEL_AUDIT_CONFLICT"):
        await sink.record(conflict)

    invalid_request_id = uuid4()
    with pytest.raises(IntegrityError):
        async with session_factory() as session, session.begin():
            await session.execute(
                text(
                    "INSERT INTO model_runs ("
                    "tenant_key, model_run_id, request_id, task_id, provider, "
                    "model_name, status, prompt_template_version, input_hash, "
                    "output_hash, started_at, finished_at"
                    ") VALUES ("
                    ":tenant_key, :model_run_id, :request_id, :task_id, 'test', "
                    "'model', 'succeeded', 'v1', :input_hash, :output_hash, "
                    ":started_at, :finished_at"
                    ")"
                ),
                {
                    "tenant_key": tenant_key,
                    "model_run_id": uuid4(),
                    "request_id": invalid_request_id,
                    "task_id": task_id,
                    "input_hash": "d" * 64,
                    "output_hash": "e" * 64,
                    "started_at": NOW,
                    "finished_at": NOW,
                },
            )

    await engine.dispose()


def test_model_audit_sink_is_durable_idempotent_and_db_constrained() -> None:
    with temporary_test_database_url(
        _test_database_url(),
        "gtm_model_audit",
    ) as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        try:
            command.upgrade(Config("alembic.ini"), "head")
            asyncio.run(_exercise_sink_and_constraints(database_url))
            with pytest.raises(RuntimeError, match="discard terminal model audit"):
                command.downgrade(Config("alembic.ini"), "0005_knowledge_qa")
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous
