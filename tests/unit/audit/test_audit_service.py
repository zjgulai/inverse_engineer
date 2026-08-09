import asyncio
import os
from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from pydantic import ValidationError
from sqlalchemy import select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import create_async_engine

from app.audit.contracts import AuditEventDraft, AuditOutcome
from app.audit.service import AuditService
from app.core.errors import AccessDenied
from app.db.models.audit import AuditEvent as AuditEventRow
from app.db.session import create_session_factory, require_test_database_url
from app.identity.contracts import AccessContext

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


async def _exercise_audit_service() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_key = f"audit-{uuid4()}"
    other_tenant_key = f"audit-{uuid4()}"
    try:
        tenant_ids: dict[str, UUID] = {}
        principal_ids: dict[str, UUID] = {}
        async with engine.begin() as connection:
            for key in (tenant_key, other_tenant_key):
                tenant_ids[key] = (
                    await connection.execute(
                        text(
                            "INSERT INTO tenants (tenant_key, display_name) "
                            "VALUES (:tenant_key, :tenant_key) RETURNING tenant_id"
                        ),
                        {"tenant_key": key},
                    )
                ).scalar_one()
                principal_id = uuid4()
                principal_ids[key] = principal_id
                await connection.execute(
                    text(
                        "INSERT INTO principals "
                        "(tenant_key, principal_id, kind, external_key) "
                        "VALUES (:tenant_key, :principal_id, 'user', :external_key)"
                    ),
                    {
                        "tenant_key": key,
                        "principal_id": principal_id,
                        "external_key": f"audit-user-{principal_id}",
                    },
                )
                await connection.execute(
                    text(
                        "INSERT INTO principal_acl_epochs (tenant_key, principal_id) "
                        "VALUES (:tenant_key, :principal_id)"
                    ),
                    {"tenant_key": key, "principal_id": principal_id},
                )

        session_factory = create_session_factory(engine)
        service = AuditService(session_factory)

        def draft(
            key: str,
            object_id: str,
            correlation_id: UUID | None = None,
        ) -> AuditEventDraft:
            return AuditEventDraft(
                tenant_key=key,
                actor_principal_id=None,
                action="report.metadata.read",
                object_type="report",
                object_id=object_id,
                task_id=None,
                session_id=None,
                model_run_id=None,
                prompt_template_version=None,
                input_source_ids=(),
                parameters_summary_hash=None,
                result_hash=None,
                occurred_at=datetime.now(UTC),
                outcome=AuditOutcome.ALLOW,
                safe_error_code=None,
                correlation_id=correlation_id,
            )

        first_correlation_id = uuid4()
        first = await service.append(
            draft(tenant_key, "report-1", first_correlation_id)
        )
        second = await service.append(draft(tenant_key, "report-2"))
        other = await service.append(draft(other_tenant_key, "report-1"))

        assert first.tenant_sequence == 1
        assert first.correlation_id == first_correlation_id
        assert first.prior_event_hash is None
        assert second.tenant_sequence == 2
        assert second.prior_event_hash == first.event_hash
        assert other.tenant_sequence == 1
        assert other.prior_event_hash is None
        assert not hasattr(service, "update")
        assert not hasattr(service, "delete")

        access = AccessContext(
            tenant_key=tenant_key,
            tenant_id=tenant_ids[tenant_key],
            user_id=principal_ids[tenant_key],
            chat_principal_id=None,
            credential_id=None,
            acl_epoch=0,
        )
        visible = await service.list_for_access(
            access,
            requested_tenant_key=tenant_key,
            limit=100,
        )
        assert [event.audit_event_id for event in visible] == [
            first.audit_event_id,
            second.audit_event_id,
        ]
        with pytest.raises(AccessDenied):
            await service.list_for_access(
                access,
                requested_tenant_key=other_tenant_key,
                limit=100,
            )

        concurrent = await asyncio.gather(
            *(service.append(draft(tenant_key, f"report-{index}")) for index in range(3, 11))
        )
        assert sorted(event.tenant_sequence for event in concurrent) == list(range(3, 11))

        async with session_factory() as session:
            rows = (
                await session.execute(
                    select(AuditEventRow)
                    .where(AuditEventRow.tenant_key == tenant_key)
                    .order_by(AuditEventRow.tenant_sequence)
                )
            ).scalars().all()
            assert AuditService.verify_chain(rows)

        async with engine.connect() as connection:
            transaction = await connection.begin()
            with pytest.raises(DBAPIError):
                await connection.execute(
                    update(AuditEventRow)
                    .where(AuditEventRow.audit_event_id == first.audit_event_id)
                    .values(action="tampered")
                )
            await transaction.rollback()
    finally:
        await engine.dispose()


def test_audit_service_serializes_each_tenant_chain_and_database_blocks_tampering() -> None:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
        asyncio.run(_exercise_audit_service())
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous


@pytest.mark.parametrize(
    ("field", "unsafe_value"),
    [
        ("action", "Authorization: Bearer live-token"),
        ("object_type", "raw L4 body"),
        ("object_id", "customer prompt with private content"),
        ("prompt_template_version", "v1 cookie=session-secret"),
        ("safe_error_code", "redis unavailable: password=secret"),
    ],
)
def test_audit_contract_rejects_free_form_or_secret_bearing_correlation_fields(
    field: str,
    unsafe_value: str,
) -> None:
    values: dict[str, object] = {
        "tenant_key": "tenant-a",
        "actor_principal_id": None,
        "action": "task.stage.failed",
        "object_type": "task_stage",
        "object_id": "stage:123",
        "task_id": None,
        "session_id": None,
        "model_run_id": None,
        "prompt_template_version": "qa-v1",
        "input_source_ids": (),
        "parameters_summary_hash": "a" * 64,
        "result_hash": None,
        "occurred_at": datetime.now(UTC),
        "outcome": AuditOutcome.FAILURE,
        "safe_error_code": "STAGE_FAILED",
    }
    values[field] = unsafe_value

    with pytest.raises(ValidationError):
        AuditEventDraft.model_validate(values)
