import hashlib
import json
from collections.abc import Sequence
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.audit.contracts import AuditEvent, AuditEventDraft
from app.core.errors import AccessDenied
from app.db.models.audit import AuditChainHead
from app.db.models.audit import AuditEvent as AuditEventRow
from app.db.models.identity import Principal, PrincipalACLEpoch, Tenant
from app.identity.contracts import AccessContext


def _canonical_payload(
    event_id: UUID,
    tenant_sequence: int,
    prior_event_hash: str | None,
    draft: AuditEventDraft,
) -> str:
    payload = draft.model_dump(mode="json")
    payload.update(
        {
            "audit_event_id": str(event_id),
            "prior_event_hash": prior_event_hash,
            "tenant_sequence": tenant_sequence,
        }
    )
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


class AuditService:
    """Append-only, per-tenant hash chain backed by a locked database head row."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def append(self, event: AuditEventDraft) -> AuditEvent:
        async with self._session_factory() as session, session.begin():
            return await self.append_in_session(session, event)

    async def append_in_session(
        self,
        session: AsyncSession,
        event: AuditEventDraft,
    ) -> AuditEvent:
        """Append through the same write path inside an existing transaction."""
        resolved_event = (
            event
            if event.correlation_id is not None
            else event.model_copy(update={"correlation_id": uuid4()})
        )
        await session.execute(
            pg_insert(AuditChainHead)
            .values(tenant_key=resolved_event.tenant_key)
            .on_conflict_do_nothing(index_elements=[AuditChainHead.tenant_key])
        )
        head = (
            await session.execute(
                select(AuditChainHead)
                .where(AuditChainHead.tenant_key == resolved_event.tenant_key)
                .with_for_update()
            )
        ).scalar_one()

        event_id = uuid4()
        tenant_sequence = head.last_sequence + 1
        prior_event_hash = head.last_event_hash
        canonical_payload = _canonical_payload(
            event_id,
            tenant_sequence,
            prior_event_hash,
            resolved_event,
        )
        event_hash = hashlib.sha256(canonical_payload.encode("utf-8")).hexdigest()
        row = AuditEventRow(
            tenant_key=resolved_event.tenant_key,
            audit_event_id=event_id,
            correlation_id=resolved_event.correlation_id,
            tenant_sequence=tenant_sequence,
            prior_event_hash=prior_event_hash,
            event_hash=event_hash,
            actor_principal_id=resolved_event.actor_principal_id,
            action=resolved_event.action,
            object_type=resolved_event.object_type,
            object_id=resolved_event.object_id,
            task_id=resolved_event.task_id,
            session_id=resolved_event.session_id,
            model_run_id=resolved_event.model_run_id,
            prompt_template_version=resolved_event.prompt_template_version,
            input_source_ids=list(resolved_event.input_source_ids),
            parameters_summary_hash=resolved_event.parameters_summary_hash,
            result_hash=resolved_event.result_hash,
            occurred_at=resolved_event.occurred_at,
            outcome=resolved_event.outcome.value,
            safe_error_code=resolved_event.safe_error_code,
            canonical_payload=canonical_payload,
        )
        session.add(row)
        await session.execute(
            update(AuditChainHead)
            .where(AuditChainHead.tenant_key == event.tenant_key)
            .values(
                last_sequence=tenant_sequence,
                last_event_hash=event_hash,
            )
        )

        return AuditEvent(
            **resolved_event.model_dump(),
            audit_event_id=event_id,
            tenant_sequence=tenant_sequence,
            prior_event_hash=prior_event_hash,
            event_hash=event_hash,
        )

    async def list_for_access(
        self,
        access: AccessContext,
        *,
        requested_tenant_key: str,
        limit: int,
    ) -> list[AuditEvent]:
        if limit < 1 or limit > 500:
            raise ValueError("audit list limit must be between 1 and 500")
        if requested_tenant_key != access.tenant_key:
            raise AccessDenied(audit_context_id=uuid4())
        async with self._session_factory() as session:
            authorized = await session.scalar(
                select(Tenant.tenant_id)
                .join(
                    Principal,
                    Principal.tenant_key == Tenant.tenant_key,
                )
                .join(
                    PrincipalACLEpoch,
                    (PrincipalACLEpoch.tenant_key == Principal.tenant_key)
                    & (PrincipalACLEpoch.principal_id == Principal.principal_id),
                )
                .where(
                    Tenant.tenant_key == access.tenant_key,
                    Tenant.tenant_id == access.tenant_id,
                    Tenant.active.is_(True),
                    Principal.principal_id == access.user_id,
                    Principal.active.is_(True),
                    PrincipalACLEpoch.acl_epoch == access.acl_epoch,
                )
            )
            if authorized is None:
                raise AccessDenied(audit_context_id=uuid4())
            rows = (
                await session.scalars(
                    select(AuditEventRow)
                    .where(AuditEventRow.tenant_key == requested_tenant_key)
                    .order_by(AuditEventRow.tenant_sequence)
                    .limit(limit)
                )
            ).all()
            return [self._event_from_row(row) for row in rows]

    @staticmethod
    def _event_from_row(row: AuditEventRow) -> AuditEvent:
        return AuditEvent(
            tenant_key=row.tenant_key,
            correlation_id=row.correlation_id,
            actor_principal_id=row.actor_principal_id,
            action=row.action,
            object_type=row.object_type,
            object_id=row.object_id,
            task_id=row.task_id,
            session_id=row.session_id,
            model_run_id=row.model_run_id,
            prompt_template_version=row.prompt_template_version,
            input_source_ids=tuple(row.input_source_ids),
            parameters_summary_hash=row.parameters_summary_hash,
            result_hash=row.result_hash,
            occurred_at=row.occurred_at,
            outcome=row.outcome,
            safe_error_code=row.safe_error_code,
            audit_event_id=row.audit_event_id,
            tenant_sequence=row.tenant_sequence,
            prior_event_hash=row.prior_event_hash,
            event_hash=row.event_hash,
        )

    @staticmethod
    def verify_chain(rows: Sequence[Any]) -> bool:
        prior_hash: str | None = None
        for expected_sequence, row in enumerate(rows, start=1):
            if row.tenant_sequence != expected_sequence:
                return False
            if row.prior_event_hash != prior_hash:
                return False
            calculated_hash = hashlib.sha256(row.canonical_payload.encode("utf-8")).hexdigest()
            if calculated_hash != row.event_hash:
                return False
            prior_hash = row.event_hash
        return True
