from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.connectors.feishu.events import FeishuEventHint, FeishuEventHintKind
from app.db.models.identity import Principal, PrincipalACLEpoch, Resource
from app.db.models.runtime import OutboxEvent, Session
from app.identity.contracts import PrincipalKind

_INVALIDATION_TARGETS = [
    "citations",
    "query_cache",
    "reports",
    "session_evidence",
]


async def invalidate_tenant_acl_epochs(
    session: AsyncSession,
    *,
    tenant_key: str,
    now: datetime,
) -> tuple[UUID, ...]:
    """Invalidate active users and their sessions in the caller's transaction."""

    user_ids = tuple(
        (
            await session.scalars(
                select(Principal.principal_id)
                .where(
                    Principal.tenant_key == tenant_key,
                    Principal.kind == PrincipalKind.USER.value,
                    Principal.active.is_(True),
                )
                .order_by(Principal.principal_id)
            )
        ).all()
    )
    for user_id in user_ids:
        await session.execute(
            pg_insert(PrincipalACLEpoch)
            .values(
                tenant_key=tenant_key,
                principal_id=user_id,
                acl_epoch=1,
                updated_at=now,
            )
            .on_conflict_do_update(
                index_elements=[
                    PrincipalACLEpoch.tenant_key,
                    PrincipalACLEpoch.principal_id,
                ],
                set_={
                    "acl_epoch": PrincipalACLEpoch.acl_epoch + 1,
                    "updated_at": now,
                },
            )
        )
    if user_ids:
        await session.execute(
            update(Session)
            .where(
                Session.tenant_key == tenant_key,
                Session.user_id.in_(user_ids),
            )
            .values(stale_at=now)
        )
    return user_ids


class DatabaseACLInvalidator:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def apply_hint(self, hint: FeishuEventHint) -> bool:
        if hint.kind is not FeishuEventHintKind.ACL_CHANGED:
            raise ValueError("ACL invalidator requires an ACL change hint")
        now = datetime.now(UTC)
        async with self._session_factory() as session, session.begin():
            resource_id = await session.scalar(
                select(Resource.resource_id).where(
                    Resource.tenant_key == hint.tenant_key,
                    Resource.connector_name == hint.connector_name.value,
                    Resource.external_id == hint.resource_external_id,
                )
            )
            if resource_id is None:
                return False
            inserted_event_id = await session.scalar(
                pg_insert(OutboxEvent)
                .values(
                    tenant_key=hint.tenant_key,
                    outbox_event_id=uuid4(),
                    correlation_id=uuid4(),
                    aggregate_type="resource",
                    aggregate_id=str(resource_id),
                    event_type="acl.invalidated",
                    idempotency_key=f"feishu-acl:{hint.event_id}",
                    payload={
                        "event_id": hint.event_id,
                        "reason": hint.event_type,
                        "resource_id": str(resource_id),
                        "targets": _INVALIDATION_TARGETS,
                    },
                    created_at=now,
                    available_at=now,
                )
                .on_conflict_do_nothing(
                    index_elements=[OutboxEvent.tenant_key, OutboxEvent.idempotency_key]
                )
                .returning(OutboxEvent.outbox_event_id)
            )
            if inserted_event_id is None:
                return False

            await invalidate_tenant_acl_epochs(
                session,
                tenant_key=hint.tenant_key,
                now=now,
            )
            return True
