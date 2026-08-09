from collections.abc import Collection
from datetime import UTC, datetime
from typing import Protocol
from uuid import UUID, uuid4

from sqlalchemy import Select, and_, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import aliased

from app.core.errors import AccessDenied, ResourceNotFound
from app.db.models.identity import Principal as PrincipalRow
from app.db.models.identity import (
    PrincipalACLEpoch,
    PrincipalMembership,
    Resource,
    ResourceACL,
    Tenant,
    UserIdentity,
)
from app.db.models.reports import Report, ReportGrant
from app.db.models.runtime import OutboxEvent
from app.identity.contracts import AccessContext, Principal, PrincipalKind


class IdentityService(Protocol):
    async def resolve_feishu_user(
        self,
        tenant_key: str,
        app_scoped_open_id: str,
    ) -> Principal: ...


class ACLService(Protocol):
    async def allowed_resource_ids(
        self,
        access: AccessContext,
        candidates: Collection[UUID] | None = None,
    ) -> set[UUID]: ...

    async def require_report_access(self, access: AccessContext, report_id: UUID) -> None: ...

    async def revoke_resource(self, tenant_key: str, resource_id: UUID) -> None: ...


def _access_denied() -> AccessDenied:
    return AccessDenied(audit_context_id=uuid4())


def _not_found() -> ResourceNotFound:
    return ResourceNotFound(audit_context_id=uuid4())


class DatabaseIdentityService:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def resolve_feishu_user(
        self,
        tenant_key: str,
        app_scoped_open_id: str,
    ) -> Principal:
        async with self._session_factory() as session:
            row = (
                await session.execute(
                    select(PrincipalRow)
                    .join(
                        UserIdentity,
                        and_(
                            UserIdentity.tenant_key == PrincipalRow.tenant_key,
                            UserIdentity.principal_id == PrincipalRow.principal_id,
                        ),
                    )
                    .where(
                        UserIdentity.tenant_key == tenant_key,
                        UserIdentity.provider == "feishu",
                        UserIdentity.app_scoped_open_id == app_scoped_open_id,
                        UserIdentity.active.is_(True),
                        PrincipalRow.active.is_(True),
                        PrincipalRow.kind == PrincipalKind.USER.value,
                    )
                )
            ).scalar_one_or_none()
            if row is None:
                raise _access_denied()
            return Principal(
                principal_id=row.principal_id,
                tenant_key=row.tenant_key,
                kind=PrincipalKind(row.kind),
                active=row.active,
            )


class DatabaseACLService:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def allowed_resource_ids(
        self,
        access: AccessContext,
        candidates: Collection[UUID] | None = None,
    ) -> set[UUID]:
        async with self._session_factory() as session, session.begin():
            await self._require_access_context(session, access)
            if candidates is not None and not candidates:
                return set()
            effective_principals = await self._effective_principals(session, access)
            statement: Select[tuple[UUID]] = (
                select(Resource.resource_id)
                .join(
                    ResourceACL,
                    and_(
                        ResourceACL.tenant_key == Resource.tenant_key,
                        ResourceACL.resource_id == Resource.resource_id,
                    ),
                )
                .where(
                    Resource.tenant_key == access.tenant_key,
                    Resource.status == "active",
                    ResourceACL.revoked_at.is_(None),
                    ResourceACL.permission == "read",
                    ResourceACL.principal_id.in_(effective_principals),
                )
            )
            if candidates is not None:
                statement = statement.where(Resource.resource_id.in_(set(candidates)))
            return set((await session.scalars(statement)).all())

    async def require_report_access(self, access: AccessContext, report_id: UUID) -> None:
        async with self._session_factory() as session, session.begin():
            await self._require_access_context(session, access)
            report_exists = await session.scalar(
                select(Report.report_id).where(
                    Report.tenant_key == access.tenant_key,
                    Report.report_id == report_id,
                )
            )
            if report_exists is None:
                raise _not_found()
            effective_principals = await self._effective_principals(session, access)
            grant_exists = await session.scalar(
                select(ReportGrant.grant_id).where(
                    ReportGrant.tenant_key == access.tenant_key,
                    ReportGrant.report_id == report_id,
                    ReportGrant.principal_id.in_(effective_principals),
                    ReportGrant.revoked_at.is_(None),
                    or_(ReportGrant.expires_at.is_(None), ReportGrant.expires_at > func.now()),
                    ReportGrant.acl_epoch_at_issue == access.acl_epoch,
                )
            )
            if grant_exists is None:
                raise _not_found()

    async def add_membership(
        self,
        tenant_key: str,
        group_principal_id: UUID,
        member_principal_id: UUID,
    ) -> None:
        async with self._session_factory() as session, session.begin():
            await self._require_principal(
                session,
                tenant_key,
                group_principal_id,
                required_kind=PrincipalKind.GROUP,
            )
            await self._require_principal(session, tenant_key, member_principal_id)
            descendants = await self._descendant_principals(
                session,
                tenant_key,
                member_principal_id,
            )
            if group_principal_id in descendants:
                raise ValueError("group membership would create a cycle")
            row = (
                await session.execute(
                    select(PrincipalMembership).where(
                        PrincipalMembership.tenant_key == tenant_key,
                        PrincipalMembership.group_principal_id == group_principal_id,
                        PrincipalMembership.member_principal_id == member_principal_id,
                    )
                )
            ).scalar_one_or_none()
            if row is None:
                session.add(
                    PrincipalMembership(
                        tenant_key=tenant_key,
                        membership_id=uuid4(),
                        group_principal_id=group_principal_id,
                        member_principal_id=member_principal_id,
                    )
                )
            elif row.revoked_at is None:
                return
            else:
                row.revoked_at = None
            affected_users = await self._active_users_in_set(session, tenant_key, descendants)
            await self._bump_acl_epochs(
                session,
                tenant_key,
                affected_users,
                reason="membership.added",
                object_id=str(group_principal_id),
            )

    async def remove_membership(
        self,
        tenant_key: str,
        group_principal_id: UUID,
        member_principal_id: UUID,
    ) -> None:
        async with self._session_factory() as session, session.begin():
            row = (
                await session.execute(
                    select(PrincipalMembership).where(
                        PrincipalMembership.tenant_key == tenant_key,
                        PrincipalMembership.group_principal_id == group_principal_id,
                        PrincipalMembership.member_principal_id == member_principal_id,
                        PrincipalMembership.revoked_at.is_(None),
                    )
                )
            ).scalar_one_or_none()
            if row is None:
                raise _not_found()
            descendants = await self._descendant_principals(
                session,
                tenant_key,
                member_principal_id,
            )
            affected_users = await self._active_users_in_set(session, tenant_key, descendants)
            row.revoked_at = datetime.now(UTC)
            await self._bump_acl_epochs(
                session,
                tenant_key,
                affected_users,
                reason="membership.removed",
                object_id=str(group_principal_id),
            )

    async def grant_resource_access(
        self,
        tenant_key: str,
        resource_id: UUID,
        principal_id: UUID,
    ) -> None:
        async with self._session_factory() as session, session.begin():
            await self._require_active_resource(session, tenant_key, resource_id)
            await self._require_principal(session, tenant_key, principal_id)
            row = (
                await session.execute(
                    select(ResourceACL).where(
                        ResourceACL.tenant_key == tenant_key,
                        ResourceACL.resource_id == resource_id,
                        ResourceACL.principal_id == principal_id,
                        ResourceACL.permission == "read",
                    )
                )
            ).scalar_one_or_none()
            if row is None:
                session.add(
                    ResourceACL(
                        tenant_key=tenant_key,
                        acl_id=uuid4(),
                        resource_id=resource_id,
                        principal_id=principal_id,
                        permission="read",
                    )
                )
            elif row.revoked_at is None:
                return
            else:
                row.revoked_at = None
            await self._bump_for_grantee(
                session,
                tenant_key,
                principal_id,
                reason="resource_acl.granted",
                object_id=str(resource_id),
            )

    async def revoke_resource_access(
        self,
        tenant_key: str,
        resource_id: UUID,
        principal_id: UUID,
    ) -> None:
        async with self._session_factory() as session, session.begin():
            await self._require_active_resource(session, tenant_key, resource_id)
            row = (
                await session.execute(
                    select(ResourceACL).where(
                        ResourceACL.tenant_key == tenant_key,
                        ResourceACL.resource_id == resource_id,
                        ResourceACL.principal_id == principal_id,
                        ResourceACL.permission == "read",
                        ResourceACL.revoked_at.is_(None),
                    )
                )
            ).scalar_one_or_none()
            if row is None:
                raise _not_found()
            row.revoked_at = datetime.now(UTC)
            await self._bump_for_grantee(
                session,
                tenant_key,
                principal_id,
                reason="resource_acl.revoked",
                object_id=str(resource_id),
            )

    async def mark_resource_deleted(self, tenant_key: str, resource_id: UUID) -> None:
        await self._change_resource_status(tenant_key, resource_id, "deleted")

    async def revoke_resource(self, tenant_key: str, resource_id: UUID) -> None:
        await self._change_resource_status(tenant_key, resource_id, "revoked")

    async def disable_user(self, tenant_key: str, user_id: UUID) -> None:
        async with self._session_factory() as session, session.begin():
            principal = await self._require_principal(
                session,
                tenant_key,
                user_id,
                required_kind=PrincipalKind.USER,
            )
            await self._bump_acl_epochs(
                session,
                tenant_key,
                {user_id},
                reason="user.disabled",
                object_id=str(user_id),
            )
            principal.active = False
            await session.execute(
                update(UserIdentity)
                .where(
                    UserIdentity.tenant_key == tenant_key,
                    UserIdentity.principal_id == user_id,
                    UserIdentity.active.is_(True),
                )
                .values(active=False)
            )

    async def _change_resource_status(
        self,
        tenant_key: str,
        resource_id: UUID,
        status: str,
    ) -> None:
        async with self._session_factory() as session, session.begin():
            resource = await self._require_active_resource(session, tenant_key, resource_id)
            principal_ids = set(
                (
                    await session.scalars(
                        select(ResourceACL.principal_id).where(
                            ResourceACL.tenant_key == tenant_key,
                            ResourceACL.resource_id == resource_id,
                            ResourceACL.revoked_at.is_(None),
                        )
                    )
                ).all()
            )
            affected_users: set[UUID] = set()
            for principal_id in principal_ids:
                descendants = await self._descendant_principals(
                    session,
                    tenant_key,
                    principal_id,
                )
                affected_users.update(
                    await self._active_users_in_set(session, tenant_key, descendants)
                )
            resource.status = status
            resource.row_version += 1
            await session.execute(
                update(ResourceACL)
                .where(
                    ResourceACL.tenant_key == tenant_key,
                    ResourceACL.resource_id == resource_id,
                    ResourceACL.revoked_at.is_(None),
                )
                .values(revoked_at=datetime.now(UTC))
            )
            await self._bump_acl_epochs(
                session,
                tenant_key,
                affected_users,
                reason=f"resource.{status}",
                object_id=str(resource_id),
            )

    @staticmethod
    async def _require_access_context(session: AsyncSession, access: AccessContext) -> None:
        row = (
            await session.execute(
                select(
                    Tenant.tenant_id,
                    PrincipalRow.active,
                    PrincipalRow.kind,
                    PrincipalACLEpoch.acl_epoch,
                )
                .join(PrincipalRow, PrincipalRow.tenant_key == Tenant.tenant_key)
                .outerjoin(
                    PrincipalACLEpoch,
                    and_(
                        PrincipalACLEpoch.tenant_key == PrincipalRow.tenant_key,
                        PrincipalACLEpoch.principal_id == PrincipalRow.principal_id,
                    ),
                )
                .where(
                    Tenant.tenant_key == access.tenant_key,
                    Tenant.active.is_(True),
                    PrincipalRow.principal_id == access.user_id,
                )
            )
        ).one_or_none()
        if row is None:
            raise _access_denied()
        tenant_id, active, kind, acl_epoch = row
        if (
            tenant_id != access.tenant_id
            or not active
            or kind != PrincipalKind.USER.value
            or (acl_epoch or 0) != access.acl_epoch
        ):
            raise _access_denied()
        if access.chat_principal_id is not None:
            chat_exists = await session.scalar(
                select(PrincipalRow.principal_id).where(
                    PrincipalRow.tenant_key == access.tenant_key,
                    PrincipalRow.principal_id == access.chat_principal_id,
                    PrincipalRow.kind == PrincipalKind.CHAT.value,
                    PrincipalRow.active.is_(True),
                )
            )
            if chat_exists is None:
                raise _access_denied()

    @staticmethod
    async def _effective_principals(
        session: AsyncSession,
        access: AccessContext,
    ) -> set[UUID]:
        effective = {access.user_id}
        if access.chat_principal_id is not None:
            effective.add(access.chat_principal_id)
        frontier = set(effective)
        group = aliased(PrincipalRow)
        while frontier:
            group_ids = set(
                (
                    await session.scalars(
                        select(PrincipalMembership.group_principal_id)
                        .join(
                            group,
                            and_(
                                group.tenant_key == PrincipalMembership.tenant_key,
                                group.principal_id
                                == PrincipalMembership.group_principal_id,
                            ),
                        )
                        .where(
                            PrincipalMembership.tenant_key == access.tenant_key,
                            PrincipalMembership.member_principal_id.in_(frontier),
                            PrincipalMembership.revoked_at.is_(None),
                            group.active.is_(True),
                            group.kind == PrincipalKind.GROUP.value,
                        )
                    )
                ).all()
            )
            frontier = group_ids - effective
            effective.update(frontier)
        return effective

    @staticmethod
    async def _require_principal(
        session: AsyncSession,
        tenant_key: str,
        principal_id: UUID,
        *,
        required_kind: PrincipalKind | None = None,
    ) -> PrincipalRow:
        conditions = [
            PrincipalRow.tenant_key == tenant_key,
            PrincipalRow.principal_id == principal_id,
            PrincipalRow.active.is_(True),
        ]
        if required_kind is not None:
            conditions.append(PrincipalRow.kind == required_kind.value)
        row = (
            await session.execute(select(PrincipalRow).where(*conditions))
        ).scalar_one_or_none()
        if row is None:
            raise _not_found()
        return row

    @staticmethod
    async def _require_active_resource(
        session: AsyncSession,
        tenant_key: str,
        resource_id: UUID,
    ) -> Resource:
        resource = (
            await session.execute(
                select(Resource).where(
                    Resource.tenant_key == tenant_key,
                    Resource.resource_id == resource_id,
                    Resource.status == "active",
                )
            )
        ).scalar_one_or_none()
        if resource is None:
            raise _not_found()
        return resource

    @staticmethod
    async def _descendant_principals(
        session: AsyncSession,
        tenant_key: str,
        principal_id: UUID,
    ) -> set[UUID]:
        descendants = {principal_id}
        frontier = {principal_id}
        while frontier:
            member_ids = set(
                (
                    await session.scalars(
                        select(PrincipalMembership.member_principal_id).where(
                            PrincipalMembership.tenant_key == tenant_key,
                            PrincipalMembership.group_principal_id.in_(frontier),
                            PrincipalMembership.revoked_at.is_(None),
                        )
                    )
                ).all()
            )
            frontier = member_ids - descendants
            descendants.update(frontier)
        return descendants

    @staticmethod
    async def _active_users_in_set(
        session: AsyncSession,
        tenant_key: str,
        principal_ids: set[UUID],
    ) -> set[UUID]:
        if not principal_ids:
            return set()
        return set(
            (
                await session.scalars(
                    select(PrincipalRow.principal_id).where(
                        PrincipalRow.tenant_key == tenant_key,
                        PrincipalRow.principal_id.in_(principal_ids),
                        PrincipalRow.kind == PrincipalKind.USER.value,
                        PrincipalRow.active.is_(True),
                    )
                )
            ).all()
        )

    async def _bump_for_grantee(
        self,
        session: AsyncSession,
        tenant_key: str,
        principal_id: UUID,
        *,
        reason: str,
        object_id: str,
    ) -> None:
        descendants = await self._descendant_principals(session, tenant_key, principal_id)
        users = await self._active_users_in_set(session, tenant_key, descendants)
        await self._bump_acl_epochs(
            session,
            tenant_key,
            users,
            reason=reason,
            object_id=object_id,
        )

    @staticmethod
    async def _bump_acl_epochs(
        session: AsyncSession,
        tenant_key: str,
        principal_ids: set[UUID],
        *,
        reason: str,
        object_id: str,
    ) -> None:
        for principal_id in sorted(principal_ids, key=str):
            await session.execute(
                pg_insert(PrincipalACLEpoch)
                .values(tenant_key=tenant_key, principal_id=principal_id)
                .on_conflict_do_nothing(
                    index_elements=[
                        PrincipalACLEpoch.tenant_key,
                        PrincipalACLEpoch.principal_id,
                    ]
                )
            )
            await session.execute(
                update(PrincipalACLEpoch)
                .where(
                    PrincipalACLEpoch.tenant_key == tenant_key,
                    PrincipalACLEpoch.principal_id == principal_id,
                )
                .values(
                    acl_epoch=PrincipalACLEpoch.acl_epoch + 1,
                    updated_at=func.now(),
                )
            )
            outbox_id = uuid4()
            session.add(
                OutboxEvent(
                    tenant_key=tenant_key,
                    outbox_event_id=outbox_id,
                    aggregate_type="principal_acl",
                    aggregate_id=str(principal_id),
                    event_type="acl.invalidated",
                    idempotency_key=f"acl.invalidated:{principal_id}:{outbox_id}",
                    payload={
                        "object_id": object_id,
                        "principal_id": str(principal_id),
                        "reason": reason,
                        "targets": ["query_cache", "report_grants", "sessions"],
                    },
                )
            )
