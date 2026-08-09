from __future__ import annotations

import asyncio
import hashlib
from collections.abc import Collection
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Literal, Protocol
from uuid import UUID, uuid4

from sqlalchemy import and_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.connectors.contracts import ConnectorKind
from app.connectors.errors import ConnectorError
from app.core.types import ContractModel, NonEmptyStr
from app.db.models.evidence import (
    ACLCheckEntry,
    ACLCheckRun,
    Source,
    SourceRevision,
    SourceSyncState,
)
from app.db.models.identity import Principal, PrincipalACLEpoch, Resource, Tenant
from app.identity.contracts import AccessContext, PrincipalKind
from app.retrieval.contracts import RetrievalAccessSnapshot

FeishuPermissionFileType = Literal["docx", "wiki", "bitable", "sheet"]


class PermissionTarget(ContractModel):
    resource_id: UUID
    connector_name: ConnectorKind
    resource_external_id: NonEmptyStr
    token: NonEmptyStr
    file_type: FeishuPermissionFileType


class CurrentUserPermissionChecker(Protocol):
    async def check_view(
        self,
        target: PermissionTarget,
        access: AccessContext,
    ) -> bool: ...


class AccessSnapshotUnavailable(RuntimeError):
    def __init__(self, safe_error_code: str) -> None:
        if not safe_error_code.strip():
            raise ValueError("safe_error_code is required")
        super().__init__(safe_error_code)
        self.safe_error_code = safe_error_code


@dataclass(frozen=True)
class _InventoryResource:
    resource_id: UUID
    connector_name: str
    external_id: str


@dataclass(frozen=True)
class _PermissionDecision:
    resource_id: UUID
    allowed: bool
    decision_code: Literal["allowed", "denied", "error"]
    safe_error_code: str | None
    checked_at: datetime


def _target(resource: _InventoryResource) -> PermissionTarget:
    try:
        connector = ConnectorKind(resource.connector_name)
    except ValueError as exc:
        raise ValueError("resource connector is not supported for permission checks") from exc
    prefixes: dict[ConnectorKind, tuple[str, FeishuPermissionFileType]] = {
        ConnectorKind.FEISHU_DOCX: ("docx:", "docx"),
        ConnectorKind.FEISHU_BITABLE: ("bitable:", "bitable"),
        ConnectorKind.FEISHU_SHEETS: ("sheets:", "sheet"),
    }
    if connector is ConnectorKind.FEISHU_WIKI:
        parts = resource.external_id.split(":", maxsplit=2)
        if len(parts) != 3 or parts[0] != "wiki" or not parts[1] or not parts[2]:
            raise ValueError("Wiki resource identity is malformed")
        token = parts[2]
        file_type: FeishuPermissionFileType = "wiki"
    else:
        try:
            prefix, file_type = prefixes[connector]
        except KeyError as exc:
            raise ValueError(
                "resource connector is not supported for permission checks"
            ) from exc
        if not resource.external_id.startswith(prefix):
            raise ValueError("resource identity prefix does not match connector")
        token = resource.external_id.removeprefix(prefix)
        if not token:
            raise ValueError("resource identity token is missing")
    return PermissionTarget(
        resource_id=resource.resource_id,
        connector_name=connector,
        resource_external_id=resource.external_id,
        token=token,
        file_type=file_type,
    )


def _fingerprint(allowed_resource_ids: Collection[UUID]) -> str:
    canonical = ",".join(sorted(str(resource_id) for resource_id in allowed_resource_ids))
    return hashlib.sha256(canonical.encode()).hexdigest()


class DatabaseRetrievalAccessSnapshotService:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        permission_checker: CurrentUserPermissionChecker,
        max_concurrency: int = 5,
    ) -> None:
        if not 1 <= max_concurrency <= 5:
            raise ValueError("permission check concurrency must be between 1 and 5")
        self._session_factory = session_factory
        self._permission_checker = permission_checker
        self._max_concurrency = max_concurrency

    async def create(self, access: AccessContext) -> RetrievalAccessSnapshot:
        run_id = uuid4()
        started_at = datetime.now(UTC)
        async with self._session_factory() as session, session.begin():
            error_code = await self._access_error_code(session, access)
            if error_code is not None:
                raise AccessSnapshotUnavailable(error_code)
            run = ACLCheckRun(
                tenant_key=access.tenant_key,
                acl_check_run_id=run_id,
                user_id=access.user_id,
                credential_id=access.credential_id,
                acl_epoch=access.acl_epoch,
                status="running",
                started_at=started_at,
            )
            session.add(run)
            inventory = await self._inventory(session, access.tenant_key)

        if access.credential_id is None:
            await self._finish_failed(run_id, access.tenant_key, "CONFIGURATION_MISSING")
            raise AccessSnapshotUnavailable("CONFIGURATION_MISSING")

        decisions = await self._check_inventory(inventory, access)
        completed_at = datetime.now(UTC)
        stale_error: str | None = None
        allowed_resource_ids: frozenset[UUID] = frozenset()
        fingerprint = _fingerprint(allowed_resource_ids)

        async with self._session_factory() as session, session.begin():
            run = (
                await session.execute(
                    select(ACLCheckRun)
                    .where(
                        ACLCheckRun.tenant_key == access.tenant_key,
                        ACLCheckRun.acl_check_run_id == run_id,
                    )
                    .with_for_update()
                )
            ).scalar_one()
            stale_error = await self._access_error_code(
                session,
                access,
                lock_epoch=True,
            )
            if stale_error is not None:
                run.status = "failed"
                run.completed_at = completed_at
                run.safe_error_code = stale_error
                await session.flush()
            else:
                eligible_resource_ids = {
                    resource.resource_id
                    for resource in await self._inventory(session, access.tenant_key)
                }
                final_decisions = tuple(
                    decision
                    if decision.resource_id in eligible_resource_ids
                    else replace(
                        decision,
                        allowed=False,
                        decision_code="error",
                        safe_error_code="RESOURCE_BECAME_UNAVAILABLE",
                    )
                    for decision in decisions
                )
                allowed_resource_ids = frozenset(
                    decision.resource_id
                    for decision in final_decisions
                    if decision.allowed
                )
                fingerprint = _fingerprint(allowed_resource_ids)
                for decision in final_decisions:
                    session.add(
                        ACLCheckEntry(
                            tenant_key=access.tenant_key,
                            acl_check_entry_id=uuid4(),
                            acl_check_run_id=run_id,
                            resource_id=decision.resource_id,
                            permission="view",
                            allowed=decision.allowed,
                            decision_code=decision.decision_code,
                            safe_error_code=decision.safe_error_code,
                            checked_at=decision.checked_at,
                        )
                    )
                await session.flush()
                run.status = "succeeded"
                run.completed_at = completed_at
                run.fingerprint = fingerprint
                await session.flush()

        if stale_error is not None:
            raise AccessSnapshotUnavailable(stale_error)
        return RetrievalAccessSnapshot(
            snapshot_id=run_id,
            tenant_key=access.tenant_key,
            user_id=access.user_id,
            acl_epoch=access.acl_epoch,
            allowed_resource_ids=allowed_resource_ids,
            checked_at=completed_at,
            fingerprint=fingerprint,
        )

    async def _check_inventory(
        self,
        inventory: tuple[_InventoryResource, ...],
        access: AccessContext,
    ) -> tuple[_PermissionDecision, ...]:
        semaphore = asyncio.Semaphore(self._max_concurrency)

        async def check(resource: _InventoryResource) -> _PermissionDecision:
            checked_at = datetime.now(UTC)
            try:
                target = _target(resource)
            except (TypeError, ValueError):
                return _PermissionDecision(
                    resource_id=resource.resource_id,
                    allowed=False,
                    decision_code="error",
                    safe_error_code="RESOURCE_IDENTITY_INVALID",
                    checked_at=checked_at,
                )
            try:
                async with semaphore:
                    allowed = await self._permission_checker.check_view(target, access)
            except ConnectorError as exc:
                return _PermissionDecision(
                    resource_id=resource.resource_id,
                    allowed=False,
                    decision_code="error",
                    safe_error_code=exc.failure.code.value,
                    checked_at=datetime.now(UTC),
                )
            except Exception:
                return _PermissionDecision(
                    resource_id=resource.resource_id,
                    allowed=False,
                    decision_code="error",
                    safe_error_code="PERMISSION_CHECK_FAILED",
                    checked_at=datetime.now(UTC),
                )
            return _PermissionDecision(
                resource_id=resource.resource_id,
                allowed=allowed,
                decision_code="allowed" if allowed else "denied",
                safe_error_code=None,
                checked_at=datetime.now(UTC),
            )

        return tuple(await asyncio.gather(*(check(resource) for resource in inventory)))

    async def _finish_failed(
        self,
        run_id: UUID,
        tenant_key: str,
        safe_error_code: str,
    ) -> None:
        async with self._session_factory() as session, session.begin():
            run = (
                await session.execute(
                    select(ACLCheckRun)
                    .where(
                        ACLCheckRun.tenant_key == tenant_key,
                        ACLCheckRun.acl_check_run_id == run_id,
                    )
                    .with_for_update()
                )
            ).scalar_one()
            run.status = "failed"
            run.completed_at = datetime.now(UTC)
            run.safe_error_code = safe_error_code

    @staticmethod
    async def _inventory(
        session: AsyncSession,
        tenant_key: str,
    ) -> tuple[_InventoryResource, ...]:
        rows = (
            await session.execute(
                select(
                    Resource.resource_id,
                    Resource.connector_name,
                    Resource.external_id,
                )
                .join(
                    Source,
                    and_(
                        Source.tenant_key == Resource.tenant_key,
                        Source.resource_id == Resource.resource_id,
                    ),
                )
                .join(
                    SourceSyncState,
                    and_(
                        SourceSyncState.tenant_key == Source.tenant_key,
                        SourceSyncState.source_id == Source.source_id,
                    ),
                )
                .join(
                    SourceRevision,
                    and_(
                        SourceRevision.tenant_key == SourceSyncState.tenant_key,
                        SourceRevision.source_revision_id
                        == SourceSyncState.current_source_revision_id,
                    ),
                )
                .where(
                    Resource.tenant_key == tenant_key,
                    Resource.status == "active",
                    Source.status == "active",
                    SourceSyncState.sync_status == "succeeded",
                    SourceRevision.status == "active",
                )
                .distinct()
                .order_by(Resource.resource_id)
            )
        ).all()
        return tuple(
            _InventoryResource(
                resource_id=row.resource_id,
                connector_name=row.connector_name,
                external_id=row.external_id,
            )
            for row in rows
        )

    @staticmethod
    async def _access_error_code(
        session: AsyncSession,
        access: AccessContext,
        *,
        lock_epoch: bool = False,
    ) -> str | None:
        row = (
            await session.execute(
                select(
                    Tenant.tenant_id,
                    Tenant.active,
                    Principal.active,
                    Principal.kind,
                )
                .join(Principal, Principal.tenant_key == Tenant.tenant_key)
                .where(
                    Tenant.tenant_key == access.tenant_key,
                    Principal.principal_id == access.user_id,
                )
            )
        ).one_or_none()
        if row is None:
            return "ACCESS_DENIED"
        tenant_id, tenant_active, principal_active, principal_kind = row
        if (
            tenant_id != access.tenant_id
            or not tenant_active
            or not principal_active
            or principal_kind != PrincipalKind.USER.value
        ):
            return "ACCESS_DENIED"
        await session.execute(
            pg_insert(PrincipalACLEpoch)
            .values(
                tenant_key=access.tenant_key,
                principal_id=access.user_id,
                acl_epoch=0,
            )
            .on_conflict_do_nothing(
                index_elements=[
                    PrincipalACLEpoch.tenant_key,
                    PrincipalACLEpoch.principal_id,
                ]
            )
        )
        epoch_statement = select(PrincipalACLEpoch.acl_epoch).where(
            PrincipalACLEpoch.tenant_key == access.tenant_key,
            PrincipalACLEpoch.principal_id == access.user_id,
        )
        if lock_epoch:
            epoch_statement = epoch_statement.with_for_update()
        acl_epoch = await session.scalar(epoch_statement)
        if acl_epoch != access.acl_epoch:
            return "STALE_ACL_EPOCH"
        return None
