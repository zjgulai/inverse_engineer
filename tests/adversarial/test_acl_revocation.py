import asyncio
import hashlib
import json
import os
from collections.abc import Mapping
from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.connectors.contracts import (
    ArtifactState,
    ConnectorKind,
    RawArtifact,
    RevisionCursor,
    SourceRef,
    SourceTier,
)
from app.connectors.errors import ConnectorFailureCode, connector_failure_error
from app.connectors.feishu.events import normalize_feishu_document_event
from app.connectors.feishu.permissions import PostgresPermissionRateLimiter
from app.connectors.sync import DatabaseSourceSyncService
from app.db.session import create_session_factory, require_test_database_url
from app.identity.access_snapshot import (
    AccessSnapshotUnavailable,
    DatabaseRetrievalAccessSnapshotService,
    PermissionTarget,
)
from app.identity.acl_invalidation import DatabaseACLInvalidator
from app.identity.contracts import AccessContext

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


class ControlledPermissionChecker:
    def __init__(self, decisions: Mapping[UUID, bool | BaseException]) -> None:
        self.decisions = dict(decisions)
        self.calls: list[UUID] = []
        self.active = 0
        self.max_active = 0
        self._lock = asyncio.Lock()

    async def check_view(
        self,
        target: PermissionTarget,
        access: AccessContext,
    ) -> bool:
        assert access.credential_id is not None
        async with self._lock:
            self.active += 1
            self.max_active = max(self.max_active, self.active)
        try:
            self.calls.append(target.resource_id)
            await asyncio.sleep(0)
            decision = self.decisions[target.resource_id]
            if isinstance(decision, BaseException):
                raise decision
            return decision
        finally:
            async with self._lock:
                self.active -= 1


class PausingPermissionChecker:
    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.resume = asyncio.Event()

    async def check_view(
        self,
        target: PermissionTarget,
        access: AccessContext,
    ) -> bool:
        del target, access
        self.started.set()
        await self.resume.wait()
        return True


class PermissionSleepProbe:
    def __init__(self) -> None:
        self.active = 0
        self.max_active = 0

    async def __call__(self, delay: float) -> None:
        assert delay > 0
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        try:
            await asyncio.sleep(0.01)
        finally:
            self.active -= 1


async def _insert_fixture(
    engine: AsyncEngine,
    *,
    resource_count: int,
) -> tuple[str, UUID, UUID, UUID, list[UUID]]:
    tenant_key = f"snapshot-{uuid4()}"
    tenant_id = uuid4()
    user_id = uuid4()
    credential_id = uuid4()
    resource_ids: list[UUID] = []
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO tenants (tenant_key, tenant_id, display_name) "
                "VALUES (:tenant_key, :tenant_id, :tenant_key)"
            ),
            {"tenant_key": tenant_key, "tenant_id": tenant_id},
        )
        await connection.execute(
            text(
                "INSERT INTO principals "
                "(tenant_key, principal_id, kind, external_key) "
                "VALUES (:tenant_key, :user_id, 'user', :external_key)"
            ),
            {
                "tenant_key": tenant_key,
                "user_id": user_id,
                "external_key": f"user-{user_id}",
            },
        )
        await connection.execute(
            text(
                "INSERT INTO principal_acl_epochs (tenant_key, principal_id, acl_epoch) "
                "VALUES (:tenant_key, :user_id, 0)"
            ),
            {"tenant_key": tenant_key, "user_id": user_id},
        )
        for ordinal in range(resource_count):
            resource_id = uuid4()
            source_id = uuid4()
            revision_id = uuid4()
            token = f"doxcnSnapshot{ordinal}"
            source_hash = hashlib.sha256(f"source-{ordinal}".encode()).hexdigest()
            revision_fingerprint = hashlib.sha256(
                f"revision-{ordinal}".encode()
            ).hexdigest()
            now = datetime.now(UTC)
            resource_ids.append(resource_id)
            await connection.execute(
                text(
                    "INSERT INTO resources "
                    "(tenant_key, resource_id, connector_name, external_id, resource_type) "
                    "VALUES (:tenant_key, :resource_id, 'feishu_docx', "
                    ":resource_external_id, 'feishu_docx')"
                ),
                {
                    "tenant_key": tenant_key,
                    "resource_id": resource_id,
                    "resource_external_id": f"docx:{token}",
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO sources "
                    "(tenant_key, source_id, connector_name, external_id, "
                    "source_locator, source_tier, resource_id, status, acl_lineage) "
                    "VALUES (:tenant_key, :source_id, 'feishu_docx', :external_id, "
                    ":source_locator, 'T1', :resource_id, 'active', "
                    "CAST(:acl_lineage AS jsonb))"
                ),
                {
                    "tenant_key": tenant_key,
                    "source_id": source_id,
                    "external_id": token,
                    "source_locator": f"docx://{token}",
                    "resource_id": resource_id,
                    "acl_lineage": json.dumps(
                        {
                            "approved_root_external_id": None,
                            "resource_external_id": f"docx:{token}",
                        }
                    ),
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO source_revisions "
                    "(tenant_key, source_revision_id, source_id, revision_fingerprint, "
                    "source_hash, native_revision, captured_at, status, media_type) "
                    "VALUES (:tenant_key, :revision_id, :source_id, :fingerprint, "
                    ":source_hash, :native_revision, :now, 'active', 'application/json')"
                ),
                {
                    "tenant_key": tenant_key,
                    "revision_id": revision_id,
                    "source_id": source_id,
                    "fingerprint": revision_fingerprint,
                    "source_hash": source_hash,
                    "native_revision": str(ordinal + 1),
                    "now": now,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO source_sync_state "
                    "(tenant_key, source_id, current_source_revision_id, sync_status, "
                    "revision_cursor, last_attempt_at, last_succeeded_at) "
                    "VALUES (:tenant_key, :source_id, :revision_id, 'succeeded', "
                    "CAST(:cursor AS jsonb), :now, :now)"
                ),
                {
                    "tenant_key": tenant_key,
                    "source_id": source_id,
                    "revision_id": revision_id,
                    "cursor": json.dumps(
                        {
                            "native_revision": str(ordinal + 1),
                            "content_sha256": source_hash,
                        }
                    ),
                    "now": now,
                },
            )
    return tenant_key, tenant_id, user_id, credential_id, resource_ids


def _access(
    tenant_key: str,
    tenant_id: UUID,
    user_id: UUID,
    credential_id: UUID | None,
    *,
    acl_epoch: int = 0,
) -> AccessContext:
    return AccessContext(
        tenant_key=tenant_key,
        tenant_id=tenant_id,
        user_id=user_id,
        chat_principal_id=None,
        credential_id=credential_id,
        acl_epoch=acl_epoch,
    )


async def _exercise_fail_closed_snapshot() -> None:
    engine = create_async_engine(_test_database_url())
    try:
        tenant_key, tenant_id, user_id, credential_id, resources = await _insert_fixture(
            engine,
            resource_count=8,
        )
        decisions: dict[UUID, bool | BaseException] = {
            resource_id: True for resource_id in resources
        }
        decisions[resources[1]] = False
        decisions[resources[2]] = connector_failure_error(
            ConnectorKind.FEISHU_DOCX,
            ConnectorFailureCode.TIMEOUT,
            "docx://timeout",
        )
        decisions[resources[3]] = connector_failure_error(
            ConnectorKind.FEISHU_DOCX,
            ConnectorFailureCode.RATE_LIMITED,
            "docx://rate-limited",
        )
        decisions[resources[4]] = connector_failure_error(
            ConnectorKind.FEISHU_DOCX,
            ConnectorFailureCode.MALFORMED_RESPONSE,
            "docx://malformed",
        )
        checker = ControlledPermissionChecker(decisions)
        service = DatabaseRetrievalAccessSnapshotService(
            create_session_factory(engine),
            permission_checker=checker,
            max_concurrency=5,
        )
        snapshot = await service.create(
            _access(tenant_key, tenant_id, user_id, credential_id)
        )

        assert snapshot.allowed_resource_ids == frozenset(
            {resources[0], resources[5], resources[6], resources[7]}
        )
        assert checker.max_active <= 5
        assert set(checker.calls) == set(resources)

        async with engine.connect() as connection:
            rows = (
                await connection.execute(
                    text(
                        "SELECT resource_id, allowed, decision_code, safe_error_code "
                        "FROM acl_check_entries "
                        "WHERE tenant_key = :tenant_key "
                        "AND acl_check_run_id = :run_id"
                    ),
                    {"tenant_key": tenant_key, "run_id": snapshot.snapshot_id},
                )
            ).mappings().all()
            run = (
                await connection.execute(
                    text(
                        "SELECT status, credential_id, fingerprint "
                        "FROM acl_check_runs WHERE tenant_key = :tenant_key "
                        "AND acl_check_run_id = :run_id"
                    ),
                    {"tenant_key": tenant_key, "run_id": snapshot.snapshot_id},
                )
            ).mappings().one()
        assert len(rows) == len(resources)
        assert run == {
            "status": "succeeded",
            "credential_id": credential_id,
            "fingerprint": snapshot.fingerprint,
        }
        assert next(row for row in rows if row["resource_id"] == resources[1])[
            "decision_code"
        ] == "denied"
        assert {
            row["safe_error_code"]
            for row in rows
            if row["decision_code"] == "error"
        } == {"TIMEOUT", "RATE_LIMITED", "MALFORMED_RESPONSE"}

        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE source_sync_state ss SET sync_status = 'pending' "
                    "FROM sources s WHERE s.tenant_key = ss.tenant_key "
                    "AND s.source_id = ss.source_id "
                    "AND s.tenant_key = :tenant_key AND s.resource_id = :resource_id"
                ),
                {"tenant_key": tenant_key, "resource_id": resources[0]},
            )
        calls_before_pending = len(checker.calls)
        pending_snapshot = await service.create(
            _access(tenant_key, tenant_id, user_id, credential_id)
        )
        assert resources[0] not in pending_snapshot.allowed_resource_ids
        assert len(checker.calls) == calls_before_pending + len(resources) - 1

        with pytest.raises(AccessSnapshotUnavailable) as missing:
            await service.create(_access(tenant_key, tenant_id, user_id, None))
        assert missing.value.safe_error_code == "CONFIGURATION_MISSING"
        async with engine.connect() as connection:
            failed = (
                await connection.execute(
                    text(
                        "SELECT status, safe_error_code FROM acl_check_runs "
                        "WHERE tenant_key = :tenant_key AND status = 'failed' "
                        "ORDER BY started_at DESC LIMIT 1"
                    ),
                    {"tenant_key": tenant_key},
                )
            ).mappings().one()
        assert failed == {
            "status": "failed",
            "safe_error_code": "CONFIGURATION_MISSING",
        }
    finally:
        await engine.dispose()


async def _exercise_revocation_before_old_cache_reuse() -> None:
    engine = create_async_engine(_test_database_url())
    try:
        tenant_key, tenant_id, user_id, credential_id, resources = await _insert_fixture(
            engine,
            resource_count=1,
        )
        resource_id = resources[0]
        checker = ControlledPermissionChecker({resource_id: True})
        session_factory = create_session_factory(engine)
        snapshots = DatabaseRetrievalAccessSnapshotService(
            session_factory,
            permission_checker=checker,
            max_concurrency=5,
        )
        old_access = _access(tenant_key, tenant_id, user_id, credential_id)
        old_snapshot = await snapshots.create(old_access)
        assert resource_id in old_snapshot.allowed_resource_ids

        hint = normalize_feishu_document_event(
            {
                "schema": "2.0",
                "header": {
                    "event_id": "evt-permission-revoked-once",
                    "event_type": "drive.file.permission_member_removed_v1",
                    "create_time": "1785384000000",
                    "tenant_key": tenant_key,
                },
                "event": {
                    "file_token": "doxcnSnapshot0",
                    "file_type": "docx",
                },
            }
        )
        invalidator = DatabaseACLInvalidator(session_factory)
        assert await invalidator.apply_hint(hint) is True
        assert await invalidator.apply_hint(hint) is False

        async with engine.connect() as connection:
            epoch = await connection.scalar(
                text(
                    "SELECT acl_epoch FROM principal_acl_epochs "
                    "WHERE tenant_key = :tenant_key AND principal_id = :user_id"
                ),
                {"tenant_key": tenant_key, "user_id": user_id},
            )
            outbox = (
                await connection.execute(
                    text(
                        "SELECT payload FROM outbox_events "
                        "WHERE tenant_key = :tenant_key "
                        "AND idempotency_key = 'feishu-acl:evt-permission-revoked-once'"
                    ),
                    {"tenant_key": tenant_key},
                )
            ).scalar_one()
        assert epoch == 1
        assert outbox["targets"] == [
            "citations",
            "query_cache",
            "reports",
            "session_evidence",
        ]

        calls_before_stale_request = len(checker.calls)
        with pytest.raises(AccessSnapshotUnavailable) as stale:
            await snapshots.create(old_access)
        assert stale.value.safe_error_code == "STALE_ACL_EPOCH"
        assert len(checker.calls) == calls_before_stale_request

        checker.decisions[resource_id] = False
        fresh_snapshot = await snapshots.create(
            _access(
                tenant_key,
                tenant_id,
                user_id,
                credential_id,
                acl_epoch=1,
            )
        )
        assert fresh_snapshot.snapshot_id != old_snapshot.snapshot_id
        assert fresh_snapshot.allowed_resource_ids == frozenset()
        assert resource_id not in fresh_snapshot.allowed_resource_ids
    finally:
        await engine.dispose()


async def _exercise_delete_during_permission_check() -> None:
    engine = create_async_engine(_test_database_url())
    try:
        tenant_key, tenant_id, user_id, credential_id, resources = await _insert_fixture(
            engine,
            resource_count=1,
        )
        resource_id = resources[0]
        async with engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT source_id, external_id, source_locator, source_tier "
                        "FROM sources WHERE tenant_key = :tenant_key "
                        "AND resource_id = :resource_id"
                    ),
                    {"tenant_key": tenant_key, "resource_id": resource_id},
                )
            ).mappings().one()
        source = SourceRef(
            tenant_key=tenant_key,
            external_id=row["external_id"],
            source_id=row["source_id"],
            connector_name=ConnectorKind.FEISHU_DOCX,
            source_locator=row["source_locator"],
            source_tier=SourceTier(row["source_tier"]),
            resource_id=resource_id,
            root_source_id=None,
        )
        checker = PausingPermissionChecker()
        session_factory = create_session_factory(engine)
        snapshots = DatabaseRetrievalAccessSnapshotService(
            session_factory,
            permission_checker=checker,
            max_concurrency=5,
        )
        snapshot_task = asyncio.create_task(
            snapshots.create(_access(tenant_key, tenant_id, user_id, credential_id))
        )
        await checker.started.wait()

        now = datetime.now(UTC)
        sync = DatabaseSourceSyncService(session_factory)
        await sync.apply_artifact(
            RawArtifact(
                source=source,
                state=ArtifactState.DELETED,
                revision=RevisionCursor(
                    native_revision=None,
                    modified_at=None,
                    content_sha256=None,
                ),
                media_type="application/json",
                body=None,
                captured_at=now,
                event_time=now,
                source_hash=None,
            )
        )
        checker.resume.set()

        with pytest.raises(AccessSnapshotUnavailable) as stale:
            await snapshot_task
        assert stale.value.safe_error_code == "STALE_ACL_EPOCH"
        async with engine.connect() as connection:
            epoch = await connection.scalar(
                text(
                    "SELECT acl_epoch FROM principal_acl_epochs "
                    "WHERE tenant_key = :tenant_key AND principal_id = :user_id"
                ),
                {"tenant_key": tenant_key, "user_id": user_id},
            )
        assert epoch == 1
    finally:
        await engine.dispose()


async def _exercise_distributed_permission_limiter() -> None:
    engine = create_async_engine(_test_database_url())
    try:
        session_factory = create_session_factory(engine)
        probe = PermissionSleepProbe()
        first = PostgresPermissionRateLimiter(
            session_factory,
            max_calls_per_minute=6000,
            sleep=probe,
        )
        second = PostgresPermissionRateLimiter(
            session_factory,
            max_calls_per_minute=6000,
            sleep=probe,
        )
        await asyncio.gather(
            first.acquire("tenant-shared-limiter"),
            second.acquire("tenant-shared-limiter"),
        )
        assert probe.max_active == 1
    finally:
        await engine.dispose()


def test_permission_snapshot_is_current_user_scoped_bounded_and_fail_closed() -> None:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
        asyncio.run(_exercise_fail_closed_snapshot())
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_permission_revocation_invalidates_epoch_before_same_thread_cache_reuse() -> None:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
        asyncio.run(_exercise_revocation_before_old_cache_reuse())
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_resource_delete_cannot_commit_an_authorized_snapshot_after_revocation() -> None:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
        asyncio.run(_exercise_delete_during_permission_check())
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_permission_limiter_serializes_independent_instances_per_tenant() -> None:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
        asyncio.run(_exercise_distributed_permission_limiter())
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous
