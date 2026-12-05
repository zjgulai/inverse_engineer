import asyncio
import hashlib
import json
import os
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from uuid import UUID, uuid4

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
from app.connectors.feishu.events import FeishuEventHintKind, normalize_feishu_document_event
from app.connectors.sync import DatabaseSourceSyncService, SyncDisposition
from app.db.session import create_session_factory, require_test_database_url
from tests.integration.database_utils import temporary_test_database_url

# The shared gtm_agent_test database sits at a drifted stamp, so provisioning
# must replay a disposable database instead of upgrading whatever it points at.
M1A_REPORT_MIGRATION_REVISION = "0019_m1a_report_integrity"


def _test_database_url() -> str:
    if os.environ.get("M1A_EVIDENCE_TEST_DATABASE_APPROVED") != "approved":
        raise RuntimeError("M1A_EVIDENCE_TEST_DATABASE_APPROVED=approved is required")
    database_url = os.environ.get("M1A_EVIDENCE_TEST_DATABASE_URL")
    if database_url is None:
        raise RuntimeError("M1A_EVIDENCE_TEST_DATABASE_URL is required")
    return require_test_database_url(database_url)


@contextmanager
def _provisioned_database() -> Iterator[str]:
    """Provision a disposable database replayed to the M1-A report migration."""

    base_url = _test_database_url()
    with temporary_test_database_url(base_url, "stale_source") as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        config = Config("alembic.ini")
        try:
            command.upgrade(config, M1A_REPORT_MIGRATION_REVISION)
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous
        yield database_url


def _run_scenario(scenario: Callable[[str], Awaitable[None]]) -> None:
    with _provisioned_database() as database_url:
        asyncio.run(scenario(database_url))


def _sha(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def _locator_hash(locator: dict[str, object]) -> str:
    value = json.dumps(locator, separators=(",", ":"), sort_keys=True)
    return hashlib.sha256(value.encode()).hexdigest()


async def _insert_source(
    engine: AsyncEngine,
    *,
    connector: ConnectorKind,
    external_id: str,
    resource_external_id: str,
    locator: str,
    chunk_locators: tuple[dict[str, object], ...],
) -> tuple[SourceRef, UUID, tuple[str, ...]]:
    tenant_key = f"stale-{uuid4()}"
    tenant_id = uuid4()
    source_id = uuid4()
    resource_id = uuid4()
    revision_id = uuid4()
    now = datetime.now(UTC)
    hashes = tuple(_locator_hash(item) for item in chunk_locators)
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
                "INSERT INTO resources "
                "(tenant_key, resource_id, connector_name, external_id, resource_type) "
                "VALUES (:tenant_key, :resource_id, :connector, "
                ":resource_external_id, :connector)"
            ),
            {
                "tenant_key": tenant_key,
                "resource_id": resource_id,
                "connector": connector.value,
                "resource_external_id": resource_external_id,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO sources "
                "(tenant_key, source_id, connector_name, external_id, source_locator, "
                "source_tier, resource_id, status, acl_lineage) "
                "VALUES (:tenant_key, :source_id, :connector, :external_id, :locator, "
                "'T1', :resource_id, 'active', CAST(:lineage AS jsonb))"
            ),
            {
                "tenant_key": tenant_key,
                "source_id": source_id,
                "connector": connector.value,
                "external_id": external_id,
                "locator": locator,
                "resource_id": resource_id,
                "lineage": json.dumps(
                    {
                        "approved_root_external_id": None,
                        "resource_external_id": resource_external_id,
                    }
                ),
            },
        )
        await connection.execute(
            text(
                "INSERT INTO source_revisions "
                "(tenant_key, source_revision_id, source_id, revision_fingerprint, "
                "source_hash, native_revision, modified_at, captured_at, status, "
                "media_type) VALUES (:tenant_key, :revision_id, :source_id, "
                ":fingerprint, :source_hash, '1', :now, :now, 'active', "
                "'application/json')"
            ),
            {
                "tenant_key": tenant_key,
                "revision_id": revision_id,
                "source_id": source_id,
                "fingerprint": _sha("old-native-revision"),
                "source_hash": _sha("old-source-body"),
                "now": now,
            },
        )
        for ordinal, chunk_locator in enumerate(chunk_locators):
            await connection.execute(
                text(
                    "INSERT INTO chunks "
                    "(tenant_key, chunk_id, source_revision_id, status, locator, spans, "
                    "locator_hash, content_hash, content_text, title_lexemes, "
                    "body_lexemes, untrusted_content) VALUES (:tenant_key, :chunk_id, "
                    ":revision_id, 'active', CAST(:locator AS jsonb), "
                    "CAST(:spans AS jsonb), :locator_hash, :content_hash, "
                    ":content_text, '', 'body', true)"
                ),
                {
                    "tenant_key": tenant_key,
                    "chunk_id": uuid4(),
                    "revision_id": revision_id,
                    "locator": json.dumps(chunk_locator),
                    "spans": json.dumps(
                        [
                            {
                                "span_kind": "bitable",
                                "app_token": external_id,
                                "table_id": "tblA",
                                "record_id": f"rec{ordinal}",
                                "field_id": "fldA",
                                "field_name": "Field A",
                            }
                        ]
                    ),
                    "locator_hash": hashes[ordinal],
                    "content_hash": _sha(f"chunk-{ordinal}"),
                    "content_text": f"record-{ordinal}",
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
                        "native_revision": "1",
                        "modified_at": now.isoformat(),
                        "content_sha256": _sha("old-source-body"),
                    }
                ),
                "now": now,
            },
        )
    return (
        SourceRef(
            tenant_key=tenant_key,
            external_id=external_id,
            source_id=source_id,
            connector_name=connector,
            source_locator=locator,
            source_tier=SourceTier.T1,
            resource_id=resource_id,
            root_source_id=None,
        ),
        revision_id,
        hashes,
    )


def _active(source: SourceRef, native_revision: str, source_hash: str) -> RawArtifact:
    now = datetime.now(UTC)
    return RawArtifact(
        source=source,
        state=ArtifactState.ACTIVE,
        revision=RevisionCursor(
            native_revision=native_revision,
            modified_at=now,
            content_sha256=source_hash,
        ),
        media_type="application/json",
        body=b"new body",
        captured_at=now,
        event_time=now,
        source_hash=source_hash,
    )


async def _exercise_partial_refresh_and_delete(database_url: str) -> None:
    engine = create_async_engine(database_url)
    try:
        source, old_revision_id, locator_hashes = await _insert_source(
            engine,
            connector=ConnectorKind.FEISHU_BITABLE,
            external_id="appPartial",
            resource_external_id="bitable:appPartial",
            locator="bitable://appPartial",
            chunk_locators=(
                {"record_id": "rec-unchanged"},
                {"record_id": "rec-changed"},
            ),
        )
        service = DatabaseSourceSyncService(create_session_factory(engine))
        result = await service.apply_artifact(
            _active(source, "2", _sha("partially-changed-body")),
            changed_locator_hashes=frozenset({locator_hashes[1]}),
        )
        assert result.disposition is SyncDisposition.CONTENT_CHANGED

        async with engine.connect() as connection:
            old_statuses = (
                await connection.execute(
                    text(
                        "SELECT status FROM chunks WHERE tenant_key = :tenant_key "
                        "AND source_revision_id = :revision_id"
                    ),
                    {"tenant_key": source.tenant_key, "revision_id": old_revision_id},
                )
            ).scalars().all()
            active_new_hashes = set(
                (
                    await connection.execute(
                        text(
                            "SELECT locator_hash FROM chunks "
                            "WHERE tenant_key = :tenant_key "
                            "AND source_revision_id = :revision_id "
                            "AND status = 'active'"
                        ),
                        {
                            "tenant_key": source.tenant_key,
                            "revision_id": result.source_revision_id,
                        },
                    )
                ).scalars().all()
            )
        assert old_statuses == ["stale", "stale"]
        assert active_new_hashes == {locator_hashes[0]}

        now = datetime.now(UTC)
        deleted = await service.apply_artifact(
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
        assert deleted.disposition is SyncDisposition.DELETED
        async with engine.connect() as connection:
            state = (
                await connection.execute(
                    text(
                        "SELECT s.status AS source_status, r.status AS resource_status, "
                        "ss.sync_status, ss.last_error_code "
                        "FROM sources s JOIN resources r "
                        "ON r.tenant_key = s.tenant_key AND r.resource_id = s.resource_id "
                        "JOIN source_sync_state ss ON ss.tenant_key = s.tenant_key "
                        "AND ss.source_id = s.source_id "
                        "WHERE s.tenant_key = :tenant_key AND s.source_id = :source_id"
                    ),
                    {"tenant_key": source.tenant_key, "source_id": source.source_id},
                )
            ).mappings().one()
            active_chunks = await connection.scalar(
                text(
                    "SELECT count(*) FROM chunks WHERE tenant_key = :tenant_key "
                    "AND status = 'active'"
                ),
                {"tenant_key": source.tenant_key},
            )
        assert state == {
            "source_status": "deleted",
            "resource_status": "deleted",
            "sync_status": "blocked",
            "last_error_code": "DELETED",
        }
        assert active_chunks == 0
    finally:
        await engine.dispose()


async def _exercise_hint_idempotency(database_url: str) -> None:
    engine = create_async_engine(database_url)
    try:
        source, revision_id, _ = await _insert_source(
            engine,
            connector=ConnectorKind.FEISHU_DOCX,
            external_id="doxcnHint",
            resource_external_id="docx:doxcnHint",
            locator="docx://doxcnHint",
            chunk_locators=({"block_id": "block-a"},),
        )
        hint = normalize_feishu_document_event(
            {
                "schema": "2.0",
                "header": {
                    "event_id": "evt-edit-idempotent",
                    "event_type": "drive.file.edit_v1",
                    "create_time": "1785384000000",
                    "tenant_key": source.tenant_key,
                },
                "event": {
                    "file_token": "doxcnHint",
                    "file_type": "docx",
                },
            }
        )
        assert hint.kind is FeishuEventHintKind.CONTENT_CHANGED
        assert hint.authoritative is False
        service = DatabaseSourceSyncService(create_session_factory(engine))
        assert await service.record_hint(hint) is True
        assert await service.record_hint(hint) is False

        async with engine.connect() as connection:
            sync_status = await connection.scalar(
                text(
                    "SELECT sync_status FROM source_sync_state "
                    "WHERE tenant_key = :tenant_key AND source_id = :source_id"
                ),
                {"tenant_key": source.tenant_key, "source_id": source.source_id},
            )
            revision_status = await connection.scalar(
                text(
                    "SELECT status FROM source_revisions "
                    "WHERE tenant_key = :tenant_key AND source_revision_id = :revision_id"
                ),
                {"tenant_key": source.tenant_key, "revision_id": revision_id},
            )
            outbox_count = await connection.scalar(
                text(
                    "SELECT count(*) FROM outbox_events "
                    "WHERE tenant_key = :tenant_key "
                    "AND idempotency_key = 'feishu-sync:evt-edit-idempotent'"
                ),
                {"tenant_key": source.tenant_key},
            )
        assert sync_status == "pending"
        assert revision_status == "active"
        assert outbox_count == 1
    finally:
        await engine.dispose()


def test_partial_refresh_clones_only_unchanged_chunks_and_delete_stales_all() -> None:
    _run_scenario(_exercise_partial_refresh_and_delete)


def test_duplicate_event_is_only_a_single_non_authoritative_sync_hint() -> None:
    _run_scenario(_exercise_hint_idempotency)
