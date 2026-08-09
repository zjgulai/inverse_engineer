import asyncio
import hashlib
import json
import os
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
from app.connectors.sync import (
    DatabaseSourceReconciler,
    DatabaseSourceSyncService,
    SyncDisposition,
)
from app.db.session import create_session_factory, require_test_database_url
from app.identity.contracts import AccessContext
from app.normalization.contracts import NormalizedChunk
from app.normalization.pipeline import normalize_artifact

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


def _sha(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def _locator_hash(locator: dict[str, object]) -> str:
    canonical = json.dumps(locator, separators=(",", ":"), sort_keys=True)
    return hashlib.sha256(canonical.encode()).hexdigest()


async def _insert_sync_fixture(
    engine: AsyncEngine,
    *,
    connector: ConnectorKind = ConnectorKind.FEISHU_DOCX,
    external_id: str = "doxcnRevision",
    source_locator: str = "docx://doxcnRevision",
    chunk_locators: tuple[dict[str, object], ...] = ({"block_id": "block-a"},),
) -> tuple[AccessContext, SourceRef, UUID, tuple[UUID, ...]]:
    tenant_key = f"sync-{uuid4()}"
    tenant_id = uuid4()
    user_id = uuid4()
    credential_id = uuid4()
    source_id = uuid4()
    resource_id = uuid4()
    revision_id = uuid4()
    native_revision = "1"
    source_hash = _sha("body-v1")
    resource_prefix = {
        ConnectorKind.FEISHU_DOCX: "docx",
        ConnectorKind.FEISHU_BITABLE: "bitable",
        ConnectorKind.FEISHU_SHEETS: "sheets",
        ConnectorKind.FEISHU_WIKI: "wiki",
    }[connector]
    resource_external_id = f"{resource_prefix}:{external_id}"
    chunk_ids: list[UUID] = []
    now = datetime.now(UTC)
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
                "VALUES (:tenant_key, :source_id, :connector, :external_id, "
                ":source_locator, 'T1', :resource_id, 'active', "
                "CAST(:acl_lineage AS jsonb))"
            ),
            {
                "tenant_key": tenant_key,
                "source_id": source_id,
                "connector": connector.value,
                "external_id": external_id,
                "source_locator": source_locator,
                "resource_id": resource_id,
                "acl_lineage": json.dumps(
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
                ":fingerprint, :source_hash, :native_revision, :now, :now, "
                "'active', 'application/json')"
            ),
            {
                "tenant_key": tenant_key,
                "revision_id": revision_id,
                "source_id": source_id,
                "fingerprint": _sha("revision-v1"),
                "source_hash": source_hash,
                "native_revision": native_revision,
                "now": now,
            },
        )
        for ordinal, locator in enumerate(chunk_locators):
            chunk_id = uuid4()
            chunk_ids.append(chunk_id)
            await connection.execute(
                text(
                    "INSERT INTO chunks "
                    "(tenant_key, chunk_id, source_revision_id, status, locator, spans, "
                    "locator_hash, content_hash, content_text, title_lexemes, "
                    "body_lexemes, untrusted_content, embedding, embedding_model, "
                    "embedding_dimensions) VALUES (:tenant_key, :chunk_id, "
                    ":revision_id, 'active', CAST(:locator AS jsonb), "
                    "CAST(:spans AS jsonb), :locator_hash, :content_hash, :content_text, "
                    "'title', 'body', true, CAST(:embedding AS vector), "
                    "'fixture-embedding', 2)"
                ),
                {
                    "tenant_key": tenant_key,
                    "chunk_id": chunk_id,
                    "revision_id": revision_id,
                    "locator": json.dumps(locator),
                    "spans": json.dumps(
                        [
                            {
                                "span_kind": "docx",
                                "document_id": external_id,
                                "block_id": f"block-{ordinal}",
                                "char_start": 0,
                                "char_end": 6,
                            }
                        ]
                    ),
                    "locator_hash": _locator_hash(locator),
                    "content_hash": _sha(f"chunk-{ordinal}"),
                    "content_text": f"body-{ordinal}",
                    "embedding": "[0.1,0.2]",
                },
            )
        await connection.execute(
            text(
                "INSERT INTO source_sync_state "
                "(tenant_key, source_id, current_source_revision_id, sync_status, "
                "revision_cursor, last_attempt_at, last_succeeded_at, row_version) "
                "VALUES (:tenant_key, :source_id, :revision_id, 'succeeded', "
                "CAST(:cursor AS jsonb), :now, :now, 1)"
            ),
            {
                "tenant_key": tenant_key,
                "source_id": source_id,
                "revision_id": revision_id,
                "cursor": json.dumps(
                    {
                        "native_revision": native_revision,
                        "modified_at": now.isoformat(),
                        "content_sha256": source_hash,
                    }
                ),
                "now": now,
            },
        )
    access = AccessContext(
        tenant_key=tenant_key,
        tenant_id=tenant_id,
        user_id=user_id,
        chat_principal_id=None,
        credential_id=credential_id,
        acl_epoch=0,
    )
    source = SourceRef(
        tenant_key=tenant_key,
        external_id=external_id,
        source_id=source_id,
        connector_name=connector,
        source_locator=source_locator,
        source_tier=SourceTier.T1,
        resource_id=resource_id,
        root_source_id=None,
    )
    return access, source, revision_id, tuple(chunk_ids)


def _active_artifact(
    source: SourceRef,
    *,
    native_revision: str,
    source_hash: str,
) -> RawArtifact:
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
        body=b"fixture body",
        captured_at=now,
        event_time=now,
        source_hash=source_hash,
    )


async def _exercise_revision_lineage_and_embedding_reuse() -> None:
    engine = create_async_engine(_test_database_url())
    try:
        _, source, first_revision_id, first_chunk_ids = await _insert_sync_fixture(engine)
        service = DatabaseSourceSyncService(create_session_factory(engine))

        moved_source = source.model_copy(
            update={"source_locator": "docx://folder-b/doxcnRevision"}
        )
        revision_only = await service.apply_artifact(
            _active_artifact(
                moved_source,
                native_revision="2",
                source_hash=_sha("body-v1"),
            )
        )
        assert revision_only.disposition is SyncDisposition.REVISION_ONLY
        assert revision_only.previous_source_revision_id == first_revision_id
        assert revision_only.source_revision_id != first_revision_id

        async with engine.connect() as connection:
            revisions = (
                await connection.execute(
                    text(
                        "SELECT source_revision_id, status FROM source_revisions "
                        "WHERE tenant_key = :tenant_key AND source_id = :source_id "
                        "ORDER BY captured_at, source_revision_id"
                    ),
                    {"tenant_key": source.tenant_key, "source_id": source.source_id},
                )
            ).mappings().all()
            chunks = (
                await connection.execute(
                    text(
                        "SELECT source_revision_id, status, content_hash, "
                        "embedding::text AS embedding, embedding_model "
                        "FROM chunks WHERE tenant_key = :tenant_key "
                        "ORDER BY created_at, chunk_id"
                    ),
                    {"tenant_key": source.tenant_key},
                )
            ).mappings().all()
            locator = await connection.scalar(
                text(
                    "SELECT source_locator FROM sources "
                    "WHERE tenant_key = :tenant_key AND source_id = :source_id"
                ),
                {"tenant_key": source.tenant_key, "source_id": source.source_id},
            )
        assert {row["status"] for row in revisions} == {"active", "stale"}
        assert len(chunks) == 2
        assert next(row for row in chunks if row["source_revision_id"] == first_revision_id)[
            "status"
        ] == "stale"
        cloned = next(
            row
            for row in chunks
            if row["source_revision_id"] == revision_only.source_revision_id
        )
        assert cloned["status"] == "active"
        assert cloned["content_hash"] == _sha("chunk-0")
        assert cloned["embedding"] == "[0.1,0.2]"
        assert cloned["embedding_model"] == "fixture-embedding"
        assert locator == moved_source.source_locator
        assert first_chunk_ids

        changed = await service.apply_artifact(
            _active_artifact(
                moved_source,
                native_revision="3",
                source_hash=_sha("body-v2"),
            )
        )
        assert changed.disposition is SyncDisposition.CONTENT_CHANGED
        async with engine.connect() as connection:
            active_chunks = await connection.scalar(
                text(
                    "SELECT count(*) FROM chunks c "
                    "JOIN source_revisions r "
                    "ON r.tenant_key = c.tenant_key "
                    "AND r.source_revision_id = c.source_revision_id "
                    "WHERE c.tenant_key = :tenant_key "
                    "AND c.status = 'active' AND r.status = 'active'"
                ),
                {"tenant_key": source.tenant_key},
            )
            current_revision = await connection.scalar(
                text(
                    "SELECT current_source_revision_id FROM source_sync_state "
                    "WHERE tenant_key = :tenant_key AND source_id = :source_id"
                ),
                {"tenant_key": source.tenant_key, "source_id": source.source_id},
            )
            outbox_targets = (
                await connection.execute(
                    text(
                        "SELECT payload->'targets' FROM outbox_events "
                        "WHERE tenant_key = :tenant_key "
                        "AND event_type = 'knowledge.source_invalidated'"
                    ),
                    {"tenant_key": source.tenant_key},
                )
            ).scalars().all()
        assert active_chunks == 0
        assert current_revision == changed.source_revision_id
        assert outbox_targets
        assert all(
            targets == ["citations", "query_cache", "reports", "session_evidence"]
            for targets in outbox_targets
        )
    finally:
        await engine.dispose()


class FakeConnector:
    def __init__(self, artifact: RawArtifact) -> None:
        self.artifact = artifact
        self.refresh_calls = 0

    async def refresh(self, source: SourceRef, access: AccessContext) -> RawArtifact:
        assert source.source_id == self.artifact.source.source_id
        assert access.tenant_key == source.tenant_key
        self.refresh_calls += 1
        return self.artifact


class FakeRegistry:
    def __init__(self, connector: FakeConnector) -> None:
        self.connector = connector

    def get(self, kind: ConnectorKind) -> FakeConnector:
        assert kind is ConnectorKind.FEISHU_DOCX
        return self.connector


class FailingNormalizer:
    def __call__(
        self,
        artifact: RawArtifact,
        source_revision_id: UUID,
    ) -> tuple[NormalizedChunk, ...]:
        del artifact, source_revision_id
        raise ValueError("NORMALIZATION_FAILED")


async def _exercise_normalization_failure_rolls_back_revision() -> None:
    engine = create_async_engine(_test_database_url())
    try:
        _, source, old_revision_id, _ = await _insert_sync_fixture(engine)
        service = DatabaseSourceSyncService(
            create_session_factory(engine),
            normalizer=FailingNormalizer(),
        )

        with pytest.raises(ValueError, match="NORMALIZATION_FAILED"):
            await service.apply_artifact(
                _active_artifact(
                    source,
                    native_revision="2",
                    source_hash=_sha("body-v2"),
                )
            )

        async with engine.connect() as connection:
            revisions = (
                await connection.execute(
                    text(
                        "SELECT source_revision_id, status FROM source_revisions "
                        "WHERE tenant_key = :tenant_key AND source_id = :source_id"
                    ),
                    {"tenant_key": source.tenant_key, "source_id": source.source_id},
                )
            ).mappings().all()
            state = (
                await connection.execute(
                    text(
                        "SELECT current_source_revision_id, sync_status "
                        "FROM source_sync_state WHERE tenant_key = :tenant_key "
                        "AND source_id = :source_id"
                    ),
                    {"tenant_key": source.tenant_key, "source_id": source.source_id},
                )
            ).mappings().one()
        assert revisions == [
            {"source_revision_id": old_revision_id, "status": "active"}
        ]
        assert state == {
            "current_source_revision_id": old_revision_id,
            "sync_status": "succeeded",
        }
    finally:
        await engine.dispose()


async def _exercise_normalized_chunks_commit_with_sync_success() -> None:
    engine = create_async_engine(_test_database_url())
    try:
        _, source, _old_revision_id, _ = await _insert_sync_fixture(engine)
        body = json.dumps(
            {
                "blocks": [
                    {
                        "block_id": source.external_id,
                        "block_type": 1,
                        "children": ["block-new"],
                        "page": {"elements": []},
                    },
                    {
                        "block_id": "block-new",
                        "block_type": 2,
                        "parent_id": source.external_id,
                        "text": {
                            "elements": [
                                {"text_run": {"content": "Normalized evidence."}}
                            ]
                        },
                    },
                ],
                "document_id": source.external_id,
                "title": "Normalized Document",
            },
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode()
        source_hash = hashlib.sha256(body).hexdigest()
        now = datetime.now(UTC)
        artifact = RawArtifact(
            source=source,
            state=ArtifactState.ACTIVE,
            revision=RevisionCursor(
                native_revision="2",
                modified_at=now,
                content_sha256=source_hash,
            ),
            media_type="application/vnd.feishu.docx+json",
            body=body,
            captured_at=now,
            event_time=now,
            source_hash=source_hash,
        )
        service = DatabaseSourceSyncService(
            create_session_factory(engine),
            normalizer=normalize_artifact,
        )

        result = await service.apply_artifact(artifact)
        assert result.source_revision_id is not None
        expected = normalize_artifact(artifact, result.source_revision_id)

        async with engine.connect() as connection:
            rows = (
                await connection.execute(
                    text(
                        "SELECT chunk_id, content_text, locator_hash, status "
                        "FROM chunks WHERE tenant_key = :tenant_key "
                        "AND source_revision_id = :revision_id"
                    ),
                    {
                        "tenant_key": source.tenant_key,
                        "revision_id": result.source_revision_id,
                    },
                )
            ).mappings().all()
            sync_status = await connection.scalar(
                text(
                    "SELECT sync_status FROM source_sync_state "
                    "WHERE tenant_key = :tenant_key AND source_id = :source_id"
                ),
                {"tenant_key": source.tenant_key, "source_id": source.source_id},
            )
        assert rows == [
            {
                "chunk_id": expected[0].chunk_id,
                "content_text": expected[0].text,
                "locator_hash": expected[0].locator_hash,
                "status": "active",
            }
        ]
        assert sync_status == "succeeded"
    finally:
        await engine.dispose()


async def _exercise_periodic_reconcile_without_event() -> None:
    engine = create_async_engine(_test_database_url())
    try:
        access, source, old_revision_id, _ = await _insert_sync_fixture(engine)
        artifact = _active_artifact(
            source,
            native_revision="2",
            source_hash=_sha("body-changed-without-event"),
        )
        connector = FakeConnector(artifact)
        sync_service = DatabaseSourceSyncService(create_session_factory(engine))
        reconciler = DatabaseSourceReconciler(
            create_session_factory(engine),
            registry=FakeRegistry(connector),
            sync_service=sync_service,
            max_concurrency=4,
        )

        summary = await reconciler.reconcile(access)
        assert summary.scanned == 1
        assert summary.changed == 1
        assert summary.failed == 0
        assert connector.refresh_calls == 1
        async with engine.connect() as connection:
            old_status = await connection.scalar(
                text(
                    "SELECT status FROM source_revisions "
                    "WHERE tenant_key = :tenant_key "
                    "AND source_revision_id = :revision_id"
                ),
                {"tenant_key": source.tenant_key, "revision_id": old_revision_id},
            )
        assert old_status == "stale"
    finally:
        await engine.dispose()


def test_revision_change_stales_old_lineage_and_revision_only_reuses_embedding() -> None:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
        asyncio.run(_exercise_revision_lineage_and_embedding_reuse())
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_periodic_reconcile_detects_change_when_event_is_lost() -> None:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
        asyncio.run(_exercise_periodic_reconcile_without_event())
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_normalization_failure_rolls_back_revision_and_sync_success() -> None:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
        asyncio.run(_exercise_normalization_failure_rolls_back_revision())
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_normalized_chunks_commit_atomically_before_sync_success() -> None:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
        asyncio.run(_exercise_normalized_chunks_commit_with_sync_success())
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous
