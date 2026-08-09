from __future__ import annotations

import asyncio
import hashlib
import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Protocol
from uuid import UUID, uuid4

from sqlalchemy import and_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.connectors.contracts import (
    ArtifactState,
    ConnectorKind,
    RawArtifact,
    SourceRef,
    SourceTier,
)
from app.connectors.errors import ConnectorError
from app.connectors.feishu.events import FeishuEventHint, FeishuEventHintKind
from app.core.types import ContractModel, SHA256Hex
from app.db.models.evidence import Chunk, Source, SourceRevision, SourceSyncState
from app.db.models.identity import Resource
from app.db.models.runtime import OutboxEvent
from app.identity.acl_invalidation import invalidate_tenant_acl_epochs
from app.identity.contracts import AccessContext
from app.normalization.contracts import ChunkStatus, NormalizedChunk
from app.normalization.ids import content_hash, locator_for_spans, locator_hash

type ArtifactNormalizer = Callable[[RawArtifact, UUID], tuple[NormalizedChunk, ...]]

_INVALIDATION_TARGETS = [
    "citations",
    "query_cache",
    "reports",
    "session_evidence",
]


class SyncDisposition(StrEnum):
    NOT_MODIFIED = "not_modified"
    REVISION_ONLY = "revision_only"
    CONTENT_CHANGED = "content_changed"
    DELETED = "deleted"
    FORBIDDEN = "forbidden"


class SourceSyncResult(ContractModel):
    source_id: UUID
    source_revision_id: UUID | None
    previous_source_revision_id: UUID | None
    disposition: SyncDisposition


class ReconcileSummary(ContractModel):
    scanned: int
    changed: int
    unchanged: int
    failed: int


class RefreshConnector(Protocol):
    async def refresh(self, source: SourceRef, access: AccessContext) -> RawArtifact: ...


class SyncConnectorRegistry(Protocol):
    def get(self, kind: ConnectorKind) -> RefreshConnector: ...


def _revision_fingerprint(artifact: RawArtifact) -> str:
    payload = {
        "modified_at": (
            artifact.revision.modified_at.isoformat(timespec="microseconds")
            if artifact.revision.modified_at is not None
            else None
        ),
        "native_revision": artifact.revision.native_revision,
        "source_hash": artifact.source_hash,
        "status": "active",
    }
    canonical = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    return hashlib.sha256(canonical.encode()).hexdigest()


def _cursor(artifact: RawArtifact) -> dict[str, str | None]:
    return {
        "native_revision": artifact.revision.native_revision,
        "modified_at": (
            artifact.revision.modified_at.isoformat()
            if artifact.revision.modified_at is not None
            else None
        ),
        "content_sha256": artifact.revision.content_sha256,
    }


class DatabaseSourceSyncService:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        normalizer: ArtifactNormalizer | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._normalizer = normalizer

    async def apply_artifact(
        self,
        artifact: RawArtifact,
        *,
        changed_locator_hashes: frozenset[SHA256Hex] | None = None,
    ) -> SourceSyncResult:
        if artifact.state is ArtifactState.ACTIVE:
            return await self._apply_active(artifact, changed_locator_hashes)
        if artifact.state is ArtifactState.NOT_MODIFIED:
            return await self._apply_not_modified(artifact)
        if artifact.state in {ArtifactState.DELETED, ArtifactState.FORBIDDEN}:
            return await self._apply_unavailable(artifact)
        raise ValueError("unsupported artifact state")

    async def record_hint(self, hint: FeishuEventHint) -> bool:
        if hint.kind is FeishuEventHintKind.ACL_CHANGED:
            raise ValueError("ACL hints must use DatabaseACLInvalidator")
        now = datetime.now(UTC)
        async with self._session_factory() as session, session.begin():
            resource = (
                await session.execute(
                    select(Resource).where(
                        Resource.tenant_key == hint.tenant_key,
                        Resource.connector_name == hint.connector_name.value,
                        Resource.external_id == hint.resource_external_id,
                    )
                )
            ).scalar_one_or_none()
            if resource is None:
                return False
            source_ids = tuple(
                (
                    await session.scalars(
                        select(Source.source_id)
                        .where(
                            Source.tenant_key == hint.tenant_key,
                            Source.resource_id == resource.resource_id,
                        )
                        .order_by(Source.source_id)
                    )
                ).all()
            )
            if not source_ids:
                return False
            inserted = await session.scalar(
                pg_insert(OutboxEvent)
                .values(
                    tenant_key=hint.tenant_key,
                    outbox_event_id=uuid4(),
                    correlation_id=uuid4(),
                    aggregate_type="resource",
                    aggregate_id=str(resource.resource_id),
                    event_type="knowledge.sync_requested",
                    idempotency_key=f"feishu-sync:{hint.event_id}",
                    payload={
                        "authoritative": False,
                        "changed_field_ids": list(hint.changed_field_ids),
                        "changed_record_ids": list(hint.changed_record_ids),
                        "event_id": hint.event_id,
                        "hint_kind": hint.kind.value,
                        "source_ids": [str(source_id) for source_id in source_ids],
                    },
                    created_at=now,
                    available_at=now,
                )
                .on_conflict_do_nothing(
                    index_elements=[OutboxEvent.tenant_key, OutboxEvent.idempotency_key]
                )
                .returning(OutboxEvent.outbox_event_id)
            )
            if inserted is None:
                return False
            for source_id in source_ids:
                state = (
                    await session.execute(
                        select(SourceSyncState)
                        .where(
                            SourceSyncState.tenant_key == hint.tenant_key,
                            SourceSyncState.source_id == source_id,
                        )
                        .with_for_update()
                    )
                ).scalar_one_or_none()
                if state is None:
                    session.add(
                        SourceSyncState(
                            tenant_key=hint.tenant_key,
                            source_id=source_id,
                            sync_status="pending",
                            revision_cursor={},
                            row_version=1,
                            updated_at=now,
                        )
                    )
                else:
                    state.sync_status = "pending"
                    state.next_retry_at = None
                    state.last_error_code = None
                    state.row_version += 1
                    state.updated_at = now
            return True

    async def record_failure(
        self,
        source: SourceRef,
        *,
        safe_error_code: str,
        retryable: bool,
    ) -> None:
        now = datetime.now(UTC)
        async with self._session_factory() as session, session.begin():
            state = (
                await session.execute(
                    select(SourceSyncState)
                    .where(
                        SourceSyncState.tenant_key == source.tenant_key,
                        SourceSyncState.source_id == source.source_id,
                    )
                    .with_for_update()
                )
            ).scalar_one_or_none()
            values = {
                "sync_status": "retryable_failed" if retryable else "blocked",
                "last_attempt_at": now,
                "last_succeeded_at": None,
                "last_error_code": safe_error_code,
                "next_retry_at": now + timedelta(minutes=1) if retryable else None,
                "updated_at": now,
            }
            if state is None:
                session.add(
                    SourceSyncState(
                        tenant_key=source.tenant_key,
                        source_id=source.source_id,
                        revision_cursor={},
                        row_version=1,
                        **values,
                    )
                )
            else:
                for name, value in values.items():
                    setattr(state, name, value)
                state.row_version += 1

    async def _apply_active(
        self,
        artifact: RawArtifact,
        changed_locator_hashes: frozenset[SHA256Hex] | None,
    ) -> SourceSyncResult:
        if artifact.source_hash is None:
            raise ValueError("active artifact requires source_hash")
        now = datetime.now(UTC)
        async with self._session_factory() as session, session.begin():
            source, resource = await self._locked_binding(session, artifact.source)
            if resource.status != "active":
                raise ValueError("cannot synchronize an inactive resource")
            locator_changed = source.source_locator != artifact.source.source_locator
            source.source_locator = artifact.source.source_locator
            source.source_tier = artifact.source.source_tier.value
            source.status = "active"
            state = await self._locked_sync_state(session, artifact.source)
            previous_revision_id = (
                state.current_source_revision_id if state is not None else None
            )
            previous_revision = None
            if previous_revision_id is not None:
                previous_revision = (
                    await session.execute(
                        select(SourceRevision)
                        .where(
                            SourceRevision.tenant_key == artifact.source.tenant_key,
                            SourceRevision.source_revision_id == previous_revision_id,
                        )
                        .with_for_update()
                    )
                ).scalar_one()

            fingerprint = _revision_fingerprint(artifact)
            await session.execute(
                pg_insert(SourceRevision)
                .values(
                    tenant_key=artifact.source.tenant_key,
                    source_revision_id=uuid4(),
                    source_id=artifact.source.source_id,
                    revision_fingerprint=fingerprint,
                    source_hash=artifact.source_hash,
                    native_revision=artifact.revision.native_revision,
                    modified_at=artifact.revision.modified_at,
                    event_time=artifact.event_time,
                    captured_at=artifact.captured_at,
                    status="active",
                    media_type=artifact.media_type,
                    artifact_key=None,
                )
                .on_conflict_do_nothing(
                    index_elements=[
                        SourceRevision.tenant_key,
                        SourceRevision.source_id,
                        SourceRevision.revision_fingerprint,
                    ]
                )
            )
            revision = (
                await session.execute(
                    select(SourceRevision).where(
                        SourceRevision.tenant_key == artifact.source.tenant_key,
                        SourceRevision.source_id == artifact.source.source_id,
                        SourceRevision.revision_fingerprint == fingerprint,
                    )
                )
            ).scalar_one()
            expected_metadata = (
                artifact.source_hash,
                artifact.revision.native_revision,
                artifact.revision.modified_at,
                artifact.event_time,
                artifact.media_type,
            )
            actual_metadata = (
                revision.source_hash,
                revision.native_revision,
                revision.modified_at,
                revision.event_time,
                revision.media_type,
            )
            if actual_metadata != expected_metadata or revision.status != "active":
                raise ValueError("source revision conflicts with immutable lineage")

            normalized_chunks = (
                self._normalizer(artifact, revision.source_revision_id)
                if self._normalizer is not None
                else None
            )

            if previous_revision_id == revision.source_revision_id:
                disposition = SyncDisposition.NOT_MODIFIED
            elif (
                previous_revision is not None
                and previous_revision.source_hash == artifact.source_hash
            ):
                disposition = SyncDisposition.REVISION_ONLY
            else:
                disposition = SyncDisposition.CONTENT_CHANGED

            reusable: tuple[Chunk, ...] = ()
            if (
                previous_revision is not None
                and previous_revision_id != revision.source_revision_id
            ):
                old_chunks = tuple(
                    (
                        await session.scalars(
                            select(Chunk).where(
                                Chunk.tenant_key == artifact.source.tenant_key,
                                Chunk.source_revision_id == previous_revision_id,
                                Chunk.status == "active",
                            )
                        )
                    ).all()
                )
                if previous_revision.source_hash == artifact.source_hash:
                    reusable = old_chunks
                elif changed_locator_hashes is not None:
                    reusable = tuple(
                        chunk
                        for chunk in old_chunks
                        if chunk.locator_hash not in changed_locator_hashes
                    )
                else:
                    reusable = ()
                previous_revision.status = "stale"
                if old_chunks:
                    await session.execute(
                        update(Chunk)
                        .where(
                            Chunk.tenant_key == artifact.source.tenant_key,
                            Chunk.source_revision_id == previous_revision_id,
                            Chunk.status == "active",
                        )
                        .values(status="stale")
                    )
                if normalized_chunks is None:
                    for chunk in reusable:
                        await session.execute(
                            pg_insert(Chunk)
                            .values(
                                tenant_key=chunk.tenant_key,
                                chunk_id=uuid4(),
                                source_revision_id=revision.source_revision_id,
                                status="active",
                                locator=chunk.locator,
                                heading=chunk.heading,
                                spans=chunk.spans,
                                locator_hash=chunk.locator_hash,
                                content_hash=chunk.content_hash,
                                content_text=chunk.content_text,
                                title_lexemes=chunk.title_lexemes,
                                body_lexemes=chunk.body_lexemes,
                                untrusted_content=True,
                                embedding=chunk.embedding,
                                embedding_model=chunk.embedding_model,
                                embedding_dimensions=chunk.embedding_dimensions,
                                created_at=now,
                            )
                            .on_conflict_do_nothing(
                                index_elements=[
                                    Chunk.tenant_key,
                                    Chunk.source_revision_id,
                                    Chunk.content_hash,
                                    Chunk.locator_hash,
                                ]
                            )
                        )

            if normalized_chunks is not None:
                reusable_by_key = (
                    {
                        (chunk.content_hash, chunk.locator_hash): chunk
                        for chunk in reusable
                    }
                    if previous_revision_id != revision.source_revision_id
                    else {}
                )
                await self._persist_normalized_chunks(
                    session,
                    artifact=artifact,
                    source_revision_id=revision.source_revision_id,
                    chunks=normalized_chunks,
                    reusable_by_key=reusable_by_key,
                )

            if state is None:
                state = SourceSyncState(
                    tenant_key=artifact.source.tenant_key,
                    source_id=artifact.source.source_id,
                    current_source_revision_id=revision.source_revision_id,
                    sync_status="succeeded",
                    revision_cursor=_cursor(artifact),
                    last_attempt_at=now,
                    last_succeeded_at=now,
                    row_version=1,
                    updated_at=now,
                )
                session.add(state)
            else:
                state.current_source_revision_id = revision.source_revision_id
                state.sync_status = "succeeded"
                state.revision_cursor = _cursor(artifact)
                state.last_attempt_at = now
                state.last_succeeded_at = now
                state.next_retry_at = None
                state.last_error_code = None
                state.row_version += 1
                state.updated_at = now

            if previous_revision_id != revision.source_revision_id or locator_changed:
                await self._enqueue_invalidation(
                    session,
                    artifact.source,
                    idempotency_suffix=(
                        str(revision.source_revision_id)
                        if previous_revision_id != revision.source_revision_id
                        else "locator-"
                        + hashlib.sha256(
                            artifact.source.source_locator.encode()
                        ).hexdigest()
                    ),
                    reason=disposition.value if not locator_changed else "locator_changed",
                    now=now,
                )

            return SourceSyncResult(
                source_id=artifact.source.source_id,
                source_revision_id=revision.source_revision_id,
                previous_source_revision_id=previous_revision_id,
                disposition=disposition,
            )

    @staticmethod
    async def _persist_normalized_chunks(
        session: AsyncSession,
        *,
        artifact: RawArtifact,
        source_revision_id: UUID,
        chunks: tuple[NormalizedChunk, ...],
        reusable_by_key: dict[tuple[str, str], Chunk],
    ) -> None:
        identities: set[UUID] = set()
        unique_keys: set[tuple[str, str]] = set()
        for chunk in chunks:
            if chunk.chunk_id in identities:
                raise ValueError("normalizer produced duplicate chunk identity")
            identities.add(chunk.chunk_id)
            if (
                chunk.tenant_key != artifact.source.tenant_key
                or chunk.source_id != artifact.source.source_id
                or chunk.resource_id != artifact.source.resource_id
                or chunk.source_revision_id != source_revision_id
                or chunk.source_locator != artifact.source.source_locator
                or chunk.status is not ChunkStatus.ACTIVE
                or chunk.untrusted_content is not True
            ):
                raise ValueError("normalized chunk binding does not match source revision")
            locator = locator_for_spans(chunk.source_locator, chunk.spans)
            expected_locator_hash = locator_hash(locator)
            expected_content_hash = content_hash(chunk.text)
            if (
                chunk.locator_hash != expected_locator_hash
                or chunk.content_hash != expected_content_hash
            ):
                raise ValueError("normalized chunk hash does not match content")
            unique_key = (chunk.content_hash, chunk.locator_hash)
            if unique_key in unique_keys:
                raise ValueError("normalizer produced duplicate chunk content locator")
            unique_keys.add(unique_key)
            reusable = reusable_by_key.get(unique_key)
            await session.execute(
                pg_insert(Chunk)
                .values(
                    tenant_key=chunk.tenant_key,
                    chunk_id=chunk.chunk_id,
                    source_revision_id=source_revision_id,
                    status=chunk.status.value,
                    locator=locator,
                    heading=chunk.heading,
                    spans=[span.model_dump(mode="json") for span in chunk.spans],
                    locator_hash=chunk.locator_hash,
                    content_hash=chunk.content_hash,
                    content_text=chunk.text,
                    title_lexemes=" ".join(chunk.title_lexemes),
                    body_lexemes=" ".join(chunk.body_lexemes),
                    untrusted_content=True,
                    embedding=reusable.embedding if reusable is not None else None,
                    embedding_model=(
                        reusable.embedding_model if reusable is not None else None
                    ),
                    embedding_dimensions=(
                        reusable.embedding_dimensions if reusable is not None else None
                    ),
                    created_at=chunk.created_at,
                )
                .on_conflict_do_nothing(
                    index_elements=[
                        Chunk.tenant_key,
                        Chunk.source_revision_id,
                        Chunk.content_hash,
                        Chunk.locator_hash,
                    ]
                )
            )
            stored = (
                await session.execute(
                    select(Chunk).where(
                        Chunk.tenant_key == chunk.tenant_key,
                        Chunk.source_revision_id == source_revision_id,
                        Chunk.content_hash == chunk.content_hash,
                        Chunk.locator_hash == chunk.locator_hash,
                    )
                )
            ).scalar_one()
            if (
                stored.chunk_id != chunk.chunk_id
                or stored.content_text != chunk.text
                or stored.spans
                != [span.model_dump(mode="json") for span in chunk.spans]
            ):
                raise ValueError("normalized chunk conflicts with persisted evidence")

    async def _apply_not_modified(self, artifact: RawArtifact) -> SourceSyncResult:
        now = datetime.now(UTC)
        async with self._session_factory() as session, session.begin():
            source, resource = await self._locked_binding(session, artifact.source)
            if resource.status != "active":
                raise ValueError("cannot synchronize an inactive resource")
            locator_changed = source.source_locator != artifact.source.source_locator
            source.source_locator = artifact.source.source_locator
            source.status = "active"
            state = await self._locked_sync_state(session, artifact.source)
            if state is None or state.current_source_revision_id is None:
                raise ValueError("not_modified requires a current source revision")
            state.sync_status = "succeeded"
            state.revision_cursor = _cursor(artifact)
            state.last_attempt_at = now
            state.last_succeeded_at = now
            state.next_retry_at = None
            state.last_error_code = None
            state.row_version += 1
            state.updated_at = now
            if locator_changed:
                await self._enqueue_invalidation(
                    session,
                    artifact.source,
                    idempotency_suffix="locator-"
                    + hashlib.sha256(artifact.source.source_locator.encode()).hexdigest(),
                    reason="locator_changed",
                    now=now,
                )
            return SourceSyncResult(
                source_id=artifact.source.source_id,
                source_revision_id=state.current_source_revision_id,
                previous_source_revision_id=state.current_source_revision_id,
                disposition=SyncDisposition.NOT_MODIFIED,
            )

    async def _apply_unavailable(self, artifact: RawArtifact) -> SourceSyncResult:
        now = datetime.now(UTC)
        disposition = (
            SyncDisposition.DELETED
            if artifact.state is ArtifactState.DELETED
            else SyncDisposition.FORBIDDEN
        )
        async with self._session_factory() as session, session.begin():
            source, resource = await self._locked_binding(session, artifact.source)
            state = await self._locked_sync_state(session, artifact.source)
            current_revision_id = (
                state.current_source_revision_id if state is not None else None
            )
            source.status = "deleted" if disposition is SyncDisposition.DELETED else "forbidden"
            resource.status = "deleted" if disposition is SyncDisposition.DELETED else "revoked"
            resource.row_version += 1
            active_revision_ids = tuple(
                (
                    await session.scalars(
                        select(SourceRevision.source_revision_id).where(
                            SourceRevision.tenant_key == artifact.source.tenant_key,
                            SourceRevision.source_id == artifact.source.source_id,
                            SourceRevision.status == "active",
                        )
                    )
                ).all()
            )
            if active_revision_ids:
                await session.execute(
                    update(SourceRevision)
                    .where(
                        SourceRevision.tenant_key == artifact.source.tenant_key,
                        SourceRevision.source_revision_id.in_(active_revision_ids),
                    )
                    .values(status="stale")
                )
                await session.execute(
                    update(Chunk)
                    .where(
                        Chunk.tenant_key == artifact.source.tenant_key,
                        Chunk.source_revision_id.in_(active_revision_ids),
                        Chunk.status == "active",
                    )
                    .values(status="stale")
                )
            if state is None:
                state = SourceSyncState(
                    tenant_key=artifact.source.tenant_key,
                    source_id=artifact.source.source_id,
                    current_source_revision_id=current_revision_id,
                    sync_status="blocked",
                    revision_cursor={},
                    last_attempt_at=now,
                    last_error_code=disposition.value.upper(),
                    row_version=1,
                    updated_at=now,
                )
                session.add(state)
            else:
                state.sync_status = "blocked"
                state.last_attempt_at = now
                state.last_succeeded_at = None
                state.next_retry_at = None
                state.last_error_code = disposition.value.upper()
                state.row_version += 1
                state.updated_at = now
            await self._enqueue_invalidation(
                session,
                artifact.source,
                idempotency_suffix=f"{disposition.value}-{artifact.captured_at.isoformat()}",
                reason=disposition.value,
                now=now,
            )
            await invalidate_tenant_acl_epochs(
                session,
                tenant_key=artifact.source.tenant_key,
                now=now,
            )
            return SourceSyncResult(
                source_id=artifact.source.source_id,
                source_revision_id=current_revision_id,
                previous_source_revision_id=current_revision_id,
                disposition=disposition,
            )

    @staticmethod
    async def _locked_binding(
        session: AsyncSession,
        presented: SourceRef,
    ) -> tuple[Source, Resource]:
        result = (
            await session.execute(
                select(Source, Resource)
                .join(
                    Resource,
                    and_(
                        Resource.tenant_key == Source.tenant_key,
                        Resource.resource_id == Source.resource_id,
                    ),
                )
                .where(
                    Source.tenant_key == presented.tenant_key,
                    Source.source_id == presented.source_id,
                )
                .with_for_update()
            )
        ).one_or_none()
        if result is None:
            raise ValueError("source binding does not exist")
        source, resource = result
        actual = (
            source.external_id,
            source.connector_name,
            source.resource_id,
            source.root_source_id,
        )
        expected = (
            presented.external_id,
            presented.connector_name.value,
            presented.resource_id,
            presented.root_source_id,
        )
        if actual != expected:
            raise ValueError("source identity binding mismatch")
        return source, resource

    @staticmethod
    async def _locked_sync_state(
        session: AsyncSession,
        source: SourceRef,
    ) -> SourceSyncState | None:
        return (
            await session.execute(
                select(SourceSyncState)
                .where(
                    SourceSyncState.tenant_key == source.tenant_key,
                    SourceSyncState.source_id == source.source_id,
                )
                .with_for_update()
            )
        ).scalar_one_or_none()

    @staticmethod
    async def _enqueue_invalidation(
        session: AsyncSession,
        source: SourceRef,
        *,
        idempotency_suffix: str,
        reason: str,
        now: datetime,
    ) -> None:
        await session.execute(
            pg_insert(OutboxEvent)
            .values(
                tenant_key=source.tenant_key,
                outbox_event_id=uuid4(),
                correlation_id=uuid4(),
                aggregate_type="source",
                aggregate_id=str(source.source_id),
                event_type="knowledge.source_invalidated",
                idempotency_key=(
                    f"source-invalidation:{source.source_id}:{idempotency_suffix}"
                ),
                payload={
                    "reason": reason,
                    "source_id": str(source.source_id),
                    "targets": _INVALIDATION_TARGETS,
                },
                created_at=now,
                available_at=now,
            )
            .on_conflict_do_nothing(
                index_elements=[OutboxEvent.tenant_key, OutboxEvent.idempotency_key]
            )
        )


class DatabaseSourceReconciler:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        registry: SyncConnectorRegistry,
        sync_service: DatabaseSourceSyncService,
        max_concurrency: int = 4,
    ) -> None:
        if not 1 <= max_concurrency <= 5:
            raise ValueError("reconcile concurrency must be between 1 and 5")
        self._session_factory = session_factory
        self._registry = registry
        self._sync_service = sync_service
        self._max_concurrency = max_concurrency

    async def reconcile(self, access: AccessContext, *, limit: int = 100) -> ReconcileSummary:
        if limit < 1:
            raise ValueError("limit must be positive")
        sources = await self._sources(access.tenant_key, limit)
        semaphore = asyncio.Semaphore(self._max_concurrency)

        async def refresh(source: SourceRef) -> bool | None:
            try:
                async with semaphore:
                    artifact = await self._registry.get(source.connector_name).refresh(
                        source,
                        access,
                    )
                result = await self._sync_service.apply_artifact(artifact)
            except ConnectorError as exc:
                await self._sync_service.record_failure(
                    source,
                    safe_error_code=exc.failure.code.value,
                    retryable=exc.failure.retryable,
                )
                return None
            except Exception:
                await self._sync_service.record_failure(
                    source,
                    safe_error_code="SYNC_FAILED",
                    retryable=True,
                )
                return None
            return result.disposition is not SyncDisposition.NOT_MODIFIED

        results = await asyncio.gather(*(refresh(source) for source in sources))
        return ReconcileSummary(
            scanned=len(sources),
            changed=sum(result is True for result in results),
            unchanged=sum(result is False for result in results),
            failed=sum(result is None for result in results),
        )

    async def _sources(self, tenant_key: str, limit: int) -> tuple[SourceRef, ...]:
        supported = {
            ConnectorKind.FEISHU_WIKI.value,
            ConnectorKind.FEISHU_DOCX.value,
            ConnectorKind.FEISHU_BITABLE.value,
            ConnectorKind.FEISHU_SHEETS.value,
        }
        async with self._session_factory() as session:
            rows = (
                await session.execute(
                    select(Source, Resource)
                    .join(
                        Resource,
                        and_(
                            Resource.tenant_key == Source.tenant_key,
                            Resource.resource_id == Source.resource_id,
                        ),
                    )
                    .where(
                        Source.tenant_key == tenant_key,
                        Source.status == "active",
                        Resource.status == "active",
                        Source.connector_name.in_(supported),
                    )
                    .order_by(Source.source_id)
                    .limit(limit)
                )
            ).all()
        return tuple(
            SourceRef(
                tenant_key=source.tenant_key,
                external_id=source.external_id,
                source_id=source.source_id,
                connector_name=ConnectorKind(source.connector_name),
                source_locator=source.source_locator,
                source_tier=SourceTier(source.source_tier),
                resource_id=source.resource_id,
                root_source_id=source.root_source_id,
            )
            for source, _resource in rows
        )
