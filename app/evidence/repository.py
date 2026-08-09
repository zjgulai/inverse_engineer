import hashlib
import json
from typing import Any, Literal, Self
from uuid import UUID, uuid4

from pydantic import Field, model_validator
from sqlalchemy import case, select
from sqlalchemy import func as sa_func
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.connectors.contracts import DiscoveredSource, SourceRef, SourceTier
from app.connectors.errors import ConnectorFailureCode, connector_failure_error
from app.connectors.feishu.allowlist import (
    FeishuApprovedRoots,
    require_discovered_source,
)
from app.core.errors import ResourceNotFound
from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr, SHA256Hex
from app.db.models.evidence import (
    Chunk,
    Claim,
    ClaimEvidence,
    ModelRun,
    Source,
    SourceRevision,
)
from app.db.models.identity import Resource, Tenant
from app.db.models.runtime import ResearchTask
from app.evidence.contracts import (
    ClaimType,
    ConfidenceLevel,
    EvidenceRelation,
    ValidationState,
)
from app.identity.contracts import AccessContext
from app.normalization.contracts import ChunkStatus, SourceSpan

SourceStatus = Literal["active", "deleted", "forbidden"]
SourceRevisionStatus = Literal["active", "stale", "deleted", "forbidden"]


class SourceRevisionWrite(ContractModel):
    connector_name: NonEmptyStr
    external_id: NonEmptyStr
    source_locator: NonEmptyStr
    source_tier: SourceTier
    resource_id: UUID | None
    root_source_id: UUID | None
    source_status: SourceStatus
    acl_lineage: dict[str, Any]
    source_hash: SHA256Hex
    native_revision: NonEmptyStr | None
    modified_at: AwareUTCDateTime | None
    event_time: AwareUTCDateTime | None
    captured_at: AwareUTCDateTime
    revision_status: SourceRevisionStatus
    media_type: NonEmptyStr
    artifact_key: NonEmptyStr | None


class SourceRevisionRecord(ContractModel):
    tenant_key: NonEmptyStr
    source_id: UUID
    source_revision_id: UUID
    root_source_id: UUID | None
    revision_fingerprint: SHA256Hex
    source_hash: SHA256Hex
    native_revision: NonEmptyStr | None
    modified_at: AwareUTCDateTime | None
    event_time: AwareUTCDateTime | None
    captured_at: AwareUTCDateTime
    status: SourceRevisionStatus
    media_type: NonEmptyStr
    artifact_key: NonEmptyStr | None


class ChunkWrite(ContractModel):
    chunk_id: UUID
    source_revision_id: UUID
    status: ChunkStatus
    locator: dict[str, Any]
    heading: NonEmptyStr | None
    spans: tuple[SourceSpan, ...]
    content_hash: SHA256Hex
    content_text: NonEmptyStr
    title_lexemes: tuple[NonEmptyStr, ...]
    body_lexemes: tuple[NonEmptyStr, ...]
    untrusted_content: Literal[True]
    embedding: tuple[float, ...] | None
    embedding_model: NonEmptyStr | None
    embedding_dimensions: int | None = Field(default=None, gt=0)

    @model_validator(mode="after")
    def validate_embedding(self) -> Self:
        if self.status is ChunkStatus.ACTIVE and (not self.locator or not self.spans):
            raise ValueError("active chunk requires non-empty locator and spans")
        if self.embedding is None:
            if self.embedding_model is not None or self.embedding_dimensions is not None:
                raise ValueError("embedding metadata requires an embedding")
            return self
        if self.embedding_model is None or self.embedding_dimensions != len(self.embedding):
            raise ValueError("embedding dimensions and model must match the vector")
        return self


class ChunkRecord(ContractModel):
    tenant_key: NonEmptyStr
    chunk_id: UUID
    source_revision_id: UUID
    locator: dict[str, Any]
    content_hash: SHA256Hex


class ClaimWrite(ContractModel):
    task_id: UUID
    claim_type: ClaimType
    statement: NonEmptyStr
    subject_entity_ids: tuple[UUID, ...]
    metric_definition_id: UUID | None
    event_time_start: AwareUTCDateTime | None
    event_time_end: AwareUTCDateTime | None
    valid_until: AwareUTCDateTime | None
    confidence_level: ConfidenceLevel
    validation_state: ValidationState
    created_by_worker: NonEmptyStr
    model_run_id: UUID

    @model_validator(mode="after")
    def validate_time_range(self) -> Self:
        if (
            self.event_time_start is not None
            and self.event_time_end is not None
            and self.event_time_end < self.event_time_start
        ):
            raise ValueError("event_time_end cannot be earlier than event_time_start")
        return self


class ClaimEvidenceWrite(ContractModel):
    chunk_id: UUID
    relation: EvidenceRelation
    root_source_id: UUID
    entailment_verified: bool
    evidence_valid: bool
    numeric_reproduced: bool | None


class ClaimBundleRecord(ContractModel):
    tenant_key: NonEmptyStr
    claim_id: UUID
    evidence_ids: tuple[UUID, ...]


def _not_found() -> ResourceNotFound:
    return ResourceNotFound(audit_context_id=uuid4())


def _source_revision_record(source: Source, revision: SourceRevision) -> SourceRevisionRecord:
    return SourceRevisionRecord(
        tenant_key=source.tenant_key,
        source_id=source.source_id,
        source_revision_id=revision.source_revision_id,
        root_source_id=source.root_source_id,
        revision_fingerprint=revision.revision_fingerprint,
        source_hash=revision.source_hash,
        native_revision=revision.native_revision,
        modified_at=revision.modified_at,
        event_time=revision.event_time,
        captured_at=revision.captured_at,
        status=revision.status,
        media_type=revision.media_type,
        artifact_key=revision.artifact_key,
    )


def _revision_fingerprint(value: SourceRevisionWrite) -> str:
    payload = {
        "modified_at": (
            value.modified_at.isoformat(timespec="microseconds")
            if value.modified_at is not None
            else None
        ),
        "native_revision": value.native_revision,
        "source_hash": value.source_hash,
        "status": value.revision_status,
    }
    canonical = json.dumps(
        payload,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class EvidenceRepository:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        approved_roots: FeishuApprovedRoots | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._approved_roots = approved_roots

    async def resolve(
        self,
        source: DiscoveredSource,
        access: AccessContext,
    ) -> SourceRef:
        """Persist a discovered external identity before connector use."""
        if source.tenant_key != access.tenant_key:
            raise connector_failure_error(
                source.connector_name,
                ConnectorFailureCode.FORBIDDEN,
                source.source_locator,
            )
        if self._approved_roots is None:
            raise connector_failure_error(
                source.connector_name,
                ConnectorFailureCode.CONFIGURATION_MISSING,
                source.source_locator,
            )
        require_discovered_source(source, self._approved_roots)
        acl_lineage = {
            "approved_root_external_id": source.root_external_id,
            "resource_external_id": source.resource_external_id,
        }
        async with self._session_factory() as session, session.begin():
            tenant = await session.scalar(
                select(Tenant).where(
                    Tenant.tenant_key == access.tenant_key,
                    Tenant.tenant_id == access.tenant_id,
                    Tenant.active.is_(True),
                )
            )
            if tenant is None:
                raise connector_failure_error(
                    source.connector_name,
                    ConnectorFailureCode.FORBIDDEN,
                    source.source_locator,
                )
            await session.execute(
                pg_insert(Resource)
                .values(
                    tenant_key=source.tenant_key,
                    resource_id=uuid4(),
                    connector_name=source.connector_name.value,
                    external_id=source.resource_external_id,
                    resource_type=source.connector_name.value,
                    status="active",
                )
                .on_conflict_do_nothing(
                    index_elements=[
                        Resource.tenant_key,
                        Resource.connector_name,
                        Resource.external_id,
                    ]
                )
            )
            resource = (
                await session.execute(
                    select(Resource).where(
                        Resource.tenant_key == source.tenant_key,
                        Resource.connector_name == source.connector_name.value,
                        Resource.external_id == source.resource_external_id,
                    )
                )
            ).scalar_one()
            if resource.status != "active":
                raise ValueError("discovered resource is not active")

            await session.execute(
                pg_insert(Source)
                .values(
                    tenant_key=source.tenant_key,
                    source_id=uuid4(),
                    connector_name=source.connector_name.value,
                    external_id=source.external_id,
                    source_locator=source.source_locator,
                    source_tier=source.source_tier.value,
                    resource_id=resource.resource_id,
                    root_source_id=None,
                    status="active",
                    acl_lineage=acl_lineage,
                )
                .on_conflict_do_update(
                    index_elements=[
                        Source.tenant_key,
                        Source.connector_name,
                        Source.external_id,
                    ],
                    set_={
                        "source_locator": source.source_locator,
                        "source_tier": source.source_tier.value,
                        "resource_id": case(
                            (Source.resource_id.is_(None), resource.resource_id),
                            else_=Source.resource_id,
                        ),
                        "updated_at": sa_func.now(),
                    },
                )
            )
            persisted = (
                await session.execute(
                    select(Source).where(
                        Source.tenant_key == source.tenant_key,
                        Source.connector_name == source.connector_name.value,
                        Source.external_id == source.external_id,
                    )
                )
            ).scalar_one()
            if persisted.resource_id != resource.resource_id:
                raise ValueError("source identity cannot change resource identity")
            if persisted.acl_lineage != acl_lineage:
                raise ValueError("source identity cannot change approved root lineage")
            if persisted.status != "active":
                raise ValueError("discovered source is not active")

            return SourceRef(
                tenant_key=persisted.tenant_key,
                external_id=persisted.external_id,
                source_id=persisted.source_id,
                connector_name=source.connector_name,
                source_locator=persisted.source_locator,
                source_tier=SourceTier(persisted.source_tier),
                resource_id=persisted.resource_id,
                root_source_id=persisted.root_source_id,
            )

    async def verify(self, source: SourceRef, access: AccessContext) -> None:
        """Fail closed unless a SourceRef exactly matches active PostgreSQL identity."""
        if source.tenant_key != access.tenant_key:
            raise connector_failure_error(
                source.connector_name,
                ConnectorFailureCode.FORBIDDEN,
                source.source_locator,
            )
        async with self._session_factory() as session:
            tenant = await session.scalar(
                select(Tenant).where(
                    Tenant.tenant_key == access.tenant_key,
                    Tenant.tenant_id == access.tenant_id,
                    Tenant.active.is_(True),
                )
            )
            if tenant is None:
                raise connector_failure_error(
                    source.connector_name,
                    ConnectorFailureCode.FORBIDDEN,
                    source.source_locator,
                )
            row = (
                await session.execute(
                    select(Source, Resource)
                    .join(
                        Resource,
                        (Resource.tenant_key == Source.tenant_key)
                        & (Resource.resource_id == Source.resource_id),
                    )
                    .where(
                        Source.tenant_key == source.tenant_key,
                        Source.source_id == source.source_id,
                    )
                )
            ).one_or_none()
            if row is None:
                raise connector_failure_error(
                    source.connector_name,
                    ConnectorFailureCode.FORBIDDEN,
                    source.source_locator,
                )
            persisted, resource = row
            if persisted.status == "deleted" or resource.status == "deleted":
                raise connector_failure_error(
                    source.connector_name,
                    ConnectorFailureCode.DELETED,
                    source.source_locator,
                )
            expected_binding = (
                persisted.tenant_key,
                persisted.external_id,
                persisted.connector_name,
                persisted.source_locator,
                persisted.source_tier,
                persisted.resource_id,
                persisted.root_source_id,
                persisted.acl_lineage.get("resource_external_id"),
            )
            presented_binding = (
                source.tenant_key,
                source.external_id,
                source.connector_name.value,
                source.source_locator,
                source.source_tier.value,
                source.resource_id,
                source.root_source_id,
                resource.external_id,
            )
            if (
                persisted.status != "active"
                or resource.status != "active"
                or resource.connector_name != source.connector_name.value
                or expected_binding != presented_binding
            ):
                raise connector_failure_error(
                    source.connector_name,
                    ConnectorFailureCode.FORBIDDEN,
                    source.source_locator,
                )

    async def upsert_source_revision(
        self,
        tenant_key: str,
        value: SourceRevisionWrite,
    ) -> SourceRevisionRecord:
        revision_fingerprint = _revision_fingerprint(value)
        async with self._session_factory() as session, session.begin():
            if value.root_source_id is not None:
                await self._require_source(session, tenant_key, value.root_source_id)

            await session.execute(
                pg_insert(Source)
                .values(
                    tenant_key=tenant_key,
                    source_id=uuid4(),
                    connector_name=value.connector_name,
                    external_id=value.external_id,
                    source_locator=value.source_locator,
                    source_tier=value.source_tier.value,
                    resource_id=value.resource_id,
                    root_source_id=value.root_source_id,
                    status=value.source_status,
                    acl_lineage=value.acl_lineage,
                )
                .on_conflict_do_update(
                    index_elements=[
                        Source.tenant_key,
                        Source.connector_name,
                        Source.external_id,
                    ],
                    set_={
                        "source_locator": value.source_locator,
                        "source_tier": value.source_tier.value,
                        "resource_id": case(
                            (Source.resource_id.is_(None), value.resource_id),
                            else_=Source.resource_id,
                        ),
                        "status": value.source_status,
                        "acl_lineage": value.acl_lineage,
                        "updated_at": sa_func.now(),
                    },
                )
            )
            source = (
                await session.execute(
                    select(Source).where(
                        Source.tenant_key == tenant_key,
                        Source.connector_name == value.connector_name,
                        Source.external_id == value.external_id,
                    )
                )
            ).scalar_one()
            if source.root_source_id != value.root_source_id:
                raise ValueError("source identity cannot change root_source_id")
            if source.resource_id != value.resource_id:
                raise ValueError("source identity cannot change resource_id")

            await session.execute(
                pg_insert(SourceRevision)
                .values(
                    tenant_key=tenant_key,
                    source_revision_id=uuid4(),
                    source_id=source.source_id,
                    revision_fingerprint=revision_fingerprint,
                    source_hash=value.source_hash,
                    native_revision=value.native_revision,
                    modified_at=value.modified_at,
                    event_time=value.event_time,
                    captured_at=value.captured_at,
                    status=value.revision_status,
                    media_type=value.media_type,
                    artifact_key=value.artifact_key,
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
                        SourceRevision.tenant_key == tenant_key,
                        SourceRevision.source_id == source.source_id,
                        SourceRevision.revision_fingerprint == revision_fingerprint,
                    )
                )
            ).scalar_one()
            immutable_metadata = (
                revision.source_hash,
                revision.native_revision,
                revision.modified_at,
                revision.event_time,
                revision.status,
                revision.media_type,
                revision.artifact_key,
            )
            expected_metadata = (
                value.source_hash,
                value.native_revision,
                value.modified_at,
                value.event_time,
                value.revision_status,
                value.media_type,
                value.artifact_key,
            )
            if immutable_metadata != expected_metadata:
                raise ValueError("revision metadata conflicts with existing fingerprint")

            return _source_revision_record(source, revision)

    async def get_source_revision(
        self,
        tenant_key: str,
        source_revision_id: UUID,
    ) -> SourceRevisionRecord:
        async with self._session_factory() as session:
            result = (
                await session.execute(
                    select(Source, SourceRevision)
                    .join(
                        SourceRevision,
                        (SourceRevision.tenant_key == Source.tenant_key)
                        & (SourceRevision.source_id == Source.source_id),
                    )
                    .where(
                        Source.tenant_key == tenant_key,
                        SourceRevision.source_revision_id == source_revision_id,
                    )
                )
            ).one_or_none()
            if result is None:
                raise _not_found()
            source, revision = result
            return _source_revision_record(source, revision)

    async def add_chunk(self, tenant_key: str, value: ChunkWrite) -> ChunkRecord:
        locator_json = json.dumps(
            value.locator,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )
        locator_hash = hashlib.sha256(locator_json.encode("utf-8")).hexdigest()
        async with self._session_factory() as session, session.begin():
            revision = (
                await session.execute(
                    select(SourceRevision).where(
                        SourceRevision.tenant_key == tenant_key,
                        SourceRevision.source_revision_id == value.source_revision_id,
                    )
                )
            ).scalar_one_or_none()
            if revision is None:
                raise _not_found()
            await session.execute(
                pg_insert(Chunk)
                .values(
                    tenant_key=tenant_key,
                    chunk_id=value.chunk_id,
                    source_revision_id=value.source_revision_id,
                    status=value.status.value,
                    locator=value.locator,
                    heading=value.heading,
                    spans=[span.model_dump(mode="json") for span in value.spans],
                    locator_hash=locator_hash,
                    content_hash=value.content_hash,
                    content_text=value.content_text,
                    title_lexemes=" ".join(value.title_lexemes),
                    body_lexemes=" ".join(value.body_lexemes),
                    untrusted_content=value.untrusted_content,
                    embedding=list(value.embedding) if value.embedding is not None else None,
                    embedding_model=value.embedding_model,
                    embedding_dimensions=value.embedding_dimensions,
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
            row = (
                await session.execute(
                    select(Chunk).where(
                        Chunk.tenant_key == tenant_key,
                        Chunk.source_revision_id == value.source_revision_id,
                        Chunk.content_hash == value.content_hash,
                        Chunk.locator_hash == locator_hash,
                    )
                )
            ).scalar_one()
            if row.chunk_id != value.chunk_id:
                raise ValueError("chunk identity conflicts with existing locator")
            return ChunkRecord(
                tenant_key=tenant_key,
                chunk_id=row.chunk_id,
                source_revision_id=row.source_revision_id,
                locator=row.locator,
                content_hash=row.content_hash,
            )

    async def create_claim_with_evidence(
        self,
        tenant_key: str,
        claim: ClaimWrite,
        evidence: tuple[ClaimEvidenceWrite, ...],
    ) -> ClaimBundleRecord:
        if not evidence:
            raise ValueError("at least one evidence link is required")

        async with self._session_factory() as session, session.begin():
            await self._require_task_and_model_run(session, tenant_key, claim)
            for link in evidence:
                await self._require_evidence_lineage(session, tenant_key, link)

            claim_id = uuid4()
            session.add(
                Claim(
                    tenant_key=tenant_key,
                    claim_id=claim_id,
                    task_id=claim.task_id,
                    claim_type=claim.claim_type.value,
                    statement=claim.statement,
                    subject_entity_ids=list(claim.subject_entity_ids),
                    metric_definition_id=claim.metric_definition_id,
                    event_time_start=claim.event_time_start,
                    event_time_end=claim.event_time_end,
                    valid_until=claim.valid_until,
                    confidence_level=claim.confidence_level.value,
                    validation_state=claim.validation_state.value,
                    created_by_worker=claim.created_by_worker,
                    model_run_id=claim.model_run_id,
                )
            )
            evidence_ids: list[UUID] = []
            for link in evidence:
                evidence_id = uuid4()
                evidence_ids.append(evidence_id)
                session.add(
                    ClaimEvidence(
                        tenant_key=tenant_key,
                        claim_evidence_id=evidence_id,
                        claim_id=claim_id,
                        chunk_id=link.chunk_id,
                        relation=link.relation.value,
                        root_source_id=link.root_source_id,
                        entailment_verified=link.entailment_verified,
                        evidence_valid=link.evidence_valid,
                        numeric_reproduced=link.numeric_reproduced,
                    )
                )
            await session.flush()

        return ClaimBundleRecord(
            tenant_key=tenant_key,
            claim_id=claim_id,
            evidence_ids=tuple(evidence_ids),
        )

    @staticmethod
    async def _require_source(session: AsyncSession, tenant_key: str, source_id: UUID) -> Source:
        source = (
            await session.execute(
                select(Source).where(
                    Source.tenant_key == tenant_key,
                    Source.source_id == source_id,
                )
            )
        ).scalar_one_or_none()
        if source is None:
            raise _not_found()
        return source

    @staticmethod
    async def _require_task_and_model_run(
        session: AsyncSession,
        tenant_key: str,
        claim: ClaimWrite,
    ) -> None:
        task_exists = await session.scalar(
            select(ResearchTask.task_id).where(
                ResearchTask.tenant_key == tenant_key,
                ResearchTask.task_id == claim.task_id,
            )
        )
        model_run_task_id = await session.scalar(
            select(ModelRun.task_id).where(
                ModelRun.tenant_key == tenant_key,
                ModelRun.model_run_id == claim.model_run_id,
            )
        )
        if task_exists is None or model_run_task_id != claim.task_id:
            raise _not_found()

    @staticmethod
    async def _require_evidence_lineage(
        session: AsyncSession,
        tenant_key: str,
        link: ClaimEvidenceWrite,
    ) -> None:
        source = (
            await session.execute(
                select(Source)
                .join(
                    SourceRevision,
                    (SourceRevision.tenant_key == Source.tenant_key)
                    & (SourceRevision.source_id == Source.source_id),
                )
                .join(
                    Chunk,
                    (Chunk.tenant_key == SourceRevision.tenant_key)
                    & (Chunk.source_revision_id == SourceRevision.source_revision_id),
                )
                .where(
                    Source.tenant_key == tenant_key,
                    Chunk.chunk_id == link.chunk_id,
                )
            )
        ).scalar_one_or_none()
        if source is None:
            raise _not_found()
        expected_root_id = source.root_source_id or source.source_id
        if expected_root_id != link.root_source_id:
            raise _not_found()
        await EvidenceRepository._require_source(session, tenant_key, link.root_source_id)
