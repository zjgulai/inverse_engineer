import asyncio
import os
from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import func, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.core.errors import ResourceNotFound
from app.db.models.evidence import Claim, Source
from app.db.session import create_session_factory, require_test_database_url
from app.evidence.contracts import (
    ClaimType,
    ConfidenceLevel,
    EvidenceRelation,
    ValidationState,
)
from app.evidence.repository import (
    ChunkWrite,
    ClaimEvidenceWrite,
    ClaimWrite,
    EvidenceRepository,
    SourceRevisionWrite,
)

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


async def _seed_task(engine: AsyncEngine, tenant_key: str) -> tuple[UUID, UUID]:
    principal_id = uuid4()
    session_id = uuid4()
    task_id = uuid4()
    model_run_id = uuid4()
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO tenants (tenant_key, display_name) "
                "VALUES (:tenant_key, :tenant_key)"
            ),
            {"tenant_key": tenant_key},
        )
        await connection.execute(
            text(
                "INSERT INTO principals "
                "(tenant_key, principal_id, kind, external_key) "
                "VALUES (:tenant_key, :principal_id, 'user', :external_key)"
            ),
            {
                "tenant_key": tenant_key,
                "principal_id": principal_id,
                "external_key": f"user-{principal_id}",
            },
        )
        await connection.execute(
            text(
                "INSERT INTO sessions "
                "(tenant_key, session_id, chat_id, thread_key, user_id, agent_profile) "
                "VALUES (:tenant_key, :session_id, 'chat', 'thread', :user_id, 'default')"
            ),
            {
                "tenant_key": tenant_key,
                "session_id": session_id,
                "user_id": principal_id,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO research_tasks "
                "(tenant_key, task_id, session_id, ingress_event_key, task_kind, state) "
                "VALUES (:tenant_key, :task_id, :session_id, :event_key, "
                "'knowledge_qa', 'RUNNING')"
            ),
            {
                "tenant_key": tenant_key,
                "task_id": task_id,
                "session_id": session_id,
                "event_key": f"event-{task_id}",
            },
        )
        await connection.execute(
            text(
                "INSERT INTO model_runs "
                "(tenant_key, model_run_id, request_id, task_id, provider, model_name, "
                "status, prompt_template_version, input_hash, started_at) "
                "VALUES (:tenant_key, :model_run_id, :request_id, :task_id, "
                "'test', 'test-model', 'running', 'v1', :input_hash, :started_at)"
            ),
            {
                "tenant_key": tenant_key,
                "model_run_id": model_run_id,
                "request_id": uuid4(),
                "task_id": task_id,
                "input_hash": "f" * 64,
                "started_at": datetime.now(UTC),
            },
        )
    return task_id, model_run_id


def _revision(
    *,
    external_id: str,
    locator: str,
    source_hash: str,
    root_source_id: UUID | None = None,
    resource_id: UUID | None = None,
    native_revision: str = "rev-1",
    modified_at: datetime = datetime(2026, 7, 1, tzinfo=UTC),
    event_time: datetime = datetime(2026, 7, 1, tzinfo=UTC),
    media_type: str = "text/html",
) -> SourceRevisionWrite:
    return SourceRevisionWrite(
        connector_name="test-connector",
        external_id=external_id,
        source_locator=locator,
        source_tier="T1",
        resource_id=resource_id,
        root_source_id=root_source_id,
        source_status="active",
        acl_lineage={"policy": "fixture"},
        source_hash=source_hash,
        native_revision=native_revision,
        modified_at=modified_at,
        event_time=event_time,
        captured_at=datetime.now(UTC),
        revision_status="active",
        media_type=media_type,
        artifact_key=f"fixture/{source_hash}",
    )


async def _exercise_repository() -> None:
    engine = create_async_engine(_test_database_url())
    tenant_a = f"evidence-{uuid4()}"
    tenant_b = f"evidence-{uuid4()}"
    try:
        task_a, model_run_a = await _seed_task(engine, tenant_a)
        _, _ = await _seed_task(engine, tenant_b)
        session_factory = create_session_factory(engine)
        repository = EvidenceRepository(session_factory)

        resource_one = uuid4()
        resource_two = uuid4()
        async with engine.begin() as connection:
            for resource_id in (resource_one, resource_two):
                await connection.execute(
                    text(
                        "INSERT INTO resources "
                        "(tenant_key, resource_id, connector_name, external_id, "
                        "resource_type, status) VALUES "
                        "(:tenant_key, :resource_id, 'test-connector', :external_id, "
                        "'document', 'active')"
                    ),
                    {
                        "tenant_key": tenant_a,
                        "resource_id": resource_id,
                        "external_id": f"resource-{resource_id}",
                    },
                )

        bound = await repository.upsert_source_revision(
            tenant_a,
            _revision(
                external_id="bound-source",
                locator="https://example.test/bound",
                source_hash="0" * 64,
                resource_id=resource_one,
            ),
        )
        with pytest.raises(ValueError, match="resource_id"):
            await repository.upsert_source_revision(
                tenant_a,
                _revision(
                    external_id="bound-source",
                    locator="https://example.test/bound",
                    source_hash="0" * 64,
                    resource_id=resource_two,
                ),
            )
        async with session_factory() as session:
            bound_resource = await session.scalar(
                select(Source.resource_id).where(
                    Source.tenant_key == tenant_a,
                    Source.source_id == bound.source_id,
                )
            )
        assert bound_resource == resource_one

        root = await repository.upsert_source_revision(
            tenant_a,
            _revision(
                external_id="root",
                locator="https://example.test/root",
                source_hash="a" * 64,
            ),
        )
        page_one_input = _revision(
            external_id="page-1",
            locator="https://publisher-a.test/page",
            source_hash="b" * 64,
            root_source_id=root.source_id,
        )
        page_one_results = await asyncio.gather(
            *(repository.upsert_source_revision(tenant_a, page_one_input) for _ in range(4))
        )
        page_one = page_one_results[0]
        page_two = await repository.upsert_source_revision(
            tenant_a,
            _revision(
                external_id="page-2",
                locator="https://publisher-b.test/page",
                source_hash="c" * 64,
                root_source_id=root.source_id,
            ),
        )

        assert all(item == page_one for item in page_one_results)
        assert page_one.source_id != page_two.source_id
        assert page_one.root_source_id == page_two.root_source_id == root.source_id
        with pytest.raises(ValueError, match="revision metadata"):
            await repository.upsert_source_revision(
                tenant_a,
                _revision(
                    external_id="page-1",
                    locator="https://publisher-a.test/page",
                    source_hash="b" * 64,
                    root_source_id=root.source_id,
                    event_time=datetime(2026, 7, 3, tzinfo=UTC),
                ),
            )

        moved_input = _revision(
            external_id="page-1",
            locator="https://publisher-a.test/moved-page",
            source_hash="b" * 64,
            root_source_id=root.source_id,
        )
        moved = await repository.upsert_source_revision(tenant_a, moved_input)
        assert moved.source_id == page_one.source_id
        assert moved.source_revision_id == page_one.source_revision_id
        async with session_factory() as session:
            current_locator = await session.scalar(
                select(Source.source_locator).where(
                    Source.tenant_key == tenant_a,
                    Source.source_id == page_one.source_id,
                )
            )
        assert current_locator == "https://publisher-a.test/moved-page"

        new_native_revision_input = _revision(
            external_id="page-1",
            locator="https://publisher-a.test/moved-page",
            source_hash="b" * 64,
            root_source_id=root.source_id,
            native_revision="rev-2",
            modified_at=datetime(2026, 7, 2, tzinfo=UTC),
        )
        new_native_revision = await repository.upsert_source_revision(
            tenant_a, new_native_revision_input
        )
        repeated_native_revision = await repository.upsert_source_revision(
            tenant_a, new_native_revision_input
        )
        assert new_native_revision.source_id == page_one.source_id
        assert new_native_revision.source_hash == page_one.source_hash
        assert new_native_revision.source_revision_id != page_one.source_revision_id
        assert new_native_revision.revision_fingerprint != page_one.revision_fingerprint
        assert repeated_native_revision == new_native_revision
        assert await repository.get_source_revision(
            tenant_a, page_one.source_revision_id
        ) == page_one
        with pytest.raises(ResourceNotFound):
            await repository.get_source_revision(tenant_b, page_one.source_revision_id)

        same_other_tenant = await repository.upsert_source_revision(
            tenant_b,
            _revision(
                external_id="root",
                locator="https://example.test/root",
                source_hash="a" * 64,
            ),
        )
        assert same_other_tenant.source_id != root.source_id

        chunk_a_id = uuid4()
        chunk_a = await repository.add_chunk(
            tenant_a,
            ChunkWrite(
                chunk_id=chunk_a_id,
                source_revision_id=page_one.source_revision_id,
                status="active",
                locator={"page": 1, "paragraph": 2},
                heading="Observation",
                spans=(
                    {
                        "span_kind": "docx",
                        "document_id": "page-1",
                        "block_id": "paragraph-2",
                        "char_start": 0,
                        "char_end": 26,
                    },
                ),
                content_hash="d" * 64,
                content_text="Supported GTM observation.",
                title_lexemes=("gtm", "observation"),
                body_lexemes=("supported", "gtm", "observation"),
                untrusted_content=True,
                embedding=None,
                embedding_model=None,
                embedding_dimensions=None,
            ),
        )
        chunk_b_id = uuid4()
        chunk_b = await repository.add_chunk(
            tenant_b,
            ChunkWrite(
                chunk_id=chunk_b_id,
                source_revision_id=same_other_tenant.source_revision_id,
                status="active",
                locator={"page": 9},
                heading=None,
                spans=(
                    {
                        "span_kind": "sheet",
                        "spreadsheet_token": "sheet-1",
                        "sheet_id": "tab-1",
                        "a1_range": "A9:D9",
                    },
                ),
                content_hash="e" * 64,
                content_text="Other tenant evidence.",
                title_lexemes=(),
                body_lexemes=("other", "tenant", "evidence"),
                untrusted_content=True,
                embedding=None,
                embedding_model=None,
                embedding_dimensions=None,
            ),
        )
        assert chunk_a.chunk_id == chunk_a_id
        assert chunk_b.chunk_id == chunk_b_id
        claim = ClaimWrite(
            task_id=task_a,
            claim_type=ClaimType.FACT,
            statement="The evidence supports the GTM observation.",
            subject_entity_ids=(),
            metric_definition_id=None,
            event_time_start=None,
            event_time_end=None,
            valid_until=None,
            confidence_level=ConfidenceLevel.HIGH,
            validation_state=ValidationState.SUPPORTED,
            created_by_worker="test-worker",
            model_run_id=model_run_a,
        )
        valid_link = ClaimEvidenceWrite(
            chunk_id=chunk_a.chunk_id,
            relation=EvidenceRelation.SUPPORTS,
            root_source_id=root.source_id,
            entailment_verified=True,
            evidence_valid=True,
            numeric_reproduced=None,
        )
        cross_tenant_link = valid_link.model_copy(update={"chunk_id": chunk_b.chunk_id})

        with pytest.raises(ResourceNotFound):
            await repository.create_claim_with_evidence(
                tenant_a,
                claim,
                (valid_link, cross_tenant_link),
            )

        async with session_factory() as session:
            claim_count = await session.scalar(
                select(func.count())
                .select_from(Claim)
                .where(Claim.tenant_key == tenant_a)
            )
        assert claim_count == 0

        bundle = await repository.create_claim_with_evidence(
            tenant_a,
            claim,
            (valid_link,),
        )
        assert bundle.tenant_key == tenant_a
        assert len(bundle.evidence_ids) == 1
    finally:
        await engine.dispose()


def test_repository_enforces_tenant_isolation_idempotency_and_atomic_evidence() -> None:
    from tests.integration.database_utils import temporary_test_database_url

    with temporary_test_database_url(LOCAL_TEST_DATABASE_URL, "evidence_repo") as database_url:
        previous_alembic = os.environ.get("ALEMBIC_DATABASE_URL")
        previous_test = os.environ.get("TEST_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        os.environ["TEST_DATABASE_URL"] = database_url
        try:
            command.upgrade(Config("alembic.ini"), "head")
            asyncio.run(_exercise_repository())
            with pytest.raises(DBAPIError, match="duplicate content revisions"):
                command.downgrade(Config("alembic.ini"), "0004_runtime_correlation")
        finally:
            if previous_alembic is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous_alembic
            if previous_test is None:
                os.environ.pop("TEST_DATABASE_URL", None)
            else:
                os.environ["TEST_DATABASE_URL"] = previous_test
