import asyncio
import hashlib
import os
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from sqlalchemy import event, inspect, update
from sqlalchemy.ext.asyncio import create_async_engine

from app.db.models.evidence import (
    ACLCheckEntry,
    ACLCheckRun,
    Chunk,
    Source,
    SourceRevision,
    SourceSyncState,
)
from app.db.models.identity import Principal, PrincipalACLEpoch, Resource, Tenant
from app.db.session import create_session_factory, require_test_database_url
from app.models.contracts import ModelBudget, ModelRequest
from app.retrieval.contracts import (
    RetrievalAccessSnapshot,
    access_snapshot_fingerprint,
)
from app.retrieval.rerank import (
    RerankItem,
    RerankOutput,
    RerankRequest,
    StructuredReranker,
)
from app.retrieval.rrf import fuse_ranked_candidates
from app.retrieval.sql import (
    PostgresHybridRetriever,
    RetrievalMaterialIdentity,
    StaleRetrievalGeneration,
    StaleRetrievalSnapshot,
    build_retrieval_cache_key,
)
from tests.integration.database_utils import temporary_test_database_url

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)
NOW = datetime(2026, 7, 30, 19, tzinfo=UTC)


class CapturingRerankGateway:
    def __init__(self, allowed_chunk_id: UUID) -> None:
        self._allowed_chunk_id = allowed_chunk_id
        self.requests: list[ModelRequest] = []

    async def generate_structured(
        self,
        request: ModelRequest,
        output_type: type[RerankOutput],
    ) -> RerankOutput:
        self.requests.append(request)
        return output_type(
            items=(RerankItem(chunk_id=self._allowed_chunk_id, score=1.0),)
        )


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


def _hash(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def _chunk(
    *,
    tenant_key: str,
    source_revision_id: UUID,
    chunk_id: UUID,
    text: str,
    lexemes: str,
    embedding: list[float],
    embedding_model: str = "embed-approved-v1",
) -> Chunk:
    block_id = str(chunk_id)
    locator = {"kind": "docx", "document_id": "doc", "block_id": block_id}
    return Chunk(
        tenant_key=tenant_key,
        chunk_id=chunk_id,
        source_revision_id=source_revision_id,
        status="active",
        locator=locator,
        heading="Launch",
        spans=[
            {
                "span_kind": "docx",
                "document_id": "doc",
                "block_id": block_id,
                "char_start": 0,
                "char_end": len(text),
            }
        ],
        locator_hash=_hash(str(locator)),
        content_hash=_hash(text),
        content_text=text,
        title_lexemes="launch",
        body_lexemes=lexemes,
        untrusted_content=True,
        embedding=embedding,
        embedding_model=embedding_model,
        embedding_dimensions=len(embedding),
    )


async def _exercise_acl_first_search() -> None:
    engine = create_async_engine(_test_database_url())
    session_factory = create_session_factory(engine)
    suffix = uuid4().hex[:10]
    tenant_key = f"hybrid-{suffix}"
    other_tenant_key = f"hybrid-other-{suffix}"
    tenant_id = uuid4()
    user_id = uuid4()
    allowed_resource_id = uuid4()
    restricted_resource_id = uuid4()
    revoked_resource_id = uuid4()
    cross_tenant_resource_id = allowed_resource_id
    allowed_source_id = uuid4()
    restricted_source_id = uuid4()
    revoked_source_id = uuid4()
    cross_tenant_source_id = uuid4()
    allowed_revision_id = uuid4()
    old_allowed_revision_id = uuid4()
    restricted_revision_id = uuid4()
    revoked_revision_id = uuid4()
    cross_tenant_revision_id = uuid4()
    allowed_chunk_id = uuid4()
    old_chunk_id = uuid4()
    revoked_chunk_id = uuid4()
    cross_tenant_chunk_id = uuid4()
    snapshot_id = uuid4()
    empty_snapshot_id = uuid4()
    credential_id = uuid4()
    allowed_ids = {allowed_resource_id, revoked_resource_id}
    allowed_fingerprint = access_snapshot_fingerprint(allowed_ids)
    empty_fingerprint = access_snapshot_fingerprint(set())

    async with session_factory() as session, session.begin():
        session.add_all(
            [
                Tenant(
                    tenant_id=tenant_id,
                    tenant_key=tenant_key,
                    display_name="Hybrid tenant",
                    active=True,
                ),
                Tenant(
                    tenant_id=uuid4(),
                    tenant_key=other_tenant_key,
                    display_name="Other tenant",
                    active=True,
                ),
            ]
        )
        await session.flush()
        session.add_all(
            [
                Principal(
                    tenant_key=tenant_key,
                    principal_id=user_id,
                    kind="user",
                    external_key=f"user-{suffix}",
                    active=True,
                    row_version=1,
                ),
                PrincipalACLEpoch(
                    tenant_key=tenant_key,
                    principal_id=user_id,
                    acl_epoch=7,
                    updated_at=NOW,
                ),
                Resource(
                    tenant_key=tenant_key,
                    resource_id=allowed_resource_id,
                    connector_name="feishu_docx",
                    external_id=f"allowed-{suffix}",
                    resource_type="feishu_docx",
                    status="active",
                    row_version=1,
                ),
                Resource(
                    tenant_key=tenant_key,
                    resource_id=restricted_resource_id,
                    connector_name="feishu_docx",
                    external_id=f"restricted-{suffix}",
                    resource_type="feishu_docx",
                    status="active",
                    row_version=1,
                ),
                Resource(
                    tenant_key=tenant_key,
                    resource_id=revoked_resource_id,
                    connector_name="feishu_docx",
                    external_id=f"revoked-{suffix}",
                    resource_type="feishu_docx",
                    status="revoked",
                    row_version=2,
                ),
                Resource(
                    tenant_key=other_tenant_key,
                    resource_id=cross_tenant_resource_id,
                    connector_name="feishu_docx",
                    external_id=f"cross-{suffix}",
                    resource_type="feishu_docx",
                    status="active",
                    row_version=1,
                ),
            ]
        )
        await session.flush()
        run = ACLCheckRun(
            tenant_key=tenant_key,
            acl_check_run_id=snapshot_id,
            user_id=user_id,
            credential_id=credential_id,
            acl_epoch=7,
            status="running",
            fingerprint=None,
            started_at=NOW,
            completed_at=None,
            safe_error_code=None,
        )
        empty_run = ACLCheckRun(
            tenant_key=tenant_key,
            acl_check_run_id=empty_snapshot_id,
            user_id=user_id,
            credential_id=credential_id,
            acl_epoch=7,
            status="running",
            fingerprint=None,
            started_at=NOW,
            completed_at=None,
            safe_error_code=None,
        )
        session.add_all([run, empty_run])
        await session.flush()
        for resource_id in sorted(allowed_ids, key=str):
            session.add(
                ACLCheckEntry(
                    tenant_key=tenant_key,
                    acl_check_entry_id=uuid4(),
                    acl_check_run_id=snapshot_id,
                    resource_id=resource_id,
                    permission="view",
                    allowed=True,
                    decision_code="allowed",
                    safe_error_code=None,
                    checked_at=NOW,
                )
            )
        await session.flush()
        run.status = "succeeded"
        run.fingerprint = allowed_fingerprint
        run.completed_at = NOW
        empty_run.status = "succeeded"
        empty_run.fingerprint = empty_fingerprint
        empty_run.completed_at = NOW
        await session.flush()
        session.add_all(
            [
                Source(
                    tenant_key=tenant_key,
                    source_id=allowed_source_id,
                    connector_name="feishu_docx",
                    external_id=f"allowed-{suffix}",
                    source_locator=f"docx://allowed-{suffix}",
                    source_tier="T1",
                    resource_id=allowed_resource_id,
                    root_source_id=None,
                    status="active",
                    acl_lineage={},
                ),
                Source(
                    tenant_key=tenant_key,
                    source_id=restricted_source_id,
                    connector_name="feishu_docx",
                    external_id=f"restricted-{suffix}",
                    source_locator=f"docx://restricted-{suffix}",
                    source_tier="T1",
                    resource_id=restricted_resource_id,
                    root_source_id=None,
                    status="active",
                    acl_lineage={},
                ),
                Source(
                    tenant_key=tenant_key,
                    source_id=revoked_source_id,
                    connector_name="feishu_docx",
                    external_id=f"revoked-{suffix}",
                    source_locator=f"docx://revoked-{suffix}",
                    source_tier="T1",
                    resource_id=revoked_resource_id,
                    root_source_id=None,
                    status="active",
                    acl_lineage={},
                ),
                Source(
                    tenant_key=other_tenant_key,
                    source_id=cross_tenant_source_id,
                    connector_name="feishu_docx",
                    external_id=f"cross-{suffix}",
                    source_locator=f"docx://cross-{suffix}",
                    source_tier="T1",
                    resource_id=cross_tenant_resource_id,
                    root_source_id=None,
                    status="active",
                    acl_lineage={},
                ),
            ]
        )
        await session.flush()
        revisions = [
            (tenant_key, allowed_revision_id, allowed_source_id, "allowed-current"),
            (tenant_key, old_allowed_revision_id, allowed_source_id, "allowed-old"),
            (tenant_key, restricted_revision_id, restricted_source_id, "restricted"),
            (tenant_key, revoked_revision_id, revoked_source_id, "revoked"),
            (
                other_tenant_key,
                cross_tenant_revision_id,
                cross_tenant_source_id,
                "cross",
            ),
        ]
        for revision_tenant, revision_id, source_id, marker in revisions:
            session.add(
                SourceRevision(
                    tenant_key=revision_tenant,
                    source_revision_id=revision_id,
                    source_id=source_id,
                    revision_fingerprint=_hash(f"revision-{marker}-{suffix}"),
                    source_hash=_hash(f"source-{marker}-{suffix}"),
                    native_revision=f"native-{marker}",
                    modified_at=NOW,
                    event_time=NOW,
                    captured_at=NOW,
                    status="active",
                    media_type="application/json",
                    artifact_key=None,
                )
            )
        await session.flush()
        for state_tenant, source_id, revision_id in (
            (tenant_key, allowed_source_id, allowed_revision_id),
            (tenant_key, restricted_source_id, restricted_revision_id),
            (tenant_key, revoked_source_id, revoked_revision_id),
            (other_tenant_key, cross_tenant_source_id, cross_tenant_revision_id),
        ):
            session.add(
                SourceSyncState(
                    tenant_key=state_tenant,
                    source_id=source_id,
                    current_source_revision_id=revision_id,
                    sync_status="succeeded",
                    revision_cursor={"native_revision": "1"},
                    last_attempt_at=NOW,
                    last_succeeded_at=NOW,
                    next_retry_at=None,
                    last_error_code=None,
                    row_version=1,
                    updated_at=NOW,
                )
            )
        session.add(
            _chunk(
                tenant_key=tenant_key,
                source_revision_id=allowed_revision_id,
                chunk_id=allowed_chunk_id,
                text="Allowed launch summary",
                lexemes="allowed launch summary",
                embedding=[0.90, 0.10, 0.0],
            )
        )
        session.add(
            _chunk(
                tenant_key=tenant_key,
                source_revision_id=old_allowed_revision_id,
                chunk_id=old_chunk_id,
                text="Secret launch plan from non-current revision",
                lexemes="secret launch plan",
                embedding=[1.0, 0.0, 0.0],
            )
        )
        session.add(
            _chunk(
                tenant_key=tenant_key,
                source_revision_id=revoked_revision_id,
                chunk_id=revoked_chunk_id,
                text="Secret launch plan from revoked resource",
                lexemes="secret launch plan",
                embedding=[1.0, 0.0, 0.0],
            )
        )
        session.add(
            _chunk(
                tenant_key=other_tenant_key,
                source_revision_id=cross_tenant_revision_id,
                chunk_id=cross_tenant_chunk_id,
                text="Secret launch plan from other tenant",
                lexemes="secret launch plan",
                embedding=[1.0, 0.0, 0.0],
            )
        )
        for index in range(45):
            session.add(
                _chunk(
                    tenant_key=tenant_key,
                    source_revision_id=restricted_revision_id,
                    chunk_id=uuid4(),
                    text=f"Secret launch plan restricted {index}",
                    lexemes="secret launch plan restricted",
                    embedding=[1.0, 0.001 * index, 0.0],
                )
            )

    snapshot = RetrievalAccessSnapshot(
        snapshot_id=snapshot_id,
        tenant_key=tenant_key,
        user_id=user_id,
        acl_epoch=7,
        allowed_resource_ids=frozenset(allowed_ids),
        checked_at=NOW,
        fingerprint=allowed_fingerprint,
    )
    retriever = PostgresHybridRetriever(session_factory)
    result = await retriever.search(
        snapshot=snapshot,
        query="secret launch",
        query_embedding=(1.0, 0.0, 0.0),
        embedding_model="embed-approved-v1",
        embedding_dimensions=3,
    )

    assert [candidate.chunk_id for candidate in result.lexical] == [allowed_chunk_id]
    assert [candidate.chunk_id for candidate in result.vector] == [allowed_chunk_id]
    fused = fuse_ranked_candidates(lexical=result.lexical, vector=result.vector)
    assert [candidate.chunk_id for candidate in fused] == [allowed_chunk_id]
    forbidden_ids = {old_chunk_id, revoked_chunk_id, cross_tenant_chunk_id}
    assert forbidden_ids.isdisjoint({candidate.chunk_id for candidate in fused})
    assert all("restricted" not in candidate.text.casefold() for candidate in fused)
    assert result.index_generation > 0

    revalidation_statements: list[str] = []

    def capture_revalidation_statement(
        _conn: object,
        _cursor: object,
        statement: str,
        _parameters: object,
        _context: object,
        _executemany: object,
    ) -> None:
        revalidation_statements.append(statement)

    event.listen(engine.sync_engine, "before_cursor_execute", capture_revalidation_statement)
    try:
        revalidated = await retriever.reload(
            snapshot=snapshot,
            identities=(
                RetrievalMaterialIdentity(
                    chunk_id=allowed_chunk_id,
                    source_id=allowed_source_id,
                    resource_id=allowed_resource_id,
                ),
                RetrievalMaterialIdentity(
                    chunk_id=allowed_chunk_id,
                    source_id=restricted_source_id,
                    resource_id=allowed_resource_id,
                ),
                RetrievalMaterialIdentity(
                    chunk_id=old_chunk_id,
                    source_id=allowed_source_id,
                    resource_id=allowed_resource_id,
                ),
                RetrievalMaterialIdentity(
                    chunk_id=revoked_chunk_id,
                    source_id=revoked_source_id,
                    resource_id=revoked_resource_id,
                ),
            ),
        )
    finally:
        event.remove(
            engine.sync_engine,
            "before_cursor_execute",
            capture_revalidation_statement,
        )
    assert [material.chunk_id for material in revalidated] == [allowed_chunk_id]
    assert revalidated[0].text == "Allowed launch summary"
    assert revalidated[0].source_locator == f"docx://allowed-{suffix}"
    material_queries = [
        statement
        for statement in revalidation_statements
        if "content_text" in statement.casefold()
    ]
    assert len(material_queries) == 1
    material_query = material_queries[0].casefold()
    assert all(
        predicate in material_query
        for predicate in (
            "principal_acl_epochs",
            "acl_check_runs",
            "acl_check_entries",
            "eligible.chunk_id = requested.chunk_id",
            "eligible.source_id = requested.source_id",
            "eligible.resource_id = requested.resource_id",
        )
    )

    rerank_gateway = CapturingRerankGateway(allowed_chunk_id)
    hits = await StructuredReranker(rerank_gateway).rerank(
        RerankRequest(
            request_id=uuid4(),
            tenant_key=tenant_key,
            task_id=uuid4(),
            model_name="approved-reranker-v1",
            credential_id=credential_id,
            prompt_template_version="rerank@1",
            query=SecretStr("secret launch"),
            candidates=fused,
            budget=ModelBudget(
                max_input_tokens=10_000,
                max_output_tokens=1_000,
                max_cost_usd=Decimal("1.00"),
                max_wall_seconds=30,
            ),
        )
    )
    assert [hit.chunk_id for hit in hits] == [allowed_chunk_id]
    rerank_prompt = rerank_gateway.requests[0].prompt.get_secret_value()
    assert "restricted" not in rerank_prompt.casefold()
    assert str(restricted_resource_id) not in rerank_prompt

    first_key = build_retrieval_cache_key(
        snapshot=snapshot,
        index_generation=result.index_generation,
        embedding_model="embed-approved-v1",
        embedding_dimensions=3,
        query="secret launch",
        retrieval_policy_version="hybrid-rrf-k60@1",
        reranker_model="approved-reranker-v1",
        reranker_template_version="rerank@1",
    )
    assert "restricted" not in first_key
    cache = {first_key: hits}
    assert all(
        "restricted" not in hit.text.casefold()
        and hit.resource_id != restricted_resource_id
        for cached_hits in cache.values()
        for hit in cached_hits
    )
    plan = await retriever.explain_vector(
        snapshot=snapshot,
        query_embedding=(1.0, 0.0, 0.0),
        embedding_model="embed-approved-v1",
        embedding_dimensions=3,
    )
    assert "hnsw" not in plan.casefold()
    assert "ivfflat" not in plan.casefold()

    async with session_factory() as session, session.begin():
        session.add(
            _chunk(
                tenant_key=tenant_key,
                source_revision_id=allowed_revision_id,
                chunk_id=uuid4(),
                text="Allowed launch appendix",
                lexemes="allowed launch appendix",
                embedding=[0.80, 0.20, 0.0],
            )
        )
    refreshed = await retriever.search(
        snapshot=snapshot,
        query="secret launch",
        query_embedding=(1.0, 0.0, 0.0),
        embedding_model="embed-approved-v1",
        embedding_dimensions=3,
    )
    refreshed_key = build_retrieval_cache_key(
        snapshot=snapshot,
        index_generation=refreshed.index_generation,
        embedding_model="embed-approved-v1",
        embedding_dimensions=3,
        query="secret launch",
        retrieval_policy_version="hybrid-rrf-k60@1",
        reranker_model="approved-reranker-v1",
        reranker_template_version="rerank@1",
    )
    assert refreshed.index_generation > result.index_generation
    assert refreshed_key != first_key
    with pytest.raises(StaleRetrievalGeneration):
        await retriever.reload(
            snapshot=snapshot,
            identities=(
                RetrievalMaterialIdentity(
                    chunk_id=allowed_chunk_id,
                    source_id=allowed_source_id,
                    resource_id=allowed_resource_id,
                ),
            ),
            expected_generation=result.index_generation,
        )

    async with session_factory() as session, session.begin():
        await session.execute(
            update(Source)
            .where(
                Source.tenant_key == tenant_key,
                Source.source_id == allowed_source_id,
            )
            .values(source_locator=f"docx://allowed-moved-{suffix}")
        )
    relocated = await retriever.search(
        snapshot=snapshot,
        query="secret launch",
        query_embedding=(1.0, 0.0, 0.0),
        embedding_model="embed-approved-v1",
        embedding_dimensions=3,
    )
    assert relocated.index_generation > refreshed.index_generation
    assert all(
        candidate.source_locator == f"docx://allowed-moved-{suffix}"
        for candidate in (*relocated.lexical, *relocated.vector)
    )
    relocated_material = await retriever.reload(
        snapshot=snapshot,
        identities=(
            RetrievalMaterialIdentity(
                chunk_id=allowed_chunk_id,
                source_id=allowed_source_id,
                resource_id=allowed_resource_id,
            ),
        ),
    )
    assert relocated_material[0].source_locator == f"docx://allowed-moved-{suffix}"

    relocated_key = build_retrieval_cache_key(
        snapshot=snapshot,
        index_generation=relocated.index_generation,
        embedding_model="embed-approved-v1",
        embedding_dimensions=3,
        query="secret launch",
        retrieval_policy_version="hybrid-rrf-k60@1",
        reranker_model="approved-reranker-v1",
        reranker_template_version="rerank@1",
    )
    async with session_factory() as session, session.begin():
        await session.execute(
            update(SourceSyncState)
            .where(
                SourceSyncState.tenant_key == tenant_key,
                SourceSyncState.source_id == allowed_source_id,
            )
            .values(sync_status="blocked", last_error_code="SOURCE_UNAVAILABLE")
        )
    unavailable = await retriever.search(
        snapshot=snapshot,
        query="secret launch",
        query_embedding=(1.0, 0.0, 0.0),
        embedding_model="embed-approved-v1",
        embedding_dimensions=3,
    )
    unavailable_key = build_retrieval_cache_key(
        snapshot=snapshot,
        index_generation=unavailable.index_generation,
        embedding_model="embed-approved-v1",
        embedding_dimensions=3,
        query="secret launch",
        retrieval_policy_version="hybrid-rrf-k60@1",
        reranker_model="approved-reranker-v1",
        reranker_template_version="rerank@1",
    )
    assert unavailable.index_generation > relocated.index_generation
    assert unavailable.lexical == ()
    assert unavailable.vector == ()
    assert (
        await retriever.reload(
            snapshot=snapshot,
            identities=(
                RetrievalMaterialIdentity(
                    chunk_id=allowed_chunk_id,
                    source_id=allowed_source_id,
                    resource_id=allowed_resource_id,
                ),
            ),
        )
        == ()
    )
    assert unavailable_key != relocated_key

    async with session_factory() as session, session.begin():
        await session.execute(
            update(SourceSyncState)
            .where(
                SourceSyncState.tenant_key == tenant_key,
                SourceSyncState.source_id == allowed_source_id,
            )
            .values(sync_status="succeeded", last_error_code=None)
        )

    statements: list[str] = []

    def capture_statement(
        _conn: object,
        _cursor: object,
        statement: str,
        _parameters: object,
        _context: object,
        _executemany: object,
    ) -> None:
        statements.append(statement)

    event.listen(engine.sync_engine, "before_cursor_execute", capture_statement)
    try:
        empty_snapshot = snapshot.model_copy(
            update={
                "snapshot_id": empty_snapshot_id,
                "allowed_resource_ids": frozenset(),
                "fingerprint": empty_fingerprint,
            }
        )
        empty_result = await retriever.search(
            snapshot=empty_snapshot,
            query="secret launch",
            query_embedding=(1.0, 0.0, 0.0),
            embedding_model="embed-approved-v1",
            embedding_dimensions=3,
        )
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", capture_statement)
    assert empty_result.lexical == ()
    assert empty_result.vector == ()
    assert not any("chunks" in statement.casefold() for statement in statements)

    async with session_factory() as session, session.begin():
        await session.execute(
            update(PrincipalACLEpoch)
            .where(
                PrincipalACLEpoch.tenant_key == tenant_key,
                PrincipalACLEpoch.principal_id == user_id,
            )
            .values(acl_epoch=8)
        )
    try:
        try:
            await retriever.search(
                snapshot=snapshot,
                query="secret launch",
                query_embedding=(1.0, 0.0, 0.0),
                embedding_model="embed-approved-v1",
                embedding_dimensions=3,
            )
        except StaleRetrievalSnapshot as error:
            assert error.safe_error_code == "STALE_ACL_EPOCH"
        else:
            raise AssertionError("stale retrieval snapshot must fail closed")
        try:
            await retriever.reload(
                snapshot=snapshot,
                identities=(
                    RetrievalMaterialIdentity(
                        chunk_id=allowed_chunk_id,
                        source_id=allowed_source_id,
                        resource_id=allowed_resource_id,
                    ),
                ),
            )
        except StaleRetrievalSnapshot as error:
            assert error.safe_error_code == "STALE_ACL_EPOCH"
        else:
            raise AssertionError("stale revalidation snapshot must fail closed")
    finally:
        await engine.dispose()


def test_acl_filters_before_both_top40_branches_and_cache_identity() -> None:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    try:
        command.upgrade(Config("alembic.ini"), "head")
        asyncio.run(_exercise_acl_first_search())
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_0006_schema_and_roundtrip_preserve_explicit_audit_and_generation() -> None:
    with temporary_test_database_url(
        _test_database_url(),
        "gtm_retrieval_roundtrip",
    ) as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        try:
            command.upgrade(Config("alembic.ini"), "head")
            engine = create_async_engine(database_url)

            async def inspect_schema() -> None:
                async with engine.connect() as connection:
                    tables, model_columns, model_checks = await connection.run_sync(
                        lambda sync_connection: (
                            set(inspect(sync_connection).get_table_names()),
                            {
                                column["name"]: column
                                for column in inspect(sync_connection).get_columns(
                                    "model_runs"
                                )
                            },
                            {
                                constraint["name"]
                                for constraint in inspect(
                                    sync_connection
                                ).get_check_constraints("model_runs")
                            },
                        )
                    )
                assert "knowledge_index_state" in tables
                assert {
                    "model_revision",
                    "latency_ms",
                    "structured_output_valid",
                    "safe_error_code",
                }.issubset(model_columns)
                cost_type = model_columns["cost_usd"]["type"]
                assert cost_type.precision == 24
                assert cost_type.scale == 12
                assert {
                    "ck_model_runs_model_run_finished_after_started",
                    "ck_model_runs_model_run_terminal_consistency",
                }.issubset(model_checks)

            asyncio.run(inspect_schema())
            asyncio.run(engine.dispose())
            command.downgrade(Config("alembic.ini"), "0005_knowledge_qa")
            command.upgrade(Config("alembic.ini"), "head")
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous
