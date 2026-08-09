import asyncio
import hashlib
import json
import os
from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

from alembic import command
from alembic.config import Config
from sqlalchemy import update
from sqlalchemy.ext.asyncio import create_async_engine

from app.channel.cards.qa import build_qa_card
from app.connectors.contracts import SourceTier
from app.db.models.evidence import Chunk, Source, SourceRevision, SourceSyncState
from app.db.models.identity import Principal, PrincipalACLEpoch, Resource, Tenant
from app.db.session import create_session_factory, require_test_database_url
from app.identity.access_snapshot import (
    DatabaseRetrievalAccessSnapshotService,
    PermissionTarget,
)
from app.identity.contracts import AccessContext
from app.models.contracts import ModelBudget, ModelRequest
from app.retrieval.contracts import AnswerDraft, AnswerOutcome, AnswerSentence, RetrievalHit
from app.retrieval.sufficiency import EvidenceBundle, EvidenceItem
from app.validation.citations import (
    CitationVerificationRequest,
    CitationVerifier,
    DatabaseCitationMaterialStore,
    EntailmentOutput,
)
from tests.integration.database_utils import temporary_test_database_url

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@"
    "127.0.0.1:55433/gtm_agent_test"
)
NOW = datetime(2026, 7, 30, 23, 30, tzinfo=UTC)


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


def _hash(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


class AllowPermissionChecker:
    async def check_view(
        self,
        target: PermissionTarget,
        access: AccessContext,
    ) -> bool:
        return True


class MustNotCallGateway:
    def __init__(self) -> None:
        self.calls: list[ModelRequest] = []

    async def generate_structured(
        self,
        request: ModelRequest,
        output_type: type[EntailmentOutput],
    ) -> EntailmentOutput:
        self.calls.append(request)
        raise AssertionError("revoked citation must fail before the model call")


async def _exercise_revocation(database_url: str) -> None:
    engine = create_async_engine(database_url)
    session_factory = create_session_factory(engine)
    tenant_key = f"citation-revoke-{uuid4().hex[:8]}"
    tenant_id = uuid4()
    user_id = uuid4()
    credential_id = uuid4()
    resource_id = uuid4()
    source_id = uuid4()
    revision_id = uuid4()
    chunk_id = uuid4()
    citation_handle = uuid4()
    task_id = uuid4()
    sentence_id = uuid4()
    text = "Approved revenue was USD 1,200 in 2025."
    span = {
        "span_kind": "docx",
        "document_id": "doc-revoked",
        "block_id": "block-1",
        "char_start": 0,
        "char_end": len(text),
    }
    locator = {
        "source_locator": "https://feishu.private/doc-revoked",
        "spans": [span],
    }
    async with session_factory() as session, session.begin():
        session.add(
            Tenant(
                tenant_key=tenant_key,
                tenant_id=tenant_id,
                display_name="Citation revoke tenant",
                active=True,
            )
        )
        await session.flush()
        session.add_all(
            [
                Principal(
                    tenant_key=tenant_key,
                    principal_id=user_id,
                    kind="user",
                    external_key=f"user-{user_id}",
                    active=True,
                    row_version=1,
                ),
                Resource(
                    tenant_key=tenant_key,
                    resource_id=resource_id,
                    connector_name="feishu_docx",
                    external_id="docx:doc-revoked",
                    resource_type="feishu_docx",
                    status="active",
                    row_version=1,
                ),
            ]
        )
        await session.flush()
        session.add(
            PrincipalACLEpoch(
                tenant_key=tenant_key,
                principal_id=user_id,
                acl_epoch=3,
                updated_at=NOW,
            )
        )
        session.add(
            Source(
                tenant_key=tenant_key,
                source_id=source_id,
                connector_name="feishu_docx",
                external_id="doc-revoked",
                source_locator="https://feishu.private/doc-revoked",
                source_tier="T1",
                resource_id=resource_id,
                root_source_id=None,
                status="active",
                acl_lineage={},
            )
        )
        await session.flush()
        session.add(
            SourceRevision(
                tenant_key=tenant_key,
                source_revision_id=revision_id,
                source_id=source_id,
                revision_fingerprint=_hash("native-revision-1"),
                source_hash=_hash(text),
                native_revision="1",
                modified_at=NOW,
                event_time=NOW,
                captured_at=NOW,
                status="active",
                media_type="application/vnd.feishu.docx+json",
                artifact_key=None,
            )
        )
        await session.flush()
        session.add_all(
            [
                SourceSyncState(
                    tenant_key=tenant_key,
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
                ),
                Chunk(
                    tenant_key=tenant_key,
                    chunk_id=chunk_id,
                    source_revision_id=revision_id,
                    status="active",
                    locator=locator,
                    heading="Revenue",
                    spans=[span],
                    locator_hash=_hash(
                        json.dumps(locator, sort_keys=True, separators=(",", ":"))
                    ),
                    content_hash=_hash(text),
                    content_text=text,
                    title_lexemes="revenue",
                    body_lexemes="approved revenue usd 1200 2025",
                    untrusted_content=True,
                ),
            ]
        )

    access = AccessContext(
        tenant_key=tenant_key,
        tenant_id=tenant_id,
        user_id=user_id,
        chat_principal_id=None,
        credential_id=credential_id,
        acl_epoch=3,
    )
    snapshot_service = DatabaseRetrievalAccessSnapshotService(
        session_factory,
        permission_checker=AllowPermissionChecker(),
    )
    old_snapshot = await snapshot_service.create(access)
    assert old_snapshot.allowed_resource_ids == frozenset({resource_id})
    item = EvidenceItem(
        citation_handle=citation_handle,
        hit=RetrievalHit(
            chunk_id=chunk_id,
            source_id=source_id,
            resource_id=resource_id,
            text=text,
            source_locator="https://feishu.private/doc-revoked",
            event_time=NOW,
            captured_at=NOW,
            source_tier=SourceTier.T1,
            lexical_score=1,
            vector_score=1,
            rerank_score=1,
        ),
        supported_facets=("revenue",),
        current=True,
        active=True,
        authorized=True,
        numeric_grounded=True,
        conflicting_facets=(),
    )
    bundle = EvidenceBundle.from_snapshot(
        round_number=1,
        snapshot=old_snapshot,
        items=(item,),
    )
    draft = AnswerDraft(
        task_id=task_id,
        outcome=AnswerOutcome.ANSWER,
        sentences=(
            AnswerSentence(
                sentence_id=sentence_id,
                text=text,
                impact="high",
                facet_ids=("revenue",),
                citation_ids=(citation_handle,),
            ),
        ),
        missing_facets=(),
        generated_at=NOW,
    )

    async with session_factory() as session, session.begin():
        await session.execute(
            update(Resource)
            .where(
                Resource.tenant_key == tenant_key,
                Resource.resource_id == resource_id,
            )
            .values(status="revoked", row_version=Resource.row_version + 1)
        )

    gateway = MustNotCallGateway()
    verifier = CitationVerifier(
        snapshot_provider=snapshot_service,
        material_store=DatabaseCitationMaterialStore(session_factory),
        gateway=gateway,
    )
    result = await verifier.verify(
        CitationVerificationRequest(
            request_id=uuid4(),
            access=access,
            draft=draft,
            bundle=bundle,
            model_name="entailment-approved-v1",
            credential_id=uuid4(),
            prompt_template_version="citation-entailment@1",
            budget=ModelBudget(
                max_input_tokens=4_000,
                max_output_tokens=500,
                max_cost_usd=Decimal("0.25"),
                max_wall_seconds=20,
            ),
        )
    )

    assert gateway.calls == []
    assert result.verification.outcome is AnswerOutcome.REFUSAL
    assert result.verification.publishable is False
    assert result.citations == ()
    card_dump = build_qa_card(result).model_dump_json()
    assert "doc-revoked" not in card_dump
    assert "USD 1,200" not in card_dump
    await engine.dispose()


def test_resource_revoked_after_answer_generation_fails_current_db_verification() -> None:
    with temporary_test_database_url(
        _test_database_url(),
        "gtm_citation_revoke",
    ) as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        try:
            command.upgrade(Config("alembic.ini"), "head")
            asyncio.run(_exercise_revocation(database_url))
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous
