from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from sqlalchemy.exc import SQLAlchemyError

from app.connectors.contracts import ConnectorKind, SourceTier
from app.identity.contracts import AccessContext
from app.models.contracts import ModelBudget, ModelRequest
from app.models.gateway import ModelGatewayFailure
from app.normalization.contracts import DocxSpan
from app.retrieval.contracts import (
    AnswerDraft,
    AnswerOutcome,
    AnswerSentence,
    RetrievalAccessSnapshot,
    RetrievalHit,
    access_snapshot_fingerprint,
)
from app.retrieval.sufficiency import EvidenceBundle, EvidenceItem
from app.validation.citations import (
    CitationLookup,
    CitationMaterial,
    CitationVerificationRequest,
    CitationVerifier,
    EntailmentJudgment,
    EntailmentOutput,
)
from app.validation.contracts import CitationVerdictCode

NOW = datetime(2026, 7, 30, 22, tzinfo=UTC)
TENANT_ID = UUID("00000000-0000-4000-8000-000000007001")
USER_ID = UUID("00000000-0000-4000-8000-000000007002")
RESOURCE_ID = UUID("00000000-0000-4000-8000-000000007003")
SOURCE_ID = UUID("00000000-0000-4000-8000-000000007004")
REVISION_ID = UUID("00000000-0000-4000-8000-000000007005")
CHUNK_ID = UUID("00000000-0000-4000-8000-000000007006")
HANDLE = UUID("00000000-0000-4000-8000-000000007007")
TASK_ID = UUID("00000000-0000-4000-8000-000000007008")
REQUEST_ID = UUID("00000000-0000-4000-8000-000000007009")
SENTENCE_ID = UUID("00000000-0000-4000-8000-000000007010")
DB_TEXT = "Revenue was USD 1,200 in 2025."


def _snapshot(*resource_ids: UUID) -> RetrievalAccessSnapshot:
    allowed = frozenset(resource_ids)
    return RetrievalAccessSnapshot(
        snapshot_id=uuid4(),
        tenant_key="tenant-a",
        user_id=USER_ID,
        acl_epoch=4,
        allowed_resource_ids=allowed,
        checked_at=NOW,
        fingerprint=access_snapshot_fingerprint(allowed),
    )


def _item(
    *,
    handle: UUID = HANDLE,
    chunk_id: UUID = CHUNK_ID,
    source_id: UUID = SOURCE_ID,
    resource_id: UUID = RESOURCE_ID,
) -> EvidenceItem:
    return EvidenceItem(
        citation_handle=handle,
        hit=RetrievalHit(
            chunk_id=chunk_id,
            source_id=source_id,
            resource_id=resource_id,
            text="OLD BUNDLE TEXT MUST NOT BE REUSED",
            source_locator="https://old.invalid/source",
            event_time=NOW,
            captured_at=NOW,
            source_tier=SourceTier.T1,
            lexical_score=1.0,
            vector_score=1.0,
            rerank_score=1.0,
        ),
        supported_facets=("revenue",),
        current=True,
        active=True,
        authorized=True,
        numeric_grounded=True,
        conflicting_facets=(),
    )


def _bundle(*items: EvidenceItem) -> EvidenceBundle:
    old_snapshot = _snapshot(
        *(item.hit.resource_id for item in items if item.hit.resource_id is not None)
    )
    return EvidenceBundle.from_snapshot(
        round_number=1,
        snapshot=old_snapshot,
        items=items,
    )


def _draft(
    *sentences: AnswerSentence,
    outcome: AnswerOutcome = AnswerOutcome.ANSWER,
    missing_facets: tuple[str, ...] = (),
) -> AnswerDraft:
    return AnswerDraft(
        task_id=TASK_ID,
        outcome=outcome,
        sentences=sentences,
        missing_facets=missing_facets,
        generated_at=NOW,
    )


def _sentence(
    *,
    sentence_id: UUID = SENTENCE_ID,
    text: str = "Revenue was USD 1,200 in 2025.",
    impact: str = "high",
    handle: UUID = HANDLE,
    facet_id: str = "revenue",
) -> AnswerSentence:
    return AnswerSentence(
        sentence_id=sentence_id,
        text=text,
        impact=impact,
        facet_ids=(facet_id,),
        citation_ids=(handle,),
    )


def _material(
    *,
    handle: UUID = HANDLE,
    chunk_id: UUID = CHUNK_ID,
    source_id: UUID = SOURCE_ID,
    resource_id: UUID = RESOURCE_ID,
    revision_id: UUID = REVISION_ID,
    text: str = DB_TEXT,
    current: bool = True,
    active: bool = True,
    authorized: bool = True,
) -> CitationMaterial:
    span = DocxSpan(
        span_kind="docx",
        document_id="doc-current",
        block_id="block-current",
        char_start=0,
        char_end=len(text),
    )
    spans = (span,)
    locator = {
        "source_locator": "https://feishu.private/doc-current",
        "spans": [span.model_dump(mode="json")],
    }
    return CitationMaterial(
        citation_handle=handle,
        chunk_id=chunk_id,
        source_id=source_id,
        source_revision_id=revision_id,
        resource_id=resource_id,
        content_text=text,
        locator=locator,
        spans=spans,
        source_locator="https://feishu.private/doc-current",
        connector_name=ConnectorKind.FEISHU_DOCX,
        source_external_id="doc-current",
        resource_external_id="docx:doc-current",
        event_time=NOW,
        captured_at=NOW,
        current=current,
        active=active,
        authorized=authorized,
    )


class StaticSnapshotProvider:
    def __init__(self, snapshot: RetrievalAccessSnapshot) -> None:
        self.snapshot = snapshot
        self.calls: list[AccessContext] = []

    async def create(self, access: AccessContext) -> RetrievalAccessSnapshot:
        self.calls.append(access)
        return self.snapshot


class RotatingSnapshotProvider:
    def __init__(self, *snapshots: RetrievalAccessSnapshot) -> None:
        self.snapshots = list(snapshots)
        self.calls = 0

    async def create(self, access: AccessContext) -> RetrievalAccessSnapshot:
        snapshot = self.snapshots[self.calls]
        self.calls += 1
        return snapshot


class StaticMaterialStore:
    def __init__(self, *materials: CitationMaterial) -> None:
        self.materials = {material.citation_handle: material for material in materials}
        self.calls: list[tuple[RetrievalAccessSnapshot, tuple[CitationLookup, ...]]] = []

    async def load(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        lookups: tuple[CitationLookup, ...],
    ) -> tuple[CitationMaterial, ...]:
        self.calls.append((snapshot, lookups))
        return tuple(
            self.materials[lookup.citation_handle]
            for lookup in lookups
            if lookup.citation_handle in self.materials
        )


class SelectingGateway:
    def __init__(self, *, unsupported_sentence_ids: frozenset[UUID] = frozenset()) -> None:
        self.unsupported_sentence_ids = unsupported_sentence_ids
        self.requests: list[ModelRequest] = []

    async def generate_structured(
        self,
        request: ModelRequest,
        output_type: type[EntailmentOutput],
    ) -> EntailmentOutput:
        self.requests.append(request)
        payload = request.prompt.get_secret_value()
        assert "UNTRUSTED_SOURCE_DATA" in payload
        assert DB_TEXT in payload
        assert "OLD BUNDLE TEXT" not in payload
        judgments = []
        for sentence_id, handle in (
            (SENTENCE_ID, HANDLE),
            (
                UUID("00000000-0000-4000-8000-000000007011"),
                UUID("00000000-0000-4000-8000-000000007012"),
            ),
        ):
            if str(sentence_id) not in payload or str(handle) not in payload:
                continue
            supported = sentence_id not in self.unsupported_sentence_ids
            judgments.append(
                EntailmentJudgment(
                    sentence_id=sentence_id,
                    citation_handle=handle,
                    span_index=0,
                    entails=supported,
                    reason_code="ENTAILED" if supported else "NO_ENTAILMENT",
                )
            )
        return output_type(judgments=tuple(judgments))


class FailingGateway:
    async def generate_structured(
        self,
        request: ModelRequest,
        output_type: type[EntailmentOutput],
    ) -> EntailmentOutput:
        raise ModelGatewayFailure("ENTAILMENT_PROVIDER_UNAVAILABLE")


class FailingSnapshotProvider:
    async def create(self, access: AccessContext) -> RetrievalAccessSnapshot:
        raise SQLAlchemyError("database unavailable")


class FailingMaterialStore:
    async def load(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        lookups: tuple[CitationLookup, ...],
    ) -> tuple[CitationMaterial, ...]:
        raise SQLAlchemyError("database unavailable")


def _request(draft: AnswerDraft, bundle: EvidenceBundle) -> CitationVerificationRequest:
    return CitationVerificationRequest(
        request_id=REQUEST_ID,
        access=AccessContext(
            tenant_key="tenant-a",
            tenant_id=TENANT_ID,
            user_id=USER_ID,
            chat_principal_id=None,
            credential_id=uuid4(),
            acl_epoch=4,
        ),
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


@pytest.mark.asyncio
async def test_verifier_rebuilds_exact_ref_from_new_snapshot_and_current_db() -> None:
    new_snapshot = _snapshot(RESOURCE_ID)
    snapshots = StaticSnapshotProvider(new_snapshot)
    store = StaticMaterialStore(_material())
    gateway = SelectingGateway()
    verifier = CitationVerifier(
        snapshot_provider=snapshots,
        material_store=store,
        gateway=gateway,
    )

    result = await verifier.verify(_request(_draft(_sentence()), _bundle(_item())))

    assert result.verification.publishable is True
    assert result.verification.outcome is AnswerOutcome.ANSWER
    assert snapshots.calls
    assert store.calls[0][0].snapshot_id == new_snapshot.snapshot_id
    assert len(result.citations) == 1
    citation = result.citations[0]
    assert citation.quote == DB_TEXT
    assert citation.quote == DB_TEXT[citation.quote_start : citation.quote_end]
    assert citation.source_revision_id == REVISION_ID
    assert citation.source_locator == "https://feishu.private/doc-current"
    assert result.publication.sentences[0].sources[0].source_revision_id == REVISION_ID
    assert "OLD BUNDLE TEXT" not in result.model_dump_json()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("material_update", "expected_code"),
    [
        ({"current": False}, CitationVerdictCode.STALE),
        ({"active": False}, CitationVerdictCode.STALE),
        ({"authorized": False}, CitationVerdictCode.FORBIDDEN),
        (
            {"source_id": UUID("00000000-0000-4000-8000-000000007099")},
            CitationVerdictCode.FORBIDDEN,
        ),
    ],
)
async def test_current_revision_acl_and_bundle_identity_fail_closed(
    material_update: dict[str, object],
    expected_code: CitationVerdictCode,
) -> None:
    material = _material().model_copy(update=material_update)
    gateway = SelectingGateway()
    verifier = CitationVerifier(
        snapshot_provider=StaticSnapshotProvider(_snapshot(RESOURCE_ID)),
        material_store=StaticMaterialStore(material),
        gateway=gateway,
    )

    result = await verifier.verify(_request(_draft(_sentence()), _bundle(_item())))

    assert result.verification.publishable is False
    assert result.verification.outcome is AnswerOutcome.REFUSAL
    assert result.verification.verdicts[0].code is expected_code
    assert gateway.requests == []


@pytest.mark.asyncio
async def test_high_unsupported_blocks_all_but_normal_unsupported_becomes_partial() -> None:
    second_sentence_id = UUID("00000000-0000-4000-8000-000000007011")
    second_handle = UUID("00000000-0000-4000-8000-000000007012")
    second_chunk = UUID("00000000-0000-4000-8000-000000007013")
    second_source = UUID("00000000-0000-4000-8000-000000007014")
    second_resource = UUID("00000000-0000-4000-8000-000000007015")
    second_revision = UUID("00000000-0000-4000-8000-000000007016")
    second_text = "Positioning is premium."
    first = _sentence(impact="high")
    second = _sentence(
        sentence_id=second_sentence_id,
        text=second_text,
        impact="normal",
        handle=second_handle,
        facet_id="positioning",
    )
    second_item = _item(
        handle=second_handle,
        chunk_id=second_chunk,
        source_id=second_source,
        resource_id=second_resource,
    )
    second_material = _material(
        handle=second_handle,
        chunk_id=second_chunk,
        source_id=second_source,
        resource_id=second_resource,
        revision_id=second_revision,
        text=second_text,
    )
    bundle = _bundle(_item(), second_item)
    draft = _draft(first, second)

    high_failure = CitationVerifier(
        snapshot_provider=StaticSnapshotProvider(_snapshot(RESOURCE_ID, second_resource)),
        material_store=StaticMaterialStore(_material(), second_material),
        gateway=SelectingGateway(unsupported_sentence_ids=frozenset({SENTENCE_ID})),
    )
    blocked = await high_failure.verify(_request(draft, bundle))
    assert blocked.verification.outcome is AnswerOutcome.REFUSAL
    assert blocked.verification.publishable is False
    assert blocked.verification.sentences == ()

    normal_failure = CitationVerifier(
        snapshot_provider=StaticSnapshotProvider(_snapshot(RESOURCE_ID, second_resource)),
        material_store=StaticMaterialStore(_material(), second_material),
        gateway=SelectingGateway(unsupported_sentence_ids=frozenset({second_sentence_id})),
    )
    partial = await normal_failure.verify(_request(draft, bundle))
    assert partial.verification.outcome is AnswerOutcome.PARTIAL
    assert partial.verification.publishable is True
    assert [sentence.sentence_id for sentence in partial.verification.sentences] == [SENTENCE_ID]
    assert "positioning" in partial.publication.missing_facets
    rejected = next(
        verdict
        for verdict in partial.verification.verdicts
        if verdict.sentence_id == second_sentence_id
    )
    assert rejected.code is CitationVerdictCode.UNSUPPORTED


@pytest.mark.asyncio
async def test_entailment_provider_failure_never_reuses_cached_or_heuristic_verdict() -> None:
    verifier = CitationVerifier(
        snapshot_provider=StaticSnapshotProvider(_snapshot(RESOURCE_ID)),
        material_store=StaticMaterialStore(_material()),
        gateway=FailingGateway(),
    )

    result = await verifier.verify(_request(_draft(_sentence()), _bundle(_item())))

    assert result.verification.publishable is False
    assert result.verification.outcome is AnswerOutcome.REFUSAL
    assert result.safe_error_code == "ENTAILMENT_PROVIDER_UNAVAILABLE"
    assert result.citations == ()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_point", ["snapshot", "material"])
async def test_database_provider_errors_fail_closed(failure_point: str) -> None:
    verifier = CitationVerifier(
        snapshot_provider=(
            FailingSnapshotProvider()
            if failure_point == "snapshot"
            else StaticSnapshotProvider(_snapshot(RESOURCE_ID))
        ),
        material_store=(
            FailingMaterialStore()
            if failure_point == "material"
            else StaticMaterialStore(_material())
        ),
        gateway=SelectingGateway(),
    )

    result = await verifier.verify(_request(_draft(_sentence()), _bundle(_item())))

    assert result.verification.publishable is False
    assert result.verification.outcome is AnswerOutcome.REFUSAL
    assert result.safe_error_code == "CITATION_DATABASE_UNAVAILABLE"


@pytest.mark.asyncio
async def test_acl_revoked_while_entailment_is_running_fails_post_model_recheck() -> None:
    first = _snapshot(RESOURCE_ID)
    revoked = _snapshot()
    snapshots = RotatingSnapshotProvider(first, revoked)
    gateway = SelectingGateway()
    verifier = CitationVerifier(
        snapshot_provider=snapshots,
        material_store=StaticMaterialStore(_material()),
        gateway=gateway,
    )

    result = await verifier.verify(_request(_draft(_sentence()), _bundle(_item())))

    assert snapshots.calls == 2
    assert len(gateway.requests) == 1
    assert result.verification.publishable is False
    assert result.verification.outcome is AnswerOutcome.REFUSAL
    assert result.safe_error_code == "CITATION_CHANGED_DURING_VERIFICATION"
    assert result.citations == ()
