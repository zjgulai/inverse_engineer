from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

import pytest

from app.connectors.contracts import ConnectorKind, SourceTier
from app.identity.contracts import AccessContext
from app.models.contracts import ModelBudget, ModelRequest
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

NOW = datetime(2026, 7, 30, 23, tzinfo=UTC)
USER_ID = UUID("00000000-0000-4000-8000-000000007201")
RESOURCE_ID = UUID("00000000-0000-4000-8000-000000007202")
SOURCE_ID = UUID("00000000-0000-4000-8000-000000007203")
REVISION_ID = UUID("00000000-0000-4000-8000-000000007204")
CHUNK_ID = UUID("00000000-0000-4000-8000-000000007205")
HANDLE = UUID("00000000-0000-4000-8000-000000007206")
SENTENCE_ID = UUID("00000000-0000-4000-8000-000000007207")


def _snapshot() -> RetrievalAccessSnapshot:
    allowed = frozenset({RESOURCE_ID})
    return RetrievalAccessSnapshot(
        snapshot_id=uuid4(),
        tenant_key="tenant-numeric",
        user_id=USER_ID,
        acl_epoch=1,
        allowed_resource_ids=allowed,
        checked_at=NOW,
        fingerprint=access_snapshot_fingerprint(allowed),
    )


class SnapshotProvider:
    async def create(self, access: AccessContext) -> RetrievalAccessSnapshot:
        return _snapshot()


class MaterialStore:
    def __init__(self, quote: str) -> None:
        self.quote = quote

    async def load(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        lookups: tuple[CitationLookup, ...],
    ) -> tuple[CitationMaterial, ...]:
        span = DocxSpan(
            span_kind="docx",
            document_id="doc-numeric",
            block_id="block-1",
            char_start=0,
            char_end=len(self.quote),
        )
        return (
            CitationMaterial(
                citation_handle=HANDLE,
                chunk_id=CHUNK_ID,
                source_id=SOURCE_ID,
                source_revision_id=REVISION_ID,
                resource_id=RESOURCE_ID,
                content_text=self.quote,
                locator={
                    "source_locator": "https://feishu.private/doc-numeric",
                    "spans": [span.model_dump(mode="json")],
                },
                spans=(span,),
                source_locator="https://feishu.private/doc-numeric",
                connector_name=ConnectorKind.FEISHU_DOCX,
                source_external_id="doc-numeric",
                resource_external_id="docx:doc-numeric",
                event_time=NOW,
                captured_at=NOW,
                current=True,
                active=True,
                authorized=True,
            ),
        )


class CountingGateway:
    def __init__(self) -> None:
        self.calls: list[ModelRequest] = []

    async def generate_structured(
        self,
        request: ModelRequest,
        output_type: type[EntailmentOutput],
    ) -> EntailmentOutput:
        self.calls.append(request)
        return output_type(
            judgments=(
                EntailmentJudgment(
                    sentence_id=SENTENCE_ID,
                    citation_handle=HANDLE,
                    span_index=0,
                    entails=True,
                    reason_code="ENTAILED",
                ),
            )
        )


def _request(sentence_text: str) -> CitationVerificationRequest:
    snapshot = _snapshot()
    bundle = EvidenceBundle.from_snapshot(
        round_number=1,
        snapshot=snapshot,
        items=(
            EvidenceItem(
                citation_handle=HANDLE,
                hit=RetrievalHit(
                    chunk_id=CHUNK_ID,
                    source_id=SOURCE_ID,
                    resource_id=RESOURCE_ID,
                    text="old numeric text",
                    source_locator="https://old.invalid",
                    event_time=NOW,
                    captured_at=NOW,
                    source_tier=SourceTier.T1,
                    lexical_score=1,
                    vector_score=1,
                    rerank_score=1,
                ),
                supported_facets=("metric",),
                current=True,
                active=True,
                authorized=True,
                numeric_grounded=True,
                conflicting_facets=(),
            ),
        ),
    )
    return CitationVerificationRequest(
        request_id=uuid4(),
        access=AccessContext(
            tenant_key="tenant-numeric",
            tenant_id=uuid4(),
            user_id=USER_ID,
            chat_principal_id=None,
            credential_id=uuid4(),
            acl_epoch=1,
        ),
        draft=AnswerDraft(
            task_id=uuid4(),
            outcome=AnswerOutcome.ANSWER,
            sentences=(
                AnswerSentence(
                    sentence_id=SENTENCE_ID,
                    text=sentence_text,
                    impact="high",
                    facet_ids=("metric",),
                    citation_ids=(HANDLE,),
                ),
            ),
            missing_facets=(),
            generated_at=NOW,
        ),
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
@pytest.mark.parametrize(
    ("sentence", "quote"),
    [
        ("Improvement was 2 percentage points.", "Improvement was 2%."),
        ("Reach was 79 reach.", "Audience was 79 followers."),
        ("Revenue was CNY 1,200.", "Revenue was USD 1,200."),
        ("30-day reach was 1,200 reach.", "7-day reach was 1,200 reach."),
        ("193 of 245 messages were classified.", "193 of 364 messages were classified."),
        ("Revenue grew 20%.", "2024 revenue was USD 100; 2025 revenue was USD 120."),
    ],
)
async def test_unsupported_numbers_are_blocked_before_entailment(
    sentence: str,
    quote: str,
) -> None:
    gateway = CountingGateway()
    verifier = CitationVerifier(
        snapshot_provider=SnapshotProvider(),
        material_store=MaterialStore(quote),
        gateway=gateway,
    )

    result = await verifier.verify(_request(sentence))

    assert gateway.calls == []
    assert result.verification.outcome is AnswerOutcome.REFUSAL
    assert result.verification.publishable is False
    assert result.verification.verdicts[0].code is CitationVerdictCode.UNSUPPORTED_NUMERIC
    assert result.citations == ()


@pytest.mark.asyncio
async def test_direct_display_equivalent_number_can_reach_entailment() -> None:
    gateway = CountingGateway()
    verifier = CitationVerifier(
        snapshot_provider=SnapshotProvider(),
        material_store=MaterialStore("Approved revenue: $1200.00 in 2025."),
        gateway=gateway,
    )

    result = await verifier.verify(_request("Approved revenue was USD 1,200 in 2025."))

    assert len(gateway.calls) == 1
    assert result.verification.publishable is True
    assert result.verification.verdicts[0].numeric_grounded is True

