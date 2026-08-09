from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

import pytest

from app.connectors.contracts import SourceTier
from app.identity.contracts import AccessContext
from app.models.contracts import ModelBudget
from app.retrieval.contracts import (
    AnswerDraft,
    AnswerOutcome,
    AnswerSentence,
    RetrievalAccessSnapshot,
    RetrievalHit,
    access_snapshot_fingerprint,
)
from app.retrieval.qa_service import QARequest, QAResult, QAService
from app.retrieval.question_rewriter import RequestedFacet
from app.retrieval.sufficiency import EvidenceBundle, EvidenceItem
from app.sessions.contracts import SessionKey
from app.validation.citations import (
    CitationVerificationRequest,
    CitationVerificationResult,
    VerifiedAnswerPublication,
)
from app.validation.contracts import CitationVerification

NOW = datetime(2026, 7, 30, 23, 45, tzinfo=UTC)
USER_ID = UUID("00000000-0000-4000-8000-000000007301")
RESOURCE_ID = UUID("00000000-0000-4000-8000-000000007302")
HANDLE = UUID("00000000-0000-4000-8000-000000007303")


def _request() -> QARequest:
    return QARequest(
        request_id=uuid4(),
        task_id=uuid4(),
        session_key=SessionKey(
            tenant_key="tenant-pipeline",
            chat_id="chat-1",
            thread_key="root-1",
            user_id=USER_ID,
            agent_profile="gtm-default",
        ),
        access=AccessContext(
            tenant_key="tenant-pipeline",
            tenant_id=uuid4(),
            user_id=USER_ID,
            chat_principal_id=None,
            credential_id=uuid4(),
            acl_epoch=1,
        ),
        original_question="What is the approved positioning?",
        explicit_constraints=(),
        requested_facets=(RequestedFacet(facet_id="positioning", description="positioning"),),
        model_name="approved-model-v1",
        credential_id=uuid4(),
        rewrite_template_version="rewrite@1",
        answer_template_version="answer@1",
        budget=ModelBudget(
            max_input_tokens=4_000,
            max_output_tokens=500,
            max_cost_usd=Decimal("0.25"),
            max_wall_seconds=20,
        ),
    )


def _draft_result(request: QARequest, *, refusal: bool = False) -> QAResult:
    if refusal:
        return QAResult(
            draft=AnswerDraft(
                task_id=request.task_id,
                outcome=AnswerOutcome.REFUSAL,
                sentences=(),
                missing_facets=("positioning",),
                generated_at=NOW,
            ),
            evidence_bundle=None,
            rounds=(),
            deep_research_suggested=False,
            safe_error_code="NO_ENTERPRISE_EVIDENCE",
        )
    snapshot = RetrievalAccessSnapshot(
        snapshot_id=uuid4(),
        tenant_key="tenant-pipeline",
        user_id=USER_ID,
        acl_epoch=1,
        allowed_resource_ids=frozenset({RESOURCE_ID}),
        checked_at=NOW,
        fingerprint=access_snapshot_fingerprint((RESOURCE_ID,)),
    )
    item = EvidenceItem(
        citation_handle=HANDLE,
        hit=RetrievalHit(
            chunk_id=uuid4(),
            source_id=uuid4(),
            resource_id=RESOURCE_ID,
            text="Approved positioning is premium.",
            source_locator="https://feishu.private/doc",
            event_time=NOW,
            captured_at=NOW,
            source_tier=SourceTier.T1,
            lexical_score=1,
            vector_score=1,
            rerank_score=1,
        ),
        supported_facets=("positioning",),
        current=True,
        active=True,
        authorized=True,
        numeric_grounded=None,
        conflicting_facets=(),
    )
    return QAResult(
        draft=AnswerDraft(
            task_id=request.task_id,
            outcome=AnswerOutcome.ANSWER,
            sentences=(
                AnswerSentence(
                    sentence_id=uuid4(),
                    text="Approved positioning is premium.",
                    impact="normal",
                    facet_ids=("positioning",),
                    citation_ids=(HANDLE,),
                ),
            ),
            missing_facets=(),
            generated_at=NOW,
        ),
        evidence_bundle=EvidenceBundle.from_snapshot(
            round_number=1,
            snapshot=snapshot,
            items=(item,),
        ),
        rounds=(),
        deep_research_suggested=False,
        safe_error_code=None,
    )


class StaticDraftService:
    def __init__(self, result: QAResult) -> None:
        self.result = result
        self.calls: list[QARequest] = []

    async def generate_draft(self, request: QARequest) -> QAResult:
        self.calls.append(request)
        return self.result


class RecordingVerifier:
    def __init__(self, result: CitationVerificationResult) -> None:
        self.result = result
        self.calls: list[CitationVerificationRequest] = []

    async def verify(
        self,
        request: CitationVerificationRequest,
    ) -> CitationVerificationResult:
        self.calls.append(request)
        return self.result


def _safe_result(request: QARequest) -> CitationVerificationResult:
    verified_at = NOW
    return CitationVerificationResult(
        verification=CitationVerification(
            outcome=AnswerOutcome.REFUSAL,
            publishable=False,
            sentences=(),
            verdicts=(),
            rejected_sentence_ids=(),
            verified_at=verified_at,
        ),
        citations=(),
        publication=VerifiedAnswerPublication(
            publication_id=uuid4(),
            task_id=request.task_id,
            outcome=AnswerOutcome.REFUSAL,
            sentences=(),
            missing_facets=("positioning",),
            verified_at=verified_at,
        ),
        safe_error_code="SAFE_TEST_REFUSAL",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("refusal", [False, True])
async def test_public_qa_service_always_routes_draft_through_citation_verifier(
    refusal: bool,
) -> None:
    request = _request()
    draft_service = StaticDraftService(_draft_result(request, refusal=refusal))
    verifier = RecordingVerifier(_safe_result(request))
    service = QAService(
        draft_service=draft_service,
        citation_verifier=verifier,
        citation_template_version="citation-entailment@1",
    )

    result = await service.answer(request)

    assert result is verifier.result
    assert draft_service.calls == [request]
    assert len(verifier.calls) == 1
    verification_request = verifier.calls[0]
    assert verification_request.draft == draft_service.result.draft
    assert verification_request.bundle == draft_service.result.evidence_bundle
    assert verification_request.upstream_safe_error_code == draft_service.result.safe_error_code
