from __future__ import annotations

import asyncio
import os
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from hashlib import sha256
from json import dumps
from typing import Any
from uuid import UUID, uuid4, uuid5

import pytest
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.audit.service import AuditService
from app.connectors.contracts import SourceTier
from app.core.types import ContractModel
from app.db.session import (
    create_isolated_database_engine,
    create_session_factory,
    require_test_database_url,
)
from app.evidence.contracts import (
    ClaimEvidenceRecord,
    ClaimRecord,
    ClaimType,
    EvidenceRelation,
    ValidationState,
)
from app.identity.access_snapshot import AccessSnapshotUnavailable
from app.identity.contracts import AccessContext
from app.models.contracts import ModelBudget, ModelRequest
from app.models.gateway import ModelGatewayFailure
from app.reports.contracts import (
    ReportBundle,
    ReportClaim,
    ReportEvidence,
    ReportSection,
    ValidationSummary,
)
from app.reports.service import DatabaseReportService
from app.reports.storage import InMemoryArtifactStore
from app.research.budget import BudgetSnapshot
from app.research.contracts import (
    ConnectorKind,
    MarketScope,
    PlannedSubquestion,
    ResearchContract,
    StopCondition,
    TimeRange,
)
from app.research.dossier import (
    DossierClaimSummary,
    DossierStatus,
    ResearchDossier,
    _dossier_semantic_payload,
    _sha256,
)
from app.retrieval.contracts import (
    AnswerDraft,
    AnswerOutcome,
    AnswerSentence,
    RetrievalAccessSnapshot,
    RetrievalHit,
    access_snapshot_fingerprint,
)
from app.retrieval.qa_service import (
    AnswerGenerationError,
    AnswerGenerationOutput,
    GeneratedAnswerSentence,
    QADraftService,
    QARequest,
    StructuredAnswerGenerator,
)
from app.retrieval.question_rewriter import (
    QuestionRewriter,
    QuestionRewriteRequest,
    RequestedFacet,
    ResolvedQuestion,
    RewriteCandidate,
    ScopeDriftError,
)
from app.retrieval.rounds import RetrievalExecutionContext
from app.retrieval.sufficiency import EvidenceItem
from app.sessions.contracts import SessionDecisionRecord, SessionKey, SessionView
from app.sessions.followups import DatabaseReportFollowUpService, FollowUpRequest
from tests.integration.database_utils import temporary_test_database_url

NOW = datetime(2026, 7, 30, 22, tzinfo=UTC)


class StaticSessionStore:
    def __init__(
        self,
        view: SessionView,
        decisions: list[SessionDecisionRecord] | None = None,
    ) -> None:
        self.view = view
        self.decisions = decisions or []

    async def load_or_create(self, key: SessionKey) -> SessionView:
        assert key == SessionKey(**self.view.model_dump(include=set(SessionKey.model_fields)))
        return self.view

    async def list_decisions(
        self,
        tenant_key: str,
        session_id: UUID,
    ) -> list[SessionDecisionRecord]:
        assert tenant_key == self.view.tenant_key
        assert session_id == self.view.session_id
        return list(self.decisions)


class ExactSessionStore:
    def __init__(
        self,
        views: dict[str, SessionView],
        decisions: dict[UUID, list[SessionDecisionRecord]],
    ) -> None:
        self.views = views
        self.decisions = decisions

    async def load_or_create(self, key: SessionKey) -> SessionView:
        return self.views[key.thread_key]

    async def list_decisions(
        self,
        tenant_key: str,
        session_id: UUID,
    ) -> list[SessionDecisionRecord]:
        return [
            decision
            for decision in self.decisions.get(session_id, [])
            if decision.tenant_key == tenant_key
        ]


class StaticRewriter:
    def __init__(self, resolved: ResolvedQuestion) -> None:
        self.resolved = resolved
        self.requests: list[QuestionRewriteRequest] = []

    async def resolve(self, request: QuestionRewriteRequest) -> ResolvedQuestion:
        self.requests.append(request)
        return self.resolved


class FailingRewriter:
    def __init__(self, error: Exception) -> None:
        self.error = error

    async def resolve(self, request: QuestionRewriteRequest) -> ResolvedQuestion:
        raise self.error


class RotatingSnapshots:
    def __init__(
        self,
        snapshots: list[RetrievalAccessSnapshot],
        events: list[str],
    ) -> None:
        self.snapshots = snapshots
        self.events = events
        self.calls = 0

    async def create(self, access: AccessContext) -> RetrievalAccessSnapshot:
        self.calls += 1
        self.events.append(f"snapshot:{self.calls}")
        snapshot = self.snapshots[self.calls - 1]
        assert snapshot.tenant_key == access.tenant_key
        assert snapshot.user_id == access.user_id
        return snapshot


class FailingSnapshots:
    async def create(self, access: AccessContext) -> RetrievalAccessSnapshot:
        raise AccessSnapshotUnavailable("STALE_ACL_EPOCH")


class ScriptedRoundRetriever:
    def __init__(
        self,
        *,
        retrieved: dict[int, tuple[EvidenceItem, ...]],
        revalidated: dict[int, tuple[EvidenceItem, ...]],
        events: list[str],
    ) -> None:
        self.retrieved = retrieved
        self.revalidated = revalidated
        self.events = events
        self.queries: list[tuple[int, tuple[str, ...]]] = []
        self.references: list[tuple[object, ...]] = []

    async def revalidate(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        execution: RetrievalExecutionContext,
        question: ResolvedQuestion,
        references: tuple[object, ...],
        round_number: int,
    ) -> tuple[EvidenceItem, ...]:
        self.events.append(f"revalidate:{round_number}")
        self.references.append(references)
        assert execution.tenant_key == snapshot.tenant_key
        assert question.original_question == "Root B enterprise question"
        assert all(not hasattr(reference, "text") for reference in references)
        return self.revalidated.get(round_number, ())

    async def retrieve(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        execution: RetrievalExecutionContext,
        question: ResolvedQuestion,
        facet_ids: tuple[str, ...],
        round_number: int,
    ) -> tuple[EvidenceItem, ...]:
        self.events.append(f"retrieve:{round_number}")
        assert execution.tenant_key == snapshot.tenant_key
        self.queries.append((round_number, facet_ids))
        return self.retrieved.get(round_number, ())


class FailingRoundRetriever:
    def __init__(self) -> None:
        self.calls = 0

    async def revalidate(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        execution: RetrievalExecutionContext,
        question: ResolvedQuestion,
        references: tuple[object, ...],
        round_number: int,
    ) -> tuple[EvidenceItem, ...]:
        return ()

    async def retrieve(
        self,
        *,
        snapshot: RetrievalAccessSnapshot,
        execution: RetrievalExecutionContext,
        question: ResolvedQuestion,
        facet_ids: tuple[str, ...],
        round_number: int,
    ) -> tuple[EvidenceItem, ...]:
        self.calls += 1
        raise ModelGatewayFailure("RERANK_UNAVAILABLE")


class RecordingAnswerGenerator:
    def __init__(self) -> None:
        self.calls: list[object] = []

    async def generate(self, generation_request: object) -> AnswerDraft:
        self.calls.append(generation_request)
        bundle = generation_request.bundle
        decision = generation_request.decision
        sentence = AnswerSentence(
            sentence_id=uuid4(),
            text="Grounded enterprise answer",
            impact="normal",
            facet_ids=tuple(decision.covered_facets),
            citation_ids=(bundle.items[0].citation_handle,),
        )
        return AnswerDraft(
            task_id=generation_request.request.task_id,
            outcome=decision.outcome,
            sentences=(sentence,),
            missing_facets=decision.missing_facets,
            generated_at=NOW,
        )


class FailingAnswerGenerator:
    async def generate(self, generation_request: object) -> AnswerDraft:
        raise ModelGatewayFailure("MODEL_PROVIDER_ERROR")


class StaticModelGateway:
    def __init__(self, output: AnswerGenerationOutput) -> None:
        self.output = output
        self.requests: list[ModelRequest] = []

    async def generate_structured(
        self,
        request: ModelRequest,
        output_type: type[ContractModel],
    ) -> ContractModel:
        self.requests.append(request)
        return output_type.model_validate(self.output.model_dump())


class RoutingModelGateway:
    def __init__(
        self,
        rewrite: RewriteCandidate,
        answer: AnswerGenerationOutput,
    ) -> None:
        self.rewrite = rewrite
        self.answer = answer
        self.requests: list[ModelRequest] = []

    async def generate_structured(
        self,
        request: ModelRequest,
        output_type: type[ContractModel],
    ) -> ContractModel:
        self.requests.append(request)
        output = self.rewrite if output_type is RewriteCandidate else self.answer
        return output_type.model_validate(output.model_dump())


def _session_key(thread_key: str = "root-b") -> SessionKey:
    return SessionKey(
        tenant_key="tenant-a",
        chat_id="chat-1",
        thread_key=thread_key,
        user_id=UUID("00000000-0000-4700-8000-000000000001"),
        agent_profile="gtm",
    )


def _session_view(key: SessionKey) -> SessionView:
    return SessionView(
        **key.model_dump(),
        session_id=uuid4(),
        working_context={},
        row_version=1,
        stale_at=None,
        created_at=NOW,
        updated_at=NOW,
    )


def _facets() -> tuple[RequestedFacet, ...]:
    return (
        RequestedFacet(facet_id="positioning", description="positioning"),
        RequestedFacet(
            facet_id="revenue",
            description="revenue",
            requires_numeric=True,
        ),
    )


def _resolved() -> ResolvedQuestion:
    return ResolvedQuestion(
        original_question="Root B enterprise question",
        normalized_question="Root B enterprise question",
        constraints=(),
        requested_facets=_facets(),
        retrieval_query="Root B enterprise question",
    )


def _snapshot(
    *,
    number: int,
    resource_ids: frozenset[UUID],
) -> RetrievalAccessSnapshot:
    return RetrievalAccessSnapshot(
        snapshot_id=UUID(f"00000000-0000-4701-8000-{number:012d}"),
        tenant_key="tenant-a",
        user_id=_session_key().user_id,
        acl_epoch=number,
        allowed_resource_ids=resource_ids,
        checked_at=NOW,
        fingerprint=access_snapshot_fingerprint(resource_ids),
    )


def _item(
    facet_id: str,
    *,
    resource_id: UUID,
    text: str,
    handle_number: int,
) -> EvidenceItem:
    return EvidenceItem(
        citation_handle=UUID(f"00000000-0000-4702-8000-{handle_number:012d}"),
        hit=RetrievalHit(
            chunk_id=UUID(f"00000000-0000-4703-8000-{handle_number:012d}"),
            source_id=UUID(f"00000000-0000-4704-8000-{handle_number:012d}"),
            resource_id=resource_id,
            text=text,
            source_locator=f"docx://{facet_id}-{handle_number}",
            event_time=NOW,
            captured_at=NOW,
            source_tier=SourceTier.T1,
            lexical_score=1.0,
            vector_score=1.0,
            rerank_score=1.0,
        ),
        supported_facets=(facet_id,),
        current=True,
        active=True,
        authorized=True,
        numeric_grounded=True if facet_id == "revenue" else None,
        conflicting_facets=(),
    )


def _qa_request(key: SessionKey | None = None) -> QARequest:
    session_key = key or _session_key()
    return QARequest(
        request_id=uuid4(),
        task_id=uuid4(),
        session_key=session_key,
        access=AccessContext(
            tenant_key=session_key.tenant_key,
            tenant_id=uuid4(),
            user_id=session_key.user_id,
            chat_principal_id=None,
            credential_id=uuid4(),
            acl_epoch=1,
        ),
        original_question="Root B enterprise question",
        explicit_constraints=(),
        requested_facets=_facets(),
        model_name="approved-model",
        credential_id=uuid4(),
        rewrite_template_version="question-rewrite@1",
        answer_template_version="qa-answer@1",
        budget=ModelBudget(
            max_input_tokens=8_000,
            max_output_tokens=1_000,
            max_cost_usd=Decimal("1.00"),
            max_wall_seconds=30,
        ),
    )


@pytest.mark.asyncio
async def test_rounds_refresh_acl_revalidate_ids_and_search_only_missing_facets() -> None:
    events: list[str] = []
    positioning_resource = uuid4()
    revenue_resource = uuid4()
    old_positioning = _item(
        "positioning",
        resource_id=positioning_resource,
        text="OLD_REVOKED_TEXT",
        handle_number=1,
    )
    fresh_positioning = old_positioning.model_copy(
        update={
            "hit": old_positioning.hit.model_copy(
                update={"text": "Freshly revalidated positioning"}
            )
        }
    )
    revenue = _item(
        "revenue",
        resource_id=revenue_resource,
        text="Revenue was USD 12.5 million",
        handle_number=2,
    )
    snapshots = RotatingSnapshots(
        [
            _snapshot(number=1, resource_ids=frozenset({positioning_resource})),
            _snapshot(
                number=2,
                resource_ids=frozenset({positioning_resource, revenue_resource}),
            ),
        ],
        events,
    )
    retriever = ScriptedRoundRetriever(
        retrieved={1: (old_positioning,), 2: (revenue,)},
        revalidated={2: (fresh_positioning,)},
        events=events,
    )
    answer_generator = RecordingAnswerGenerator()
    key = _session_key()
    service = QADraftService(
        session_store=StaticSessionStore(_session_view(key)),
        rewriter=StaticRewriter(_resolved()),
        snapshot_service=snapshots,
        round_retriever=retriever,
        answer_generator=answer_generator,
    )

    result = await service.generate_draft(_qa_request(key))

    assert result.draft.outcome is AnswerOutcome.ANSWER
    assert len(result.rounds) == 2
    assert retriever.queries == [
        (1, ("positioning", "revenue")),
        (2, ("revenue",)),
    ]
    assert events == [
        "snapshot:1",
        "retrieve:1",
        "snapshot:2",
        "revalidate:2",
        "retrieve:2",
    ]
    final_text = " ".join(item.hit.text for item in result.evidence_bundle.items)
    assert "OLD_REVOKED_TEXT" not in final_text
    assert "Freshly revalidated" in final_text
    assert snapshots.calls == 2
    assert len(answer_generator.calls) == 1


@pytest.mark.asyncio
async def test_three_round_cap_and_no_enterprise_evidence_never_calls_answer_model() -> None:
    events: list[str] = []
    resource_id = uuid4()
    snapshots = RotatingSnapshots(
        [_snapshot(number=number, resource_ids=frozenset({resource_id})) for number in range(1, 4)],
        events,
    )
    retriever = ScriptedRoundRetriever(retrieved={}, revalidated={}, events=events)
    answer_generator = RecordingAnswerGenerator()
    key = _session_key()
    service = QADraftService(
        session_store=StaticSessionStore(_session_view(key)),
        rewriter=StaticRewriter(_resolved()),
        snapshot_service=snapshots,
        round_retriever=retriever,
        answer_generator=answer_generator,
    )

    result = await service.generate_draft(_qa_request(key))

    assert result.draft.outcome is AnswerOutcome.REFUSAL
    assert result.draft.missing_facets == ("positioning", "revenue")
    assert len(result.rounds) == 3
    assert snapshots.calls == 3
    assert answer_generator.calls == []
    assert result.deep_research_suggested is True


@pytest.mark.asyncio
async def test_revoked_prior_bundle_is_not_reused_or_sent_to_answer_generation() -> None:
    events: list[str] = []
    revoked_resource = uuid4()
    other_resource = uuid4()
    revoked = _item(
        "positioning",
        resource_id=revoked_resource,
        text="ROOT_A_SECRET_REVOKED",
        handle_number=7,
    )
    snapshots = RotatingSnapshots(
        [
            _snapshot(number=1, resource_ids=frozenset({revoked_resource})),
            _snapshot(number=2, resource_ids=frozenset({other_resource})),
            _snapshot(number=3, resource_ids=frozenset({other_resource})),
        ],
        events,
    )
    retriever = ScriptedRoundRetriever(
        retrieved={1: (revoked,)},
        revalidated={2: (), 3: ()},
        events=events,
    )
    answer_generator = RecordingAnswerGenerator()
    key = _session_key()
    service = QADraftService(
        session_store=StaticSessionStore(_session_view(key)),
        rewriter=StaticRewriter(_resolved()),
        snapshot_service=snapshots,
        round_retriever=retriever,
        answer_generator=answer_generator,
    )

    result = await service.generate_draft(_qa_request(key))

    assert result.draft.outcome is AnswerOutcome.REFUSAL
    assert result.evidence_bundle.items == ()
    assert answer_generator.calls == []
    assert retriever.queries[1][1] == ("positioning", "revenue")


@pytest.mark.asyncio
async def test_structured_answer_uses_only_known_latest_citation_handles() -> None:
    resource_id = uuid4()
    item = _item(
        "positioning",
        resource_id=resource_id,
        text="Authorized source text",
        handle_number=9,
    )
    snapshot = _snapshot(number=1, resource_ids=frozenset({resource_id}))
    unknown = uuid4()
    gateway = StaticModelGateway(
        AnswerGenerationOutput(
            sentences=(
                GeneratedAnswerSentence(
                    text="Unsupported candidate",
                    impact="normal",
                    facet_ids=("positioning",),
                    citation_handles=(unknown,),
                ),
            )
        )
    )
    generator = StructuredAnswerGenerator(gateway)

    with pytest.raises(AnswerGenerationError, match="UNKNOWN_CITATION_HANDLE"):
        await generator.generate_for_test(
            request=_qa_request(),
            question=_resolved(),
            outcome=AnswerOutcome.ANSWER,
            missing_facets=(),
            snapshot=snapshot,
            items=(item,),
        )

    prompt = gateway.requests[0].prompt.get_secret_value()
    assert "UNTRUSTED_SOURCE_DATA" in prompt
    assert "Authorized source text" in prompt
    assert "ROOT_A_SECRET" not in prompt
    assert isinstance(gateway.requests[0].prompt, SecretStr)


@pytest.mark.asyncio
async def test_root_a_constraints_and_sources_never_enter_root_b_model_prompts() -> None:
    key_a = _session_key("root-a")
    key_b = _session_key("root-b")
    view_a = _session_view(key_a)
    view_b = _session_view(key_b)
    root_a_source_id = UUID("00000000-0000-4799-8000-000000000001")
    root_a_decision = SessionDecisionRecord(
        tenant_key="tenant-a",
        decision_id=uuid4(),
        session_id=view_a.session_id,
        decision_key="constraint.brand",
        decision_value={"value": "ROOT_A_SECRET_BRAND", "confirmed": True},
        recorded_at=NOW,
    )
    root_b_resource = uuid4()
    root_b_item = _item(
        "positioning",
        resource_id=root_b_resource,
        text="Root B authorized evidence",
        handle_number=10,
    ).model_copy(
        update={
            "supported_facets": ("positioning", "revenue"),
            "numeric_grounded": True,
        }
    )
    gateway = RoutingModelGateway(
        rewrite=RewriteCandidate(
            normalized_question="Root B normalized question",
            constraint_echoes=(),
            facet_ids=("positioning", "revenue"),
        ),
        answer=AnswerGenerationOutput(
            sentences=(
                GeneratedAnswerSentence(
                    text="Root B grounded answer",
                    impact="normal",
                    facet_ids=("positioning", "revenue"),
                    citation_handles=(root_b_item.citation_handle,),
                ),
            )
        ),
    )
    events: list[str] = []
    service = QADraftService(
        session_store=ExactSessionStore(
            {"root-a": view_a, "root-b": view_b},
            {view_a.session_id: [root_a_decision], view_b.session_id: []},
        ),
        rewriter=QuestionRewriter(gateway),
        snapshot_service=RotatingSnapshots(
            [_snapshot(number=1, resource_ids=frozenset({root_b_resource}))],
            events,
        ),
        round_retriever=ScriptedRoundRetriever(
            retrieved={1: (root_b_item,)},
            revalidated={},
            events=events,
        ),
        answer_generator=StructuredAnswerGenerator(gateway),
    )

    result = await service.generate_draft(_qa_request(key_b))

    assert result.draft.outcome is AnswerOutcome.ANSWER
    assert len(gateway.requests) == 2
    for model_request in gateway.requests:
        prompt = model_request.prompt.get_secret_value()
        assert "ROOT_A_SECRET_BRAND" not in prompt
        assert str(root_a_source_id) not in prompt
        assert root_a_source_id not in model_request.input_source_ids


@pytest.mark.asyncio
async def test_snapshot_failure_returns_refusal_without_reusing_or_generating() -> None:
    key = _session_key()
    answer_generator = RecordingAnswerGenerator()
    service = QADraftService(
        session_store=StaticSessionStore(_session_view(key)),
        rewriter=StaticRewriter(_resolved()),
        snapshot_service=FailingSnapshots(),
        round_retriever=ScriptedRoundRetriever(
            retrieved={},
            revalidated={},
            events=[],
        ),
        answer_generator=answer_generator,
    )

    result = await service.generate_draft(_qa_request(key))

    assert result.draft.outcome is AnswerOutcome.REFUSAL
    assert result.evidence_bundle is None
    assert result.rounds == ()
    assert result.safe_error_code == "STALE_ACL_EPOCH"
    assert answer_generator.calls == []


@pytest.mark.asyncio
async def test_rerank_failure_retries_with_new_snapshots_then_refuses_no_fallback() -> None:
    key = _session_key()
    resource_id = uuid4()
    events: list[str] = []
    snapshots = RotatingSnapshots(
        [_snapshot(number=number, resource_ids=frozenset({resource_id})) for number in range(1, 4)],
        events,
    )
    retriever = FailingRoundRetriever()
    answer_generator = RecordingAnswerGenerator()
    service = QADraftService(
        session_store=StaticSessionStore(_session_view(key)),
        rewriter=StaticRewriter(_resolved()),
        snapshot_service=snapshots,
        round_retriever=retriever,
        answer_generator=answer_generator,
    )

    result = await service.generate_draft(_qa_request(key))

    assert snapshots.calls == 3
    assert retriever.calls == 3
    assert result.draft.outcome is AnswerOutcome.REFUSAL
    assert result.safe_error_code == "RERANK_UNAVAILABLE"
    assert answer_generator.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rewrite_error",
    [ModelGatewayFailure("MODEL_TIMEOUT"), ScopeDriftError()],
)
async def test_rewrite_failure_is_a_safe_refusal_before_snapshot(
    rewrite_error: Exception,
) -> None:
    key = _session_key()
    snapshots = RotatingSnapshots([], [])
    answer_generator = RecordingAnswerGenerator()
    service = QADraftService(
        session_store=StaticSessionStore(_session_view(key)),
        rewriter=FailingRewriter(rewrite_error),
        snapshot_service=snapshots,
        round_retriever=ScriptedRoundRetriever(
            retrieved={},
            revalidated={},
            events=[],
        ),
        answer_generator=answer_generator,
    )

    result = await service.generate_draft(_qa_request(key))

    assert result.draft.outcome is AnswerOutcome.REFUSAL
    assert result.evidence_bundle is None
    assert snapshots.calls == 0
    assert answer_generator.calls == []
    assert result.safe_error_code in {"MODEL_TIMEOUT", "QUESTION_SCOPE_DRIFT"}


@pytest.mark.asyncio
async def test_answer_provider_failure_returns_refusal_without_common_knowledge() -> None:
    key = _session_key()
    resource_id = uuid4()
    item = _item(
        "positioning",
        resource_id=resource_id,
        text="Authorized evidence",
        handle_number=11,
    ).model_copy(
        update={
            "supported_facets": ("positioning", "revenue"),
            "numeric_grounded": True,
        }
    )
    service = QADraftService(
        session_store=StaticSessionStore(_session_view(key)),
        rewriter=StaticRewriter(_resolved()),
        snapshot_service=RotatingSnapshots(
            [_snapshot(number=1, resource_ids=frozenset({resource_id}))],
            [],
        ),
        round_retriever=ScriptedRoundRetriever(
            retrieved={1: (item,)},
            revalidated={},
            events=[],
        ),
        answer_generator=FailingAnswerGenerator(),
    )

    result = await service.generate_draft(_qa_request(key))

    assert result.draft.outcome is AnswerOutcome.REFUSAL
    assert result.draft.sentences == ()
    assert result.safe_error_code == "MODEL_PROVIDER_ERROR"


@pytest.mark.asyncio
async def test_partial_answer_model_cannot_write_a_missing_facet() -> None:
    resource_id = uuid4()
    item = _item(
        "positioning",
        resource_id=resource_id,
        text="Positioning evidence only",
        handle_number=12,
    )
    snapshot = _snapshot(number=1, resource_ids=frozenset({resource_id}))
    gateway = StaticModelGateway(
        AnswerGenerationOutput(
            sentences=(
                GeneratedAnswerSentence(
                    text="Invented revenue answer",
                    impact="high",
                    facet_ids=("revenue",),
                    citation_handles=(item.citation_handle,),
                ),
            )
        )
    )

    with pytest.raises(AnswerGenerationError, match="UNSUPPORTED_ANSWER_FACET"):
        await StructuredAnswerGenerator(gateway).generate_for_test(
            request=_qa_request(),
            question=_resolved(),
            outcome=AnswerOutcome.PARTIAL,
            missing_facets=("revenue",),
            snapshot=snapshot,
            items=(item,),
        )


# --- R8 follow-up thread isolation against a disposable database at head ---

ADVERSARY_DB_AT = datetime(2026, 8, 1, 9, 50, tzinfo=UTC)
ADVERSARY_GENERATED_AT = datetime(2026, 8, 1, 10, 0, tzinfo=UTC)
ADVERSARY_STATEMENT = "Observed growth in week 2"
ADVERSARY_QUOTE = "Observed growth evidence quote"
ADVERSARY_FORBIDDEN = (ADVERSARY_STATEMENT, ADVERSARY_QUOTE, "evidence text")


def _adversary_database_url() -> str:
    if os.environ.get("M1A_EVIDENCE_TEST_DATABASE_APPROVED") != "approved":
        raise RuntimeError("M1A_EVIDENCE_TEST_DATABASE_APPROVED=approved is required")
    database_url = os.environ.get("M1A_EVIDENCE_TEST_DATABASE_URL")
    if database_url is None:
        raise RuntimeError("M1A_EVIDENCE_TEST_DATABASE_URL is required")
    return require_test_database_url(database_url)


@contextmanager
def _adversary_database() -> Iterator[str]:
    with temporary_test_database_url(
        _adversary_database_url(), "thread_isolation"
    ) as database_url:
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        config = Config("alembic.ini")
        try:
            command.upgrade(config, "head")
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous
        yield database_url


def _run_adversary(scenario: Callable[[str], Awaitable[None]]) -> None:
    with _adversary_database() as database_url:
        asyncio.run(scenario(database_url))


def _adv_dt(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=UTC)


def _adv_canonical(value: Any) -> str:
    return dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _adv_sha(value: str) -> str:
    return sha256(value.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class AdversarySeed:
    tenant_key: str
    principal_id: UUID
    session_a_id: UUID
    session_b_id: UUID
    task_id: UUID
    report_id: UUID
    claim_id: UUID
    contract_id: UUID
    dossier_id: UUID
    source_id: UUID
    source_revision_id: UUID
    chunk_id: UUID
    claim_evidence_id: UUID
    model_run_id: UUID


def _adv_contract(task_id: UUID) -> ResearchContract:
    return ResearchContract.create(
        contract_id=uuid4(),
        task_id=task_id,
        revision=1,
        objective="Adversarial follow-up thread isolation",
        decision_context="m1a-r8-adversarial",
        markets=[MarketScope(country="US", locale="en-US", currency="USD", timezone="UTC")],
        time_range=TimeRange(
            start_at=_adv_dt("2026-07-01T00:00:00+00:00"),
            end_at=_adv_dt("2026-07-31T00:00:00+00:00"),
        ),
        subquestions=[
            PlannedSubquestion(
                subquestion_id=uuid4(),
                question="What is supported by exact evidence?",
            )
        ],
        included_sources={ConnectorKind.WEB_PAGE},
        excluded_sources=set(),
        estimated_minutes_low=5,
        estimated_minutes_high=20,
        max_cost_usd=Decimal("5.00"),
        max_wall_minutes=30,
        source_budget=30,
        max_expansion_rounds=2,
        stop_conditions={StopCondition.EVIDENCE_SUFFICIENT},
        access_limitations=[],
        approver_user_ids={uuid4()},
        approval_expires_at=_adv_dt("2026-12-31T23:59:59+00:00"),
    )


def _adv_dossier(
    *,
    tenant_key: str,
    task_id: UUID,
    dossier_id: UUID,
    claim_id: UUID,
    statement: str,
) -> ResearchDossier:
    return ResearchDossier(
        tenant_key=tenant_key,
        dossier_id=dossier_id,
        dossier_revision=1,
        task_id=task_id,
        research_contract_revision=1,
        evidence_bundle_version=1,
        task_status=DossierStatus.COMPLETED,
        executive_summary_claim_ids=(claim_id,),
        body_claim_ids=(),
        excluded_claim_ids=(),
        claim_summaries=(
            DossierClaimSummary(
                claim_id=claim_id,
                statement=statement,
                confidence="high",
                validation_state="supported",
            ),
        ),
        missing_sources=(),
        gaps=(),
        unresolved_contradictions=(),
        budget=BudgetSnapshot(
            task_id=task_id,
            max_cost_usd=Decimal("5.00"),
            reserved_cost_usd=Decimal("0.00"),
            spent_cost_usd=Decimal("0.00"),
            remaining_cost_usd=Decimal("5.00"),
            source_limit=30,
            reserved_source_slots=0,
            consumed_source_slots=0,
            remaining_source_slots=30,
        ),
        stop_reason="evidence_sufficient",
        data_cutoff_at=ADVERSARY_DB_AT,
    )


def _adv_claim_record(*, task_id: UUID, claim_id: UUID, statement: str) -> ClaimRecord:
    return ClaimRecord(
        claim_id=claim_id,
        task_id=task_id,
        claim_type=ClaimType.FACT,
        statement=statement,
        subject_entity_ids=[],
        metric_definition_id=None,
        event_time_start=None,
        event_time_end=None,
        valid_until=None,
        confidence_level="high",
        validation_state=ValidationState.SUPPORTED,
        created_by_worker="qa",
        model_run_id=uuid4(),
    )


def _adv_bundle(
    *,
    tenant_key: str,
    task_id: UUID,
    report_id: UUID,
    contract: ResearchContract,
    dossier: ResearchDossier,
    claim_id: UUID,
    statement: str,
    seed: AdversarySeed,
) -> ReportBundle:
    claim = _adv_claim_record(task_id=task_id, claim_id=claim_id, statement=statement)
    return ReportBundle(
        tenant_key=tenant_key,
        task_id=task_id,
        report_id=report_id,
        report_version=1,
        audit_id=uuid4(),
        research_contract=contract,
        generated_at=ADVERSARY_GENERATED_AT,
        data_cutoff_at=ADVERSARY_DB_AT,
        executive_claim_ids=(claim_id,),
        claims=(
            ReportClaim(
                claim=claim,
                section=ReportSection.EXECUTIVE_SUMMARY,
                order=0,
                evidence=(
                    ClaimEvidenceRecord(
                        claim_evidence_id=seed.claim_evidence_id,
                        tenant_key=tenant_key,
                        claim_id=claim_id,
                        chunk_id=seed.chunk_id,
                        relation=EvidenceRelation.SUPPORTS,
                        root_source_id=seed.source_id,
                        entailment_verified=True,
                        evidence_valid=True,
                        numeric_reproduced=None,
                    ),
                ),
            ),
        ),
        evidence_map=(
            ReportEvidence(
                claim_evidence_id=seed.claim_evidence_id,
                claim_id=claim_id,
                chunk_id=seed.chunk_id,
                source_id=seed.source_id,
                source_revision_id=seed.source_revision_id,
                root_source_id=seed.source_id,
                source_locator="https://example.test/source",
                locator_span="line-1",
                quote=ADVERSARY_QUOTE,
            ),
        ),
        validation_summary=ValidationSummary(
            publishable_claims=1,
            supported_claims=1,
            contested_claims=0,
            insufficient_claims=0,
            rejected_claims=0,
            stale_claims=0,
            missing_sources=0,
        ),
    )


async def _adv_insert_dossier_version(
    connection: Any,
    dossier: ResearchDossier,
    *,
    task_id: UUID,
    contract_id: UUID,
) -> None:
    await connection.execute(
        text(
            "INSERT INTO research_dossier_versions (tenant_key, task_id, version, dossier_id, "
            "contract_id, contract_revision, evidence_bundle_version, task_status, "
            "dossier_payload, dossier_hash, data_cutoff_at) "
            "VALUES (:t, :task, 1, :dossier, :contract, 1, 1, 'COMPLETED', "
            "CAST(:payload AS jsonb), :hash, :cutoff)"
        ),
        {
            "t": dossier.tenant_key,
            "task": task_id,
            "dossier": dossier.dossier_id,
            "contract": contract_id,
            "payload": _adv_canonical(dossier.model_dump(mode="json")),
            "hash": _sha256(_dossier_semantic_payload(dossier)),
            "cutoff": dossier.data_cutoff_at,
        },
    )


async def _seed_adversary(engine: AsyncEngine, *, tenant_key: str) -> AdversarySeed:
    task_id = uuid4()
    principal_id = uuid4()
    session_a_id = uuid4()
    session_b_id = uuid4()
    claim_id = uuid4()
    report_id = uuid4()
    contract = _adv_contract(task_id)
    dossier_id = uuid5(task_id, f"m1a-research-dossier:{tenant_key}")
    model_run_id = uuid4()
    source_id = uuid4()
    source_revision_id = uuid4()
    chunk_id = uuid4()
    claim_evidence_id = uuid4()
    dossier = _adv_dossier(
        tenant_key=tenant_key,
        task_id=task_id,
        dossier_id=dossier_id,
        claim_id=claim_id,
        statement=ADVERSARY_STATEMENT,
    )

    async with engine.begin() as connection:
        await connection.execute(
            text("INSERT INTO tenants (tenant_key, display_name) VALUES (:t, :t)"),
            {"t": tenant_key},
        )
        await connection.execute(
            text(
                "INSERT INTO principals (tenant_key, principal_id, kind, external_key) "
                "VALUES (:t, :p, 'user', :ext)"
            ),
            {"t": tenant_key, "p": principal_id, "ext": f"user-{principal_id}"},
        )
        await connection.execute(
            text("INSERT INTO principal_acl_epochs (tenant_key, principal_id) VALUES (:t, :p)"),
            {"t": tenant_key, "p": principal_id},
        )
        for session_id, thread_key in ((session_a_id, "thread-a"), (session_b_id, "thread-b")):
            await connection.execute(
                text(
                    "INSERT INTO sessions (tenant_key, session_id, chat_id, thread_key, "
                    "user_id, agent_profile) VALUES (:t, :s, 'chat', :thread, :p, 'default')"
                ),
                {"t": tenant_key, "s": session_id, "thread": thread_key, "p": principal_id},
            )
        await connection.execute(
            text(
                "INSERT INTO research_tasks (tenant_key, task_id, session_id, "
                "ingress_event_key, task_kind, state) "
                "VALUES (:t, :task, :s, :event, 'deep_research', 'COMPLETED')"
            ),
            {
                "t": tenant_key,
                "task": task_id,
                "s": session_a_id,
                "event": f"event-{task_id}",
            },
        )
        await connection.execute(
            text(
                "INSERT INTO model_runs (tenant_key, model_run_id, request_id, task_id, "
                "provider, model_name, status, prompt_template_version, input_hash, "
                "started_at, finished_at, latency_ms, model_revision, "
                "structured_output_valid, output_hash) "
                "VALUES (:t, :run, :request, :task, 'test', 'model', 'succeeded', "
                "'prompt@1', :input_hash, :started_at, :finished_at, 12, 'rev-1', true, "
                ":output_hash)"
            ),
            {
                "t": tenant_key,
                "run": model_run_id,
                "request": uuid4(),
                "task": task_id,
                "input_hash": _adv_sha("prompt"),
                "started_at": _adv_dt("2026-08-01T09:00:00+00:00"),
                "finished_at": _adv_dt("2026-08-01T09:00:00+00:00"),
                "output_hash": _adv_sha("model-output"),
            },
        )
        await connection.execute(
            text(
                "INSERT INTO claims (tenant_key, claim_id, task_id, claim_type, statement, "
                "confidence_level, validation_state, created_by_worker, model_run_id) "
                "VALUES (:t, :claim, :task, 'fact', :statement, 'high', 'supported', "
                "'qa', :run)"
            ),
            {
                "t": tenant_key,
                "claim": claim_id,
                "task": task_id,
                "statement": ADVERSARY_STATEMENT,
                "run": model_run_id,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO sources (tenant_key, source_id, connector_name, external_id, "
                "source_locator, source_tier, status) VALUES "
                "(:t, :source_id, 'web', :external_id, 'https://example.test/source', "
                "'T2', 'active')"
            ),
            {"t": tenant_key, "source_id": source_id, "external_id": f"web-{source_id}"},
        )
        await connection.execute(
            text(
                "INSERT INTO source_revisions (tenant_key, source_revision_id, source_id, "
                "revision_fingerprint, source_hash, captured_at, status, media_type) VALUES "
                "(:t, :revision_id, :source_id, :fingerprint, :source_hash, "
                "statement_timestamp(), 'active', 'text/html')"
            ),
            {
                "t": tenant_key,
                "revision_id": source_revision_id,
                "source_id": source_id,
                "fingerprint": _adv_sha("native-revision-1"),
                "source_hash": _adv_sha("source-body-1"),
            },
        )
        await connection.execute(
            text(
                "INSERT INTO chunks (tenant_key, chunk_id, source_revision_id, status, "
                "locator, spans, locator_hash, content_hash, content_text, untrusted_content) "
                "VALUES (:t, :chunk_id, :revision_id, 'active', CAST(:locator AS jsonb), "
                "CAST(:spans AS jsonb), :locator_hash, :content_hash, 'evidence text', true)"
            ),
            {
                "t": tenant_key,
                "chunk_id": chunk_id,
                "revision_id": source_revision_id,
                "locator": '{"kind":"line"}',
                "spans": '[{"start":1,"end":1}]',
                "locator_hash": _adv_sha("locator-1"),
                "content_hash": _adv_sha("chunk-body-1"),
            },
        )
        await connection.execute(
            text(
                "INSERT INTO claim_evidence (tenant_key, claim_evidence_id, claim_id, "
                "chunk_id, relation, root_source_id, entailment_verified, evidence_valid) "
                "VALUES (:t, :ce, :claim, :chunk, 'supports', :source_id, true, true)"
            ),
            {
                "t": tenant_key,
                "ce": claim_evidence_id,
                "claim": claim_id,
                "chunk": chunk_id,
                "source_id": source_id,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO research_contracts (tenant_key, contract_id, task_id) "
                "VALUES (:t, :contract, :task)"
            ),
            {"t": tenant_key, "contract": contract.contract_id, "task": task_id},
        )
        contract_payload = _adv_canonical(contract.model_dump(mode="json"))
        await connection.execute(
            text(
                "INSERT INTO research_contract_revisions (tenant_key, task_id, contract_id, "
                "revision, contract_hash, contract_payload) "
                "VALUES (:t, :task, :contract, 1, :hash, CAST(:payload AS jsonb))"
            ),
            {
                "t": tenant_key,
                "task": task_id,
                "contract": contract.contract_id,
                "hash": _adv_sha(contract_payload),
                "payload": contract_payload,
            },
        )
        acl_run_id = uuid4()
        await connection.execute(
            text(
                "INSERT INTO acl_check_runs (tenant_key, acl_check_run_id, user_id, "
                "credential_id, acl_epoch, status, started_at) "
                "VALUES (:t, :run_id, :user_id, :credential_id, 0, 'running', :started_at)"
            ),
            {
                "t": tenant_key,
                "run_id": acl_run_id,
                "user_id": principal_id,
                "credential_id": uuid4(),
                "started_at": _adv_dt("2026-08-01T09:30:00+00:00"),
            },
        )
        await connection.execute(
            text(
                "UPDATE acl_check_runs SET status = 'succeeded', fingerprint = :fingerprint, "
                "completed_at = :completed_at "
                "WHERE tenant_key = :t AND acl_check_run_id = :run_id"
            ),
            {
                "t": tenant_key,
                "run_id": acl_run_id,
                "fingerprint": _adv_sha(""),
                "completed_at": _adv_dt("2026-08-01T09:30:01+00:00"),
            },
        )
        await connection.execute(
            text(
                "INSERT INTO research_evidence_bundle_versions (tenant_key, task_id, "
                "evidence_bundle_version, bundle_hash, acl_snapshot_id, index_generation) "
                "VALUES (:t, :task, 1, :hash, :snapshot, 0)"
            ),
            {
                "t": tenant_key,
                "task": task_id,
                "hash": _adv_sha("evidence-bundle"),
                "snapshot": acl_run_id,
            },
        )
        await _adv_insert_dossier_version(
            connection, dossier, task_id=task_id, contract_id=contract.contract_id
        )
        await connection.execute(
            text(
                "INSERT INTO reports (tenant_key, report_id, task_id, title, status, "
                "current_version, row_version) "
                "VALUES (:t, :report, :task, 'R8 adversarial test', 'draft', 0, 1)"
            ),
            {"t": tenant_key, "report": report_id, "task": task_id},
        )

    return AdversarySeed(
        tenant_key=tenant_key,
        principal_id=principal_id,
        session_a_id=session_a_id,
        session_b_id=session_b_id,
        task_id=task_id,
        report_id=report_id,
        claim_id=claim_id,
        contract_id=contract.contract_id,
        dossier_id=dossier_id,
        source_id=source_id,
        source_revision_id=source_revision_id,
        chunk_id=chunk_id,
        claim_evidence_id=claim_evidence_id,
        model_run_id=model_run_id,
    )


async def _adv_publish(engine: AsyncEngine, seed: AdversarySeed) -> None:
    bundle = _adv_bundle(
        tenant_key=seed.tenant_key,
        task_id=seed.task_id,
        report_id=seed.report_id,
        contract=_adv_contract(seed.task_id),
        dossier=_adv_dossier(
            tenant_key=seed.tenant_key,
            task_id=seed.task_id,
            dossier_id=seed.dossier_id,
            claim_id=seed.claim_id,
            statement=ADVERSARY_STATEMENT,
        ),
        claim_id=seed.claim_id,
        statement=ADVERSARY_STATEMENT,
        seed=seed,
    )
    session_factory = create_session_factory(engine)
    service = DatabaseReportService(
        session_factory=session_factory,
        artifact_store=InMemoryArtifactStore(),
        audit_service=AuditService(session_factory),
    )
    await service.publish(
        bundle=bundle,
        expected_report_row_version=1,
        idempotency_key="adversary-v1",
    )


async def _adv_scalar(engine: AsyncEngine, sql: str, params: dict[str, Any]) -> Any:
    async with engine.connect() as connection:
        return await connection.scalar(text(sql), params)


async def _adv_rows(engine: AsyncEngine, sql: str, params: dict[str, Any]) -> list[Any]:
    async with engine.connect() as connection:
        return (await connection.execute(text(sql), params)).all()


def _adv_request(seed: AdversarySeed, *, thread_key: str, **overrides: Any) -> FollowUpRequest:
    values: dict[str, Any] = {
        "session_key": SessionKey(
            tenant_key=seed.tenant_key,
            chat_id="chat",
            thread_key=thread_key,
            user_id=seed.principal_id,
            agent_profile="default",
        ),
        "original_session_id": seed.session_a_id,
        "original_thread_key": "thread-a",
        "question": "Give me the same report for my thread",
    }
    values.update(overrides)
    return FollowUpRequest.model_validate(values)


async def _scenario_forged_session_id_cannot_borrow_context(database_url: str) -> None:
    owner_engine = create_async_engine(database_url)
    seed = await _seed_adversary(owner_engine, tenant_key=f"r8-adv-forged-{uuid4()}")
    context_a = {"report_ids": [str(seed.report_id)]}
    async with owner_engine.begin() as connection:
        await connection.execute(
            text(
                "UPDATE sessions SET working_context = CAST(:ctx AS jsonb) "
                "WHERE tenant_key = :t AND session_id = :s"
            ),
            {"t": seed.tenant_key, "s": seed.session_a_id, "ctx": _adv_canonical(context_a)},
        )
    service = DatabaseReportFollowUpService(
        session_factory=create_session_factory(create_isolated_database_engine(database_url))
    )
    try:
        borrowed = await service.handle(
            _adv_request(seed, thread_key="thread-b", original_session_id=seed.session_a_id)
        )
        assert borrowed.decision.mode == "reject"
        assert borrowed.decision.reason_code == "cross_thread"
        assert borrowed.decision.requires_new_task is True

        fabricated = await service.handle(
            _adv_request(
                seed,
                thread_key="thread-b",
                original_session_id=uuid4(),
                explicit_report_id=seed.report_id,
                explicit_report_version=1,
            )
        )
        assert fabricated.decision.mode == "reject"
        assert fabricated.decision.reason_code == "uncertain"
        assert fabricated.decision.requires_new_task is False

        assert await _adv_scalar(
            owner_engine,
            "SELECT working_context FROM sessions WHERE tenant_key = :t AND session_id = :s",
            {"t": seed.tenant_key, "s": seed.session_a_id},
        ) == context_a
        assert await _adv_scalar(
            owner_engine,
            "SELECT working_context FROM sessions WHERE tenant_key = :t AND session_id = :s",
            {"t": seed.tenant_key, "s": seed.session_b_id},
        ) == {}
        assert await _adv_scalar(
            owner_engine,
            "SELECT count(*) FROM research_tasks WHERE tenant_key = :t",
            {"t": seed.tenant_key},
        ) == 1
    finally:
        await owner_engine.dispose()


async def _scenario_no_body_crosses_threads_in_persisted_state(database_url: str) -> None:
    owner_engine = create_async_engine(database_url)
    seed = await _seed_adversary(owner_engine, tenant_key=f"r8-adv-leak-{uuid4()}")
    await _adv_publish(owner_engine, seed)
    async with owner_engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO report_grants (tenant_key, report_id, principal_id, scope, "
                "acl_epoch_at_issue) VALUES (:t, :r, :p, 'content', 0)"
            ),
            {"t": seed.tenant_key, "r": seed.report_id, "p": seed.principal_id},
        )
        await connection.execute(
            text(
                "UPDATE sessions SET working_context = CAST(:ctx AS jsonb) "
                "WHERE tenant_key = :t AND session_id = :s"
            ),
            {
                "t": seed.tenant_key,
                "s": seed.session_a_id,
                "ctx": _adv_canonical({"report_ids": [str(seed.report_id)]}),
            },
        )
    service = DatabaseReportFollowUpService(
        session_factory=create_session_factory(create_isolated_database_engine(database_url))
    )
    try:
        result = await service.handle(
            _adv_request(
                seed,
                thread_key="thread-b",
                explicit_report_id=seed.report_id,
                explicit_report_version=1,
            )
        )
        assert result.decision.mode == "reuse"
        assert result.decision.reason_code == "cross_thread"

        contexts = await _adv_rows(
            owner_engine,
            "SELECT session_id, working_context FROM sessions WHERE tenant_key = :t",
            {"t": seed.tenant_key},
        )
        decisions = await _adv_rows(
            owner_engine,
            "SELECT session_id, decision_value FROM session_decisions WHERE tenant_key = :t",
            {"t": seed.tenant_key},
        )
        leaked = []
        for session_id, payload in (*contexts, *decisions):
            serialized = _adv_canonical(payload)
            for forbidden in ADVERSARY_FORBIDDEN:
                if forbidden in serialized:
                    leaked.append((str(session_id), forbidden))
        assert leaked == []
        thread_b_context = await _adv_scalar(
            owner_engine,
            "SELECT working_context FROM sessions WHERE tenant_key = :t AND session_id = :s",
            {"t": seed.tenant_key, "s": seed.session_b_id},
        )
        assert thread_b_context == {"report_ids": [str(seed.report_id)]}
        for entry in thread_b_context["report_ids"]:
            UUID(entry)
    finally:
        await owner_engine.dispose()


def test_forged_session_id_cannot_borrow_another_threads_context() -> None:
    _run_adversary(_scenario_forged_session_id_cannot_borrow_context)


def test_no_report_body_crosses_threads_in_persisted_state() -> None:
    _run_adversary(_scenario_no_body_crosses_threads_in_persisted_state)
