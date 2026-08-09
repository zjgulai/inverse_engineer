from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from pydantic import SecretStr

from app.connectors.contracts import SourceTier
from app.core.types import ContractModel
from app.identity.access_snapshot import AccessSnapshotUnavailable
from app.identity.contracts import AccessContext
from app.models.contracts import ModelBudget, ModelRequest
from app.models.gateway import ModelGatewayFailure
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
