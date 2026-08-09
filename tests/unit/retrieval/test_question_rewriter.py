from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID, uuid4

import pytest

from app.core.types import ContractModel
from app.identity.access_snapshot import (
    RetrievalAccessSnapshot as IdentityRetrievalAccessSnapshot,
)
from app.models.contracts import ModelBudget, ModelRequest
from app.retrieval.contracts import (
    RetrievalAccessSnapshot as CanonicalRetrievalAccessSnapshot,
)
from app.retrieval.question_rewriter import (
    QuestionRewriter,
    QuestionRewriteRequest,
    RequestedFacet,
    RewriteCandidate,
    ScopeDriftError,
)
from app.sessions.contracts import SessionDecisionRecord, SessionKey, SessionView
from app.sessions.qa_context import (
    ConfirmedConstraint,
    ConstraintKind,
    load_qa_context,
)

NOW = datetime(2026, 7, 30, 21, tzinfo=UTC)


class StaticGateway:
    def __init__(self, output: RewriteCandidate) -> None:
        self.output = output
        self.requests: list[ModelRequest] = []

    async def generate_structured(
        self,
        request: ModelRequest,
        output_type: type[ContractModel],
    ) -> ContractModel:
        self.requests.append(request)
        return output_type.model_validate(self.output.model_dump())


class InMemorySessionStore:
    def __init__(
        self,
        sessions: dict[str, SessionView],
        decisions: dict[UUID, list[SessionDecisionRecord]],
    ) -> None:
        self.sessions = sessions
        self.decisions = decisions

    async def load_or_create(self, key: SessionKey) -> SessionView:
        return self.sessions[key.thread_key]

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


def _constraints() -> tuple[ConfirmedConstraint, ...]:
    return (
        ConfirmedConstraint(kind=ConstraintKind.BRAND, value="PurComfy"),
        ConfirmedConstraint(kind=ConstraintKind.MARKET, value="United States"),
        ConfirmedConstraint(kind=ConstraintKind.TIME, value="2026 H1"),
        ConfirmedConstraint(kind=ConstraintKind.CHANNEL, value="DTC"),
        ConfirmedConstraint(kind=ConstraintKind.EXCLUSION, value="Exclude Amazon"),
        ConfirmedConstraint(kind=ConstraintKind.OUTPUT, value="Executive memo"),
    )


def _facets() -> tuple[RequestedFacet, ...]:
    return (
        RequestedFacet(facet_id="positioning", description="positioning evidence"),
        RequestedFacet(
            facet_id="revenue",
            description="revenue evidence",
            requires_numeric=True,
        ),
    )


def _request(
    *,
    explicit_constraints: tuple[ConfirmedConstraint, ...] = (),
    memory_constraints: tuple[ConfirmedConstraint, ...] = (),
) -> QuestionRewriteRequest:
    return QuestionRewriteRequest(
        request_id=uuid4(),
        task_id=uuid4(),
        tenant_key="tenant-a",
        model_name="approved-model",
        credential_id=uuid4(),
        prompt_template_version="question-rewrite@1",
        original_question="How should we position the launch?",
        explicit_constraints=explicit_constraints,
        memory_constraints=memory_constraints,
        requested_facets=_facets(),
        budget=ModelBudget(
            max_input_tokens=4_000,
            max_output_tokens=500,
            max_cost_usd=Decimal("0.50"),
            max_wall_seconds=15,
        ),
    )


def test_access_snapshot_service_reexports_the_canonical_validated_type() -> None:
    assert IdentityRetrievalAccessSnapshot is CanonicalRetrievalAccessSnapshot


@pytest.mark.asyncio
async def test_rewriter_preserves_all_confirmed_scope_across_four_turns() -> None:
    constraints = _constraints()
    candidate = RewriteCandidate(
        normalized_question="Launch positioning based on enterprise evidence",
        constraint_echoes=constraints,
        facet_ids=("positioning", "revenue"),
    )
    gateway = StaticGateway(candidate)
    rewriter = QuestionRewriter(gateway)

    resolved = await rewriter.resolve(
        _request(
            explicit_constraints=constraints[-1:],
            memory_constraints=constraints[:-1],
        )
    )

    assert resolved.original_question == "How should we position the launch?"
    assert resolved.constraints == constraints
    assert resolved.requested_facets == _facets()
    assert all(constraint.value in resolved.retrieval_query for constraint in constraints)
    prompt = gateway.requests[0].prompt.get_secret_value()
    assert all(constraint.value in prompt for constraint in constraints)
    assert "raw_chat_history" not in prompt


@pytest.mark.asyncio
@pytest.mark.parametrize("drift", ["omit", "add_market", "unknown_facet"])
async def test_rewriter_rejects_model_scope_drift(drift: str) -> None:
    constraints = _constraints()
    echoes = constraints
    facet_ids = ("positioning", "revenue")
    if drift == "omit":
        echoes = constraints[:-1]
    elif drift == "add_market":
        echoes = (
            *constraints,
            ConfirmedConstraint(kind=ConstraintKind.MARKET, value="European Union"),
        )
    else:
        facet_ids += ("unrequested_market",)
    rewriter = QuestionRewriter(
        StaticGateway(
            RewriteCandidate(
                normalized_question="Drifted question",
                constraint_echoes=echoes,
                facet_ids=facet_ids,
            )
        )
    )

    with pytest.raises(ScopeDriftError, match="QUESTION_SCOPE_DRIFT"):
        await rewriter.resolve(_request(memory_constraints=constraints))


@pytest.mark.asyncio
async def test_qa_context_reads_only_the_exact_five_part_session_key() -> None:
    user_id = uuid4()
    session_a = uuid4()
    session_b = uuid4()
    key_a = SessionKey(
        tenant_key="tenant-a",
        chat_id="chat-1",
        thread_key="root-a",
        user_id=user_id,
        agent_profile="gtm",
    )
    key_b = key_a.model_copy(update={"thread_key": "root-b"})

    def view(key: SessionKey, session_id: UUID) -> SessionView:
        return SessionView(
            **key.model_dump(),
            session_id=session_id,
            working_context={},
            row_version=1,
            stale_at=None,
            created_at=NOW,
            updated_at=NOW,
        )

    decisions = [
        SessionDecisionRecord(
            tenant_key="tenant-a",
            decision_id=uuid4(),
            session_id=session_a,
            decision_key=f"constraint.{constraint.kind.value}",
            decision_value={"value": constraint.value, "confirmed": True},
            recorded_at=NOW + timedelta(seconds=index),
        )
        for index, constraint in enumerate(_constraints())
    ]
    store = InMemorySessionStore(
        {"root-a": view(key_a, session_a), "root-b": view(key_b, session_b)},
        {session_a: decisions, session_b: []},
    )

    context_a = await load_qa_context(store, key_a)
    context_b = await load_qa_context(store, key_b)

    assert context_a.decision_memory.constraints == _constraints()
    assert context_b.decision_memory.constraints == ()
    assert context_b.session_id == session_b
