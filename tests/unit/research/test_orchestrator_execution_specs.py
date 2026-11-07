from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest

from app.research import orchestrator
from app.research.contracts import (
    ConnectorKind,
    MarketScope,
    PlannedSubquestion,
    ResearchContract,
    StopCondition,
    TimeRange,
)
from app.workers.contracts import WorkerModelPolicy


def _policy() -> WorkerModelPolicy:
    return WorkerModelPolicy(
        schema_version="m1a-worker-model-policy-v1",
        policy_id=uuid4(),
        work_kind="channel_radar",
        max_input_tokens=4096,
        max_output_tokens=1024,
        single_call_cost_cap_usd=Decimal("4.00"),
        wall_time_cap_seconds=300,
    )


def test_work_item_key_binds_logical_worker_and_approved_subquestion() -> None:
    task_id = uuid4()
    subquestion_id = uuid4()

    key = orchestrator._worker_work_item_key(  # type: ignore[attr-defined]
        task_id=task_id,
        work_kind="channel_radar",
        approved_subquestion_id=subquestion_id,
    )

    assert str(task_id) in key
    assert "channel_radar" in key
    assert str(subquestion_id) in key


def test_effective_worker_budget_never_widens_policy_or_remaining_task_budget() -> None:
    policy = _policy()

    task_limited = orchestrator._effective_model_budget(  # type: ignore[attr-defined]
        policy,
        remaining_cost_usd=Decimal("1.25"),
        remaining_wall_seconds=90,
    )
    assert task_limited.max_input_tokens == 4096
    assert task_limited.max_output_tokens == 1024
    assert task_limited.max_cost_usd == Decimal("1.25")
    assert task_limited.max_wall_seconds == 90

    policy_limited = orchestrator._effective_model_budget(  # type: ignore[attr-defined]
        policy,
        remaining_cost_usd=Decimal("9.00"),
        remaining_wall_seconds=900,
    )
    assert policy_limited.max_cost_usd == Decimal("4.00")
    assert policy_limited.max_wall_seconds == 300


def test_effective_source_budget_is_exact_member_and_remaining_slot_minimum() -> None:
    effective = orchestrator._effective_source_budget(  # type: ignore[attr-defined]
        exact_bundle_member_count=7,
        remaining_source_slots=3,
    )
    assert effective == 3
    assert orchestrator._effective_source_budget(  # type: ignore[attr-defined]
        exact_bundle_member_count=2,
        remaining_source_slots=9,
    ) == 2


@pytest.mark.parametrize(
    ("work_kind", "expected"),
    (
        ("channel_radar", ("fact",)),
        ("voc_jtbd", ("fact",)),
        ("competitor_research", ("fact", "inference")),
        ("content_analysis", ("fact", "inference")),
        ("opportunity_scoring", ("inference", "recommendation")),
        ("red_team", ()),
    ),
)
def test_required_output_claim_types_are_server_owned(
    work_kind: str,
    expected: tuple[str, ...],
) -> None:
    assert orchestrator._required_output_claim_types(work_kind) == expected  # type: ignore[attr-defined]


def test_execution_contract_requires_exactly_one_market() -> None:
    contract = ResearchContract.create(
        contract_id=uuid4(),
        task_id=uuid4(),
        revision=1,
        objective="Reject ambiguous market execution.",
        decision_context="R6-O A+A exact market scope.",
        markets=(
            MarketScope(
                country="US",
                locale="en-US",
                currency="USD",
                timezone="UTC",
            ),
            MarketScope(
                country="CA",
                locale="en-CA",
                currency="CAD",
                timezone="UTC",
            ),
        ),
        time_range=TimeRange(
            start_at=datetime(2026, 1, 1, tzinfo=UTC),
            end_at=datetime(2026, 2, 1, tzinfo=UTC),
        ),
        subquestions=(
            PlannedSubquestion(
                subquestion_id=uuid4(),
                question="What is the exact approved question?",
            ),
        ),
        included_sources={ConnectorKind.WEB_PAGE},
        excluded_sources=set(),
        estimated_minutes_low=5,
        estimated_minutes_high=10,
        max_cost_usd=Decimal("5"),
        max_wall_minutes=5,
        source_budget=3,
        max_expansion_rounds=1,
        stop_conditions={StopCondition.EVIDENCE_SUFFICIENT},
        access_limitations=(),
        approver_user_ids={uuid4()},
        approval_expires_at=datetime(2030, 1, 1, tzinfo=UTC),
    )

    with pytest.raises(orchestrator.OrchestratorError, match="EXECUTION_MARKET_SCOPE_INVALID"):
        orchestrator._execution_market(contract)  # type: ignore[attr-defined]
