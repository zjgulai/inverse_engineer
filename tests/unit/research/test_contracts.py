import asyncio
import json
import os
from collections.abc import Iterator
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.config import Settings
from app.db.session import create_session_factory, require_test_database_url

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@127.0.0.1:55433/gtm_agent_test"
)


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


@pytest.fixture(scope="module", autouse=True)
def migration_environment() -> Iterator[None]:
    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = _test_database_url()
    command.upgrade(Config("alembic.ini"), "head")
    try:
        yield
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous


def _base_settings() -> dict[str, Any]:
    return {
        "app_env": "test",
        "database_url": _test_database_url(),
        "migration_database_url": _test_database_url(),
        "test_database_url": _test_database_url(),
        "redis_url": "redis://127.0.0.1:6379/15",
        "object_store_endpoint": "https://objects.test.example.com",
        "object_store_bucket": "gtm-agent-test",
        "object_store_region": "us-west-2",
        "object_store_access_key": "test-access-key",
        "object_store_secret_key": "test-secret-key",
        "report_token_active_key_id": "test-key",
        "report_token_peppers": {"test-key": "test-pepper"},
    }


def _contract_values() -> dict[str, Any]:
    from app.research.contracts import (
        AccessLimitation,
        ConnectorKind,
        MarketScope,
        PlannedSubquestion,
        StopCondition,
        TimeRange,
    )

    return {
        "contract_id": UUID("00000000-0000-4000-8000-000000000101"),
        "task_id": UUID("00000000-0000-4000-8000-000000000102"),
        "revision": 1,
        "objective": "Compare the approved competitor channel strategy",
        "decision_context": "Decide which Q4 channel experiment to fund",
        "markets": [
            MarketScope(
                country="US",
                locale="en-US",
                currency="USD",
                timezone="America/Los_Angeles",
            )
        ],
        "time_range": TimeRange(
            start_at=datetime(2026, 1, 1, tzinfo=UTC),
            end_at=datetime(2026, 6, 30, tzinfo=UTC),
        ),
        "subquestions": [
            PlannedSubquestion(
                subquestion_id=UUID("00000000-0000-4000-8000-000000000201"),
                question="Which channel actions changed during the window?",
            )
        ],
        "included_sources": {
            ConnectorKind.WEB_PAGE,
            ConnectorKind.OFFICIAL_FILING_SEC,
        },
        "excluded_sources": {ConnectorKind.REDDIT},
        "estimated_minutes_low": 10,
        "estimated_minutes_high": 20,
        "max_cost_usd": Decimal("4.25"),
        "max_wall_minutes": 30,
        "source_budget": 12,
        "max_expansion_rounds": 2,
        "stop_conditions": {
            StopCondition.BUDGET_EXHAUSTED,
            StopCondition.EVIDENCE_SUFFICIENT,
        },
        "access_limitations": [
            AccessLimitation(
                connector=ConnectorKind.REDDIT,
                code="SOURCE_UNAVAILABLE",
                detail="Commercial API approval is not configured",
            )
        ],
        "approver_user_ids": {UUID("00000000-0000-4000-8000-000000000301")},
        "approval_expires_at": datetime(2026, 7, 14, tzinfo=UTC),
    }


def _contract(**changes: object) -> Any:
    from app.research.contracts import ResearchContract

    values = _contract_values()
    values.update(changes)
    return ResearchContract.create(**values)


def test_planner_startup_fails_closed_without_both_admin_limits() -> None:
    from app.research.planner import DeepResearchDisabled, ResearchPlannerPolicy

    settings = Settings(_env_file=None, **_base_settings())

    assert settings.deep_research_enabled is False
    with pytest.raises(DeepResearchDisabled):
        ResearchPlannerPolicy.from_settings(settings)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("deep_research_max_cost_usd", Decimal("0")),
        ("deep_research_max_cost_usd", Decimal("-0.01")),
        ("deep_research_max_wall_minutes", 0),
        ("deep_research_max_wall_minutes", -1),
    ],
)
def test_admin_limits_must_be_positive(field: str, value: object) -> None:
    values = _base_settings()
    values.update(
        deep_research_max_cost_usd=Decimal("5.00"),
        deep_research_max_wall_minutes=45,
    )
    values[field] = value

    with pytest.raises(ValidationError):
        Settings(_env_file=None, **values)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("max_cost_usd", Decimal("0")),
        ("max_cost_usd", Decimal("-1")),
        ("source_budget", 0),
        ("max_wall_minutes", 0),
    ],
)
def test_contract_limits_must_be_positive(field: str, value: object) -> None:
    with pytest.raises(ValidationError):
        _contract(**{field: value})


def test_contract_cost_rejects_unrepresentable_numeric_scale() -> None:
    with pytest.raises(ValidationError):
        _contract(max_cost_usd=Decimal("0.1234567890123"))


def test_contract_cost_accepts_representable_trailing_zero() -> None:
    contract = _contract(max_cost_usd=Decimal("4.2500000000000"))

    assert contract.max_cost_usd == Decimal("4.25")


def test_contract_rejects_ninth_subquestion() -> None:
    from app.research.contracts import PlannedSubquestion

    subquestions = [
        PlannedSubquestion(subquestion_id=uuid4(), question=f"Question {index}")
        for index in range(1, 10)
    ]

    with pytest.raises(ValidationError):
        _contract(subquestions=subquestions)


def test_contract_rejects_third_expansion_round() -> None:
    with pytest.raises(ValidationError):
        _contract(max_expansion_rounds=3)


@pytest.mark.parametrize(
    ("contract_change", "value"),
    [
        ("max_cost_usd", Decimal("5.01")),
        ("max_wall_minutes", 46),
    ],
)
def test_contract_cannot_exceed_admin_cost_or_wall_cap(contract_change: str, value: object) -> None:
    from app.research.planner import PlannerLimitExceeded, ResearchPlannerPolicy

    settings_values = _base_settings()
    settings_values.update(
        deep_research_max_cost_usd=Decimal("5.00"),
        deep_research_max_wall_minutes=45,
    )
    policy = ResearchPlannerPolicy.from_settings(Settings(_env_file=None, **settings_values))

    with pytest.raises(PlannerLimitExceeded):
        policy.validate_contract(_contract(**{contract_change: value}))


def test_contract_rejects_source_included_and_excluded_at_once() -> None:
    from app.research.contracts import ConnectorKind

    with pytest.raises(ValidationError):
        _contract(
            included_sources={ConnectorKind.WEB_PAGE},
            excluded_sources={ConnectorKind.WEB_PAGE},
        )


def test_contract_rejects_naive_time_range() -> None:
    from app.research.contracts import TimeRange

    with pytest.raises(ValidationError, match="timezone-aware UTC"):
        TimeRange(
            start_at=datetime(2026, 1, 1),
            end_at=datetime(2026, 6, 30, tzinfo=UTC),
        )


def test_approved_revision_is_immutable_in_the_wire_contract() -> None:
    from app.research.contracts import ResearchContractRevision

    revision = ResearchContractRevision(
        contract=_contract(),
        approved_by_user_id=UUID("00000000-0000-4000-8000-000000000301"),
        approved_at=datetime(2026, 7, 1, tzinfo=UTC),
    )

    with pytest.raises(ValidationError, match="frozen"):
        revision.approved_at = datetime(2026, 7, 2, tzinfo=UTC)


def test_contract_hash_is_stable_for_set_insertion_order() -> None:
    from app.research.contracts import ConnectorKind, StopCondition

    first = _contract(
        included_sources={
            ConnectorKind.WEB_PAGE,
            ConnectorKind.OFFICIAL_FILING_SEC,
        },
        stop_conditions={
            StopCondition.BUDGET_EXHAUSTED,
            StopCondition.EVIDENCE_SUFFICIENT,
        },
    )
    second = _contract(
        included_sources={
            ConnectorKind.OFFICIAL_FILING_SEC,
            ConnectorKind.WEB_PAGE,
        },
        stop_conditions={
            StopCondition.EVIDENCE_SUFFICIENT,
            StopCondition.BUDGET_EXHAUSTED,
        },
    )

    assert first.contract_hash == second.contract_hash
    assert first.contract_hash == "7a050fbf55dcf1922919eeb0cc3e7f4011599c9d0a0690c861d6802758296604"


async def _seed_task(engine: AsyncEngine) -> tuple[str, UUID, UUID]:
    tenant_key = f"research-{uuid4()}"
    user_id = uuid4()
    session_id = uuid4()
    task_id = uuid4()
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO tenants (tenant_key, display_name) VALUES (:tenant_key, :tenant_key)"
            ),
            {"tenant_key": tenant_key},
        )
        await connection.execute(
            text(
                "INSERT INTO principals "
                "(tenant_key, principal_id, kind, external_key) "
                "VALUES (:tenant_key, :user_id, 'user', :external_key)"
            ),
            {
                "tenant_key": tenant_key,
                "user_id": user_id,
                "external_key": f"user-{user_id}",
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
                "user_id": user_id,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO research_tasks "
                "(tenant_key, task_id, session_id, ingress_event_key, task_kind, state) "
                "VALUES (:tenant_key, :task_id, :session_id, :event_key, "
                "'deep_research', 'AWAITING_APPROVAL')"
            ),
            {
                "tenant_key": tenant_key,
                "task_id": task_id,
                "session_id": session_id,
                "event_key": f"event-{task_id}",
            },
        )
    return tenant_key, task_id, user_id


async def _seed_budget(engine: AsyncEngine) -> tuple[str, UUID, UUID]:
    tenant_key, task_id, user_id = await _seed_task(engine)
    contract_id = await _seed_approved_contract(
        engine, tenant_key=tenant_key, task_id=task_id, user_id=user_id
    )
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO research_budgets "
                "(tenant_key, task_id, contract_id, contract_revision, "
                "max_cost_usd, source_limit) "
                "VALUES (:tenant_key, :task_id, :contract_id, 1, 1.000000000000, 1)"
            ),
            {
                "tenant_key": tenant_key,
                "task_id": task_id,
                "contract_id": contract_id,
            },
        )
    return tenant_key, task_id, user_id


async def _seed_approved_contract(
    engine: AsyncEngine, *, tenant_key: str, task_id: UUID, user_id: UUID
) -> UUID:
    contract_id = uuid4()
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO research_contracts "
                "(tenant_key, task_id, contract_id, current_revision) "
                "VALUES (:tenant_key, :task_id, :contract_id, 1)"
            ),
            {
                "tenant_key": tenant_key,
                "task_id": task_id,
                "contract_id": contract_id,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO research_contract_revisions "
                "(tenant_key, task_id, contract_id, revision, contract_hash, "
                "contract_payload) VALUES "
                "(:tenant_key, :task_id, :contract_id, 1, :contract_hash, '{}'::jsonb)"
            ),
            {
                "tenant_key": tenant_key,
                "task_id": task_id,
                "contract_id": contract_id,
                "contract_hash": "a" * 64,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO research_contract_approvals "
                "(tenant_key, task_id, approval_id, contract_id, revision, "
                "approver_user_id, action_token_hash) VALUES "
                "(:tenant_key, :task_id, :approval_id, :contract_id, 1, "
                ":approver_user_id, :action_token_hash)"
            ),
            {
                "tenant_key": tenant_key,
                "task_id": task_id,
                "approval_id": uuid4(),
                "contract_id": contract_id,
                "approver_user_id": user_id,
                "action_token_hash": uuid4().hex * 2,
            },
        )
    return contract_id


async def _exercise_budget_race() -> None:
    from app.research.budget import (
        BudgetDenied,
        BudgetReservation,
        PostgresBudgetStore,
    )

    engine = create_async_engine(_test_database_url(), pool_size=4, max_overflow=0)
    try:
        tenant_key, task_id, _ = await _seed_budget(engine)
        session_factory = create_session_factory(engine)
        store = PostgresBudgetStore(session_factory, tenant_key=tenant_key)

        outcomes = await asyncio.gather(
            store.reserve(task_id, "model-a", Decimal("1.00"), source_slots=1),
            store.reserve(task_id, "model-b", Decimal("1.00"), source_slots=1),
        )

        assert len([item for item in outcomes if isinstance(item, BudgetReservation)]) == 1
        assert len([item for item in outcomes if isinstance(item, BudgetDenied)]) == 1
        snapshot = await store.snapshot(task_id)
        assert snapshot.reserved_cost_usd == Decimal("1.000000000000")
        assert snapshot.remaining_cost_usd == Decimal("0E-12")
        assert snapshot.reserved_source_slots == 1
        assert snapshot.remaining_source_slots == 0
        assert snapshot.remaining_cost_usd >= 0
        assert snapshot.remaining_source_slots >= 0
    finally:
        await engine.dispose()


def test_two_independent_transactions_cannot_reserve_past_remaining_cap() -> None:
    asyncio.run(_exercise_budget_race())


async def _exercise_reservation_idempotency() -> None:
    from app.research.budget import BudgetConflict, BudgetReservation, PostgresBudgetStore

    engine = create_async_engine(_test_database_url())
    try:
        tenant_key, task_id, _ = await _seed_budget(engine)
        store = PostgresBudgetStore(create_session_factory(engine), tenant_key=tenant_key)

        first = await store.reserve(task_id, "same-operation", Decimal("0.50"), source_slots=1)
        repeated = await store.reserve(task_id, "same-operation", Decimal("0.50"), source_slots=1)

        assert isinstance(first, BudgetReservation)
        assert repeated == first
        with pytest.raises(BudgetConflict):
            await store.reserve(task_id, "same-operation", Decimal("0.40"), source_slots=1)
    finally:
        await engine.dispose()


def test_operation_key_is_idempotent_and_conflicting_payload_fails_closed() -> None:
    asyncio.run(_exercise_reservation_idempotency())


async def _exercise_budget_numeric_scale_validation() -> None:
    from app.research.budget import BudgetReservation, PostgresBudgetStore

    engine = create_async_engine(_test_database_url())
    try:
        tenant_key, task_id, _ = await _seed_budget(engine)
        store = PostgresBudgetStore(
            create_session_factory(engine), tenant_key=tenant_key
        )

        with pytest.raises(ValueError, match=r"NUMERIC\(24,12\)"):
            await store.reserve(
                task_id,
                "unrepresentable-reserve",
                Decimal("0.1234567890123"),
            )

        first = await store.reserve(
            task_id,
            "trailing-zero-reserve",
            Decimal("0.5000000000000"),
        )
        repeated = await store.reserve(
            task_id,
            "trailing-zero-reserve",
            Decimal("0.5000000000000"),
        )
        assert isinstance(first, BudgetReservation)
        assert repeated == first

        with pytest.raises(ValueError, match=r"NUMERIC\(24,12\)"):
            await store.settle(
                first.reservation_id,
                Decimal("0.1234567890123"),
            )
    finally:
        await engine.dispose()


def test_budget_store_rejects_unrepresentable_numeric_scale_before_write() -> None:
    asyncio.run(_exercise_budget_numeric_scale_validation())


async def _exercise_budget_settlement() -> None:
    from app.research.budget import BudgetConflict, BudgetReservation, PostgresBudgetStore

    engine = create_async_engine(_test_database_url())
    try:
        tenant_key, task_id, _ = await _seed_budget(engine)
        store = PostgresBudgetStore(
            create_session_factory(engine), tenant_key=tenant_key
        )
        reservation = await store.reserve(
            task_id, "settled-operation", Decimal("0.80"), source_slots=1
        )
        assert isinstance(reservation, BudgetReservation)

        settled = await store.settle(reservation.reservation_id, Decimal("0.30"))
        repeated = await store.settle(reservation.reservation_id, Decimal("0.30"))

        assert repeated == settled
        assert settled.reserved_cost_usd == Decimal("0E-12")
        assert settled.spent_cost_usd == Decimal("0.300000000000")
        assert settled.remaining_cost_usd == Decimal("0.700000000000")
        assert settled.reserved_source_slots == 0
        assert settled.consumed_source_slots == 1
        assert settled.remaining_source_slots == 0
        with pytest.raises(BudgetConflict):
            await store.settle(reservation.reservation_id, Decimal("0.20"))
    finally:
        await engine.dispose()


def test_settle_releases_unused_cost_and_consumes_reserved_source_slot() -> None:
    asyncio.run(_exercise_budget_settlement())


async def _exercise_budget_requires_approved_contract() -> None:
    engine = create_async_engine(_test_database_url())
    try:
        tenant_key, task_id, _ = await _seed_task(engine)
        contract_id = uuid4()
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO research_contracts "
                    "(tenant_key, task_id, contract_id, current_revision) "
                    "VALUES (:tenant_key, :task_id, :contract_id, 1)"
                ),
                {
                    "tenant_key": tenant_key,
                    "task_id": task_id,
                    "contract_id": contract_id,
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO research_contract_revisions "
                    "(tenant_key, task_id, contract_id, revision, contract_hash, "
                    "contract_payload) VALUES "
                    "(:tenant_key, :task_id, :contract_id, 1, :contract_hash, '{}'::jsonb)"
                ),
                {
                    "tenant_key": tenant_key,
                    "task_id": task_id,
                    "contract_id": contract_id,
                    "contract_hash": "a" * 64,
                },
            )

        with pytest.raises(DBAPIError) as exc_info:
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "INSERT INTO research_budgets "
                        "(tenant_key, task_id, contract_id, contract_revision, "
                        "max_cost_usd, source_limit) VALUES "
                        "(:tenant_key, :task_id, :contract_id, 1, 1.00, 1)"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "task_id": task_id,
                        "contract_id": contract_id,
                    },
                )
        assert getattr(exc_info.value.orig, "sqlstate", None) == "23503"
    finally:
        await engine.dispose()


def test_budget_row_requires_the_exact_approved_contract_revision() -> None:
    asyncio.run(_exercise_budget_requires_approved_contract())


async def _exercise_approved_revision_database_guard() -> None:
    engine = create_async_engine(_test_database_url())
    try:
        tenant_key, task_id, _ = await _seed_budget(engine)

        async with engine.connect() as connection:
            transaction = await connection.begin()
            with pytest.raises(DBAPIError):
                await connection.execute(
                    text(
                        "UPDATE research_contract_revisions "
                        "SET contract_payload = '{\"mutated\": true}'::jsonb "
                        "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                        "AND revision = 1"
                    ),
                    {"tenant_key": tenant_key, "task_id": task_id},
                )
            await transaction.rollback()
    finally:
        await engine.dispose()


def test_approved_revision_is_immutable_in_postgresql() -> None:
    asyncio.run(_exercise_approved_revision_database_guard())


async def _seed_unapproved_revision(
    engine: AsyncEngine, *, revision: int
) -> tuple[str, UUID, UUID, UUID]:
    tenant_key, task_id, user_id = await _seed_task(engine)
    contract_id = uuid4()
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO research_contracts "
                "(tenant_key, task_id, contract_id, current_revision) "
                "VALUES (:tenant_key, :task_id, :contract_id, 1)"
            ),
            {
                "tenant_key": tenant_key,
                "task_id": task_id,
                "contract_id": contract_id,
            },
        )
        for item_revision in range(1, revision + 1):
            await connection.execute(
                text(
                    "INSERT INTO research_contract_revisions "
                    "(tenant_key, task_id, contract_id, revision, contract_hash, "
                    "contract_payload) VALUES "
                    "(:tenant_key, :task_id, :contract_id, :revision, "
                    ":contract_hash, :contract_payload)"
                ),
                {
                    "tenant_key": tenant_key,
                    "task_id": task_id,
                    "contract_id": contract_id,
                    "revision": item_revision,
                    "contract_hash": f"{item_revision:064x}",
                    "contract_payload": json.dumps({"revision": item_revision}),
                },
            )
    return tenant_key, task_id, user_id, contract_id


async def _exercise_unapproved_revision_append_only() -> None:
    engine = create_async_engine(_test_database_url())
    try:
        tenant_key, task_id, _, contract_id = await _seed_unapproved_revision(
            engine, revision=2
        )
        async with engine.connect() as connection:
            transaction = await connection.begin()
            with pytest.raises(DBAPIError):
                await connection.execute(
                    text(
                        "UPDATE research_contract_revisions "
                        "SET contract_payload = '{\"mutated\": true}'::jsonb "
                        "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                        "AND contract_id = :contract_id AND revision = 2"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "task_id": task_id,
                        "contract_id": contract_id,
                    },
                )
            await transaction.rollback()

        async with engine.connect() as connection:
            transaction = await connection.begin()
            with pytest.raises(DBAPIError):
                await connection.execute(
                    text(
                        "DELETE FROM research_contract_revisions "
                        "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                        "AND contract_id = :contract_id AND revision = 2"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "task_id": task_id,
                        "contract_id": contract_id,
                    },
                )
            await transaction.rollback()
    finally:
        await engine.dispose()


def test_unapproved_revisions_are_append_only_in_postgresql() -> None:
    asyncio.run(_exercise_unapproved_revision_append_only())


async def _exercise_approval_revision_race() -> None:
    engine = create_async_engine(_test_database_url(), pool_size=2, max_overflow=0)
    try:
        tenant_key, task_id, user_id, contract_id = await _seed_unapproved_revision(
            engine, revision=1
        )
        approval_connection = await engine.connect()
        mutation_connection = await engine.connect()
        try:
            approval_transaction = await approval_connection.begin()
            mutation_transaction = await mutation_connection.begin()
            try:
                await approval_connection.execute(
                    text(
                        "INSERT INTO research_contract_approvals "
                        "(tenant_key, task_id, approval_id, contract_id, revision, "
                        "approver_user_id, action_token_hash) VALUES "
                        "(:tenant_key, :task_id, :approval_id, :contract_id, 1, "
                        ":approver_user_id, :action_token_hash)"
                    ),
                    {
                        "tenant_key": tenant_key,
                        "task_id": task_id,
                        "approval_id": uuid4(),
                        "contract_id": contract_id,
                        "approver_user_id": user_id,
                        "action_token_hash": uuid4().hex * 2,
                    },
                )
                with pytest.raises(DBAPIError):
                    await mutation_connection.execute(
                        text(
                            "UPDATE research_contract_revisions "
                            "SET contract_hash = :mutated_hash "
                            "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                            "AND contract_id = :contract_id AND revision = 1"
                        ),
                        {
                            "mutated_hash": "f" * 64,
                            "tenant_key": tenant_key,
                            "task_id": task_id,
                            "contract_id": contract_id,
                        },
                    )
                await mutation_transaction.rollback()
                await approval_transaction.commit()
            finally:
                if mutation_transaction.is_active:
                    await mutation_transaction.rollback()
                if approval_transaction.is_active:
                    await approval_transaction.rollback()
        finally:
            await approval_connection.close()
            await mutation_connection.close()

        async with engine.connect() as connection:
            contract_hash = await connection.scalar(
                text(
                    "SELECT contract_hash FROM research_contract_revisions "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id "
                    "AND contract_id = :contract_id AND revision = 1"
                ),
                {
                    "tenant_key": tenant_key,
                    "task_id": task_id,
                    "contract_id": contract_id,
                },
            )
        assert contract_hash == f"{1:064x}"
    finally:
        await engine.dispose()


def test_revision_cannot_mutate_while_approval_is_uncommitted() -> None:
    asyncio.run(_exercise_approval_revision_race())


async def _seed_work_items(engine: AsyncEngine, count: int) -> tuple[str, UUID, list[UUID]]:
    tenant_key, task_id, _ = await _seed_task(engine)
    work_item_ids = [uuid4() for _ in range(count)]
    async with engine.begin() as connection:
        for index, work_item_id in enumerate(work_item_ids, start=1):
            await connection.execute(
                text(
                    "INSERT INTO research_work_items "
                    "(tenant_key, task_id, work_item_id, work_item_key, work_kind, "
                    "payload_hash) VALUES "
                    "(:tenant_key, :task_id, :work_item_id, :work_item_key, "
                    "'research', :payload_hash)"
                ),
                {
                    "tenant_key": tenant_key,
                    "task_id": task_id,
                    "work_item_id": work_item_id,
                    "work_item_key": f"work-{index}",
                    "payload_hash": f"{index:064x}",
                },
            )
    return tenant_key, task_id, work_item_ids


async def _insert_dependency(
    engine: AsyncEngine,
    *,
    tenant_key: str,
    task_id: UUID,
    work_item_id: UUID,
    depends_on_work_item_id: UUID,
) -> None:
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO research_work_item_dependencies "
                "(tenant_key, task_id, work_item_id, depends_on_work_item_id) "
                "VALUES (:tenant_key, :task_id, :work_item_id, :depends_on_work_item_id)"
            ),
            {
                "tenant_key": tenant_key,
                "task_id": task_id,
                "work_item_id": work_item_id,
                "depends_on_work_item_id": depends_on_work_item_id,
            },
        )


async def _exercise_sequential_dependency_cycles() -> None:
    engine = create_async_engine(_test_database_url())
    try:
        tenant_key, task_id, items = await _seed_work_items(engine, 3)
        first, second, third = items
        await _insert_dependency(
            engine,
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_id=first,
            depends_on_work_item_id=second,
        )
        with pytest.raises(DBAPIError):
            await _insert_dependency(
                engine,
                tenant_key=tenant_key,
                task_id=task_id,
                work_item_id=second,
                depends_on_work_item_id=first,
            )

        await _insert_dependency(
            engine,
            tenant_key=tenant_key,
            task_id=task_id,
            work_item_id=second,
            depends_on_work_item_id=third,
        )
        with pytest.raises(DBAPIError):
            await _insert_dependency(
                engine,
                tenant_key=tenant_key,
                task_id=task_id,
                work_item_id=third,
                depends_on_work_item_id=first,
            )
    finally:
        await engine.dispose()


def test_dependency_table_rejects_two_and_three_node_cycles() -> None:
    asyncio.run(_exercise_sequential_dependency_cycles())


async def _exercise_concurrent_dependency_cycle() -> None:
    engine = create_async_engine(_test_database_url(), pool_size=2, max_overflow=0)
    try:
        tenant_key, task_id, items = await _seed_work_items(engine, 2)
        first, second = items
        results = await asyncio.gather(
            _insert_dependency(
                engine,
                tenant_key=tenant_key,
                task_id=task_id,
                work_item_id=first,
                depends_on_work_item_id=second,
            ),
            _insert_dependency(
                engine,
                tenant_key=tenant_key,
                task_id=task_id,
                work_item_id=second,
                depends_on_work_item_id=first,
            ),
            return_exceptions=True,
        )
        assert len([result for result in results if result is None]) == 1
        assert len([result for result in results if isinstance(result, DBAPIError)]) == 1
        async with engine.connect() as connection:
            edge_count = await connection.scalar(
                text(
                    "SELECT count(*) FROM research_work_item_dependencies "
                    "WHERE tenant_key = :tenant_key AND task_id = :task_id"
                ),
                {"tenant_key": tenant_key, "task_id": task_id},
            )
        assert edge_count == 1
    finally:
        await engine.dispose()


def test_concurrent_dependency_inserts_cannot_create_a_cycle() -> None:
    asyncio.run(_exercise_concurrent_dependency_cycle())
