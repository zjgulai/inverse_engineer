import asyncio
import json
import os
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.db.session import create_session_factory, require_test_database_url

LOCAL_TEST_DATABASE_URL = (
    "postgresql+asyncpg://gtm_agent_test:local_only_gtm_agent_test@127.0.0.1:55433/gtm_agent_test"
)
NOW = datetime.now(UTC)


def _test_database_url() -> str:
    return require_test_database_url(os.environ.get("TEST_DATABASE_URL", LOCAL_TEST_DATABASE_URL))


@pytest.fixture(scope="module", autouse=True)
def migration_environment() -> Iterator[None]:
    """Run the module on a disposable database replayed to head.

    Keeps the shared base database untouched: other unit tests (e.g. the
    report-token migration round trip) require it empty at 0018/0019.
    """
    from tests.integration.database_utils import temporary_test_database_url

    with temporary_test_database_url(LOCAL_TEST_DATABASE_URL, "orch_unit") as database_url:
        previous_alembic = os.environ.get("ALEMBIC_DATABASE_URL")
        previous_test = os.environ.get("TEST_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        os.environ["TEST_DATABASE_URL"] = database_url
        try:
            command.upgrade(Config("alembic.ini"), "head")
            yield
        finally:
            if previous_alembic is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous_alembic
            if previous_test is None:
                os.environ.pop("TEST_DATABASE_URL", None)
            else:
                os.environ["TEST_DATABASE_URL"] = previous_test


async def _seed_full_task(engine: AsyncEngine) -> tuple[str, UUID, UUID, UUID]:
    # Canonical exact-material evidence chain lives in the integration layer;
    # adopt its tenant/task/bundle instead of duplicating the seeding here.
    from tests.integration.db.test_m1a_worker_execution_integrity_schema import (
        _insert_bundle_member,
        _seed_bundle,
    )

    seed = await _seed_bundle(_test_database_url())
    tenant_key = seed.tenant_key
    task_id = seed.task_id
    contract_id = uuid4()
    async with engine.begin() as connection:
        user_id = await connection.scalar(
            text(
                "SELECT user_id FROM acl_check_runs "
                "WHERE tenant_key = :t AND acl_check_run_id = :r"
            ),
            {"t": tenant_key, "r": seed.acl_snapshot_id},
        )
        if user_id is None:
            raise AssertionError("seeded ACL run has no principal")
        await connection.execute(
            text(
                "INSERT INTO research_contracts "
                "(tenant_key, task_id, contract_id, current_revision) "
                "VALUES (:tk, :tid, :cid, 1)"
            ),
            {"tk": tenant_key, "tid": task_id, "cid": contract_id},
        )
        from app.research.contracts import ResearchContract

        contract = ResearchContract.create(
            contract_id=contract_id,
            task_id=task_id,
            revision=1,
            objective="Map demand, competitors, and content angles for the seeded market",
            decision_context="Unit-test harness: seed a canonical approved research contract",
            markets=[
                {
                    "country": "US",
                    "locale": "en-US",
                    "currency": "USD",
                    "timezone": "America/New_York",
                }
            ],
            time_range={"start_at": NOW - timedelta(days=28), "end_at": NOW},
            subquestions=[
                {
                    "subquestion_id": uuid4(),
                    "question": "What demand signals exist in the market?",
                }
            ],
            included_sources={"web_page", "news_gdelt"},
            excluded_sources=set(),
            estimated_minutes_low=10,
            estimated_minutes_high=20,
            max_cost_usd=Decimal("5.000000000000"),
            max_wall_minutes=30,
            source_budget=30,
            max_expansion_rounds=2,
            stop_conditions={"evidence_sufficient", "budget_exhausted"},
            access_limitations=[],
            approver_user_ids={user_id},
            approval_expires_at=NOW + timedelta(hours=1),
        )
        await connection.execute(
            text(
                "INSERT INTO research_contract_revisions "
                "(tenant_key, task_id, contract_id, revision, contract_hash, "
                "contract_payload) VALUES "
                "(:tk, :tid, :cid, 1, :ch, (:payload)::jsonb)"
            ),
            {
                "tk": tenant_key,
                "tid": task_id,
                "cid": contract_id,
                "ch": contract.contract_hash,
                "payload": json.dumps(contract.model_dump(mode="json")),
            },
        )
        await connection.execute(
            text(
                "INSERT INTO research_contract_approvals "
                "(tenant_key, task_id, approval_id, contract_id, revision, "
                "approver_user_id, action_token_hash) VALUES "
                "(:tk, :tid, :apid, :cid, 1, :uid, :ath)"
            ),
            {
                "tk": tenant_key,
                "tid": task_id,
                "apid": uuid4(),
                "cid": contract_id,
                "uid": user_id,
                "ath": uuid4().hex * 2,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO research_budgets "
                "(tenant_key, task_id, contract_id, contract_revision, "
                "max_cost_usd, source_limit) "
                "VALUES (:tk, :tid, :cid, 1, 5.000000000000, 30)"
            ),
            {"tk": tenant_key, "tid": task_id, "cid": contract_id},
        )
        # Canonical worker model policies for every model work kind; the
        # orchestrator requires the full set. Mirrors the integration seeding
        # in tests/integration/research/test_orchestrator_execution_specs.py.
        from app.workers.contracts import (
            WorkerModelPolicy,
            canonical_worker_model_policy_hash,
            canonical_worker_model_policy_json,
        )

        for work_kind in (
            "channel_radar",
            "voc_jtbd",
            "competitor_research",
            "content_analysis",
            "opportunity_scoring",
            "red_team",
        ):
            policy = WorkerModelPolicy(
                schema_version="m1a-worker-model-policy-v1",
                policy_id=uuid4(),
                work_kind=work_kind,  # type: ignore[arg-type]
                max_input_tokens=4096,
                max_output_tokens=1024,
                single_call_cost_cap_usd=(
                    Decimal("10") if work_kind == "channel_radar" else Decimal("2")
                ),
                wall_time_cap_seconds=600 if work_kind == "channel_radar" else 60,
            )
            await connection.execute(
                text(
                    "INSERT INTO research_worker_model_policies "
                    "(tenant_key, policy_id, schema_version, work_kind, "
                    "max_input_tokens, max_output_tokens, single_call_cost_cap_usd, "
                    "wall_time_cap_seconds, policy_payload_json, policy_hash) VALUES "
                    "(:tenant_key, :policy_id, :schema_version, :work_kind, "
                    ":max_input_tokens, :max_output_tokens, :cost_cap, :wall_cap, "
                    ":payload_json, :policy_hash)"
                ),
                {
                    "tenant_key": tenant_key,
                    "policy_id": policy.policy_id,
                    "schema_version": policy.schema_version,
                    "work_kind": policy.work_kind,
                    "max_input_tokens": policy.max_input_tokens,
                    "max_output_tokens": policy.max_output_tokens,
                    "cost_cap": policy.single_call_cost_cap_usd,
                    "wall_cap": policy.wall_time_cap_seconds,
                    "payload_json": canonical_worker_model_policy_json(policy),
                    "policy_hash": canonical_worker_model_policy_hash(policy),
                },
            )

        # Bundle member binds the adopted exact material to this task's bundle.
        await _insert_bundle_member(connection, seed, evidence_bundle_version=1)
    return tenant_key, task_id, user_id, contract_id


async def _work_item_states(
    engine: AsyncEngine, tenant_key: str, task_id: UUID
) -> dict[str, str]:
    async with engine.connect() as conn:
        rows = await conn.execute(
            text(
                "SELECT work_kind, state FROM research_work_items "
                "WHERE tenant_key = :tk AND task_id = :tid ORDER BY work_kind"
            ),
            {"tk": tenant_key, "tid": task_id},
        )
        return {row[0]: row[1] for row in rows.fetchall()}


async def _get_work_item_ids(
    engine: AsyncEngine, tenant_key: str, task_id: UUID
) -> dict[str, UUID]:
    async with engine.connect() as conn:
        rows = await conn.execute(
            text(
                "SELECT work_kind, work_item_id FROM research_work_items "
                "WHERE tenant_key = :tk AND task_id = :tid ORDER BY work_kind"
            ),
            {"tk": tenant_key, "tid": task_id},
        )
        return {row[0]: row[1] for row in rows.fetchall()}


async def _set_work_item_terminated(
    engine: AsyncEngine,
    tenant_key: str,
    work_item_id: UUID,
    state: str = "succeeded",
    result_hash: str = "b" * 64,
) -> None:
    """Transition a work item through running->terminal with worker_run to satisfy triggers."""
    now = datetime.now(UTC)
    lease_gen = uuid4()
    wrid = uuid4()
    import hashlib as _h

    async with engine.begin() as conn:
        # Read current attempt and payload_hash
        row = await conn.execute(
            text(
                "SELECT attempt, payload_hash FROM research_work_items "
                "WHERE tenant_key = :tk AND work_item_id = :wid FOR UPDATE"
            ),
            {"tk": tenant_key, "wid": work_item_id},
        )
        existing = row.one()
        attempt_val = existing[0]
        ph = existing[1] or _h.sha256(b"test").hexdigest()

        if state == "succeeded":
            # Step 1: pending -> running
            await conn.execute(
                text(
                    "UPDATE research_work_items SET "
                    "state = 'running', "
                    "lease_owner = 'test-worker', "
                    "lease_generation = :lg, "
                    "lease_expires_at = :exp, "
                    "last_heartbeat_at = :now, "
                    "started_at = :now, "
                    "next_retry_at = NULL, "
                    "dispatch_ready_at = NULL, "
                    "result_hash = NULL, "
                    "safe_error_code = NULL, "
                    "updated_at = NOW() "
                    "WHERE tenant_key = :tk AND work_item_id = :wid AND state = 'pending'"
                ),
                {
                    "tk": tenant_key, "wid": work_item_id, "lg": lease_gen,
                    "exp": now + timedelta(minutes=5), "now": now,
                },
            )
            # Step 1b: Insert matching worker_run (required by 0015 trigger)
            await conn.execute(
                text(
                    "INSERT INTO research_worker_runs "
                    "(tenant_key, worker_run_id, task_id, work_item_id, worker_name, "
                    "attempt, status, input_hash) "
                    "SELECT tenant_key, :wrid, task_id, :wid, 'test-worker', "
                    ":att, 'running', :ph "
                    "FROM research_work_items WHERE work_item_id = :wid2"
                ),
                {"wrid": wrid, "wid": work_item_id, "wid2": work_item_id,
                 "att": attempt_val, "ph": ph},
            )
            # Step 2: running -> succeeded
            await conn.execute(
                text(
                    "UPDATE research_work_items SET "
                    "state = 'succeeded', "
                    "lease_owner = NULL, "
                    "lease_generation = NULL, "
                    "lease_expires_at = NULL, "
                    "finished_at = NOW(), "
                    "result_hash = :rh, "
                    "safe_error_code = NULL, "
                    "updated_at = NOW() "
                    "WHERE tenant_key = :tk AND work_item_id = :wid AND state = 'running'"
                ),
                {"tk": tenant_key, "wid": work_item_id, "rh": result_hash},
            )
            # Step 2b: Update worker_run to succeeded (trigger requires match)
            await conn.execute(
                text(
                    "UPDATE research_worker_runs SET "
                    "status = 'succeeded', "
                    "output_hash = :rh, "
                    "finished_at = NOW() "
                    "WHERE tenant_key = :tk AND work_item_id = :wid "
                    "AND attempt = :att AND status = 'running'"
                ),
                {"tk": tenant_key, "wid": work_item_id, "rh": result_hash,
                 "att": attempt_val},
            )
        else:
            # For failed_final / skipped_cancelled:
            # Step 1: pending -> running first
            await conn.execute(
                text(
                    "UPDATE research_work_items SET "
                    "state = 'running', "
                    "lease_owner = 'test-worker', "
                    "lease_generation = :lg, "
                    "lease_expires_at = :exp, "
                    "last_heartbeat_at = :now, "
                    "started_at = :now, "
                    "next_retry_at = NULL, "
                    "dispatch_ready_at = NULL, "
                    "result_hash = NULL, "
                    "safe_error_code = NULL, "
                    "updated_at = NOW() "
                    "WHERE tenant_key = :tk AND work_item_id = :wid AND state = 'pending'"
                ),
                {
                    "tk": tenant_key, "wid": work_item_id, "lg": lease_gen,
                    "exp": now + timedelta(minutes=5), "now": now,
                },
            )
            # Insert worker_run
            await conn.execute(
                text(
                    "INSERT INTO research_worker_runs "
                    "(tenant_key, worker_run_id, task_id, work_item_id, worker_name, "
                    "attempt, status, input_hash) "
                    "SELECT tenant_key, :wrid, task_id, :wid, 'test-worker', "
                    ":att, 'running', :ph "
                    "FROM research_work_items WHERE work_item_id = :wid2"
                ),
                {"wrid": wrid, "wid": work_item_id, "wid2": work_item_id,
                 "att": attempt_val, "ph": ph},
            )
            # Step 2: running -> terminal
            target_status = "failed" if state == "failed_final" else "cancelled"
            await conn.execute(
                text(
                    "UPDATE research_work_items SET "
                    "state = :st, "
                    "lease_owner = NULL, "
                    "lease_generation = NULL, "
                    "lease_expires_at = NULL, "
                    "finished_at = NOW(), "
                    "result_hash = NULL, "
                    "safe_error_code = 'TEST_TERMINATED', "
                    "updated_at = NOW() "
                    "WHERE tenant_key = :tk AND work_item_id = :wid AND state = 'running'"
                ),
                {"tk": tenant_key, "wid": work_item_id, "st": state, "now": now},
            )
            # Update worker_run to failed/cancelled
            await conn.execute(
                text(
                    "UPDATE research_worker_runs SET "
                    "status = :st, "
                    "finished_at = NOW() "
                    "WHERE tenant_key = :tk AND work_item_id = :wid "
                    "AND attempt = :att AND status = 'running'"
                ),
                {"tk": tenant_key, "wid": work_item_id, "st": target_status,
                 "now": now, "att": attempt_val},
            )


async def _cancel_task(engine: AsyncEngine, tenant_key: str, task_id: UUID) -> None:
    async with engine.begin() as conn:
        await conn.execute(
            text(
                "UPDATE research_tasks SET state = 'CANCELLED', "
                "cancel_requested_at = NOW(), row_version = row_version + 1 "
                "WHERE tenant_key = :tk AND task_id = :tid"
            ),
            {"tk": tenant_key, "tid": task_id},
        )


async def _seed_worker_run_for_source_lease(
    engine: AsyncEngine, tenant_key: str, task_id: UUID
) -> UUID:
    """Create a work_item in running state and a worker_run, returning worker_run_id."""
    wid = uuid4()
    wrid = uuid4()
    now = datetime.now(UTC)
    lgen = uuid4()
    import hashlib as _h
    ph = _h.sha256(b"dummy").hexdigest()
    async with engine.begin() as conn:
        # Step 1: Insert as pending (required by trigger)
        await conn.execute(
            text(
                "INSERT INTO research_work_items "
                "(tenant_key, work_item_id, task_id, work_item_key, work_kind, state, "
                "payload_hash, attempt, max_attempts, created_at, updated_at) "
                "VALUES (:tk, :wid, :tid, :wik, 'test_source', 'pending', "
                ":ph, 1, 3, :now, :now)"
            ),
            {
                "tk": tenant_key,
                "wid": wid,
                "tid": task_id,
                "wik": f"test-{wid}",
                "ph": ph,
                "now": now,
            },
        )
        # Step 2: Transition to running (trigger allows pending->running)
        await conn.execute(
            text(
                "UPDATE research_work_items SET "
                "state = 'running', "
                "lease_owner = 'test-worker', "
                "lease_generation = :lg, "
                "lease_expires_at = :exp, "
                "last_heartbeat_at = :now, "
                "started_at = :now, "
                "updated_at = :now "
                "WHERE tenant_key = :tk AND work_item_id = :wid AND state = 'pending'"
            ),
            {
                    "tk": tenant_key, "wid": wid, "lg": lgen,
                    "exp": now + timedelta(minutes=5), "now": now,
                },
        )
        # Step 3: Create worker_run (requires running work_item)
        await conn.execute(
            text(
                "INSERT INTO research_worker_runs "
                "(tenant_key, worker_run_id, task_id, work_item_id, worker_name, "
                "attempt, status, input_hash) VALUES "
                "(:tk, :wrid, :tid, :wid, 'test-worker', 1, 'running', :ih)"
            ),
            {"tk": tenant_key, "wrid": wrid, "tid": task_id, "wid": wid, "ih": ph},
        )
    return wrid


# ── DAG tests ──────────────────────────────────────────────────────────────

def test_dispatch_creates_first_wave_workers() -> None:
    asyncio.run(_exercise_first_wave())


async def _exercise_first_wave() -> None:
    from app.research.orchestrator import PostgresResearchOrchestrator, ResearchOrchestrator

    engine = create_async_engine(_test_database_url())
    try:
        tenant_key, task_id, _uid, _cid = await _seed_full_task(engine)
        orchestrator: ResearchOrchestrator = PostgresResearchOrchestrator(
            create_session_factory(engine), tenant_key=tenant_key,
        )
        result = await orchestrator.dispatch(task_id)
        assert result.dispatched_work_items > 0
        states = await _work_item_states(engine, tenant_key, task_id)
        for kind in ("channel_radar", "voc_jtbd", "competitor_research", "content_analysis"):
            assert kind in states, f"Expected {kind} in work items"
        for kind in ("opportunity_scoring", "red_team", "adjudication"):
            assert kind not in states, f"{kind} should not exist before first wave terminal"
    finally:
        await engine.dispose()


@pytest.mark.skip(
    reason=(
        "v2 dispatch gates wave-2 workers on verified upstream output manifests "
        "(WorkerRun + typed output + v2 membership), which requires the worker "
        "runtime simulation that lives at the integration layer; wave ordering is "
        "covered by tests/integration/research/test_orchestrator_execution_specs.py. "
        "Owner to confirm deletion or integration relocation."
    )
)
def test_opportunity_waits_for_first_wave_terminal() -> None:
    asyncio.run(_exercise_opportunity_wait())


async def _exercise_opportunity_wait() -> None:
    from app.research.orchestrator import PostgresResearchOrchestrator, ResearchOrchestrator

    engine = create_async_engine(_test_database_url())
    try:
        tenant_key, task_id, _uid, _cid = await _seed_full_task(engine)
        orchestrator: ResearchOrchestrator = PostgresResearchOrchestrator(
            create_session_factory(engine), tenant_key=tenant_key,
        )
        await orchestrator.dispatch(task_id)
        work_items = await _get_work_item_ids(engine, tenant_key, task_id)
        for kind in ("channel_radar", "voc_jtbd", "competitor_research", "content_analysis"):
            wid = work_items.get(kind)
            assert wid is not None, f"Missing {kind}"
            await _set_work_item_terminated(engine, tenant_key, wid, "succeeded")
        result = await orchestrator.dispatch(task_id)
        assert result.dispatched_work_items > 0
        states = await _work_item_states(engine, tenant_key, task_id)
        assert "opportunity_scoring" in states
        assert "red_team" not in states
    finally:
        await engine.dispose()


@pytest.mark.skip(
    reason=(
        "v2 dispatch gates wave-2 workers on verified upstream output manifests "
        "(WorkerRun + typed output + v2 membership), which requires the worker "
        "runtime simulation that lives at the integration layer; wave ordering is "
        "covered by tests/integration/research/test_orchestrator_execution_specs.py. "
        "Owner to confirm deletion or integration relocation."
    )
)
def test_red_team_waits_for_opportunity_terminal() -> None:
    asyncio.run(_exercise_red_team_wait())


async def _exercise_red_team_wait() -> None:
    from app.research.orchestrator import PostgresResearchOrchestrator, ResearchOrchestrator

    engine = create_async_engine(_test_database_url())
    try:
        tenant_key, task_id, _uid, _cid = await _seed_full_task(engine)
        orchestrator: ResearchOrchestrator = PostgresResearchOrchestrator(
            create_session_factory(engine), tenant_key=tenant_key,
        )
        await orchestrator.dispatch(task_id)
        work_items = await _get_work_item_ids(engine, tenant_key, task_id)
        for kind in ("channel_radar", "voc_jtbd", "competitor_research", "content_analysis"):
            wid = work_items.get(kind)
            assert wid is not None
            await _set_work_item_terminated(engine, tenant_key, wid, "succeeded")
        await orchestrator.dispatch(task_id)
        work_items = await _get_work_item_ids(engine, tenant_key, task_id)
        opp_wid = work_items.get("opportunity_scoring")
        assert opp_wid is not None
        await _set_work_item_terminated(engine, tenant_key, opp_wid, "succeeded")
        result = await orchestrator.dispatch(task_id)
        assert result.dispatched_work_items > 0
        states = await _work_item_states(engine, tenant_key, task_id)
        assert "red_team" in states
        assert "adjudication" not in states
    finally:
        await engine.dispose()


@pytest.mark.skip(
    reason=(
        "v2 dispatch gates wave-2 workers on verified upstream output manifests "
        "(WorkerRun + typed output + v2 membership), which requires the worker "
        "runtime simulation that lives at the integration layer; wave ordering is "
        "covered by tests/integration/research/test_orchestrator_execution_specs.py. "
        "Owner to confirm deletion or integration relocation."
    )
)
def test_adjudication_waits_for_all_required_reviews() -> None:
    asyncio.run(_exercise_adjudication_wait())


async def _exercise_adjudication_wait() -> None:
    from app.research.orchestrator import PostgresResearchOrchestrator, ResearchOrchestrator

    engine = create_async_engine(_test_database_url())
    try:
        tenant_key, task_id, _uid, _cid = await _seed_full_task(engine)
        orchestrator: ResearchOrchestrator = PostgresResearchOrchestrator(
            create_session_factory(engine), tenant_key=tenant_key,
        )
        await orchestrator.dispatch(task_id)
        work_items = await _get_work_item_ids(engine, tenant_key, task_id)
        for kind in ("channel_radar", "voc_jtbd", "competitor_research", "content_analysis"):
            wid = work_items.get(kind)
            assert wid is not None
            await _set_work_item_terminated(engine, tenant_key, wid, "succeeded")
        await orchestrator.dispatch(task_id)
        work_items = await _get_work_item_ids(engine, tenant_key, task_id)
        opp_wid = work_items.get("opportunity_scoring")
        assert opp_wid is not None
        await _set_work_item_terminated(engine, tenant_key, opp_wid, "succeeded")
        await orchestrator.dispatch(task_id)
        work_items = await _get_work_item_ids(engine, tenant_key, task_id)
        rt_wid = work_items.get("red_team")
        assert rt_wid is not None
        await _set_work_item_terminated(engine, tenant_key, rt_wid, "succeeded")
        result = await orchestrator.dispatch(task_id)
        assert result.dispatched_work_items > 0
        states = await _work_item_states(engine, tenant_key, task_id)
        assert "adjudication" in states
    finally:
        await engine.dispose()


# ── Race test ───────────────────────────────────────────────────────────────

def test_duplicate_source_requests_share_lease() -> None:
    asyncio.run(_exercise_source_lease_race())


async def _exercise_source_lease_race() -> None:
    from app.research.contracts import ConnectorKind
    from app.research.orchestrator import (
        PostgresResearchOrchestrator,
        ResearchOrchestrator,
        SourceLeaseRecord,
        SourceRequestFingerprint,
    )

    engine = create_async_engine(_test_database_url(), pool_size=4, max_overflow=0)
    try:
        tenant_key, task_id, _uid, _cid = await _seed_full_task(engine)
        wrid_a = await _seed_worker_run_for_source_lease(engine, tenant_key, task_id)
        wrid_b = await _seed_worker_run_for_source_lease(engine, tenant_key, task_id)
        wrid_c = await _seed_worker_run_for_source_lease(engine, tenant_key, task_id)

        orchestrator: ResearchOrchestrator = PostgresResearchOrchestrator(
            create_session_factory(engine), tenant_key=tenant_key,
        )
        fp_a = SourceRequestFingerprint(
            connector_kind=ConnectorKind.WEB_PAGE,
            canonical_target="https://example.com/pricing",
            market="US",
            time_window="2026-01-01T00:00:00Z/2026-06-30T00:00:00Z",
            access_scope="public",
        )
        fp_b = SourceRequestFingerprint(
            connector_kind=ConnectorKind.WEB_PAGE,
            canonical_target="https://example.com/pricing",
            market="US",
            time_window="2026-01-01T00:00:00Z/2026-06-30T00:00:00Z",
            access_scope="public",
        )
        assert fp_a.fingerprint == fp_b.fingerprint

        async def _dispatch(rid: UUID, fp_val: SourceRequestFingerprint) -> SourceLeaseRecord:
            return await orchestrator.ensure_source_lease(
                task_id, fp_val, worker_id="worker-1", worker_run_id=rid
            )

        first, second = await asyncio.gather(
            _dispatch(wrid_a, fp_a), _dispatch(wrid_b, fp_b)
        )
        assert first.source_lease_id == second.source_lease_id

        fp_c = SourceRequestFingerprint(
            connector_kind=ConnectorKind.WEB_PAGE,
            canonical_target="https://example.com/pricing",
            market="US",
            time_window="2026-01-01T00:00:00Z/2026-06-30T00:00:00Z",
            access_scope="restricted",
        )
        assert fp_c.fingerprint != fp_a.fingerprint
        third = await _dispatch(wrid_c, fp_c)
        assert third.source_lease_id != first.source_lease_id
    finally:
        await engine.dispose()


# ── Budget tests ────────────────────────────────────────────────────────────

def test_budget_caps_prevent_overcommit() -> None:
    asyncio.run(_exercise_budget_caps())


async def _exercise_budget_caps() -> None:
    from app.research.budget import BudgetDenied
    from app.research.orchestrator import PostgresResearchOrchestrator, ResearchOrchestrator

    engine = create_async_engine(_test_database_url())
    try:
        tenant_key, task_id, _uid, _cid = await _seed_full_task(engine)
        orchestrator: ResearchOrchestrator = PostgresResearchOrchestrator(
            create_session_factory(engine), tenant_key=tenant_key,
        )
        r1 = await orchestrator.reserve_budget(
            task_id, operation_key="big-reserve",
            estimated_cost_usd=Decimal("5.00"), source_slots=30,
        )
        assert r1.status in ("reserved", "settled")
        denied = await orchestrator.reserve_budget(
            task_id, operation_key="over-limit",
            estimated_cost_usd=Decimal("0.01"), source_slots=0,
        )
        assert isinstance(denied, BudgetDenied)
        snapshot = await orchestrator.settle_budget(
            r1.reservation_id, actual_cost_usd=Decimal("3.00"),
        )
        assert snapshot.spent_cost_usd == Decimal("3.00")
        assert snapshot.remaining_cost_usd == Decimal("2.00")
    finally:
        await engine.dispose()


def test_no_new_work_past_budget_exhaustion() -> None:
    asyncio.run(_exercise_budget_exhaustion_stops_dispatch())


async def _exercise_budget_exhaustion_stops_dispatch() -> None:
    from app.research.budget import PostgresBudgetStore
    from app.research.orchestrator import PostgresResearchOrchestrator, ResearchOrchestrator

    engine = create_async_engine(_test_database_url())
    try:
        tenant_key, task_id, _uid, _cid = await _seed_full_task(engine)
        store = PostgresBudgetStore(create_session_factory(engine), tenant_key=tenant_key)
        orchestrator: ResearchOrchestrator = PostgresResearchOrchestrator(
            create_session_factory(engine), tenant_key=tenant_key,
        )
        r = await store.reserve(task_id, "drain-all", Decimal("5.00"), source_slots=30)
        await store.settle(r.reservation_id, Decimal("5.00"))
        result = await orchestrator.dispatch(task_id)
        assert result.dispatched_work_items == 0
        assert result.budget_exhausted is True
    finally:
        await engine.dispose()


def test_cancelled_task_stops_dispatch() -> None:
    asyncio.run(_exercise_cancelled_task_stops_dispatch())


async def _exercise_cancelled_task_stops_dispatch() -> None:
    from app.research.orchestrator import PostgresResearchOrchestrator, ResearchOrchestrator

    engine = create_async_engine(_test_database_url())
    try:
        tenant_key, task_id, _uid, _cid = await _seed_full_task(engine)
        orchestrator: ResearchOrchestrator = PostgresResearchOrchestrator(
            create_session_factory(engine), tenant_key=tenant_key,
        )
        await _cancel_task(engine, tenant_key, task_id)
        result = await orchestrator.dispatch(task_id)
        assert result.dispatched_work_items == 0
    finally:
        await engine.dispose()


def test_settle_actual_cost_releases_unused_reserve() -> None:
    asyncio.run(_exercise_settle_releases_reserve())


async def _exercise_settle_releases_reserve() -> None:
    from app.research.budget import PostgresBudgetStore
    from app.research.orchestrator import PostgresResearchOrchestrator, ResearchOrchestrator

    engine = create_async_engine(_test_database_url())
    try:
        tenant_key, task_id, _uid, _cid = await _seed_full_task(engine)
        store = PostgresBudgetStore(create_session_factory(engine), tenant_key=tenant_key)
        orchestrator: ResearchOrchestrator = PostgresResearchOrchestrator(
            create_session_factory(engine), tenant_key=tenant_key,
        )
        r1 = await store.reserve(task_id, "over-reserve", Decimal("2.00"), source_slots=5)
        before = await store.snapshot(task_id)
        assert before.reserved_cost_usd >= Decimal("2.00")
        snapshot = await orchestrator.settle_budget(
            r1.reservation_id, actual_cost_usd=Decimal("0.50"),
        )
        assert snapshot.spent_cost_usd == Decimal("0.50")
        assert snapshot.remaining_cost_usd == Decimal("4.50")
        r2 = await store.reserve(task_id, "second-reserve", Decimal("2.00"), source_slots=0)
        assert r2.status == "reserved"
    finally:
        await engine.dispose()


# ── Max subquestions ────────────────────────────────────────────────────────

def test_at_most_eight_subquestions() -> None:
    from pydantic import ValidationError

    from app.research.contracts import (
        ConnectorKind,
        MarketScope,
        PlannedSubquestion,
        ResearchContract,
        StopCondition,
        TimeRange,
    )
    subquestions = [
        PlannedSubquestion(subquestion_id=uuid4(), question=f"Q{i}")
        for i in range(1, 10)
    ]
    with pytest.raises(ValidationError):
        ResearchContract.create(
            contract_id=uuid4(), task_id=uuid4(), revision=1,
            objective="Test", decision_context="Context",
            markets=[
                MarketScope(
                    country="US", locale="en-US", currency="USD",
                    timezone="America/Los_Angeles",
                )
            ],
            time_range=TimeRange(
                start_at=datetime(2026, 1, 1, tzinfo=UTC),
                end_at=datetime(2026, 6, 30, tzinfo=UTC),
            ),
            subquestions=subquestions,
            included_sources={ConnectorKind.WEB_PAGE},
            excluded_sources=set(),
            estimated_minutes_low=10, estimated_minutes_high=20,
            max_cost_usd=Decimal("5.00"), max_wall_minutes=30,
            source_budget=10, max_expansion_rounds=2,
            stop_conditions={StopCondition.BUDGET_EXHAUSTED},
            access_limitations=[],
            approver_user_ids={uuid4()},
            approval_expires_at=datetime(2026, 7, 14, tzinfo=UTC),
        )


def test_idempotent_dispatch() -> None:
    asyncio.run(_exercise_idempotent_dispatch())


async def _exercise_idempotent_dispatch() -> None:
    from app.research.orchestrator import PostgresResearchOrchestrator, ResearchOrchestrator

    engine = create_async_engine(_test_database_url())
    try:
        tenant_key, task_id, _uid, _cid = await _seed_full_task(engine)
        orchestrator: ResearchOrchestrator = PostgresResearchOrchestrator(
            create_session_factory(engine), tenant_key=tenant_key,
        )
        r1 = await orchestrator.dispatch(task_id)
        r2 = await orchestrator.dispatch(task_id)
        assert r1.dispatched_work_items > 0
        assert r2.dispatched_work_items == 0
    finally:
        await engine.dispose()


# ── Fingerprint tests ───────────────────────────────────────────────────────

def test_fingerprint_different_connectors_same_target() -> None:
    from app.research.contracts import ConnectorKind
    from app.research.orchestrator import SourceRequestFingerprint

    fp_a = SourceRequestFingerprint(
        connector_kind=ConnectorKind.WEB_PAGE,
        canonical_target="https://example.com", market="US",
        time_window="2026-Q1", access_scope="public",
    )
    fp_b = SourceRequestFingerprint(
        connector_kind=ConnectorKind.NEWS_GDELT,
        canonical_target="https://example.com", market="US",
        time_window="2026-Q1", access_scope="public",
    )
    assert fp_a.fingerprint != fp_b.fingerprint


def test_fingerprint_different_access_scope() -> None:
    from app.research.contracts import ConnectorKind
    from app.research.orchestrator import SourceRequestFingerprint

    fp_a = SourceRequestFingerprint(
        connector_kind=ConnectorKind.WEB_PAGE,
        canonical_target="https://example.com", market="US",
        time_window="2026-Q1", access_scope="public",
    )
    fp_b = SourceRequestFingerprint(
        connector_kind=ConnectorKind.WEB_PAGE,
        canonical_target="https://example.com", market="US",
        time_window="2026-Q1", access_scope="restricted-internal",
    )
    assert fp_a.fingerprint != fp_b.fingerprint
