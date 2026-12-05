"""B7 RED/GREEN: workflow execution loop with idempotent replay and recovery."""

from __future__ import annotations

import asyncio
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.reverse_adapters.postgres.workflow_runner import ReverseWorkflowRunner
from app.reverse_core.capability.graph import DefectBinding
from tests.integration.db.test_m1a_evidence_integrity_schema import _database_at
from tests.integration.db.test_reverse_core_schema import REVERSE_REVISION

PROJECT_ROOT = Path(__file__).parents[3]
PBK_HTML_PATH = PROJECT_ROOT / "PurComfy_PotteryBarnKids_全渠道营销拆解_2026-07.html"
EXPECTATIONS_PATH = PROJECT_ROOT / "tests/golden/fixtures/pbk_audit_expectations.json"

_LEDGER_TABLES = (
    "reverse_cases",
    "reverse_artifact_snapshots",
    "reverse_evidence_units",
    "reverse_capability_graph_revisions",
    "reverse_evaluation_runs",
)


def _golden_bindings() -> tuple[DefectBinding, ...]:
    from tests.golden.pbk_fixture_adapter import extract_case_spans, load_manifest

    manifest = load_manifest(EXPECTATIONS_PATH)
    html = PBK_HTML_PATH.read_text(encoding="utf-8")
    return tuple(
        DefectBinding(
            defect_id=case.claim.claim_id,
            description=case.epistemic_limitation,
            span_texts=tuple(span.text for span in extract_case_spans(case, html)),
        )
        for case in manifest.cases
    )


def _trap_findings() -> list[dict]:
    from tests.golden.pbk_fixture_adapter import (
        load_manifest,
        result_as_json,
        run_validator,
    )

    manifest = load_manifest(EXPECTATIONS_PATH)
    findings = []
    for case in manifest.cases:
        for declaration in case.validators:
            result = result_as_json(run_validator(case, declaration))
            if isinstance(result, list):
                result = result[0]
            findings.append({"case_id": case.case_id, **result})
    return findings


def _new_runner(database_url: str, case_id) -> ReverseWorkflowRunner:
    engine = create_async_engine(database_url)
    return ReverseWorkflowRunner(
        engine,
        tenant_key="case-tenant",
        case_id=case_id,
        html_bytes=PBK_HTML_PATH.read_bytes(),
        source_locator=f"file://{PBK_HTML_PATH.name}",
        native_revision="r1",
        bindings=_golden_bindings(),
        trap_findings_provider=_trap_findings,
        approval_receipt_provider=lambda: uuid4(),
    )


async def _counts(engine) -> dict[str, int]:
    async with engine.begin() as connection:
        return {
            table: int(
                await connection.scalar(text(f"SELECT count(*) FROM public.{table}"))
            )
            for table in _LEDGER_TABLES
        }


def test_execute_full_loop_then_replay_has_no_duplicate_side_effects() -> None:
    with _database_at(REVERSE_REVISION) as (database_url, _config):
        case_id = uuid4()

        async def exercise() -> tuple[dict, dict, dict[str, str], str]:
            runner = _new_runner(database_url, case_id)
            outcomes = await runner.execute()
            engine = create_async_engine(database_url)
            first = await _counts(engine)
            await engine.dispose()
            runner2 = _new_runner(database_url, case_id)
            outcomes2 = await runner2.resume()
            engine2 = create_async_engine(database_url)
            second = await _counts(engine2)
            await engine2.dispose()
            replay_by_step = {o.step_id: o.action for o in outcomes2}
            return (
                first,
                second,
                replay_by_step,
                {o.step_id: o.action for o in outcomes}["request_expert_approval"],
            )

        first, second, replay_by_step, approval_action = asyncio.run(exercise())

    assert approval_action == "awaiting_approval"
    assert first == second, "replay must not duplicate any side effect"
    for side_effect_step in (
        "seal_artifact_snapshot",
        "persist_as_is_bundle",
        "record_evaluation_run",
    ):
        assert replay_by_step[side_effect_step] == "skipped"
    assert replay_by_step["request_expert_approval"] == "awaiting_approval"
    assert replay_by_step["compile_skill_release"] == "deferred"


def test_failed_step_retry_converges_without_touching_prior_side_effects() -> None:
    with _database_at(REVERSE_REVISION) as (database_url, _config):
        case_id = uuid4()

        async def exercise() -> tuple[int, int, int]:
            runner = _new_runner(database_url, case_id)
            runner.fail_next_step("persist_as_is_bundle")

            async def evidence_count() -> int:
                engine = create_async_engine(database_url)
                async with engine.begin() as connection:
                    total = int(
                        await connection.scalar(
                            text("SELECT count(*) FROM public.reverse_evidence_units")
                        )
                    )
                await engine.dispose()
                return total

            before_failure = await evidence_count()
            with pytest.raises(RuntimeError, match="injected"):
                await runner.execute()
            after_failure = await evidence_count()
            await runner.retry()
            after_retry = await evidence_count()
            return before_failure, after_failure, after_retry

        before_failure, after_failure, after_retry = asyncio.run(exercise())

    assert before_failure == 0
    assert after_failure == before_failure, "failed step must not leave partial side effects"
    assert after_retry > after_failure


def test_execution_is_deterministic_across_fresh_databases() -> None:
    with _database_at(REVERSE_REVISION) as (database_url, _config):
        case_id = uuid4()

        async def run_once() -> tuple[list[str], str]:
            runner = _new_runner(database_url, case_id)
            outcomes = await runner.execute()
            projection = await runner.graph_projection_sha256()
            await runner.engine.dispose()
            return [o.action for o in outcomes], projection

        actions, projection_first = asyncio.run(run_once())

    with _database_at(REVERSE_REVISION) as (database_url, _config):
        case_id = uuid4()

        async def run_second() -> tuple[list[str], str]:
            runner = _new_runner(database_url, case_id)
            outcomes = await runner.execute()
            projection = await runner.graph_projection_sha256()
            await runner.engine.dispose()
            return [o.action for o in outcomes], projection

        actions2, projection_second = asyncio.run(run_second())

    assert actions == actions2
    assert projection_first == projection_second
