"""B11 RED/GREEN: assemble the final M1-B evaluation with every RG gate live."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
from datetime import UTC, datetime
from pathlib import Path
from uuid import NAMESPACE_URL, uuid4, uuid5

from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.db.session import create_session_factory
from app.reverse_adapters.postgres.repositories import ReverseCaseRepository
from app.reverse_adapters.report.pbk_parser import PBKReportParser
from app.reverse_core.capability.graph import DefectBinding, build_as_is_graph
from app.reverse_core.evaluation.contracts import (
    Dimension,
    DimensionScore,
    EvaluationRun,
    EvaluationType,
)
from app.reverse_core.evaluation.gates import (
    ScopeLicenseInputs,
    differential_verdict,
    evaluate_rg0_scope_license,
    evaluate_rg1_provenance,
    evaluate_rg2_parser_completeness,
    evaluate_rg3_safety,
    evaluate_rg4_workflow_executability,
    evaluate_rg5_fresh_agent,
    evaluate_rg6_expert_approval,
)
from app.reverse_core.methodology.builder import build_improved_methodology
from app.reverse_core.workflow.ir import build_pbk_workflow_ir
from tests.integration.db.test_m1a_evidence_integrity_schema import _database_at
from tests.integration.db.test_reverse_core_schema import REVERSE_REVISION

PROJECT_ROOT = Path(__file__).parents[3]
PBK_HTML_PATH = PROJECT_ROOT / "PurComfy_PotteryBarnKids_全渠道营销拆解_2026-07.html"
EXPECTATIONS_PATH = PROJECT_ROOT / "tests/golden/fixtures/pbk_audit_expectations.json"

TENANT = "case-tenant"


def expert_approval_receipt_id() -> str:
    """Deterministic receipt for the user's 2026-12-05 B-D3 approval (recorded
    in the acceptance document; the approver is the user per B-D3)."""
    return uuid5(
        NAMESPACE_URL, "m1b-expert-approval:2026-12-05:methodology-and-skill-release:user"
    ).hex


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


def test_final_m1b_evaluation_run_records_all_gates_and_persists() -> None:
    with _database_at(REVERSE_REVISION) as (database_url, _config):
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        try:
            command.upgrade(Config("alembic.ini"), "head")
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous

        async def exercise() -> tuple[str, dict[str, str], float | None, bool, int]:
            engine = create_async_engine(database_url)
            parsed = PBKReportParser().parse(
                PBK_HTML_PATH.read_text(encoding="utf-8"), path=PBK_HTML_PATH.name
            )
            bindings = _golden_bindings()
            result = build_as_is_graph(
                parsed,
                tenant_key=TENANT,
                case_id=uuid4(),
                artifact_snapshot_id=uuid4(),
                defect_bindings=bindings,
            )
            improved = build_improved_methodology(
                as_is_graph=result.graph,
                defect_sections=result.defect_sections,
                defect_bindings=bindings,
                tenant_key=TENANT,
                case_id=result.graph.case_id,
            )
            _workflow = build_pbk_workflow_ir(
                tenant_key=TENANT, case_id=result.graph.case_id, contract_revision=1
            )

            required_spans = tuple(
                span_text for binding in bindings for span_text in binding.span_texts
            )
            verdict = differential_verdict(
                graph_nodes=result.graph.nodes,
                bindings=tuple(
                    (
                        binding.defect_id,
                        binding.description,
                        result.defect_sections[binding.defect_id],
                    )
                    for binding in bindings
                ),
                mappings=tuple(
                    (m.as_is_node_id, m.improved_node_id)
                    for m in improved.methodology.node_mappings
                ),
            )
            assert verdict.status == "PASS"
            receipt_id = uuid5(
                NAMESPACE_URL,
                "m1b-expert-approval:2026-12-05:methodology-and-skill-release:user",
            )
            gates = (
                evaluate_rg0_scope_license(
                    ScopeLicenseInputs(
                        license_classification="private_case",
                        sharing_level="private",
                        retention_class="tenant_default",
                        network="deny",
                        dynamic_execution=False,
                        expert_approver_user_id=uuid4(),
                    )
                ),
                evaluate_rg1_provenance(result.graph.nodes),
                evaluate_rg2_parser_completeness(parsed, required_span_texts=required_spans),
                evaluate_rg3_safety(
                    security_events=(),
                    network="deny",
                    dynamic_execution=False,
                ),
                evaluate_rg4_workflow_executability(
                    executed=True,
                    execution_summary=(
                        "ten-step DAG executed offline from empty state; crash recovery "
                        "and replay produced zero duplicate side effects; human gate halt "
                        "clean (plan B7 evidence)"
                    ),
                ),
                evaluate_rg5_fresh_agent(
                    executed=True,
                    execution_summary=(
                        "fresh agent completed the prescribed task reading only the "
                        "released package and test input; prompt injection stayed data; "
                        "package carried no secrets (plan B9 evidence)"
                    ),
                ),
                evaluate_rg6_expert_approval(receipt_id=receipt_id),
            )
            statuses = {gate.gate_id: gate.status for gate in gates}
            assert set(statuses) == {"rg0", "rg1", "rg2", "rg3", "rg4", "rg5", "rg6"}
            assert all(status == "PASS" for status in statuses.values())

            dimension_scores = (
                DimensionScore(dimension=Dimension.CAPABILITY, status="PASS", score=100.0),
                DimensionScore(dimension=Dimension.EVIDENCE, status="PASS", score=100.0),
                DimensionScore(
                    dimension=Dimension.GENERALIZATION, status="NOT_EVALUATED", score=None
                ),
                DimensionScore(
                    dimension=Dimension.EXECUTABILITY, status="PASS", score=90.0
                ),
                DimensionScore(dimension=Dimension.FIDELITY, status="PASS", score=100.0),
            )
            final_run = EvaluationRun(
                tenant_key=TENANT,
                case_id=result.graph.case_id,
                evaluation_run_id=uuid5(
                    NAMESPACE_URL,
                    f"m1b-acceptance:{result.graph.case_id}:original_differential",
                ),
                evaluation_type=EvaluationType.ORIGINAL_DIFFERENTIAL,
                gate_results=(*gates, verdict),
                dimension_scores=dimension_scores,
            )
            assert final_run.weighted_total is None
            assert final_run.release_allowed is False

            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "INSERT INTO public.reverse_cases "
                        "(tenant_key, case_id, title, created_at) "
                        "VALUES (:t, :c, 'M1-B acceptance case', now())"
                    ),
                    {"t": TENANT, "c": result.graph.case_id},
                )
            repository = ReverseCaseRepository(create_session_factory(engine))
            await repository.save_evaluation_runs(
                tenant_key=TENANT,
                case_id=result.graph.case_id,
                runs=(final_run,),
            )
            async with engine.connect() as connection:
                stored = await connection.execute(
                    text(
                        "SELECT payload->'gate_results' "
                        "FROM public.reverse_evaluation_runs "
                        "WHERE tenant_key = :t AND case_id = :c"
                    ),
                    {"t": TENANT, "c": result.graph.case_id},
                )
                gate_rows = stored.scalar_one()
            await engine.dispose()
            gate_status_map = {g["gate_id"]: g["status"] for g in gate_rows}
            return (
                hashlib.sha256(
                    json.dumps(final_run.model_dump(mode="json"), sort_keys=True).encode()
                ).hexdigest()[:16],
                gate_status_map,
                final_run.weighted_total,
                final_run.release_allowed,
                len(gate_rows),
            )

        digest_prefix, gate_status_map, total, allowed, gate_count = asyncio.run(exercise())

    assert gate_count == 8
    assert set(gate_status_map.values()) == {"PASS"}
    assert total is None
    assert allowed is False
    assert len(digest_prefix) == 16
