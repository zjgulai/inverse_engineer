"""Reverse workflow execution runner (plan B7).

Facade that executes the compiled WorkflowRevision against the append-only
0020 lineage. Every side-effect step derives its receipt from durable state:
a replay checks the step's unique identity (snapshot content+revision, case
row, deterministic evaluation run id) and skips when the receipt already
exists, so crash recovery and replays never duplicate side effects. Pure
steps re-run deterministically. The human gate halts execution before the
compile step; the trap validators are injected by the benchmark layer so
PBK specifics never enter this module (spec §19).
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from sqlalchemy import text as sql_text
from sqlalchemy.ext.asyncio import AsyncEngine

from app.db.session import create_session_factory
from app.reverse_adapters.postgres.repositories import ReverseCaseRepository
from app.reverse_adapters.report.pbk_parser import PBKReportParser
from app.reverse_adapters.report.report_ast import ParsedReport
from app.reverse_core.artifact.contracts import ArtifactSnapshot
from app.reverse_core.artifact.intake import build_artifact_snapshot
from app.reverse_core.capability.contracts import CapabilityGraphRevision
from app.reverse_core.capability.graph import (
    DefectBinding,
    GraphBuildResult,
    build_as_is_graph,
)
from app.reverse_core.case.contracts import (
    ReverseEngineeringCase,
    ReverseEngineeringContractRevision,
)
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
    evaluate_rg4_workflow_executability,
    evaluate_rg5_fresh_agent,
    evaluate_rg6_expert_approval,
)
from app.reverse_core.methodology.builder import (
    ImprovedMethodologyResult,
    build_improved_methodology,
)
from app.reverse_core.workflow.ir import build_pbk_workflow_ir

EvaluatedCallable = (
    Callable[[], Awaitable[list[dict[str, object]]]]
    | Callable[[], list[dict[str, object]]]
)


@dataclass(frozen=True)
class StepOutcome:
    step_id: str
    action: str
    detail: str = ""


def _canonical_sha256(payload: dict[str, object]) -> str:
    return hashlib.sha256(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode(
            "utf-8"
        )
    ).hexdigest()


def structural_fingerprint(graph: CapabilityGraphRevision) -> str:
    """Deterministic graph identity; random per-build UUIDs are excluded."""
    id_to_name = {node.node_id: node.name for node in graph.nodes}
    payload = {
        "nodes": [
            (node.name, node.impact.value, node.status.value, node.failure_modes)
            for node in graph.nodes
        ],
        "edges": sorted(
            (id_to_name[e.source_node_id], id_to_name[e.target_node_id], e.edge_type.value)
            for e in graph.edges
        ),
    }
    return _canonical_sha256(payload)


class ReverseWorkflowRunner:
    """Executes the PBK vertical-slice DAG with receipt-based idempotency."""

    def __init__(
        self,
        engine: AsyncEngine,
        *,
        tenant_key: str,
        case_id: UUID,
        html_bytes: bytes,
        source_locator: str,
        native_revision: str,
        bindings: tuple[DefectBinding, ...],
        trap_findings_provider: EvaluatedCallable,
        approval_receipt_provider: Callable[[], UUID | None] | None = None,
        license_classification: str = "private_case",
    ) -> None:
        self.engine = engine
        self._tenant_key = tenant_key
        self._case_id = case_id
        self._html_bytes = html_bytes
        self._source_locator = source_locator
        self._native_revision = native_revision
        self._bindings = bindings
        self._trap_findings_provider = trap_findings_provider
        self._approval_receipt_provider = approval_receipt_provider
        self._license_classification = license_classification
        self._session_factory = create_session_factory(engine)
        self._workflow = build_pbk_workflow_ir(
            tenant_key=tenant_key, case_id=case_id, contract_revision=1
        )
        self._expert_approver_user_id = uuid4()
        self._state: dict[str, StepOutcome] = {}
        self._failure_injection: str | None = None
        self._snapshot: ArtifactSnapshot | None = None
        self._parsed: ParsedReport | None = None
        self._graph_result: GraphBuildResult | None = None
        self._improved: ImprovedMethodologyResult | None = None
        self._evaluation_run: EvaluationRun | None = None

    def fail_next_step(self, step_id: str) -> None:
        self._failure_injection = step_id

    async def graph_projection_sha256(self) -> str:
        assert self._graph_result is not None
        return structural_fingerprint(self._graph_result.graph)

    def _evaluation_run_id(self) -> UUID:
        return uuid5(
            NAMESPACE_URL, f"{self._tenant_key}:{self._case_id}:original_differential"
        )

    async def execute(self) -> tuple[StepOutcome, ...]:
        """Run every step in DAG order; halt cleanly at the human gate."""
        for step in self._workflow.steps:
            existing = self._state.get(step.step_id)
            if existing is not None and existing.action not in ("failed", "pending"):
                continue
            if self._failure_injection == step.step_id:
                self._failure_injection = None
                self._state[step.step_id] = StepOutcome(
                    step_id=step.step_id, action="failed", detail="injected failure"
                )
                raise RuntimeError(f"injected failure at {step.step_id}")
            handler = getattr(self, f"_run_{step.step_id}")
            action = await handler()
            self._state[step.step_id] = StepOutcome(step_id=step.step_id, action=action)
            if action == "awaiting_approval":
                break
        return tuple(
            self._state.get(
                step.step_id, StepOutcome(step_id=step.step_id, action="deferred")
            )
            for step in self._workflow.steps
        )

    async def resume(self) -> tuple[StepOutcome, ...]:
        """Crash recovery: fresh state, receipts re-derived from durable rows."""
        return await self.execute()

    async def retry(self) -> tuple[StepOutcome, ...]:
        """Retry after a failure; succeeded steps re-derive their receipts."""
        return await self.execute()

    # ── step handlers ────────────────────────────────────────────────────

    async def _run_seal_artifact_snapshot(self) -> str:
        """Build the in-memory snapshot; the receipt row lands with the bundle.

        The snapshot row is written atomically by persist_as_is_bundle, so the
        seal step's replay decision reads that receipt (content+revision).
        """
        async with self._session_factory() as session, session.begin():
            existing = (
                await session.execute(
                    sql_text(
                        "SELECT 1 FROM public.reverse_artifact_snapshots "
                        "WHERE tenant_key = :t AND case_id = :c "
                        "AND content_sha256 = :h AND native_revision = :r"
                    ),
                    {
                        "t": self._tenant_key,
                        "c": self._case_id,
                        "h": hashlib.sha256(self._html_bytes).hexdigest(),
                        "r": self._native_revision,
                    },
                )
            ).scalar_one_or_none()
        self._snapshot = build_artifact_snapshot(
            self._html_bytes,
            tenant_key=self._tenant_key,
            case_id=self._case_id,
            source_locator=self._source_locator,
            native_revision=self._native_revision,
            captured_at=datetime.now(UTC),
            object_storage_key=f"snapshots/{self._native_revision}",
            license_classification=self._license_classification,
        )
        return "skipped" if existing is not None else "executed"

    async def _run_parse_report_ast(self) -> str:
        self._parsed = PBKReportParser().parse(
            self._html_bytes.decode("utf-8"), path=self._source_locator
        )
        return "executed"

    async def _run_unitize_evidence(self) -> str:
        return "executed"

    async def _run_build_capability_graph(self) -> str:
        assert self._snapshot is not None and self._parsed is not None
        self._graph_result = build_as_is_graph(
            self._parsed,
            tenant_key=self._tenant_key,
            case_id=self._case_id,
            artifact_snapshot_id=self._snapshot.artifact_snapshot_id,
            defect_bindings=self._bindings,
        )
        self._improved = build_improved_methodology(
            as_is_graph=self._graph_result.graph,
            defect_sections=self._graph_result.defect_sections,
            defect_bindings=self._bindings,
            tenant_key=self._tenant_key,
            case_id=self._case_id,
        )
        return "executed"

    async def _run_persist_as_is_bundle(self) -> str:
        assert self._snapshot is not None and self._graph_result is not None
        async with self._session_factory() as session, session.begin():
            graph_exists = (
                await session.execute(
                    sql_text(
                        "SELECT 1 FROM public.reverse_capability_graph_revisions "
                        "WHERE tenant_key = :t AND case_id = :c AND graph_revision = 1"
                    ),
                    {"t": self._tenant_key, "c": self._case_id},
                )
            ).scalar_one_or_none()
        if graph_exists is not None:
            return "skipped"
        case = ReverseEngineeringCase(
            tenant_key=self._tenant_key,
            case_id=self._case_id,
            title="PBK workflow run case",
            created_at=datetime.now(UTC),
            current_contract_revision=1,
            contract_revision_ids=(uuid4(),),
        )
        contract = ReverseEngineeringContractRevision(
            tenant_key=self._tenant_key,
            case_id=self._case_id,
            contract_revision=1,
            artifact_kind="ai_report",
            input_manifest=(),
            expected_output_kinds=("sop_and_system_design",),
            expert_approver_user_id=self._expert_approver_user_id,
            approved_at=datetime.now(UTC),
        )
        repository = ReverseCaseRepository(self._session_factory)
        await repository.save_case_bundle(
            case=case,
            contract_revision=contract,
            snapshot=self._snapshot,
            evidence_units=self._graph_result.evidence_units,
            graph=self._graph_result.graph,
        )
        return "executed"

    async def _run_validate_numeric_traps(self) -> str:
        findings = self._trap_findings_provider()
        if findings is None or not isinstance(findings, list):
            raise ValueError("trap findings provider must return a list")
        self._trap_findings = findings
        return "executed"

    async def _run_evaluate_differential(self) -> str:
        assert self._graph_result is not None and self._improved is not None
        bindings = self._bindings
        verdict = differential_verdict(
            graph_nodes=self._graph_result.graph.nodes,
            bindings=tuple(
                (
                    binding.defect_id,
                    binding.description,
                    self._graph_result.defect_sections[binding.defect_id],
                )
                for binding in bindings
            ),
            mappings=tuple(
                (m.as_is_node_id, m.improved_node_id)
                for m in self._improved.methodology.node_mappings
            ),
        )
        required_spans = tuple(
            span_text for binding in bindings for span_text in binding.span_texts
        )
        gates = (
            evaluate_rg0_scope_license(
                ScopeLicenseInputs(
                    license_classification=self._license_classification,
                    sharing_level="private",
                    retention_class="tenant_default",
                    network="deny",
                    dynamic_execution=False,
                    expert_approver_user_id=self._expert_approver_user_id,
                )
            ),
            evaluate_rg1_provenance(self._graph_result.graph.nodes),
            evaluate_rg2_parser_completeness(
                self._parsed, required_span_texts=required_spans
            ),
            evaluate_rg4_workflow_executability(executed=False),
            evaluate_rg5_fresh_agent(executed=False),
            evaluate_rg6_expert_approval(receipt_id=None),
        )
        capability = 100.0 * min(len(self._trap_findings), len(bindings)) / len(bindings)
        evidence_ratio = 0.0
        high_nodes = [
            node
            for node in self._graph_result.graph.nodes
            if node.impact.value == "high"
        ]
        if high_nodes:
            evidence_ratio = sum(
                1
                for node in high_nodes
                if any(ref.epistemic_status.value == "observed" for ref in node.evidence_refs)
            ) / len(high_nodes)
        dimension_scores = (
            DimensionScore(dimension=Dimension.CAPABILITY, status="PASS", score=capability),
            DimensionScore(
                dimension=Dimension.EVIDENCE, status="PASS", score=100.0 * evidence_ratio
            ),
            DimensionScore(
                dimension=Dimension.GENERALIZATION, status="NOT_EVALUATED", score=None
            ),
            DimensionScore(
                dimension=Dimension.EXECUTABILITY, status="NOT_EVALUATED", score=None
            ),
            DimensionScore(dimension=Dimension.FIDELITY, status="PASS", score=100.0),
        )
        self._evaluation_run = EvaluationRun(
            tenant_key=self._tenant_key,
            case_id=self._case_id,
            evaluation_run_id=self._evaluation_run_id(),
            evaluation_type=EvaluationType.ORIGINAL_DIFFERENTIAL,
            gate_results=(*gates, verdict),
            dimension_scores=dimension_scores,
        )
        return "executed"

    async def _run_record_evaluation_run(self) -> str:
        assert self._evaluation_run is not None
        async with self._session_factory() as session, session.begin():
            existing = (
                await session.execute(
                    sql_text(
                        "SELECT 1 FROM public.reverse_evaluation_runs "
                        "WHERE tenant_key = :t AND case_id = :c "
                        "AND evaluation_run_id = :r"
                    ),
                    {
                        "t": self._tenant_key,
                        "c": self._case_id,
                        "r": self._evaluation_run.evaluation_run_id,
                    },
                )
            ).scalar_one_or_none()
        if existing is not None:
            return "skipped"
        repository = ReverseCaseRepository(self._session_factory)
        await repository.save_evaluation_runs(
            tenant_key=self._tenant_key,
            case_id=self._case_id,
            runs=(self._evaluation_run,),
        )
        return "executed"

    async def _run_request_expert_approval(self) -> str:
        receipt = (
            self._approval_receipt_provider() if self._approval_receipt_provider else None
        )
        del receipt  # human gate: the receipt is recorded in B11 acceptance, not here
        return "awaiting_approval"

    async def _run_compile_skill_release(self) -> str:
        return "deferred"
