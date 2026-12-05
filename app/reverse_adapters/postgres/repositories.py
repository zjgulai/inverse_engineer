"""PostgreSQL adapter: persist Reverse Core bundles into the 0020 lineage."""

from __future__ import annotations

import hashlib
import json
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.types import ContractModel
from app.db.models.reverse import (
    ReverseArtifactSnapshot,
    ReverseCapabilityEdge,
    ReverseCapabilityGraphRevision,
    ReverseCapabilityNode,
    ReverseCase,
    ReverseContractRevision,
    ReverseEvaluationRun,
    ReverseEvidenceUnit,
    ReverseExpertLesson,
    ReverseMethodologyRevision,
    ReverseSkillRelease,
    ReverseWorkflowRevision,
)
from app.reverse_core.artifact.contracts import ArtifactSnapshot
from app.reverse_core.capability.contracts import CapabilityGraphRevision
from app.reverse_core.case.contracts import (
    ReverseEngineeringCase,
    ReverseEngineeringContractRevision,
)
from app.reverse_core.evaluation.contracts import EvaluationRun
from app.reverse_core.evidence.contracts import EvidenceUnit
from app.reverse_core.expert_lesson.contracts import ExpertLesson, LessonStatus
from app.reverse_core.methodology.contracts import MethodologyRevision
from app.reverse_core.skill_release.contracts import SkillRelease
from app.reverse_core.workflow.contracts import WorkflowRevision


def _payload_sha256(payload: dict[str, object]) -> str:
    return hashlib.sha256(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode(
            "utf-8"
        )
    ).hexdigest()


def _sealed_payload(model: ContractModel) -> tuple[dict[str, object], str]:
    payload = model.model_dump(mode="json")
    return payload, _payload_sha256(payload)


class ReverseCaseRepository:
    """Append-only persistence for one case bundle in a single transaction."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def save_case_bundle(
        self,
        *,
        case: ReverseEngineeringCase,
        contract_revision: ReverseEngineeringContractRevision,
        snapshot: ArtifactSnapshot,
        evidence_units: tuple[EvidenceUnit, ...],
        graph: CapabilityGraphRevision,
        graph_projection_sha256: str | None = None,
    ) -> None:
        async with self._session_factory() as session, session.begin():
            session.add(
                ReverseCase(
                    tenant_key=case.tenant_key,
                    case_id=case.case_id,
                    title=case.title,
                    created_at=case.created_at,
                )
            )
            await session.flush()

            contract_payload, contract_hash = _sealed_payload(contract_revision)
            session.add(
                ReverseContractRevision(
                    tenant_key=case.tenant_key,
                    case_id=case.case_id,
                    contract_revision=contract_revision.contract_revision,
                    payload=contract_payload,
                    payload_sha256=contract_hash,
                    approved_at=contract_revision.approved_at,
                    expert_approver_user_id=contract_revision.expert_approver_user_id,
                )
            )
            await session.flush()

            session.add(
                ReverseArtifactSnapshot(
                    tenant_key=snapshot.tenant_key,
                    case_id=snapshot.case_id,
                    artifact_snapshot_id=snapshot.artifact_snapshot_id,
                    content_sha256=snapshot.content_sha256,
                    artifact_format=snapshot.artifact_format,
                    size_bytes=snapshot.size_bytes,
                    native_revision=snapshot.native_revision,
                    captured_at=snapshot.captured_at,
                    source_locator=snapshot.source_locator,
                    permission_snapshot_id=snapshot.permission_snapshot_id,
                    license_classification=snapshot.license_classification,
                    retention_class=snapshot.retention_class.value
                    if hasattr(snapshot.retention_class, "value")
                    else snapshot.retention_class,
                    sharing_level=snapshot.sharing_level.value
                    if hasattr(snapshot.sharing_level, "value")
                    else snapshot.sharing_level,
                    trust_level=snapshot.trust_level.value
                    if hasattr(snapshot.trust_level, "value")
                    else snapshot.trust_level,
                    sensitivity_level=snapshot.sensitivity_level.value
                    if hasattr(snapshot.sensitivity_level, "value")
                    else snapshot.sensitivity_level,
                    untrusted_content=snapshot.untrusted_content,
                    object_storage_key=snapshot.object_storage_key,
                    parser_name=snapshot.parser_name,
                    parser_version=snapshot.parser_version,
                    parser_schema_version=snapshot.parser_schema_version,
                )
            )
            await session.flush()

            for unit in evidence_units:
                session.add(
                    ReverseEvidenceUnit(
                        tenant_key=unit.tenant_key,
                        case_id=unit.case_id,
                        evidence_unit_id=unit.evidence_unit_id,
                        artifact_snapshot_id=unit.artifact_snapshot_id,
                        span_kind=unit.span.kind
                        if hasattr(unit.span, "kind")
                        else "unknown",
                        span_payload=unit.span.model_dump(mode="json"),
                        span_content_sha256=unit.span.content_sha256,
                        normalized_content=unit.normalized_content,
                        controlled_reference=unit.controlled_reference,
                        evidence_kind=unit.evidence_kind.value
                        if hasattr(unit.evidence_kind, "value")
                        else unit.evidence_kind,
                        epistemic_status=unit.epistemic_status,
                        trust_level=unit.trust_level.value
                        if hasattr(unit.trust_level, "value")
                        else unit.trust_level,
                        lineage=list(unit.lineage),
                    )
                )
            await session.flush()
            projection = graph.model_dump(mode="json")
            projection_hash = graph_projection_sha256 or _payload_sha256(projection)
            session.add(
                ReverseCapabilityGraphRevision(
                    tenant_key=graph.tenant_key,
                    case_id=graph.case_id,
                    graph_revision=graph.revision,
                    lineage_kind=graph.lineage_kind.value,
                    projection=projection,
                    projection_sha256=projection_hash,
                )
            )
            await session.flush()
            session.add_all(
                ReverseCapabilityNode(
                    tenant_key=graph.tenant_key,
                    case_id=graph.case_id,
                    graph_revision=graph.revision,
                    node_id=node.node_id,
                    payload=node.model_dump(mode="json"),
                )
                for node in graph.nodes
            )
            session.add_all(
                ReverseCapabilityEdge(
                    tenant_key=graph.tenant_key,
                    case_id=graph.case_id,
                    graph_revision=graph.revision,
                    edge_ordinal=ordinal,
                    source_node_id=edge.source_node_id,
                    target_node_id=edge.target_node_id,
                    edge_type=edge.edge_type.value,
                    payload=edge.model_dump(mode="json"),
                )
                for ordinal, edge in enumerate(graph.edges)
            )

    async def save_improved_plan(
        self,
        *,
        tenant_key: str,
        case_id: UUID,
        methodology: MethodologyRevision,
        workflow: WorkflowRevision,
    ) -> None:
        """Append the improved methodology revision and compiled workflow IR."""
        async with self._session_factory() as session, session.begin():
            methodology_payload, methodology_hash = _sealed_payload(methodology)
            session.add(
                ReverseMethodologyRevision(
                    tenant_key=tenant_key,
                    case_id=case_id,
                    methodology_id=methodology.methodology_id,
                    revision=methodology.revision,
                    status=methodology.status.value
                    if hasattr(methodology.status, "value")
                    else methodology.status,
                    payload=methodology_payload,
                    payload_sha256=methodology_hash,
                )
            )
            await session.flush()
            workflow_payload, workflow_hash = _sealed_payload(workflow)
            session.add(
                ReverseWorkflowRevision(
                    tenant_key=tenant_key,
                    case_id=case_id,
                    workflow_id=workflow.workflow_id,
                    revision=workflow.revision,
                    payload=workflow_payload,
                    payload_sha256=workflow_hash,
                )
            )
            await session.flush()

    async def save_evaluation_runs(
        self,
        *,
        tenant_key: str,
        case_id: UUID,
        runs: tuple[EvaluationRun, ...],
    ) -> None:
        """Append evaluation runs with their three-state gate summaries."""
        async with self._session_factory() as session, session.begin():
            for run in runs:
                payload, payload_hash = _sealed_payload(run)
                session.add(
                    ReverseEvaluationRun(
                        tenant_key=tenant_key,
                        case_id=case_id,
                        evaluation_run_id=run.evaluation_run_id,
                        evaluation_type=run.evaluation_type.value,
                        release_allowed=run.release_allowed,
                        weighted_total=run.weighted_total,
                        payload=payload,
                        payload_sha256=payload_hash,
                    )
                )
            await session.flush()

    async def save_skill_release(
        self,
        *,
        tenant_key: str,
        case_id: UUID,
        release: SkillRelease,
        payload: dict[str, object],
    ) -> None:
        """Append the compiled skill release with its exact-revision manifest."""
        async with self._session_factory() as session, session.begin():
            payload_hash = _payload_sha256(payload)
            session.add(
                ReverseSkillRelease(
                    tenant_key=tenant_key,
                    case_id=case_id,
                    release_id=release.release_id,
                    version=release.version,
                    payload=payload,
                    payload_sha256=payload_hash,
                )
            )
            await session.flush()

    async def save_expert_lesson_timeline(
        self,
        *,
        tenant_key: str,
        case_id: UUID,
        entries: tuple[tuple[ExpertLesson, int], ...],
    ) -> None:
        """Append expert-lesson status-timeline rows (seq 0 = candidate, ...)."""
        async with self._session_factory() as session, session.begin():
            for lesson, status_seq in entries:
                payload, payload_hash = _sealed_payload(lesson)
                status = (
                    lesson.status.value
                    if hasattr(lesson.status, "value")
                    else lesson.status
                )
                if status_seq == 0 and status != LessonStatus.CANDIDATE.value:
                    raise ValueError("timeline seq 0 must be the candidate status")
                session.add(
                    ReverseExpertLesson(
                        tenant_key=tenant_key,
                        case_id=case_id,
                        lesson_id=lesson.lesson_id,
                        status_seq=status_seq,
                        status=status,
                        payload=payload,
                        payload_sha256=payload_hash,
                    )
                )
            await session.flush()
