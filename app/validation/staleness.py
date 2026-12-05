"""Report staleness propagation from real source lineage and outbox facts.

The service consumes `knowledge.source_invalidated` outbox events. It reloads
the authoritative event row by (tenant_key, outbox_event_id), rejects any
request whose coordinates contradict that row, locates the exact affected
report versions through `report_version_evidence`, and records the staleness
facts in one PostgreSQL transaction. Report version rows are never updated;
`report_version_state_events` carries the state history.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from enum import StrEnum
from json import JSONDecodeError, dumps, loads
from typing import Literal, Protocol
from uuid import UUID, uuid4

from pydantic import Field
from sqlalchemy import case, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.audit.contracts import AuditEventDraft, AuditOutcome
from app.audit.service import AuditService
from app.core.errors import DomainError
from app.core.types import ContractModel, NonEmptyStr
from app.db.models import (
    Claim,
    ClaimEvidence,
    OutboxEvent,
    Report,
    ReportVersionEvidence,
    ReportVersionManifest,
    ReportVersionStateEvent,
    ResearchTask,
    Source,
)
from app.db.models import (
    Session as ChatSession,
)

SOURCE_INVALIDATED_EVENT_TYPE = "knowledge.source_invalidated"
STALENESS_COMPLETED_EVENT_TYPE = "report.staleness.propagated"
_STALENESS_TARGETS = ("citations", "query_cache", "reports", "session_evidence")
_STALE_CLAIM_STATES = ("draft", "supported", "contested")


class StalenessCause(StrEnum):
    CONTENT_CHANGED = "content_changed"
    REVISION_ONLY = "revision_only"
    LOCATOR_CHANGED = "locator_changed"
    SOURCE_DELETED = "source_deleted"
    SOURCE_FORBIDDEN = "source_forbidden"
    ACL_CHANGED = "acl_changed"


class StalenessScope(StrEnum):
    """How far one cause reaches.

    `PUBLISHED_LINEAGE` invalidates only the published ClaimEvidence bound to
    the affected report versions, so old content stays readable where the
    current ACL still allows it and the state event labels it stale.
    `ENTIRE_SOURCE` invalidates every ClaimEvidence of the source, so content
    access fails immediately.
    """

    PUBLISHED_LINEAGE = "published_lineage"
    ENTIRE_SOURCE = "entire_source"


# Producer reasons come from `app/connectors/sync.py` `_enqueue_invalidation`
# payloads; `acl_changed` is the source-scoped ACL revocation fact.
_REASON_TO_CAUSE: Mapping[str, StalenessCause] = {
    "content_changed": StalenessCause.CONTENT_CHANGED,
    "revision_only": StalenessCause.REVISION_ONLY,
    "locator_changed": StalenessCause.LOCATOR_CHANGED,
    "deleted": StalenessCause.SOURCE_DELETED,
    "forbidden": StalenessCause.SOURCE_FORBIDDEN,
    "acl_changed": StalenessCause.ACL_CHANGED,
}

STALENESS_SCOPE: Mapping[StalenessCause, StalenessScope] = {
    cause: (
        StalenessScope.ENTIRE_SOURCE
        if cause
        in {
            StalenessCause.SOURCE_DELETED,
            StalenessCause.SOURCE_FORBIDDEN,
            StalenessCause.ACL_CHANGED,
        }
        else StalenessScope.PUBLISHED_LINEAGE
    )
    for cause in StalenessCause
}


def staleness_cause_for_reason(reason: str) -> StalenessCause:
    try:
        return _REASON_TO_CAUSE[reason]
    except KeyError:
        raise ValueError("unsupported staleness reason") from None


def staleness_scope_for_cause(cause: StalenessCause) -> StalenessScope:
    return STALENESS_SCOPE[cause]


class StalenessRequest(ContractModel):
    tenant_key: NonEmptyStr
    source_id: UUID
    cause: StalenessCause
    outbox_event_id: UUID
    correlation_id: UUID
    idempotency_key: NonEmptyStr


class StalenessVersionOutcome(ContractModel):
    report_id: UUID
    report_version: int = Field(ge=1)
    state: Literal["stale", "superseded"]
    newly_recorded: bool


class StalenessResult(ContractModel):
    tenant_key: NonEmptyStr
    source_id: UUID
    cause: StalenessCause
    outbox_event_id: UUID
    invalidated_claim_evidence_count: int = Field(ge=0)
    staled_claim_ids: tuple[UUID, ...] = ()
    affected_reports: tuple[StalenessVersionOutcome, ...] = ()
    staled_session_ids: tuple[UUID, ...] = ()


class StalenessRejected(DomainError):
    code = "STALENESS_REJECTED"
    public_message = "Staleness propagation was rejected."

    def __init__(self, *, audit_context_id: UUID, reason_code: str) -> None:
        super().__init__(audit_context_id=audit_context_id)
        self.reason_code = reason_code


def verify_staleness_payload(
    payload: Mapping[str, object],
    request: StalenessRequest,
) -> None:
    """Reject any request whose coordinates contradict the stored event payload."""

    event_source_id = payload.get("source_id")
    if not isinstance(event_source_id, str) or event_source_id != str(request.source_id):
        raise StalenessRejected(
            audit_context_id=request.outbox_event_id, reason_code="PAYLOAD_MISMATCH"
        )
    reason = payload.get("reason")
    if not isinstance(reason, str):
        raise StalenessRejected(
            audit_context_id=request.outbox_event_id, reason_code="PAYLOAD_MISMATCH"
        )
    try:
        mapped = staleness_cause_for_reason(reason)
    except ValueError:
        mapped = None
    if mapped is not request.cause:
        raise StalenessRejected(
            audit_context_id=request.outbox_event_id, reason_code="PAYLOAD_MISMATCH"
        )


def staleness_request_from_event(
    *,
    tenant_key: str,
    outbox_event_id: UUID,
    correlation_id: UUID,
    payload: Mapping[str, object],
) -> StalenessRequest:
    """Build a request from authoritative event facts; malformed payloads fail."""

    source_id_value = payload.get("source_id")
    if not isinstance(source_id_value, str):
        raise ValueError("staleness payload source_id is required")
    try:
        source_id = UUID(source_id_value)
    except ValueError as error:
        raise ValueError("staleness payload source_id must be a UUID") from error
    reason_value = payload.get("reason")
    if not isinstance(reason_value, str):
        raise ValueError("staleness payload reason is required")
    return StalenessRequest(
        tenant_key=tenant_key,
        source_id=source_id,
        cause=staleness_cause_for_reason(reason_value),
        outbox_event_id=outbox_event_id,
        correlation_id=correlation_id,
        idempotency_key=f"gtm.invalidate_knowledge:{outbox_event_id}",
    )


class StalenessService(Protocol):
    async def propagate_from_source(
        self, request: StalenessRequest
    ) -> StalenessResult: ...


class DatabaseStalenessService:
    """Consume one invalidation event into report lineage facts, exactly once."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        audit_service: AuditService,
    ) -> None:
        self._session_factory = session_factory
        self._audit_service = audit_service

    async def propagate_from_source(
        self, request: StalenessRequest
    ) -> StalenessResult:
        async with self._session_factory() as session, session.begin():
            return await self._propagate(session, request)

    async def _propagate(
        self,
        session: AsyncSession,
        request: StalenessRequest,
    ) -> StalenessResult:
        occurred_at = await session.scalar(select(func.statement_timestamp()))

        event = (
            await session.execute(
                select(OutboxEvent)
                .where(
                    OutboxEvent.tenant_key == request.tenant_key,
                    OutboxEvent.outbox_event_id == request.outbox_event_id,
                )
                .with_for_update()
            )
        ).scalar_one_or_none()
        if event is None:
            raise StalenessRejected(
                audit_context_id=request.outbox_event_id,
                reason_code="OUTBOX_EVENT_NOT_FOUND",
            )
        if event.event_type != SOURCE_INVALIDATED_EVENT_TYPE:
            raise StalenessRejected(
                audit_context_id=request.outbox_event_id,
                reason_code="EVENT_TYPE_MISMATCH",
            )
        if event.correlation_id != request.correlation_id:
            raise StalenessRejected(
                audit_context_id=request.outbox_event_id,
                reason_code="CORRELATION_MISMATCH",
            )
        verify_staleness_payload(_payload_mapping(event.payload), request)

        source = (
            await session.execute(
                select(Source)
                .where(
                    Source.tenant_key == request.tenant_key,
                    Source.source_id == request.source_id,
                )
                .with_for_update()
            )
        ).scalar_one_or_none()
        if source is None:
            raise StalenessRejected(
                audit_context_id=request.outbox_event_id, reason_code="SOURCE_NOT_FOUND"
            )

        revision_rows = (
            await session.execute(
                select(
                    ReportVersionEvidence.report_id,
                    ReportVersionEvidence.report_version,
                    ReportVersionEvidence.source_revision_id,
                ).where(
                    ReportVersionEvidence.tenant_key == request.tenant_key,
                    ReportVersionEvidence.source_id == request.source_id,
                )
            )
        ).all()
        revisions_by_version: dict[tuple[UUID, int], set[UUID]] = {}
        for row in revision_rows:
            revisions_by_version.setdefault(
                (row[0], int(row[1])), set()
            ).add(row[2])

        affected_report_ids = {report_id for report_id, _ in revisions_by_version}
        superseding_versions = await self._superseding_versions(
            session, request.tenant_key, affected_report_ids
        )

        outcomes: list[StalenessVersionOutcome] = []
        reports_with_new_events: set[UUID] = set()
        for report_id, report_version in sorted(revisions_by_version):
            revisions = revisions_by_version[(report_id, report_version)]
            source_pair = (
                (request.source_id, sorted(revisions)[0])
                if len(revisions) == 1
                else (None, None)
            )
            superseding_version = superseding_versions.get(report_id)
            superseding_pair: tuple[UUID, int] | tuple[None, None]
            if superseding_version is not None and superseding_version > report_version:
                state: Literal["stale", "superseded"] = "superseded"
                superseding_pair = (report_id, superseding_version)
            else:
                state = "stale"
                superseding_pair = (None, None)
            inserted = await session.execute(
                pg_insert(ReportVersionStateEvent)
                .values(
                    tenant_key=request.tenant_key,
                    report_id=report_id,
                    report_version=report_version,
                    state=state,
                    reason_code=request.cause.value,
                    source_id=source_pair[0],
                    source_revision_id=source_pair[1],
                    superseding_report_id=superseding_pair[0],
                    superseding_report_version=superseding_pair[1],
                    idempotency_key=(
                        f"{request.idempotency_key}:{report_id}:{report_version}"
                    ),
                    correlation_id=request.correlation_id,
                )
                .on_conflict_do_nothing(
                    index_elements=[
                        ReportVersionStateEvent.tenant_key,
                        ReportVersionStateEvent.idempotency_key,
                    ]
                )
                .returning(ReportVersionStateEvent.state_event_id)
            )
            newly_recorded = inserted.scalars().first() is not None
            outcomes.append(
                StalenessVersionOutcome(
                    report_id=report_id,
                    report_version=report_version,
                    state=state,
                    newly_recorded=newly_recorded,
                )
            )
            if newly_recorded:
                reports_with_new_events.add(report_id)

        invalidated_claim_ids = await self._invalidate_claim_evidence(
            session, request
        )

        if invalidated_claim_ids:
            await session.execute(
                update(Claim)
                .where(
                    Claim.tenant_key == request.tenant_key,
                    Claim.claim_id.in_(invalidated_claim_ids),
                    Claim.validation_state.in_(_STALE_CLAIM_STATES),
                )
                .values(validation_state="stale")
            )

        if reports_with_new_events:
            await session.execute(
                update(Report)
                .where(
                    Report.tenant_key == request.tenant_key,
                    Report.report_id.in_(reports_with_new_events),
                )
                .values(
                    status=case(
                        (Report.status.in_(("draft", "ready", "partial")), "stale"),
                        else_=Report.status,
                    ),
                    row_version=Report.row_version + 1,
                )
            )
            staled_session_ids = await self._stale_sessions(
                session, request.tenant_key, reports_with_new_events
            )
        else:
            staled_session_ids = ()

        await self._append_completion_fact(session, request, occurred_at, outcomes)
        await self._audit_service.append_in_session(
            session,
            AuditEventDraft(
                tenant_key=request.tenant_key,
                correlation_id=request.correlation_id,
                actor_principal_id=None,
                action="report.staleness",
                object_type="source",
                object_id=str(request.source_id),
                task_id=None,
                session_id=None,
                model_run_id=None,
                prompt_template_version=None,
                input_source_ids=(request.source_id,),
                parameters_summary_hash=_staleness_fingerprint(request, outcomes),
                result_hash=None,
                occurred_at=occurred_at,
                outcome=AuditOutcome.SUCCESS,
                safe_error_code=None,
            ),
        )

        return StalenessResult(
            tenant_key=request.tenant_key,
            source_id=request.source_id,
            cause=request.cause,
            outbox_event_id=request.outbox_event_id,
            invalidated_claim_evidence_count=len(invalidated_claim_ids),
            staled_claim_ids=tuple(sorted(invalidated_claim_ids)),
            affected_reports=tuple(outcomes),
            staled_session_ids=staled_session_ids,
        )

    async def _superseding_versions(
        self,
        session: AsyncSession,
        tenant_key: str,
        report_ids: set[UUID],
    ) -> dict[UUID, int]:
        if not report_ids:
            return {}
        rows = (
            await session.execute(
                select(
                    ReportVersionManifest.report_id,
                    func.max(ReportVersionManifest.report_version),
                )
                .where(
                    ReportVersionManifest.tenant_key == tenant_key,
                    ReportVersionManifest.report_id.in_(report_ids),
                )
                .group_by(ReportVersionManifest.report_id)
            )
        ).all()
        return {row[0]: int(row[1]) for row in rows}

    async def _invalidate_claim_evidence(
        self,
        session: AsyncSession,
        request: StalenessRequest,
    ) -> set[UUID]:
        scope = staleness_scope_for_cause(request.cause)
        statement = update(ClaimEvidence).where(
            ClaimEvidence.tenant_key == request.tenant_key,
            ClaimEvidence.evidence_valid.is_(True),
        )
        if scope is StalenessScope.ENTIRE_SOURCE:
            statement = statement.where(
                ClaimEvidence.root_source_id == request.source_id
            )
        else:
            statement = statement.where(
                ClaimEvidence.claim_evidence_id.in_(
                    select(ReportVersionEvidence.claim_evidence_id).where(
                        ReportVersionEvidence.tenant_key == request.tenant_key,
                        ReportVersionEvidence.source_id == request.source_id,
                    )
                )
            )
        invalidated = await session.execute(
            statement.values(evidence_valid=False).returning(ClaimEvidence.claim_id)
        )
        return set(invalidated.scalars().all())

    async def _stale_sessions(
        self,
        session: AsyncSession,
        tenant_key: str,
        report_ids: set[UUID],
    ) -> tuple[UUID, ...]:
        session_ids = (
            await session.execute(
                select(ResearchTask.session_id)
                .where(
                    ResearchTask.tenant_key == tenant_key,
                    ResearchTask.task_id.in_(
                        select(Report.task_id).where(
                            Report.tenant_key == tenant_key,
                            Report.report_id.in_(report_ids),
                        )
                    ),
                )
                .distinct()
            )
        ).scalars().all()
        if not session_ids:
            return ()
        staled = await session.execute(
            update(ChatSession)
            .where(
                ChatSession.tenant_key == tenant_key,
                ChatSession.session_id.in_(session_ids),
                ChatSession.stale_at.is_(None)
                | (ChatSession.stale_at < func.statement_timestamp()),
            )
            .values(stale_at=func.statement_timestamp())
            .returning(ChatSession.session_id)
        )
        return tuple(sorted(staled.scalars().all()))

    async def _append_completion_fact(
        self,
        session: AsyncSession,
        request: StalenessRequest,
        occurred_at: object,
        outcomes: list[StalenessVersionOutcome],
    ) -> None:
        await session.execute(
            pg_insert(OutboxEvent)
            .values(
                tenant_key=request.tenant_key,
                outbox_event_id=uuid4(),
                correlation_id=request.correlation_id,
                aggregate_type="source",
                aggregate_id=str(request.source_id),
                event_type=STALENESS_COMPLETED_EVENT_TYPE,
                idempotency_key=(
                    f"{STALENESS_COMPLETED_EVENT_TYPE}:{request.tenant_key}:"
                    f"{request.outbox_event_id}"
                ),
                payload={
                    "source_id": str(request.source_id),
                    "reason": request.cause.value,
                    "targets": list(_STALENESS_TARGETS),
                    "affected_reports": [
                        {
                            "report_id": str(outcome.report_id),
                            "report_version": outcome.report_version,
                            "state": outcome.state,
                        }
                        for outcome in outcomes
                    ],
                },
                created_at=occurred_at,
                available_at=occurred_at,
            )
            .on_conflict_do_nothing(
                index_elements=[OutboxEvent.tenant_key, OutboxEvent.idempotency_key]
            )
        )


def _payload_mapping(payload: object) -> Mapping[str, object]:
    if isinstance(payload, str):
        try:
            payload = loads(payload)
        except JSONDecodeError as error:
            raise ValueError("invalid staleness outbox payload") from error
    if not isinstance(payload, Mapping):
        raise ValueError("invalid staleness outbox payload")
    return payload


def _staleness_fingerprint(
    request: StalenessRequest,
    outcomes: list[StalenessVersionOutcome],
) -> str:
    canonical = dumps(
        {
            "cause": request.cause.value,
            "outbox_event_id": str(request.outbox_event_id),
            "source_id": str(request.source_id),
            "affected_reports": [outcome.model_dump(mode="json") for outcome in outcomes],
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
