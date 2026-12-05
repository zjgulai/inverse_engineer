"""Report follow-up revision decisions and five-part thread isolation.

A follow-up is resolved entirely inside PostgreSQL: the caller's session key
and any claimed original session identifier are hints, while the authoritative
five-part session (tenant, chat, thread/root message, user, agent profile) is
read from ``sessions``. A fabricated original id and a foreign-tenant id are
indistinguishable and both fail closed.

Decisions persist only identifiers and short reason codes: Working Context and
session decisions never carry report bodies, quotes or Evidence text. A prior
version becomes superseded only through R5's validated-publication
propagation; a follow-up decision itself never writes report state events.
"""

from __future__ import annotations

from typing import Any, Literal, Protocol
from uuid import UUID, uuid4

from pydantic import Field, model_validator
from sqlalchemy import func, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.types import ContractModel, NonEmptyStr
from app.db.models.evidence import ClaimEvidence
from app.db.models.identity import PrincipalACLEpoch
from app.db.models.reports import (
    Report,
    ReportGrant,
    ReportVersion,
    ReportVersionEvidence,
    ReportVersionStateEvent,
)
from app.db.models.runtime import ResearchTask
from app.sessions.contracts import SessionDecisionRecord, SessionKey, SessionView
from app.sessions.service import DatabaseSessionService
from app.tasks.contracts import TaskKind, TaskState

FollowUpMode = Literal["reuse", "revise", "reject"]
FollowUpReasonCode = Literal[
    "explain",
    "reformat",
    "new_source",
    "new_window",
    "new_metric",
    "stale",
    "cross_thread",
    "uncertain",
]

_REVISE_REASONS: frozenset[str] = frozenset(
    {"new_source", "new_window", "new_metric", "uncertain"}
)


class FollowUpDecision(ContractModel):
    mode: FollowUpMode
    reason_code: FollowUpReasonCode
    report_id: UUID | None = None
    base_version: int | None = Field(default=None, ge=1)
    requires_new_task: bool


class FollowUpRequest(ContractModel):
    session_key: SessionKey
    original_session_id: UUID | None = None
    original_thread_key: NonEmptyStr | None = None
    question: NonEmptyStr
    explicit_report_id: UUID | None = None
    explicit_report_version: int | None = Field(default=None, ge=1)
    new_source_count: int = Field(ge=0, default=0)
    new_time_range: bool = False
    new_metric: bool = False
    contradicts_prior: bool = False
    uncertain: bool = False
    wants_reformat: bool = False

    @model_validator(mode="after")
    def _explicit_version_requires_report(self) -> FollowUpRequest:
        if self.explicit_report_version is not None and self.explicit_report_id is None:
            raise ValueError("explicit_report_version requires explicit_report_id")
        return self


class ReferenceFacts(ContractModel):
    """PostgreSQL-resolved facts about one referenced report version."""

    exists: bool
    stale: bool
    grant_exists: bool
    grant_current: bool
    evidence_valid: bool


class FollowUpResult(ContractModel):
    decision: FollowUpDecision
    decision_id: UUID
    session_id: UUID
    original_session_id: UUID | None
    base_task_id: UUID | None = None
    new_task_id: UUID | None = None
    retained_report_ids: tuple[UUID, ...] = ()


class FollowUpSessionStore(Protocol):
    async def load_or_create_in_session(
        self,
        session: AsyncSession,
        key: SessionKey,
    ) -> SessionView: ...

    async def find_session_in_session(
        self,
        session: AsyncSession,
        *,
        tenant_key: str,
        session_id: UUID,
    ) -> SessionView | None: ...

    async def merge_working_context_references_in_session(
        self,
        session: AsyncSession,
        tenant_key: str,
        session_id: UUID,
        *,
        expected_row_version: int,
        append_report_ids: tuple[UUID, ...] = (),
        append_task_ids: tuple[UUID, ...] = (),
    ) -> SessionView: ...

    async def append_decision_in_session(
        self,
        session: AsyncSession,
        tenant_key: str,
        session_id: UUID,
        *,
        decision_key: str,
        decision_value: dict[str, Any],
    ) -> SessionDecisionRecord: ...


class ReportFollowUpService(Protocol):
    async def handle(self, request: FollowUpRequest) -> FollowUpResult: ...


def _identity(value: SessionKey) -> tuple[str, str, str, UUID, str]:
    return (
        value.tenant_key,
        value.chat_id,
        value.thread_key,
        value.user_id,
        value.agent_profile,
    )


def classify_follow_up_reason(request: FollowUpRequest) -> FollowUpReasonCode:
    """Pure classification precedence for the follow-up intent."""

    if request.uncertain:
        return "uncertain"
    if request.contradicts_prior:
        return "new_source"
    if request.new_source_count > 0:
        return "new_source"
    if request.new_time_range:
        return "new_window"
    if request.new_metric:
        return "new_metric"
    if request.wants_reformat:
        return "reformat"
    return "explain"


def decide_follow_up(
    *,
    same_session: bool,
    explicit_reference: bool,
    forged_original: bool,
    reference: ReferenceFacts | None,
    reason_hint: FollowUpReasonCode,
    report_id: UUID | None = None,
    base_version: int | None = None,
) -> FollowUpDecision:
    """Pure decision matrix.

    - forged original session id: reject, provenance unverifiable;
    - cross-session implicit reference: never reuses, a fresh task is the path;
    - cross-session explicit reference: IDs may be retained, then the same
      reuse gate (non-stale version, current ACL epoch, valid evidence) applies;
    - same-session explain/reformat: reuse only through that gate;
    - new source/window/metric, stale or uncertain: revise with a new task;
    - a revision decision never supersedes: R5's validated-publication
      propagation owns that transition.
    """

    def _decision(
        mode: FollowUpMode,
        reason_code: FollowUpReasonCode,
        requires_new_task: bool,
    ) -> FollowUpDecision:
        return FollowUpDecision(
            mode=mode,
            reason_code=reason_code,
            report_id=report_id,
            base_version=base_version,
            requires_new_task=requires_new_task,
        )

    if forged_original:
        return _decision("reject", "uncertain", False)
    if not same_session and not explicit_reference:
        return _decision("reject", "cross_thread", True)
    if reference is None or not reference.exists:
        return _decision("reject", "uncertain", False)
    if reference.stale:
        return _decision("revise", "stale", True)
    if not reference.grant_exists:
        reason: FollowUpReasonCode = "uncertain" if same_session else "cross_thread"
        return _decision("reject", reason, False)
    if reason_hint in _REVISE_REASONS:
        return _decision("revise", reason_hint, True)
    if not reference.grant_current or not reference.evidence_valid:
        return _decision("revise", "stale", True)
    if not same_session:
        return _decision("reuse", "cross_thread", False)
    return _decision("reuse", reason_hint, False)


class DatabaseReportFollowUpService:
    """Resolves, decides and persists one follow-up in a single transaction."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        session_store: FollowUpSessionStore | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._store: FollowUpSessionStore = (
            session_store if session_store is not None else DatabaseSessionService(session_factory)
        )

    async def handle(self, request: FollowUpRequest) -> FollowUpResult:
        async with self._session_factory() as session, session.begin():
            return await self.handle_in_session(session, request)

    async def handle_in_session(
        self,
        session: AsyncSession,
        request: FollowUpRequest,
    ) -> FollowUpResult:
        current = await self._store.load_or_create_in_session(session, request.session_key)
        if _identity(current) != _identity(request.session_key):
            raise ValueError("session store returned a different five-part session key")
        decision_id = uuid4()
        reason_hint = classify_follow_up_reason(request)
        explicit = request.explicit_report_id is not None

        if request.original_session_id is None:
            original: SessionView = current
        else:
            found = await self._store.find_session_in_session(
                session,
                tenant_key=current.tenant_key,
                session_id=request.original_session_id,
            )
            if found is None:
                decision = decide_follow_up(
                    same_session=False,
                    explicit_reference=explicit,
                    forged_original=True,
                    reference=None,
                    reason_hint=reason_hint,
                )
                await self._record_decision(session, current, decision_id, decision)
                return FollowUpResult(
                    decision=decision,
                    decision_id=decision_id,
                    session_id=current.session_id,
                    original_session_id=None,
                )
            original = found

        same_session = _identity(original) == _identity(current)
        if explicit:
            resolved = await self._resolve_explicit(session, current.tenant_key, request)
        elif same_session:
            resolved = await self._resolve_implicit(session, original)
        else:
            resolved = None

        reference: ReferenceFacts | None = None
        report_id: UUID | None = None
        base_version: int | None = None
        base_task_id: UUID | None = None
        task_kind = TaskKind.DEEP_RESEARCH
        if resolved is not None:
            report_row, version_row = resolved
            report_id = report_row.report_id
            base_version = version_row.version
            base_task_id = report_row.task_id
            existing_kind = await session.scalar(
                select(ResearchTask.task_kind).where(
                    ResearchTask.tenant_key == current.tenant_key,
                    ResearchTask.task_id == report_row.task_id,
                )
            )
            if existing_kind is not None:
                task_kind = TaskKind(existing_kind)
            reference = await self._reference_facts(
                session,
                tenant_key=current.tenant_key,
                report_id=report_id,
                version=base_version,
                version_status=version_row.status,
                report_status=report_row.status,
                user_id=current.user_id,
            )

        decision = decide_follow_up(
            same_session=same_session,
            explicit_reference=explicit,
            forged_original=False,
            reference=reference,
            reason_hint=reason_hint,
            report_id=report_id,
            base_version=base_version,
        )
        await self._record_decision(session, current, decision_id, decision)

        new_task_id: UUID | None = None
        retained: tuple[UUID, ...] = ()
        if decision.mode == "reuse" and report_id is not None:
            await self._store.merge_working_context_references_in_session(
                session,
                current.tenant_key,
                current.session_id,
                expected_row_version=current.row_version,
                append_report_ids=(report_id,),
            )
            retained = (report_id,)
        elif decision.mode == "revise":
            new_task_id = await self._create_revision_task(
                session,
                tenant_key=current.tenant_key,
                session_id=current.session_id,
                decision_id=decision_id,
                task_kind=task_kind,
            )
            await self._store.merge_working_context_references_in_session(
                session,
                current.tenant_key,
                current.session_id,
                expected_row_version=current.row_version,
                append_task_ids=(new_task_id,),
            )
        return FollowUpResult(
            decision=decision,
            decision_id=decision_id,
            session_id=current.session_id,
            original_session_id=original.session_id,
            base_task_id=base_task_id,
            new_task_id=new_task_id,
            retained_report_ids=retained,
        )

    async def _record_decision(
        self,
        session: AsyncSession,
        current: SessionView,
        decision_id: UUID,
        decision: FollowUpDecision,
    ) -> None:
        await self._store.append_decision_in_session(
            session,
            current.tenant_key,
            current.session_id,
            decision_key=f"followup.{decision.reason_code}",
            decision_value={
                "decision_id": str(decision_id),
                "mode": decision.mode,
                "reason_code": decision.reason_code,
                "report_id": (
                    str(decision.report_id) if decision.report_id is not None else None
                ),
                "base_version": decision.base_version,
                "requires_new_task": decision.requires_new_task,
            },
        )

    @staticmethod
    async def _resolve_implicit(
        session: AsyncSession,
        original: SessionView,
    ) -> tuple[Report, ReportVersion] | None:
        """Resolve the follow-up target from the session's own references.

        A session staled by R5 propagation no longer trusts its Working
        Context references, and no other session's context is ever read.
        """

        if original.stale_at is not None:
            return None
        raw_ids = original.working_context.get("report_ids")
        if not isinstance(raw_ids, list) or not raw_ids:
            return None
        try:
            referenced = UUID(str(raw_ids[-1]))
        except ValueError:
            return None
        report_row = (
            await session.execute(
                select(Report).where(
                    Report.tenant_key == original.tenant_key,
                    Report.report_id == referenced,
                )
            )
        ).scalar_one_or_none()
        if report_row is None or report_row.current_version < 1:
            return None
        version_row = (
            await session.execute(
                select(ReportVersion).where(
                    ReportVersion.tenant_key == original.tenant_key,
                    ReportVersion.report_id == referenced,
                    ReportVersion.version == report_row.current_version,
                )
            )
        ).scalar_one_or_none()
        if version_row is None:
            return None
        return report_row, version_row

    @staticmethod
    async def _resolve_explicit(
        session: AsyncSession,
        tenant_key: str,
        request: FollowUpRequest,
    ) -> tuple[Report, ReportVersion] | None:
        if request.explicit_report_id is None:
            return None
        report_row = (
            await session.execute(
                select(Report).where(
                    Report.tenant_key == tenant_key,
                    Report.report_id == request.explicit_report_id,
                )
            )
        ).scalar_one_or_none()
        if report_row is None:
            return None
        version = (
            request.explicit_report_version
            if request.explicit_report_version is not None
            else report_row.current_version
        )
        if version < 1:
            return None
        version_row = (
            await session.execute(
                select(ReportVersion).where(
                    ReportVersion.tenant_key == tenant_key,
                    ReportVersion.report_id == report_row.report_id,
                    ReportVersion.version == version,
                )
            )
        ).scalar_one_or_none()
        if version_row is None:
            return None
        return report_row, version_row

    @staticmethod
    async def _reference_facts(
        session: AsyncSession,
        *,
        tenant_key: str,
        report_id: UUID,
        version: int,
        version_status: str,
        report_status: str,
        user_id: UUID,
    ) -> ReferenceFacts:
        latest_state = (
            await session.execute(
                select(ReportVersionStateEvent.state)
                .where(
                    ReportVersionStateEvent.tenant_key == tenant_key,
                    ReportVersionStateEvent.report_id == report_id,
                    ReportVersionStateEvent.report_version == version,
                )
                .order_by(
                    ReportVersionStateEvent.occurred_at.desc(),
                    ReportVersionStateEvent.state_event_id.desc(),
                )
                .limit(1)
            )
        ).scalar_one_or_none()
        stale = (
            latest_state in ("stale", "superseded")
            or report_status == "stale"
            or version_status == "stale"
        )
        grant = (
            await session.execute(
                select(ReportGrant)
                .where(
                    ReportGrant.tenant_key == tenant_key,
                    ReportGrant.report_id == report_id,
                    ReportGrant.principal_id == user_id,
                    ReportGrant.scope == "content",
                    ReportGrant.revoked_at.is_(None),
                    or_(
                        ReportGrant.expires_at.is_(None),
                        ReportGrant.expires_at > func.statement_timestamp(),
                    ),
                )
                .order_by(ReportGrant.granted_at.desc())
                .limit(1)
            )
        ).scalar_one_or_none()
        epoch = (
            await session.execute(
                select(PrincipalACLEpoch.acl_epoch).where(
                    PrincipalACLEpoch.tenant_key == tenant_key,
                    PrincipalACLEpoch.principal_id == user_id,
                )
            )
        ).scalar_one_or_none()
        grant_exists = grant is not None
        grant_current = (
            grant is not None and epoch is not None and grant.acl_epoch_at_issue == epoch
        )
        invalidated = (
            await session.execute(
                select(ClaimEvidence.claim_evidence_id)
                .join(
                    ReportVersionEvidence,
                    (ReportVersionEvidence.tenant_key == ClaimEvidence.tenant_key)
                    & (
                        ReportVersionEvidence.claim_evidence_id
                        == ClaimEvidence.claim_evidence_id
                    ),
                )
                .where(
                    ReportVersionEvidence.tenant_key == tenant_key,
                    ReportVersionEvidence.report_id == report_id,
                    ReportVersionEvidence.report_version == version,
                    ClaimEvidence.evidence_valid.is_(False),
                )
                .limit(1)
            )
        ).scalar_one_or_none()
        return ReferenceFacts(
            exists=True,
            stale=stale,
            grant_exists=grant_exists,
            grant_current=grant_current,
            evidence_valid=invalidated is None,
        )

    @staticmethod
    async def _create_revision_task(
        session: AsyncSession,
        *,
        tenant_key: str,
        session_id: UUID,
        decision_id: UUID,
        task_kind: TaskKind,
    ) -> UUID:
        ingress_event_key = f"report-followup:{decision_id}"
        await session.execute(
            pg_insert(ResearchTask)
            .values(
                tenant_key=tenant_key,
                task_id=uuid4(),
                correlation_id=decision_id,
                session_id=session_id,
                ingress_event_key=ingress_event_key,
                task_kind=task_kind.value,
                state=TaskState.RECEIVED.value,
            )
            .on_conflict_do_nothing(
                index_elements=[
                    ResearchTask.tenant_key,
                    ResearchTask.ingress_event_key,
                    ResearchTask.task_kind,
                ]
            )
        )
        task_id = (
            await session.execute(
                select(ResearchTask.task_id).where(
                    ResearchTask.tenant_key == tenant_key,
                    ResearchTask.ingress_event_key == ingress_event_key,
                    ResearchTask.task_kind == task_kind.value,
                )
            )
        ).scalar_one()
        return task_id
