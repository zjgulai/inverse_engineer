from __future__ import annotations

from enum import StrEnum
from typing import Any, Protocol
from uuid import UUID

from app.core.types import ContractModel, NonEmptyStr
from app.sessions.contracts import SessionDecisionRecord, SessionKey, SessionView

_WORKING_REFERENCE_KEYS = {
    "active_plan_revision",
    "last_intent",
    "report_ids",
    "source_ids",
    "task_ids",
}


class ConstraintKind(StrEnum):
    BRAND = "brand"
    MARKET = "market"
    TIME = "time"
    CHANNEL = "channel"
    EXCLUSION = "exclusion"
    OUTPUT = "output"


class ConfirmedConstraint(ContractModel):
    kind: ConstraintKind
    value: NonEmptyStr


class DecisionMemory(ContractModel):
    session_id: UUID
    constraints: tuple[ConfirmedConstraint, ...]


class QAContext(ContractModel):
    session_key: SessionKey
    session_id: UUID
    decision_memory: DecisionMemory
    working_references: dict[str, Any]


class SessionDecisionStore(Protocol):
    async def load_or_create(self, key: SessionKey) -> SessionView: ...

    async def list_decisions(
        self,
        tenant_key: str,
        session_id: UUID,
    ) -> list[SessionDecisionRecord]: ...


def _view_key(view: SessionView) -> SessionKey:
    return SessionKey(
        tenant_key=view.tenant_key,
        chat_id=view.chat_id,
        thread_key=view.thread_key,
        user_id=view.user_id,
        agent_profile=view.agent_profile,
    )


def _constraints(
    decisions: list[SessionDecisionRecord],
    *,
    tenant_key: str,
    session_id: UUID,
) -> tuple[ConfirmedConstraint, ...]:
    ordered = sorted(decisions, key=lambda row: (row.recorded_at, row.decision_id))
    result: list[ConfirmedConstraint] = []
    seen: set[tuple[ConstraintKind, str]] = set()
    for decision in ordered:
        if decision.tenant_key != tenant_key or decision.session_id != session_id:
            raise ValueError("decision memory crossed the exact session boundary")
        prefix = "constraint."
        if not decision.decision_key.startswith(prefix):
            continue
        raw_kind = decision.decision_key.removeprefix(prefix)
        try:
            kind = ConstraintKind(raw_kind)
        except ValueError:
            continue
        if decision.decision_value.get("confirmed") is not True:
            continue
        value = decision.decision_value.get("value")
        if not isinstance(value, str) or not value.strip():
            raise ValueError("confirmed constraint requires a non-empty value")
        constraint = ConfirmedConstraint(kind=kind, value=value)
        identity = (constraint.kind, constraint.value)
        if identity not in seen:
            seen.add(identity)
            result.append(constraint)
    return tuple(result)


async def load_qa_context(
    store: SessionDecisionStore,
    key: SessionKey,
) -> QAContext:
    view = await store.load_or_create(key)
    if _view_key(view) != key:
        raise ValueError("session store returned a different five-part session key")
    decisions = await store.list_decisions(key.tenant_key, view.session_id)
    unknown_references = view.working_context.keys() - _WORKING_REFERENCE_KEYS
    if unknown_references:
        raise ValueError("working context contains non-reference data")
    constraints = _constraints(
        decisions,
        tenant_key=key.tenant_key,
        session_id=view.session_id,
    )
    return QAContext(
        session_key=key,
        session_id=view.session_id,
        decision_memory=DecisionMemory(
            session_id=view.session_id,
            constraints=constraints,
        ),
        working_references={} if view.stale_at is not None else view.working_context,
    )
