from datetime import UTC, datetime
from typing import Any, Protocol
from uuid import UUID, uuid4

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.errors import InvalidTransition, ResourceNotFound
from app.db.models.identity import Principal
from app.db.models.runtime import Session, SessionDecision
from app.identity.contracts import PrincipalKind
from app.sessions.contracts import SessionDecisionRecord, SessionKey, SessionView

_ALLOWED_WORKING_CONTEXT_KEYS = {
    "active_plan_revision",
    "last_intent",
    "report_ids",
    "source_ids",
    "task_ids",
}


class SessionService(Protocol):
    async def load_or_create(self, key: SessionKey) -> SessionView: ...


def _not_found() -> ResourceNotFound:
    return ResourceNotFound(audit_context_id=uuid4())


def _optimistic_conflict() -> InvalidTransition:
    return InvalidTransition(audit_context_id=uuid4())


def _view(row: Session) -> SessionView:
    return SessionView(
        tenant_key=row.tenant_key,
        chat_id=row.chat_id,
        thread_key=row.thread_key,
        user_id=row.user_id,
        agent_profile=row.agent_profile,
        session_id=row.session_id,
        working_context=row.working_context,
        row_version=row.row_version,
        stale_at=row.stale_at,
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


class DatabaseSessionService:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def load_or_create(self, key: SessionKey) -> SessionView:
        async with self._session_factory() as session, session.begin():
            return await self.load_or_create_in_session(session, key)

    async def load_or_create_in_session(
        self,
        session: AsyncSession,
        key: SessionKey,
    ) -> SessionView:
        user_exists = await session.scalar(
            select(Principal.principal_id).where(
                Principal.tenant_key == key.tenant_key,
                Principal.principal_id == key.user_id,
                Principal.kind == PrincipalKind.USER.value,
                Principal.active.is_(True),
            )
        )
        if user_exists is None:
            raise _not_found()
        await session.execute(
            pg_insert(Session)
            .values(
                tenant_key=key.tenant_key,
                session_id=uuid4(),
                chat_id=key.chat_id,
                thread_key=key.thread_key,
                user_id=key.user_id,
                agent_profile=key.agent_profile,
            )
            .on_conflict_do_nothing(
                index_elements=[
                    Session.tenant_key,
                    Session.chat_id,
                    Session.thread_key,
                    Session.user_id,
                    Session.agent_profile,
                ]
            )
        )
        row = (
            await session.execute(
                select(Session).where(
                    Session.tenant_key == key.tenant_key,
                    Session.chat_id == key.chat_id,
                    Session.thread_key == key.thread_key,
                    Session.user_id == key.user_id,
                    Session.agent_profile == key.agent_profile,
                )
            )
        ).scalar_one()
        return _view(row)

    async def find_session_in_session(
        self,
        session: AsyncSession,
        *,
        tenant_key: str,
        session_id: UUID,
    ) -> SessionView | None:
        """Resolve a claimed session id inside PostgreSQL's authority.

        Tenant scoping makes a foreign-tenant identifier indistinguishable
        from a fabricated one: both resolve to None.
        """

        row = (
            await session.execute(
                select(Session).where(
                    Session.tenant_key == tenant_key,
                    Session.session_id == session_id,
                )
            )
        ).scalar_one_or_none()
        return None if row is None else _view(row)

    async def merge_working_context_references_in_session(
        self,
        session: AsyncSession,
        tenant_key: str,
        session_id: UUID,
        *,
        expected_row_version: int,
        append_report_ids: tuple[UUID, ...] = (),
        append_task_ids: tuple[UUID, ...] = (),
    ) -> SessionView:
        """Append reference IDs to Working Context under a row-version CAS.

        Only identifier lists change; no body, quote or Evidence text may be
        written through this path.
        """

        row = (
            await session.execute(
                select(Session)
                .where(
                    Session.tenant_key == tenant_key,
                    Session.session_id == session_id,
                )
                .with_for_update()
            )
        ).scalar_one_or_none()
        if row is None:
            raise _not_found()
        if row.row_version != expected_row_version:
            raise _optimistic_conflict()
        merged = dict(row.working_context)
        additions: dict[str, tuple[UUID, ...]] = {
            "report_ids": append_report_ids,
            "task_ids": append_task_ids,
        }
        for list_key, appended in additions.items():
            if not appended:
                continue
            existing = merged.get(list_key)
            if existing is not None and not isinstance(existing, list):
                raise ValueError(f"working context {list_key} must be a list of ids")
            values = [str(item) for item in existing or []]
            for added in appended:
                serialized = str(added)
                if serialized not in values:
                    values.append(serialized)
            merged[list_key] = values
        unknown_keys = merged.keys() - _ALLOWED_WORKING_CONTEXT_KEYS
        if unknown_keys:
            raise ValueError("working context cannot contain raw chat history")
        view = _view(row).model_copy(
            update={"working_context": merged, "row_version": expected_row_version + 1}
        )
        row.working_context = merged
        row.row_version = expected_row_version + 1
        await session.flush()
        return view

    async def replace_working_context_references(
        self,
        tenant_key: str,
        session_id: UUID,
        *,
        expected_row_version: int,
        references: dict[str, Any],
    ) -> SessionView:
        unknown_keys = references.keys() - _ALLOWED_WORKING_CONTEXT_KEYS
        if unknown_keys:
            raise ValueError("working context cannot contain raw chat history")
        async with self._session_factory() as session, session.begin():
            row = (
                await session.execute(
                    update(Session)
                    .where(
                        Session.tenant_key == tenant_key,
                        Session.session_id == session_id,
                        Session.row_version == expected_row_version,
                    )
                    .values(
                        working_context=references,
                        row_version=Session.row_version + 1,
                    )
                    .returning(Session)
                )
            ).scalar_one_or_none()
            if row is None:
                raise _optimistic_conflict()
            return _view(row)

    async def append_decision(
        self,
        tenant_key: str,
        session_id: UUID,
        *,
        decision_key: str,
        decision_value: dict[str, Any],
    ) -> SessionDecisionRecord:
        async with self._session_factory() as session, session.begin():
            return await self.append_decision_in_session(
                session,
                tenant_key,
                session_id,
                decision_key=decision_key,
                decision_value=decision_value,
            )

    async def append_decision_in_session(
        self,
        session: AsyncSession,
        tenant_key: str,
        session_id: UUID,
        *,
        decision_key: str,
        decision_value: dict[str, Any],
    ) -> SessionDecisionRecord:
        session_exists = await session.scalar(
            select(Session.session_id).where(
                Session.tenant_key == tenant_key,
                Session.session_id == session_id,
            )
        )
        if session_exists is None:
            raise _not_found()
        row = SessionDecision(
            tenant_key=tenant_key,
            decision_id=uuid4(),
            session_id=session_id,
            decision_key=decision_key,
            decision_value=decision_value,
            recorded_at=datetime.now(UTC),
        )
        session.add(row)
        await session.flush()
        return self._decision_record(row)

    async def list_decisions(
        self,
        tenant_key: str,
        session_id: UUID,
    ) -> list[SessionDecisionRecord]:
        async with self._session_factory() as session:
            session_exists = await session.scalar(
                select(Session.session_id).where(
                    Session.tenant_key == tenant_key,
                    Session.session_id == session_id,
                )
            )
            if session_exists is None:
                raise _not_found()
            rows = (
                await session.scalars(
                    select(SessionDecision)
                    .where(
                        SessionDecision.tenant_key == tenant_key,
                        SessionDecision.session_id == session_id,
                    )
                    .order_by(SessionDecision.recorded_at, SessionDecision.decision_id)
                )
            ).all()
            return [self._decision_record(row) for row in rows]

    @staticmethod
    def _decision_record(row: SessionDecision) -> SessionDecisionRecord:
        return SessionDecisionRecord(
            tenant_key=row.tenant_key,
            decision_id=row.decision_id,
            session_id=row.session_id,
            decision_key=row.decision_key,
            decision_value=row.decision_value,
            recorded_at=row.recorded_at,
        )
