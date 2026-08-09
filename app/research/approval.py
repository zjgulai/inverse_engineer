from __future__ import annotations

import base64
import hashlib
import hmac
import json
import re
import secrets
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from uuid import UUID, uuid4

from pydantic import Field, SecretStr
from sqlalchemy import insert, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.audit.contracts import AuditEventDraft, AuditOutcome
from app.audit.service import AuditService
from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr, SHA256Hex
from app.db.models.identity import Principal
from app.db.models.research import (
    research_budgets,
    research_contract_approvals,
    research_contract_revisions,
    research_contracts,
    research_plan_action_receipts,
    research_plan_action_tokens,
)
from app.db.models.runtime import ResearchTask
from app.research.cards import ResearchAction, ResearchCardAction
from app.research.contracts import ResearchContract
from app.research.planner import PlannerLimitExceeded, ResearchPlannerPolicy
from app.tasks.contracts import TaskKind, TaskStage, TaskState
from app.tasks.repository import TaskRepository

_KEY_ID = re.compile(r"^[A-Za-z0-9_-]+$")
_TOKEN_TTL = timedelta(days=14)
_TOKEN_DOMAIN = b"gtm-research-plan-action-v1\0"


class ResearchActionOutcome(StrEnum):
    APPROVED = "approved"
    MODIFIED = "modified"
    CANCELLED = "cancelled"
    DUPLICATE = "duplicate"
    DENIED = "denied"
    EXPIRED = "expired"
    STALE = "stale"
    CONFLICT = "conflict"


class IssuedResearchActionToken(ContractModel):
    action_token_id: UUID
    action_token: SecretStr
    action: ResearchAction
    task_id: UUID
    contract_id: UUID
    contract_revision: int = Field(ge=1)
    contract_hash: SHA256Hex
    task_row_version: int = Field(ge=1)
    actor_user_id: UUID
    issued_at: AwareUTCDateTime
    expires_at: AwareUTCDateTime


class ResearchActionResult(ContractModel):
    outcome: ResearchActionOutcome
    correlation_id: UUID
    task_state: TaskState | None
    contract_revision: int | None = Field(default=None, ge=1)
    safe_reply: NonEmptyStr


class ApprovalService:
    """Validate and persist plan actions without invoking external work."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        task_repository: TaskRepository,
        audit_service: AuditService,
        planner_policy: ResearchPlannerPolicy,
        active_key_id: str,
        peppers: Mapping[str, SecretStr | str],
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if active_key_id not in peppers:
            raise ValueError("active research action key must exist in the pepper keyring")
        if any(not _KEY_ID.fullmatch(key_id) for key_id in peppers):
            raise ValueError("research action key IDs must be URL-safe")
        self._session_factory = session_factory
        self._task_repository = task_repository
        self._audit_service = audit_service
        self._planner_policy = planner_policy
        self._active_key_id = active_key_id
        self._peppers = {
            key_id: (
                pepper.get_secret_value().encode("utf-8")
                if isinstance(pepper, SecretStr)
                else pepper.encode("utf-8")
            )
            for key_id, pepper in peppers.items()
        }
        if any(len(pepper) < 32 for pepper in self._peppers.values()):
            raise ValueError("research action peppers must contain at least 32 bytes")
        self._clock = clock or (lambda: datetime.now(UTC))

    async def issue_action_token(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        contract_id: UUID,
        contract_revision: int,
        actor_user_id: UUID,
        action: ResearchAction,
        now: datetime,
        expires_at: datetime | None = None,
    ) -> IssuedResearchActionToken:
        now = self._utc(now, name="now")
        if contract_revision < 1:
            raise ValueError("contract revision must be positive")
        if expires_at is not None:
            expires_at = self._utc(expires_at, name="expires_at")
            if expires_at > now + _TOKEN_TTL:
                raise ValueError("research action token cannot live longer than 14 days")

        async with self._session_factory() as session, session.begin():
            task = (
                await session.execute(
                    select(ResearchTask)
                    .where(
                        ResearchTask.tenant_key == tenant_key,
                        ResearchTask.task_id == task_id,
                    )
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if (
                task is None
                or task.task_kind != TaskKind.DEEP_RESEARCH.value
                or task.state != TaskState.AWAITING_APPROVAL.value
            ):
                raise ValueError("research task is not awaiting approval")

            contract_head = (
                await session.execute(
                    select(research_contracts.c.current_revision)
                    .where(
                        research_contracts.c.tenant_key == tenant_key,
                        research_contracts.c.task_id == task_id,
                        research_contracts.c.contract_id == contract_id,
                    )
                    .with_for_update()
                )
            ).one_or_none()
            if contract_head is None or contract_head.current_revision != contract_revision:
                raise ValueError("only the current research contract can issue actions")

            contract = await self._load_contract(
                session,
                tenant_key=tenant_key,
                task_id=task_id,
                contract_id=contract_id,
                contract_revision=contract_revision,
            )
            if actor_user_id not in contract.approver_user_ids:
                raise ValueError("actor is not an approver for this research contract")
            if not await self._active_user(
                session,
                tenant_key,
                actor_user_id,
                lock=True,
            ):
                raise ValueError("actor is not an active user")
            if contract.approval_expires_at <= now:
                raise ValueError("research contract approval window has expired")

            resolved_expiry = expires_at or min(
                now + _TOKEN_TTL,
                contract.approval_expires_at,
            )
            if resolved_expiry <= now:
                raise ValueError("research action token expiry must be later than issue time")
            if resolved_expiry > contract.approval_expires_at:
                raise ValueError("research action token cannot outlive contract approval")

            random_segment = base64.urlsafe_b64encode(secrets.token_bytes(32)).rstrip(b"=")
            raw_token = (
                f"rpa1.{self._active_key_id}.{random_segment.decode('ascii')}"
            )
            token_digest = self._digest(raw_token, self._active_key_id)
            token_id = uuid4()
            await session.execute(
                insert(research_plan_action_tokens).values(
                    tenant_key=tenant_key,
                    action_token_id=token_id,
                    task_id=task_id,
                    contract_id=contract_id,
                    contract_revision=contract_revision,
                    contract_hash=contract.contract_hash,
                    task_row_version=task.row_version,
                    action=action.value,
                    actor_principal_id=actor_user_id,
                    token_digest=token_digest,
                    pepper_key_id=self._active_key_id,
                    issued_at=now,
                    expires_at=resolved_expiry,
                )
            )
            return IssuedResearchActionToken(
                action_token_id=token_id,
                action_token=raw_token,
                action=action,
                task_id=task_id,
                contract_id=contract_id,
                contract_revision=contract_revision,
                contract_hash=contract.contract_hash,
                task_row_version=task.row_version,
                actor_user_id=actor_user_id,
                issued_at=now,
                expires_at=resolved_expiry,
            )

    async def handle(
        self,
        *,
        tenant_key: str,
        actor_user_id: UUID,
        action: ResearchCardAction,
        now: datetime,
        correlation_id: UUID | None = None,
    ) -> ResearchActionResult:
        async with self._session_factory() as session, session.begin():
            return await self.handle_in_session(
                session,
                tenant_key=tenant_key,
                actor_user_id=actor_user_id,
                action=action,
                now=now,
                correlation_id=correlation_id or uuid4(),
            )

    async def handle_in_session(
        self,
        session: AsyncSession,
        *,
        tenant_key: str,
        actor_user_id: UUID,
        action: ResearchCardAction,
        now: datetime,
        correlation_id: UUID | None = None,
    ) -> ResearchActionResult:
        now = self._utc(now, name="now")
        denial_correlation_id = correlation_id or uuid4()
        raw_token = action.action_token.get_secret_value()
        key_id = self._parse_token(raw_token)
        if key_id is None:
            return await self._deny_action(
                session,
                tenant_key=tenant_key,
                actor_user_id=actor_user_id,
                action=action,
                correlation_id=denial_correlation_id,
                now=now,
                outcome=ResearchActionOutcome.DENIED,
                safe_error_code="ACTION_TOKEN_INVALID",
            )
        token_digest = self._digest(raw_token, key_id)
        token_row = (
            await session.execute(
                select(research_plan_action_tokens).where(
                    research_plan_action_tokens.c.tenant_key == tenant_key,
                    research_plan_action_tokens.c.token_digest == token_digest,
                )
            )
        ).mappings().one_or_none()
        if token_row is None:
            return await self._deny_action(
                session,
                tenant_key=tenant_key,
                actor_user_id=actor_user_id,
                action=action,
                correlation_id=denial_correlation_id,
                now=now,
                outcome=ResearchActionOutcome.DENIED,
                safe_error_code="ACTION_TOKEN_UNKNOWN",
            )
        token: dict[str, object] = {
            str(key): value for key, value in token_row.items()
        }
        if not hmac.compare_digest(
            str(token["token_digest"]), token_digest
        ):
            return await self._deny_action(
                session,
                tenant_key=tenant_key,
                actor_user_id=actor_user_id,
                action=action,
                correlation_id=denial_correlation_id,
                now=now,
                outcome=ResearchActionOutcome.DENIED,
                safe_error_code="ACTION_TOKEN_INVALID",
            )
        if (
            token["pepper_key_id"] != key_id
            or token["actor_principal_id"] != actor_user_id
            or token["action"] != action.action.value
            or token["task_id"] != action.task_id
            or token["contract_id"] != action.contract_id
            or token["contract_revision"] != action.contract_revision
            or token["contract_hash"] != action.contract_hash
            or token["task_row_version"] != action.task_row_version
        ):
            trusted_task = await self._trusted_task_for_token(
                session,
                tenant_key=tenant_key,
                token=token,
            )
            return await self._deny_action(
                session,
                tenant_key=tenant_key,
                actor_user_id=actor_user_id,
                action=action,
                correlation_id=denial_correlation_id,
                now=now,
                outcome=ResearchActionOutcome.DENIED,
                safe_error_code="ACTION_SCOPE_MISMATCH",
                task=trusted_task,
            )
        token_id = token.get("action_token_id")
        token_expires_at = token.get("expires_at")
        if not isinstance(token_id, UUID) or not isinstance(
            token_expires_at, datetime
        ):
            return await self._deny_action(
                session,
                tenant_key=tenant_key,
                actor_user_id=actor_user_id,
                action=action,
                correlation_id=denial_correlation_id,
                now=now,
                outcome=ResearchActionOutcome.DENIED,
                safe_error_code="ACTION_TOKEN_INVALID",
            )

        existing = await self._receipt(session, tenant_key, token_id)
        if existing is not None:
            return self._duplicate_result(existing)
        if token_expires_at <= now:
            trusted_task = await self._trusted_task_for_token(
                session,
                tenant_key=tenant_key,
                token=token,
            )
            return await self._deny_action(
                session,
                tenant_key=tenant_key,
                actor_user_id=actor_user_id,
                action=action,
                correlation_id=denial_correlation_id,
                now=now,
                outcome=ResearchActionOutcome.EXPIRED,
                safe_error_code="ACTION_TOKEN_EXPIRED",
                task=trusted_task,
            )
        task = (
            await session.execute(
                select(ResearchTask)
                .where(
                    ResearchTask.tenant_key == tenant_key,
                    ResearchTask.task_id == action.task_id,
                )
                .with_for_update()
            )
        ).scalar_one_or_none()
        if task is None or task.task_kind != TaskKind.DEEP_RESEARCH.value:
            return await self._deny_action(
                session,
                tenant_key=tenant_key,
                actor_user_id=actor_user_id,
                action=action,
                correlation_id=denial_correlation_id,
                now=now,
                outcome=ResearchActionOutcome.DENIED,
                safe_error_code="ACTION_TASK_INVALID",
                task=task,
            )

        existing = await self._receipt(session, tenant_key, token_id)
        if existing is not None:
            return self._duplicate_result(existing)

        contract_head = (
            await session.execute(
                select(research_contracts.c.current_revision)
                .where(
                    research_contracts.c.tenant_key == tenant_key,
                    research_contracts.c.task_id == action.task_id,
                    research_contracts.c.contract_id == action.contract_id,
                )
                .with_for_update()
            )
        ).one_or_none()
        if contract_head is None:
            return await self._deny_action(
                session,
                tenant_key=tenant_key,
                actor_user_id=actor_user_id,
                action=action,
                correlation_id=denial_correlation_id,
                now=now,
                outcome=ResearchActionOutcome.DENIED,
                safe_error_code="ACTION_CONTRACT_INVALID",
                task=task,
            )
        active_actor = await self._active_user(
            session,
            tenant_key,
            actor_user_id,
            lock=True,
        )
        decision_now = max(now, self._clock_now())
        if token_expires_at <= decision_now:
            return await self._deny_action(
                session,
                tenant_key=tenant_key,
                actor_user_id=actor_user_id,
                action=action,
                correlation_id=denial_correlation_id,
                now=decision_now,
                outcome=ResearchActionOutcome.EXPIRED,
                safe_error_code="ACTION_TOKEN_EXPIRED",
                task=task,
            )
        if not active_actor:
            return await self._deny_action(
                session,
                tenant_key=tenant_key,
                actor_user_id=actor_user_id,
                action=action,
                correlation_id=denial_correlation_id,
                now=decision_now,
                outcome=ResearchActionOutcome.DENIED,
                safe_error_code="ACTION_ACTOR_INACTIVE",
                task=task,
            )
        if contract_head.current_revision != action.contract_revision:
            return await self._deny_action(
                session,
                tenant_key=tenant_key,
                actor_user_id=actor_user_id,
                action=action,
                correlation_id=denial_correlation_id,
                now=decision_now,
                outcome=ResearchActionOutcome.STALE,
                safe_error_code="ACTION_REVISION_STALE",
                task=task,
            )
        if (
            task.state != TaskState.AWAITING_APPROVAL.value
            or task.row_version != action.task_row_version
        ):
            return await self._deny_action(
                session,
                tenant_key=tenant_key,
                actor_user_id=actor_user_id,
                action=action,
                correlation_id=denial_correlation_id,
                now=decision_now,
                outcome=ResearchActionOutcome.CONFLICT,
                safe_error_code="ACTION_STATE_CONFLICT",
                task=task,
            )

        contract = await self._load_contract(
            session,
            tenant_key=tenant_key,
            task_id=action.task_id,
            contract_id=action.contract_id,
            contract_revision=action.contract_revision,
        )
        if (
            contract.contract_hash != action.contract_hash
            or actor_user_id not in contract.approver_user_ids
        ):
            return await self._deny_action(
                session,
                tenant_key=tenant_key,
                actor_user_id=actor_user_id,
                action=action,
                correlation_id=denial_correlation_id,
                now=decision_now,
                outcome=ResearchActionOutcome.DENIED,
                safe_error_code="ACTION_CONTRACT_SCOPE_MISMATCH",
                task=task,
            )
        if contract.approval_expires_at <= decision_now:
            return await self._deny_action(
                session,
                tenant_key=tenant_key,
                actor_user_id=actor_user_id,
                action=action,
                correlation_id=denial_correlation_id,
                now=decision_now,
                outcome=ResearchActionOutcome.EXPIRED,
                safe_error_code="ACTION_CONTRACT_EXPIRED",
                task=task,
            )

        if action.action is ResearchAction.APPROVE:
            try:
                self._planner_policy.validate_contract(contract)
            except PlannerLimitExceeded:
                return await self._deny_action(
                    session,
                    tenant_key=tenant_key,
                    actor_user_id=actor_user_id,
                    action=action,
                    correlation_id=denial_correlation_id,
                    now=decision_now,
                    outcome=ResearchActionOutcome.DENIED,
                    safe_error_code="ACTION_BUDGET_POLICY_DENIED",
                    task=task,
                )
        replacement = action.replacement_contract
        if action.action is ResearchAction.MODIFY:
            if replacement is None or not self._valid_replacement(
                contract,
                replacement,
            ):
                return await self._deny_action(
                    session,
                    tenant_key=tenant_key,
                    actor_user_id=actor_user_id,
                    action=action,
                    correlation_id=denial_correlation_id,
                    now=decision_now,
                    outcome=ResearchActionOutcome.DENIED,
                    safe_error_code="ACTION_MODIFICATION_INVALID",
                    task=task,
                )
            try:
                self._planner_policy.validate_contract(replacement)
            except PlannerLimitExceeded:
                return await self._deny_action(
                    session,
                    tenant_key=tenant_key,
                    actor_user_id=actor_user_id,
                    action=action,
                    correlation_id=denial_correlation_id,
                    now=decision_now,
                    outcome=ResearchActionOutcome.DENIED,
                    safe_error_code="ACTION_BUDGET_POLICY_DENIED",
                    task=task,
                )

        task_correlation_id = task.correlation_id
        if action.action is ResearchAction.APPROVE:
            return await self._approve(
                session,
                tenant_key=tenant_key,
                actor_user_id=actor_user_id,
                task=task,
                contract=contract,
                token=token,
                token_digest=token_digest,
                correlation_id=task_correlation_id,
                now=decision_now,
            )
        if action.action is ResearchAction.MODIFY:
            assert replacement is not None
            return await self._modify(
                session,
                tenant_key=tenant_key,
                actor_user_id=actor_user_id,
                task=task,
                contract=contract,
                replacement=replacement,
                token=token,
                correlation_id=task_correlation_id,
                now=decision_now,
            )
        return await self._cancel(
            session,
            tenant_key=tenant_key,
            actor_user_id=actor_user_id,
            task=task,
            contract=contract,
            token=token,
            correlation_id=task_correlation_id,
            now=decision_now,
        )

    async def record_malformed_in_session(
        self,
        session: AsyncSession,
        *,
        tenant_key: str,
        actor_user_id: UUID,
        action_name: str,
        ingress_event_key: str,
        correlation_id: UUID,
        now: datetime,
    ) -> None:
        """Record a rejected callback without persisting its untrusted payload."""
        now = self._utc(now, name="now")
        coordinate_hash = self._hash_coordinates(
            {
                "action_name": action_name,
                "ingress_event_key": ingress_event_key,
            }
        )
        await self._append_denial_audit(
            session,
            tenant_key=tenant_key,
            actor_user_id=actor_user_id,
            coordinate_hash=coordinate_hash,
            correlation_id=correlation_id,
            now=now,
            safe_error_code="ACTION_PAYLOAD_INVALID",
        )

    async def _approve(
        self,
        session: AsyncSession,
        *,
        tenant_key: str,
        actor_user_id: UUID,
        task: ResearchTask,
        contract: ResearchContract,
        token: Mapping[str, object],
        token_digest: str,
        correlation_id: UUID,
        now: datetime,
    ) -> ResearchActionResult:
        await session.execute(
            insert(research_contract_approvals).values(
                tenant_key=tenant_key,
                approval_id=uuid4(),
                task_id=contract.task_id,
                contract_id=contract.contract_id,
                revision=contract.revision,
                approver_user_id=actor_user_id,
                action_token_hash=token_digest,
                approved_at=now,
            )
        )
        await session.execute(
            insert(research_budgets).values(
                tenant_key=tenant_key,
                task_id=contract.task_id,
                contract_id=contract.contract_id,
                contract_revision=contract.revision,
                max_cost_usd=contract.max_cost_usd,
                source_limit=contract.source_budget,
            )
        )
        changed = await self._task_repository.transition_in_session(
            session,
            tenant_key=tenant_key,
            task_id=contract.task_id,
            expected_row_version=task.row_version,
            target_state=TaskState.QUEUED,
            now=now,
            retry_delay=timedelta(0),
            deadline_at=max(now, task.created_at)
            + timedelta(minutes=contract.max_wall_minutes),
        )
        await self._put_dispatch(
            session,
            tenant_key=tenant_key,
            task_id=contract.task_id,
            next_stage=TaskStage.DISPATCH_SUBQUESTIONS,
            stage_revision=contract.revision,
            now=now,
        )
        await self._put_receipt(
            session,
            tenant_key=tenant_key,
            token=token,
            result_state=TaskState.QUEUED,
            result_revision=contract.revision,
            correlation_id=correlation_id,
            now=now,
        )
        await self._append_action_audit(
            session,
            tenant_key=tenant_key,
            actor_user_id=actor_user_id,
            task=task,
            contract=contract,
            action="research.plan.approved",
            correlation_id=correlation_id,
            now=now,
        )
        return ResearchActionResult(
            outcome=ResearchActionOutcome.APPROVED,
            correlation_id=correlation_id,
            task_state=changed.state,
            contract_revision=contract.revision,
            safe_reply="研究计划已批准并进入队列。",
        )

    async def _modify(
        self,
        session: AsyncSession,
        *,
        tenant_key: str,
        actor_user_id: UUID,
        task: ResearchTask,
        contract: ResearchContract,
        replacement: ResearchContract,
        token: Mapping[str, object],
        correlation_id: UUID,
        now: datetime,
    ) -> ResearchActionResult:
        await session.execute(
            insert(research_contract_revisions).values(
                tenant_key=tenant_key,
                contract_revision_id=uuid4(),
                task_id=replacement.task_id,
                contract_id=replacement.contract_id,
                revision=replacement.revision,
                contract_hash=replacement.contract_hash,
                contract_payload=replacement.model_dump(mode="json"),
                created_at=now,
            )
        )
        changed_head = (
            await session.execute(
                update(research_contracts)
                .where(
                    research_contracts.c.tenant_key == tenant_key,
                    research_contracts.c.task_id == contract.task_id,
                    research_contracts.c.contract_id == contract.contract_id,
                    research_contracts.c.current_revision == contract.revision,
                )
                .values(current_revision=replacement.revision, updated_at=now)
                .returning(research_contracts.c.current_revision)
            )
        ).scalar_one_or_none()
        if changed_head != replacement.revision:
            raise RuntimeError("research contract revision compare-and-swap failed")
        changed = await self._task_repository.touch_awaiting_approval_in_session(
            session,
            tenant_key=tenant_key,
            task_id=contract.task_id,
            expected_row_version=task.row_version,
            now=now,
        )
        await self._put_dispatch(
            session,
            tenant_key=tenant_key,
            task_id=contract.task_id,
            next_stage=TaskStage.AWAIT_APPROVAL,
            stage_revision=replacement.revision,
            now=now,
        )
        await self._put_receipt(
            session,
            tenant_key=tenant_key,
            token=token,
            result_state=TaskState.AWAITING_APPROVAL,
            result_revision=replacement.revision,
            correlation_id=correlation_id,
            now=now,
        )
        await self._append_action_audit(
            session,
            tenant_key=tenant_key,
            actor_user_id=actor_user_id,
            task=task,
            contract=replacement,
            action="research.plan.modified",
            correlation_id=correlation_id,
            now=now,
        )
        return ResearchActionResult(
            outcome=ResearchActionOutcome.MODIFIED,
            correlation_id=correlation_id,
            task_state=changed.state,
            contract_revision=replacement.revision,
            safe_reply="研究计划已保存为新版本, 等待再次确认。",
        )

    async def _cancel(
        self,
        session: AsyncSession,
        *,
        tenant_key: str,
        actor_user_id: UUID,
        task: ResearchTask,
        contract: ResearchContract,
        token: Mapping[str, object],
        correlation_id: UUID,
        now: datetime,
    ) -> ResearchActionResult:
        changed = await self._task_repository.transition_in_session(
            session,
            tenant_key=tenant_key,
            task_id=contract.task_id,
            expected_row_version=task.row_version,
            target_state=TaskState.CANCELLED,
            now=now,
            retry_delay=timedelta(0),
        )
        await self._put_receipt(
            session,
            tenant_key=tenant_key,
            token=token,
            result_state=TaskState.CANCELLED,
            result_revision=contract.revision,
            correlation_id=correlation_id,
            now=now,
        )
        await self._append_action_audit(
            session,
            tenant_key=tenant_key,
            actor_user_id=actor_user_id,
            task=task,
            contract=contract,
            action="research.plan.cancelled",
            correlation_id=correlation_id,
            now=now,
        )
        return ResearchActionResult(
            outcome=ResearchActionOutcome.CANCELLED,
            correlation_id=correlation_id,
            task_state=changed.state,
            contract_revision=contract.revision,
            safe_reply="研究计划已取消。",
        )

    @staticmethod
    def _valid_replacement(
        current: ResearchContract,
        replacement: ResearchContract,
    ) -> bool:
        current_scope = current.model_dump(
            mode="python",
            exclude={"contract_hash", "revision"},
        )
        replacement_scope = replacement.model_dump(
            mode="python",
            exclude={"contract_hash", "revision"},
        )
        return (
            replacement.task_id == current.task_id
            and replacement.contract_id == current.contract_id
            and replacement.revision == current.revision + 1
            and replacement.approver_user_ids == current.approver_user_ids
            and replacement.approval_expires_at == current.approval_expires_at
            and replacement.access_limitations == current.access_limitations
            and replacement_scope != current_scope
        )

    @staticmethod
    async def _load_contract(
        session: AsyncSession,
        *,
        tenant_key: str,
        task_id: UUID,
        contract_id: UUID,
        contract_revision: int,
    ) -> ResearchContract:
        row = (
            await session.execute(
                select(
                    research_contract_revisions.c.contract_hash,
                    research_contract_revisions.c.contract_payload,
                ).where(
                    research_contract_revisions.c.tenant_key == tenant_key,
                    research_contract_revisions.c.task_id == task_id,
                    research_contract_revisions.c.contract_id == contract_id,
                    research_contract_revisions.c.revision == contract_revision,
                )
            )
        ).one_or_none()
        if row is None:
            raise ValueError("research contract revision does not exist")
        contract = ResearchContract.model_validate(row.contract_payload)
        if contract.contract_hash != row.contract_hash:
            raise ValueError("persisted research contract hash does not match payload")
        return contract

    @staticmethod
    async def _active_user(
        session: AsyncSession,
        tenant_key: str,
        actor_user_id: UUID,
        *,
        lock: bool,
    ) -> bool:
        statement = select(Principal.active, Principal.kind).where(
            Principal.tenant_key == tenant_key,
            Principal.principal_id == actor_user_id,
        )
        if lock:
            statement = statement.with_for_update()
        row = (await session.execute(statement)).one_or_none()
        return row is not None and row.active and row.kind == "user"

    @staticmethod
    async def _receipt(
        session: AsyncSession,
        tenant_key: str,
        token_id: UUID,
    ) -> Mapping[str, object] | None:
        row = (
            await session.execute(
                select(research_plan_action_receipts).where(
                    research_plan_action_receipts.c.tenant_key == tenant_key,
                    research_plan_action_receipts.c.action_token_id == token_id,
                )
            )
        ).mappings().one_or_none()
        if row is None:
            return None
        return {str(key): value for key, value in row.items()}

    @staticmethod
    async def _trusted_task_for_token(
        session: AsyncSession,
        *,
        tenant_key: str,
        token: Mapping[str, object],
    ) -> ResearchTask | None:
        task_id = token.get("task_id")
        if not isinstance(task_id, UUID):
            return None
        return (
            await session.execute(
                select(ResearchTask).where(
                    ResearchTask.tenant_key == tenant_key,
                    ResearchTask.task_id == task_id,
                )
            )
        ).scalar_one_or_none()

    @staticmethod
    async def _put_receipt(
        session: AsyncSession,
        *,
        tenant_key: str,
        token: Mapping[str, object],
        result_state: TaskState,
        result_revision: int,
        correlation_id: UUID,
        now: datetime,
    ) -> None:
        await session.execute(
            insert(research_plan_action_receipts).values(
                tenant_key=tenant_key,
                action_receipt_id=uuid4(),
                action_token_id=token["action_token_id"],
                task_id=token["task_id"],
                contract_id=token["contract_id"],
                contract_revision=token["contract_revision"],
                contract_hash=token["contract_hash"],
                task_row_version=token["task_row_version"],
                action=token["action"],
                actor_principal_id=token["actor_principal_id"],
                result_state=result_state.value,
                result_revision=result_revision,
                correlation_id=correlation_id,
                processed_at=now,
            )
        )

    async def _put_dispatch(
        self,
        session: AsyncSession,
        *,
        tenant_key: str,
        task_id: UUID,
        next_stage: TaskStage,
        stage_revision: int,
        now: datetime,
    ) -> None:
        await self._task_repository.enqueue_stage_in_session(
            session,
            tenant_key=tenant_key,
            task_id=task_id,
            stage_name=next_stage,
            stage_revision=stage_revision,
            now=now,
        )

    async def _append_action_audit(
        self,
        session: AsyncSession,
        *,
        tenant_key: str,
        actor_user_id: UUID,
        task: ResearchTask,
        contract: ResearchContract,
        action: str,
        correlation_id: UUID,
        now: datetime,
    ) -> None:
        await self._audit_service.append_in_session(
            session,
            AuditEventDraft(
                tenant_key=tenant_key,
                correlation_id=correlation_id,
                actor_principal_id=actor_user_id,
                action=action,
                object_type="research_contract",
                object_id=str(contract.contract_id),
                task_id=task.task_id,
                session_id=task.session_id,
                model_run_id=None,
                prompt_template_version=None,
                input_source_ids=(),
                parameters_summary_hash=contract.contract_hash,
                result_hash=contract.contract_hash,
                occurred_at=now,
                outcome=AuditOutcome.SUCCESS,
                safe_error_code=None,
            ),
        )

    async def _deny_action(
        self,
        session: AsyncSession,
        *,
        tenant_key: str,
        actor_user_id: UUID,
        action: ResearchCardAction,
        correlation_id: UUID,
        now: datetime,
        outcome: ResearchActionOutcome,
        safe_error_code: str,
        task: ResearchTask | None = None,
    ) -> ResearchActionResult:
        coordinate_hash = self._hash_coordinates(
            {
                "action": action.action.value,
                "task_id": str(action.task_id),
                "contract_id": str(action.contract_id),
                "contract_revision": action.contract_revision,
                "contract_hash": action.contract_hash,
                "task_row_version": action.task_row_version,
                "replacement_contract_hash": (
                    action.replacement_contract.contract_hash
                    if action.replacement_contract is not None
                    else None
                ),
            }
        )
        resolved_correlation_id = (
            task.correlation_id if task is not None else correlation_id
        )
        await self._append_denial_audit(
            session,
            tenant_key=tenant_key,
            actor_user_id=actor_user_id,
            coordinate_hash=coordinate_hash,
            correlation_id=resolved_correlation_id,
            now=now,
            safe_error_code=safe_error_code,
            task=task,
        )
        return self._result(outcome, correlation_id=resolved_correlation_id)

    async def _append_denial_audit(
        self,
        session: AsyncSession,
        *,
        tenant_key: str,
        actor_user_id: UUID,
        coordinate_hash: str,
        correlation_id: UUID,
        now: datetime,
        safe_error_code: str,
        task: ResearchTask | None = None,
    ) -> None:
        actor_exists = await session.scalar(
            select(Principal.principal_id).where(
                Principal.tenant_key == tenant_key,
                Principal.principal_id == actor_user_id,
            )
        )
        await self._audit_service.append_in_session(
            session,
            AuditEventDraft(
                tenant_key=tenant_key,
                correlation_id=correlation_id,
                actor_principal_id=(actor_user_id if actor_exists is not None else None),
                action="research.plan.action_denied",
                object_type="research_plan_action",
                object_id=f"denied:{coordinate_hash}",
                task_id=(task.task_id if task is not None else None),
                session_id=(task.session_id if task is not None else None),
                model_run_id=None,
                prompt_template_version=None,
                input_source_ids=(),
                parameters_summary_hash=coordinate_hash,
                result_hash=None,
                occurred_at=now,
                outcome=AuditOutcome.DENY,
                safe_error_code=safe_error_code,
            ),
        )

    @staticmethod
    def _hash_coordinates(payload: Mapping[str, object]) -> str:
        canonical = json.dumps(
            payload,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")
        return hashlib.sha256(canonical).hexdigest()

    @staticmethod
    def _duplicate_result(receipt: Mapping[str, object]) -> ResearchActionResult:
        correlation_id = receipt.get("correlation_id")
        if not isinstance(correlation_id, UUID):
            raise ValueError("persisted research action receipt correlation is invalid")
        return ResearchActionResult(
            outcome=ResearchActionOutcome.DUPLICATE,
            correlation_id=correlation_id,
            task_state=TaskState(str(receipt["result_state"])),
            contract_revision=int(str(receipt["result_revision"])),
            safe_reply="该操作已经处理, 无需重复提交。",
        )

    @staticmethod
    def _result(
        outcome: ResearchActionOutcome,
        *,
        correlation_id: UUID,
    ) -> ResearchActionResult:
        replies = {
            ResearchActionOutcome.DENIED: "无法验证该操作, 请获取最新计划卡。",
            ResearchActionOutcome.EXPIRED: "该操作已过期, 请获取最新计划卡。",
            ResearchActionOutcome.STALE: "计划已更新, 请使用最新版本。",
            ResearchActionOutcome.CONFLICT: "计划状态已变化, 请刷新后重试。",
        }
        return ResearchActionResult(
            outcome=outcome,
            correlation_id=correlation_id,
            task_state=None,
            contract_revision=None,
            safe_reply=replies[outcome],
        )

    def _parse_token(self, raw_token: str) -> str | None:
        parts = raw_token.split(".")
        if len(parts) != 3 or parts[0] != "rpa1" or parts[1] not in self._peppers:
            return None
        try:
            random_bytes = base64.b64decode(
                parts[2] + "=" * (-len(parts[2]) % 4),
                altchars=b"-_",
                validate=True,
            )
        except ValueError:
            return None
        if len(random_bytes) != 32:
            return None
        return parts[1]

    def _digest(self, raw_token: str, key_id: str) -> str:
        pepper = self._peppers[key_id]
        return hmac.new(
            pepper,
            _TOKEN_DOMAIN + raw_token.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()

    def _clock_now(self) -> datetime:
        return self._utc(self._clock(), name="clock")

    @staticmethod
    def _utc(value: datetime, *, name: str) -> datetime:
        if value.tzinfo is None or value.utcoffset() != timedelta(0):
            raise ValueError(f"{name} must be timezone-aware UTC")
        return value.astimezone(UTC)
