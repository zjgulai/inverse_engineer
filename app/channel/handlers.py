from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from datetime import UTC, datetime
from enum import StrEnum
from typing import Protocol
from uuid import UUID, uuid4

from pydantic import Field, ValidationError
from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.channel.contracts import InboundCardAction, InboundEvent
from app.core.errors import AccessDenied
from app.core.types import ContractModel, NonEmptyStr
from app.db.models.runtime import InboundEvent as InboundEventRow
from app.db.models.runtime import OutboxEvent
from app.identity.service import IdentityService
from app.research.approval import ResearchActionOutcome, ResearchActionResult
from app.research.cards import ResearchAction, ResearchCardAction
from app.research.contracts import ResearchContract


class ResearchActionService(Protocol):
    async def handle_in_session(
        self,
        session: AsyncSession,
        *,
        tenant_key: str,
        actor_user_id: UUID,
        action: ResearchCardAction,
        now: datetime,
        correlation_id: UUID | None = None,
    ) -> ResearchActionResult: ...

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
    ) -> None: ...


class IngressOutcome(StrEnum):
    ACCEPTED = "accepted"
    DUPLICATE = "duplicate"
    UNAUTHORIZED = "unauthorized"
    REJECTED = "rejected"


class IngressResult(ContractModel):
    outcome: IngressOutcome
    inbound_event_id: UUID | None
    correlation_id: UUID | None
    safe_reply: NonEmptyStr | None = Field(default=None)


def _canonical_payload(event: InboundEvent) -> tuple[dict[str, object], str]:
    payload: dict[str, object] = event.model_dump(mode="json")
    canonical = json.dumps(
        payload,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode()
    return payload, hashlib.sha256(canonical).hexdigest()


def _is_research_action(event: InboundEvent) -> bool:
    return isinstance(event, InboundCardAction) and (
        event.action_value.get("kind") == "research_plan"
        or "action_token" in event.action_value
    )


def _stored_ingress_key(event: InboundEvent) -> str:
    if not _is_research_action(event):
        return event.ingress_event_key
    digest = hashlib.sha256(event.ingress_event_key.encode("utf-8")).hexdigest()
    return f"research-card:{digest}"


_MUTABLE_CONTRACT_FIELDS = frozenset(
    {
        "objective",
        "decision_context",
        "markets",
        "time_range",
        "subquestions",
        "included_sources",
        "excluded_sources",
        "estimated_minutes_low",
        "estimated_minutes_high",
        "max_cost_usd",
        "max_wall_minutes",
        "source_budget",
        "max_expansion_rounds",
        "stop_conditions",
    }
)


def _research_action_from_event(event: InboundCardAction) -> ResearchCardAction:
    action = ResearchCardAction.model_validate(event.action_value)
    if action.action is not ResearchAction.MODIFY:
        return action
    replacement = action.replacement_contract
    if replacement is None:
        raise ValueError("modify action is missing its replacement candidate")
    form_value = event.form_value or {}
    unexpected_form_fields = set(form_value) - {"contract_patch"}
    if unexpected_form_fields:
        raise ValueError("modify form contains unsupported fields")
    raw_patch = form_value.get("contract_patch", "{}")
    if isinstance(raw_patch, str):
        parsed_patch = json.loads(raw_patch or "{}")
    elif isinstance(raw_patch, dict):
        parsed_patch = raw_patch
    else:
        raise ValueError("contract_patch must be a JSON object")
    if not isinstance(parsed_patch, dict):
        raise ValueError("contract_patch must be a JSON object")
    if set(parsed_patch) - _MUTABLE_CONTRACT_FIELDS:
        raise ValueError("contract_patch contains immutable or unknown fields")
    replacement_values = replacement.model_dump(
        mode="python",
        exclude={"contract_hash"},
    )
    replacement_values.update(parsed_patch)
    revised = ResearchContract.create(**replacement_values)
    return action.model_copy(update={"replacement_contract": revised})


class FeishuIngressHandler:
    """Durably accept a normalized Feishu event without doing business work."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        identity_service: IdentityService,
        handler_version: str,
        research_action_service: ResearchActionService | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if not handler_version.strip():
            raise ValueError("handler_version is required")
        self._session_factory = session_factory
        self._identity_service = identity_service
        self._handler_version = handler_version
        self._research_action_service = research_action_service
        self._clock = clock or (lambda: datetime.now(UTC))

    async def handle(self, event: InboundEvent) -> IngressResult:
        try:
            actor = await self._identity_service.resolve_feishu_user(
                event.tenant_key,
                event.actor_open_id,
            )
        except AccessDenied:
            return IngressResult(
                outcome=IngressOutcome.UNAUTHORIZED,
                inbound_event_id=None,
                correlation_id=None,
                safe_reply=AccessDenied.public_message,
            )

        payload, payload_hash = _canonical_payload(event)
        ingress_event_key = _stored_ingress_key(event)
        correlation_id = uuid4()
        async with self._session_factory() as session, session.begin():
            inbound_event_id = (
                await session.execute(
                    pg_insert(InboundEventRow)
                    .values(
                        tenant_key=event.tenant_key,
                        inbound_event_id=uuid4(),
                        correlation_id=correlation_id,
                        ingress_event_key=ingress_event_key,
                        handler_version=self._handler_version,
                        event_kind=event.event_kind,
                        message_id=event.message_id,
                        actor_principal_id=actor.principal_id,
                        chat_id=getattr(event, "chat_id", None),
                        payload_hash=payload_hash,
                        status="accepted",
                    )
                    .on_conflict_do_nothing(
                        index_elements=[
                            InboundEventRow.tenant_key,
                            InboundEventRow.ingress_event_key,
                            InboundEventRow.handler_version,
                        ]
                    )
                    .returning(InboundEventRow.inbound_event_id)
                )
            ).scalar_one_or_none()
            if inbound_event_id is None:
                existing = (
                    await session.execute(
                        select(
                            InboundEventRow.inbound_event_id,
                            InboundEventRow.payload_hash,
                            InboundEventRow.correlation_id,
                        ).where(
                            InboundEventRow.tenant_key == event.tenant_key,
                            InboundEventRow.ingress_event_key == ingress_event_key,
                            InboundEventRow.handler_version == self._handler_version,
                        )
                    )
                ).one()
                if existing.payload_hash != payload_hash:
                    return IngressResult(
                        outcome=IngressOutcome.REJECTED,
                        inbound_event_id=existing.inbound_event_id,
                        correlation_id=existing.correlation_id,
                        safe_reply="Event identity conflict.",
                    )
                return IngressResult(
                    outcome=IngressOutcome.DUPLICATE,
                    inbound_event_id=existing.inbound_event_id,
                    correlation_id=existing.correlation_id,
                    safe_reply=None,
                )

            if _is_research_action(event):
                assert isinstance(event, InboundCardAction)
                callback_now = self._clock_now()
                if self._research_action_service is None:
                    await session.execute(
                        update(InboundEventRow)
                        .where(
                            InboundEventRow.tenant_key == event.tenant_key,
                            InboundEventRow.inbound_event_id == inbound_event_id,
                        )
                        .values(status="rejected")
                    )
                    return IngressResult(
                        outcome=IngressOutcome.REJECTED,
                        inbound_event_id=inbound_event_id,
                        correlation_id=correlation_id,
                        safe_reply="Research plan actions are not configured.",
                    )
                try:
                    research_action = _research_action_from_event(event)
                except (TypeError, ValueError, ValidationError):
                    await self._research_action_service.record_malformed_in_session(
                        session,
                        tenant_key=event.tenant_key,
                        actor_user_id=actor.principal_id,
                        action_name=event.action_name,
                        ingress_event_key=ingress_event_key,
                        correlation_id=correlation_id,
                        now=callback_now,
                    )
                    await session.execute(
                        update(InboundEventRow)
                        .where(
                            InboundEventRow.tenant_key == event.tenant_key,
                            InboundEventRow.inbound_event_id == inbound_event_id,
                        )
                        .values(status="rejected")
                    )
                    return IngressResult(
                        outcome=IngressOutcome.REJECTED,
                        inbound_event_id=inbound_event_id,
                        correlation_id=correlation_id,
                        safe_reply="Invalid research plan action.",
                    )
                action_result = await self._research_action_service.handle_in_session(
                    session,
                    tenant_key=event.tenant_key,
                    actor_user_id=actor.principal_id,
                    action=research_action,
                    now=callback_now,
                    correlation_id=correlation_id,
                )
                successful = action_result.outcome in {
                    ResearchActionOutcome.APPROVED,
                    ResearchActionOutcome.MODIFIED,
                    ResearchActionOutcome.CANCELLED,
                    ResearchActionOutcome.DUPLICATE,
                }
                inbound_values: dict[str, object] = {
                    "correlation_id": action_result.correlation_id
                }
                if not successful:
                    inbound_values["status"] = "rejected"
                await session.execute(
                    update(InboundEventRow)
                    .where(
                        InboundEventRow.tenant_key == event.tenant_key,
                        InboundEventRow.inbound_event_id == inbound_event_id,
                    )
                    .values(**inbound_values)
                )
                return IngressResult(
                    outcome=(
                        IngressOutcome.ACCEPTED
                        if successful
                        else IngressOutcome.REJECTED
                    ),
                    inbound_event_id=inbound_event_id,
                    correlation_id=action_result.correlation_id,
                    safe_reply=action_result.safe_reply,
                )

            await session.execute(
                pg_insert(OutboxEvent)
                .values(
                    tenant_key=event.tenant_key,
                    outbox_event_id=uuid4(),
                    correlation_id=correlation_id,
                    aggregate_type="inbound_event",
                    aggregate_id=str(inbound_event_id),
                    event_type="inbound.route_requested",
                    idempotency_key=(
                        f"inbound.route:{self._handler_version}:{ingress_event_key}"
                    ),
                    payload={
                        "inbound_event_id": str(inbound_event_id),
                        "correlation_id": str(correlation_id),
                        "handler_version": self._handler_version,
                        "event": payload,
                    },
                )
                .on_conflict_do_nothing(
                    index_elements=[OutboxEvent.tenant_key, OutboxEvent.idempotency_key]
                )
            )
            return IngressResult(
                outcome=IngressOutcome.ACCEPTED,
                inbound_event_id=inbound_event_id,
                correlation_id=correlation_id,
                safe_reply=None,
            )

    def _clock_now(self) -> datetime:
        value = self._clock()
        if value.tzinfo is None:
            raise ValueError("clock must be timezone-aware")
        return value.astimezone(UTC)
