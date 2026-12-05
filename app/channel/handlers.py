from __future__ import annotations

import base64
import hashlib
import hmac
import json
import re
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Protocol
from uuid import UUID, uuid4

from pydantic import Field, SecretStr, ValidationError
from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.channel.cards.completion import ActionName, SignedCardAction
from app.channel.contracts import InboundCardAction, InboundEvent
from app.core.errors import AccessDenied
from app.core.types import ContractModel, NonEmptyStr
from app.db.models.runtime import InboundEvent as InboundEventRow
from app.db.models.runtime import OutboxEvent
from app.identity.service import IdentityService
from app.research.approval import ResearchActionOutcome, ResearchActionResult
from app.research.cards import ResearchAction, ResearchCardAction
from app.research.contracts import ResearchContract
from app.sessions.contracts import SessionKey
from app.sessions.followups import FollowUpRequest, FollowUpResult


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


class ReportFollowUpIngressService(Protocol):
    async def handle_in_session(
        self,
        session: AsyncSession,
        request: FollowUpRequest,
    ) -> FollowUpResult: ...


class IngressOutcome(StrEnum):
    ACCEPTED = "accepted"
    DUPLICATE = "duplicate"
    UNAUTHORIZED = "unauthorized"
    REJECTED = "rejected"


_KEY_ID = re.compile(r"^[A-Za-z0-9_-]+$")
_CARD_ACTION_TAG_DOMAIN = b"gtm.card-action.v1\n"
_MAX_CARD_ACTION_TTL_SECONDS = 14 * 24 * 3600


class CardActionIssuer(Protocol):
    def issue(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        action: ActionName,
        report_id: UUID | None = None,
        report_version: int | None = None,
    ) -> SignedCardAction: ...


class PepperedCardActionIssuer:
    """Issue bounded card action tokens with the peppered HMAC token scheme.

    The keyring, key-ID and pepper-length rules mirror the report access token
    scheme. Tokens are opaque to cards; no verifier ships until an approved
    report action service exists (decision gate RP-D1).
    """

    def __init__(
        self,
        *,
        active_key_id: str,
        peppers: Mapping[str, SecretStr | str],
        ttl_seconds: int = 3600,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if active_key_id not in peppers:
            raise ValueError("active card action key must exist in the pepper keyring")
        if any(not _KEY_ID.fullmatch(key_id) for key_id in peppers):
            raise ValueError("card action key IDs must be URL-safe")
        if not 1 <= ttl_seconds <= _MAX_CARD_ACTION_TTL_SECONDS:
            raise ValueError("card action token TTL must be between 1 and 14 days")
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
            raise ValueError("card action peppers must contain at least 32 bytes")
        self._ttl_seconds = ttl_seconds
        self._clock = clock or (lambda: datetime.now(UTC))

    def issue(
        self,
        *,
        tenant_key: str,
        task_id: UUID,
        action: ActionName,
        report_id: UUID | None = None,
        report_version: int | None = None,
    ) -> SignedCardAction:
        if not tenant_key.strip():
            raise ValueError("tenant_key is required")
        if action == "cancel":
            if report_id is not None or report_version is not None:
                raise ValueError("cancel actions must not bind a report")
        elif report_id is None or report_version is None or report_version < 1:
            raise ValueError("report actions must bind a report version")

        now = self._clock_now()
        expires_at = now + timedelta(seconds=self._ttl_seconds)
        binding = {
            "tenant_key": tenant_key,
            "task_id": str(task_id),
            "action": action,
            "report_id": str(report_id) if report_id is not None else None,
            "report_version": report_version,
            "issued_at": now.isoformat(),
            "expires_at": expires_at.isoformat(),
        }
        canonical = json.dumps(
            binding,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        pepper = self._peppers[self._active_key_id]
        tag = hmac.new(pepper, _CARD_ACTION_TAG_DOMAIN + canonical, hashlib.sha256).digest()
        payload_segment = base64.urlsafe_b64encode(canonical).rstrip(b"=").decode("ascii")
        tag_segment = base64.urlsafe_b64encode(tag).rstrip(b"=").decode("ascii")
        raw_token = f"rca1.{self._active_key_id}.{payload_segment}.{tag_segment}"
        return SignedCardAction(action=action, action_token=SecretStr(raw_token))

    def _clock_now(self) -> datetime:
        value = self._clock()
        if value.tzinfo is None or value.utcoffset() != timedelta(0):
            raise ValueError("card action clock must return timezone-aware UTC")
        return value.astimezone(UTC)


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


def _is_report_followup_action(event: InboundEvent) -> bool:
    return (
        isinstance(event, InboundCardAction)
        and event.action_value.get("kind") == "report_followup"
    )


def _followup_request_from_event(
    event: InboundCardAction,
    actor_principal_id: UUID,
) -> FollowUpRequest:
    """Parse caller-supplied follow-up hints.

    Every identifier in the payload is a hint; the follow-up service resolves
    the authoritative session and report coordinates in PostgreSQL.
    """

    value = event.action_value
    thread_key = value.get("thread_key")
    if not isinstance(thread_key, str) or not thread_key.strip():
        raise ValueError("report follow-up requires the current thread_key")
    question = value.get("question")
    if not isinstance(question, str) or not question.strip():
        raise ValueError("report follow-up requires a question")
    original_raw = value.get("original_session_id")
    explicit_raw = value.get("explicit_report_id")
    version_raw = value.get("explicit_report_version")
    profile_raw = value.get("agent_profile")
    return FollowUpRequest(
        session_key=SessionKey(
            tenant_key=event.tenant_key,
            chat_id=event.chat_id,
            thread_key=thread_key,
            user_id=actor_principal_id,
            agent_profile=(
                profile_raw
                if isinstance(profile_raw, str) and profile_raw.strip()
                else "gtm"
            ),
        ),
        original_session_id=UUID(str(original_raw)) if original_raw is not None else None,
        question=question,
        explicit_report_id=UUID(str(explicit_raw)) if explicit_raw is not None else None,
        explicit_report_version=(
            int(str(version_raw)) if version_raw is not None else None
        ),
        new_source_count=int(str(value.get("new_source_count", 0))),
        new_time_range=value.get("new_time_range") is True,
        new_metric=value.get("new_metric") is True,
        contradicts_prior=value.get("contradicts_prior") is True,
        uncertain=value.get("uncertain") is True,
        wants_reformat=value.get("wants_reformat") is True,
    )


def _followup_safe_reply(result: FollowUpResult) -> str:
    decision = result.decision
    if decision.mode == "reuse":
        return (
            f"Continuing from report {decision.report_id} "
            f"version {decision.base_version}."
        )
    if decision.mode == "revise":
        return "A new revision task has been created for this follow-up."
    return (
        "This follow-up cannot reuse the referenced report in this thread; "
        "start a new task here to continue."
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
        follow_up_service: ReportFollowUpIngressService | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if not handler_version.strip():
            raise ValueError("handler_version is required")
        self._session_factory = session_factory
        self._identity_service = identity_service
        self._handler_version = handler_version
        self._research_action_service = research_action_service
        self._follow_up_service = follow_up_service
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

            if _is_report_followup_action(event):
                assert isinstance(event, InboundCardAction)
                if self._follow_up_service is None:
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
                        safe_reply="Report follow-up actions are not configured.",
                    )
                try:
                    followup_request = _followup_request_from_event(
                        event, actor.principal_id
                    )
                except (TypeError, ValueError, ValidationError):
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
                        safe_reply="Invalid report follow-up action.",
                    )
                followup_result = await self._follow_up_service.handle_in_session(
                    session, followup_request
                )
                return IngressResult(
                    outcome=IngressOutcome.ACCEPTED,
                    inbound_event_id=inbound_event_id,
                    correlation_id=correlation_id,
                    safe_reply=_followup_safe_reply(followup_result),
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
        if value.tzinfo is None or value.utcoffset() != timedelta(0):
            raise ValueError("clock must be timezone-aware")
        return value.astimezone(UTC)
