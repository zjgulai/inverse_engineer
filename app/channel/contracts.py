from typing import Annotated, Literal

from pydantic import Field, JsonValue

from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr


class InboundEventBase(ContractModel):
    tenant_key: NonEmptyStr
    ingress_event_key: NonEmptyStr
    actor_open_id: NonEmptyStr
    event_at: AwareUTCDateTime
    message_id: NonEmptyStr | None = None


class InboundMessage(InboundEventBase):
    event_kind: Literal["message"]
    message_id: NonEmptyStr
    chat_id: NonEmptyStr
    thread_key: NonEmptyStr
    content_text: str


class InboundCardAction(InboundEventBase):
    event_kind: Literal["card_action"]
    chat_id: NonEmptyStr
    action_name: NonEmptyStr
    action_value: dict[NonEmptyStr, JsonValue]
    form_value: dict[NonEmptyStr, JsonValue] | None = None


class InboundDocumentComment(InboundEventBase):
    event_kind: Literal["document_comment"]
    document_id: NonEmptyStr
    comment_id: NonEmptyStr
    parent_comment_id: NonEmptyStr | None
    content_text: str


InboundEvent = Annotated[
    InboundMessage | InboundCardAction | InboundDocumentComment,
    Field(discriminator="event_kind"),
]
