import re
from enum import StrEnum
from typing import Self
from uuid import UUID

from pydantic import Field, model_validator

from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr
from app.normalization.contracts import DocxSpan, SourceSpan
from app.retrieval.contracts import AnswerOutcome, AnswerSentence

NUMERIC_TOKEN = re.compile(r"\d|[%$€£¥￥]")


class CitationRef(ContractModel):
    citation_id: UUID
    chunk_id: UUID
    source_id: UUID
    source_revision_id: UUID
    resource_id: UUID | None
    quote: NonEmptyStr
    quote_start: int = Field(ge=0)
    quote_end: int = Field(gt=0)
    span_index: int = Field(ge=0)
    span: SourceSpan
    source_locator: NonEmptyStr
    event_time: AwareUTCDateTime | None
    captured_at: AwareUTCDateTime

    @model_validator(mode="after")
    def validate_quote_offsets(self) -> Self:
        if self.quote_end <= self.quote_start:
            raise ValueError("quote_end must be greater than quote_start")
        if self.quote_end - self.quote_start != len(self.quote):
            raise ValueError("quote length must match quote offsets")
        if isinstance(self.span, DocxSpan) and (
            self.quote_start != self.span.char_start
            or self.quote_end != self.span.char_end
        ):
            raise ValueError("quote offsets must match the selected Docx span")
        return self


class CitationVerdictCode(StrEnum):
    SUPPORTED = "supported"
    UNSUPPORTED = "unsupported"
    STALE = "stale"
    FORBIDDEN = "forbidden"
    INVALID_LOCATOR = "invalid_locator"
    UNSUPPORTED_NUMERIC = "unsupported_numeric"


class CitationVerdict(ContractModel):
    sentence_id: UUID
    citation_id: UUID
    code: CitationVerdictCode
    reason_code: NonEmptyStr
    entailment_verified: bool
    numeric_grounded: bool | None

    @model_validator(mode="after")
    def validate_supported_state(self) -> Self:
        if self.code is CitationVerdictCode.SUPPORTED:
            if not self.entailment_verified:
                raise ValueError("supported verdict requires entailment verification")
            if self.numeric_grounded is False:
                raise ValueError("supported numeric evidence must be grounded")
        elif self.entailment_verified:
            raise ValueError("non-supported verdict cannot be entailment verified")
        return self


class CitationVerification(ContractModel):
    outcome: AnswerOutcome
    publishable: bool
    sentences: tuple[AnswerSentence, ...]
    verdicts: tuple[CitationVerdict, ...]
    rejected_sentence_ids: tuple[UUID, ...]
    verified_at: AwareUTCDateTime
    model_request_id: UUID | None = None
    model_name: NonEmptyStr | None = None
    prompt_template_version: NonEmptyStr | None = None

    @model_validator(mode="after")
    def validate_publishability(self) -> Self:
        sentence_ids = [sentence.sentence_id for sentence in self.sentences]
        if len(sentence_ids) != len(set(sentence_ids)):
            raise ValueError("sentence IDs must be unique")
        if set(sentence_ids) & set(self.rejected_sentence_ids):
            raise ValueError("rejected sentences cannot remain in published sentences")
        if len(self.rejected_sentence_ids) != len(set(self.rejected_sentence_ids)):
            raise ValueError("rejected sentence IDs must be unique")

        verdict_ids = [verdict.citation_id for verdict in self.verdicts]
        if len(verdict_ids) != len(set(verdict_ids)):
            raise ValueError("citation verdict IDs must be unique")
        known_sentence_ids = set(sentence_ids) | set(self.rejected_sentence_ids)
        if any(verdict.sentence_id not in known_sentence_ids for verdict in self.verdicts):
            raise ValueError("citation verdict must belong to a retained or rejected sentence")

        if self.outcome is AnswerOutcome.REFUSAL:
            if self.publishable:
                raise ValueError("refusal outcome cannot be publishable")
            if self.sentences:
                raise ValueError("refusal outcome cannot retain answer sentences")
            return self

        if not self.publishable:
            return self
        if not self.sentences:
            raise ValueError("publishable answer or partial requires sentences")

        referenced = {
            citation_id
            for sentence in self.sentences
            for citation_id in sentence.citation_ids
        }
        verdict_by_id = {verdict.citation_id: verdict for verdict in self.verdicts}
        if not referenced or referenced - verdict_by_id.keys():
            raise ValueError("every published citation requires a verdict")
        referenced_pairs = {
            (sentence.sentence_id, citation_id)
            for sentence in self.sentences
            for citation_id in sentence.citation_ids
        }
        verdict_by_pair = {
            (verdict.sentence_id, verdict.citation_id): verdict
            for verdict in self.verdicts
        }
        if referenced_pairs - verdict_by_pair.keys():
            raise ValueError("every published sentence citation requires a verdict")
        if any(
            verdict_by_pair[pair].code is not CitationVerdictCode.SUPPORTED
            for pair in referenced_pairs
        ):
            raise ValueError("publishable citations must all be supported")
        for sentence in self.sentences:
            if NUMERIC_TOKEN.search(sentence.text) and any(
                verdict_by_pair[(sentence.sentence_id, citation_id)].numeric_grounded
                is not True
                for citation_id in sentence.citation_ids
            ):
                raise ValueError("published numeric sentences require numeric grounding")
        return self
