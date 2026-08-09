import hashlib
from collections.abc import Iterable
from enum import StrEnum
from typing import Literal, Protocol, Self
from uuid import UUID

from pydantic import Field, model_validator

from app.connectors.contracts import SourceTier
from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr, SHA256Hex
from app.identity.contracts import AccessContext


def access_snapshot_fingerprint(resource_ids: Iterable[UUID]) -> str:
    canonical = ",".join(sorted(str(resource_id) for resource_id in resource_ids))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class RetrievalAccessSnapshot(ContractModel):
    snapshot_id: UUID
    tenant_key: NonEmptyStr
    user_id: UUID
    acl_epoch: int = Field(ge=0)
    allowed_resource_ids: frozenset[UUID]
    checked_at: AwareUTCDateTime
    fingerprint: SHA256Hex

    @model_validator(mode="after")
    def validate_fingerprint(self) -> Self:
        expected = access_snapshot_fingerprint(self.allowed_resource_ids)
        if self.fingerprint != expected:
            raise ValueError("fingerprint must bind the sorted allowed resource set")
        return self


class AccessSnapshotProvider(Protocol):
    async def create(self, access: AccessContext) -> RetrievalAccessSnapshot: ...


class RetrievalScoreState(StrEnum):
    RANKED = "ranked"
    REVALIDATED = "revalidated"


class RetrievalHit(ContractModel):
    chunk_id: UUID
    source_id: UUID
    resource_id: UUID | None
    text: NonEmptyStr
    source_locator: NonEmptyStr
    event_time: AwareUTCDateTime | None
    captured_at: AwareUTCDateTime
    source_tier: SourceTier
    score_state: RetrievalScoreState = RetrievalScoreState.RANKED
    lexical_score: float | None = Field(allow_inf_nan=False)
    vector_score: float | None = Field(allow_inf_nan=False)
    rerank_score: float | None = Field(allow_inf_nan=False)

    @model_validator(mode="after")
    def validate_score_state(self) -> Self:
        scores = (self.lexical_score, self.vector_score, self.rerank_score)
        if self.score_state is RetrievalScoreState.RANKED and any(
            score is None for score in scores
        ):
            raise ValueError("ranked retrieval hit requires all scores")
        if self.score_state is RetrievalScoreState.REVALIDATED and any(
            score is not None for score in scores
        ):
            raise ValueError("revalidated retrieval hit cannot carry scores")
        return self


class AnswerOutcome(StrEnum):
    ANSWER = "answer"
    PARTIAL = "partial"
    REFUSAL = "refusal"


class AnswerSentence(ContractModel):
    sentence_id: UUID
    text: NonEmptyStr
    impact: Literal["high", "normal"]
    facet_ids: tuple[NonEmptyStr, ...] = Field(min_length=1)
    citation_ids: tuple[UUID, ...]

    @model_validator(mode="after")
    def validate_references(self) -> Self:
        if len(self.facet_ids) != len(set(self.facet_ids)):
            raise ValueError("answer sentence facet IDs must be unique")
        if not self.citation_ids:
            raise ValueError("answer sentence requires at least one citation")
        if len(self.citation_ids) != len(set(self.citation_ids)):
            raise ValueError("answer sentence citation IDs must be unique")
        return self


class AnswerDraft(ContractModel):
    task_id: UUID
    outcome: AnswerOutcome
    sentences: tuple[AnswerSentence, ...]
    missing_facets: tuple[NonEmptyStr, ...]
    generated_at: AwareUTCDateTime

    @model_validator(mode="after")
    def validate_outcome_consistency(self) -> Self:
        if self.outcome is AnswerOutcome.ANSWER:
            if not self.sentences:
                raise ValueError("answer outcome requires at least one sentence")
            if self.missing_facets:
                raise ValueError("answer outcome requires empty missing_facets")
        elif self.outcome is AnswerOutcome.PARTIAL:
            if not self.sentences:
                raise ValueError("partial outcome requires at least one sentence")
            if not self.missing_facets:
                raise ValueError("partial outcome requires non-empty missing_facets")
        else:
            if self.sentences:
                raise ValueError("refusal outcome requires empty sentences")
            if not self.missing_facets:
                raise ValueError("refusal outcome requires non-empty missing_facets")
        if any(not sentence.citation_ids for sentence in self.sentences):
            raise ValueError("every answer sentence requires at least one citation")
        return self
