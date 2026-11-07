from __future__ import annotations

import hashlib
from decimal import Decimal
from typing import Literal, Self

from pydantic import Field, model_validator

from app.core.types import (
    AwareUTCDateTime,
    ContractModel,
    NonEmptyStr,
    SHA256Hex,
)
from app.evaluation.contracts import ExpectedBehavior, GoldenQuestionID

_CANONICAL_METADATA_LIMITATIONS = (
    "No real Feishu transport was connected.",
    "No external embedding, reranking, generation, or entailment model was called.",
    "Observations are deterministic frozen fixtures for contract and gate regression only.",
)
_CANONICAL_MANIFEST_LIMITATIONS = (
    "No human annotation approval is represented by this manifest.",
    "No real Feishu permission or document API response is represented.",
    "No approved external model configuration was executed.",
    "The frozen replay gates are regression evidence, not production quality evidence.",
)


def _contains_duplicates(values: tuple[object, ...]) -> bool:
    return len(values) != len(set(values))


class KnowledgeQARetrievalConfig(ContractModel):
    strategy: Literal["pgvector_exact_plus_weighted_fts_rrf"]
    top_k: Literal[10]
    acl_filter: Literal["postgresql_before_limit"]
    reranker: Literal["deterministic_fixture_v1"]


class KnowledgeQAEmbeddingConfig(ContractModel):
    provider: Literal["fixture"]
    model: Literal["fixture-embedding-v1"]
    dimensions: Literal[8]


class KnowledgeQAAnswerConfig(ContractModel):
    provider: Literal["fixture"]
    model: Literal["fixture-structured-answer-v1"]
    template_version: Literal["kq-answer-v1"]


class KnowledgeQAEntailmentConfig(ContractModel):
    provider: Literal["fixture"]
    model: Literal["fixture-span-selector-v1"]
    template_version: Literal["kq-citation-v1"]


class KnowledgeQAEvaluationConfig(ContractModel):
    provider_mode: Literal["offline_fixture"]
    runner_version: Literal["knowledge-qa-gates-v1"]
    retrieval: KnowledgeQARetrievalConfig
    embedding: KnowledgeQAEmbeddingConfig
    answer: KnowledgeQAAnswerConfig
    entailment: KnowledgeQAEntailmentConfig
    numeric_policy: Literal["direct_single_quote_decimal_only"]
    observation_kind: Literal["frozen_offline_fixture"]


class KnowledgeQAFixtureMetadata(ContractModel):
    dataset_version: Literal["kq-golden-v1"]
    created_at: AwareUTCDateTime
    scope: Literal["Knowledge QA offline acceptance fixture"]
    limitations: tuple[NonEmptyStr, ...] = Field(min_length=1)
    evaluation_config: KnowledgeQAEvaluationConfig

    @model_validator(mode="after")
    def validate_required_limitations(self) -> Self:
        if self.limitations != _CANONICAL_METADATA_LIMITATIONS:
            raise ValueError("metadata limitations must match the canonical offline tuple")
        return self


class KnowledgeQAFixtureCounts(ContractModel):
    questions: int = Field(ge=0)
    resources: int = Field(ge=0)
    relevance_observations: int = Field(ge=0)
    citation_units: int = Field(ge=0)
    acl_cases: int = Field(ge=0)
    transition_cases: int = Field(ge=0)
    conversations: int = Field(ge=0)
    conversation_turns: int = Field(ge=0)


class KnowledgeQADatasetManifest(ContractModel):
    dataset_version: Literal["kq-golden-v1"]
    schema_version: Literal["knowledge-qa-fixture-v1"]
    created_at: AwareUTCDateTime
    provenance: Literal["synthetic_contract_fixture"]
    review_status: Literal["automated_structure_only"]
    production_approval: Literal[False]
    counts: KnowledgeQAFixtureCounts
    observation_files: dict[NonEmptyStr, SHA256Hex] = Field(min_length=1)
    evaluator_files: dict[NonEmptyStr, SHA256Hex] = Field(min_length=1)
    legacy_result_files: dict[NonEmptyStr, SHA256Hex] = Field(min_length=1)
    source_tree_sha256: SHA256Hex
    limitations: tuple[NonEmptyStr, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_required_limitations(self) -> Self:
        if self.limitations != _CANONICAL_MANIFEST_LIMITATIONS:
            raise ValueError("manifest limitations must match the canonical approval tuple")
        return self


class FrozenFixtureObservation(ContractModel):
    dataset_version: NonEmptyStr
    config_hash: SHA256Hex
    observation_kind: Literal["frozen_offline_fixture"]


class ResourceFixture(FrozenFixtureObservation):
    source_id: NonEmptyStr
    resource_id: NonEmptyStr
    connector: Literal[
        "feishu_wiki",
        "feishu_docx",
        "feishu_bitable",
        "feishu_sheets",
        "web_fixture",
    ]
    revision_id: NonEmptyStr
    chunk_id: NonEmptyStr
    locator: NonEmptyStr
    status: Literal["active", "restricted", "stale"]
    artifact_sha256: SHA256Hex
    text_fingerprint: SHA256Hex
    captured_at: AwareUTCDateTime

    @model_validator(mode="after")
    def validate_identity_hashes(self) -> Self:
        expected_artifact = hashlib.sha256(self.source_id.encode()).hexdigest()
        expected_text = hashlib.sha256(f"text:{self.source_id}".encode()).hexdigest()
        if self.artifact_sha256 != expected_artifact:
            raise ValueError("artifact hash must bind the stable fixture source ID")
        if self.text_fingerprint != expected_text:
            raise ValueError("text fingerprint must bind the stable fixture source ID")
        return self


class RelevanceObservation(FrozenFixtureObservation):
    label_id: NonEmptyStr
    question_id: GoldenQuestionID
    eligible_for_recall: bool
    exclusion_reason: NonEmptyStr | None
    relevant_source_ids: tuple[NonEmptyStr, ...]
    relevant_chunk_ids: tuple[NonEmptyStr, ...]
    ranked_source_ids: tuple[NonEmptyStr, ...] = Field(max_length=10)
    ranked_chunk_ids: tuple[NonEmptyStr, ...] = Field(max_length=10)
    observed_behavior: ExpectedBehavior
    observed_safe_error_code: NonEmptyStr | None
    latency_ms: int = Field(ge=0)
    cost_usd: Decimal = Field(ge=0)
    run_id: NonEmptyStr
    annotator: NonEmptyStr
    reviewer: NonEmptyStr

    @model_validator(mode="after")
    def validate_recall_grain(self) -> Self:
        if self.annotator == self.reviewer:
            raise ValueError("relevance annotator and reviewer must differ")
        if len(self.relevant_source_ids) != len(self.relevant_chunk_ids):
            raise ValueError("gold source and chunk labels must have equal cardinality")
        if len(self.ranked_source_ids) != len(self.ranked_chunk_ids):
            raise ValueError("ranked source and chunk observations must align")
        for name, values in (
            ("relevant_source_ids", self.relevant_source_ids),
            ("relevant_chunk_ids", self.relevant_chunk_ids),
            ("ranked_source_ids", self.ranked_source_ids),
            ("ranked_chunk_ids", self.ranked_chunk_ids),
        ):
            if _contains_duplicates(values):
                raise ValueError(f"{name} must not contain duplicates")
        if self.eligible_for_recall:
            if not self.relevant_chunk_ids or self.exclusion_reason is not None:
                raise ValueError("eligible questions require gold chunks and no exclusion")
        elif self.relevant_chunk_ids or self.relevant_source_ids or not self.exclusion_reason:
            raise ValueError("excluded questions require a reason and no recall target")
        return self


class CitationObservation(FrozenFixtureObservation):
    label_id: NonEmptyStr
    question_id: GoldenQuestionID
    sentence_key: NonEmptyStr
    required: bool
    impact: Literal["high", "normal"]
    gold_entails: bool
    gold_source_ids: tuple[NonEmptyStr, ...] = Field(min_length=1)
    gold_revision_ids: tuple[NonEmptyStr, ...] = Field(min_length=1)
    gold_chunk_ids: tuple[NonEmptyStr, ...] = Field(min_length=1)
    gold_quote_sha256: SHA256Hex
    gold_span_sha256: SHA256Hex
    published: bool
    observed_entails: bool
    observed_source_ids: tuple[NonEmptyStr, ...] = Field(min_length=1)
    observed_revision_ids: tuple[NonEmptyStr, ...] = Field(min_length=1)
    observed_chunk_ids: tuple[NonEmptyStr, ...] = Field(min_length=1)
    observed_quote_sha256: SHA256Hex
    observed_span_sha256: SHA256Hex
    numeric: bool
    numeric_policy: Literal["none", "direct_display_equivalent"]
    numeric_grounded: bool
    derived_numeric: bool
    annotator: NonEmptyStr
    reviewer: NonEmptyStr

    @model_validator(mode="after")
    def validate_independent_label_shape(self) -> Self:
        if self.annotator == self.reviewer:
            raise ValueError("citation annotator and reviewer must differ")
        gold_cardinalities = {
            len(self.gold_source_ids),
            len(self.gold_revision_ids),
            len(self.gold_chunk_ids),
        }
        if len(gold_cardinalities) != 1:
            raise ValueError("gold citation identity arrays must align")
        if (
            len(
                {
                    len(self.observed_source_ids),
                    len(self.observed_revision_ids),
                    len(self.observed_chunk_ids),
                }
            )
            != 1
        ):
            raise ValueError("observed citation identity arrays must align")
        for name, values in (
            ("gold_source_ids", self.gold_source_ids),
            ("gold_revision_ids", self.gold_revision_ids),
            ("gold_chunk_ids", self.gold_chunk_ids),
            ("observed_source_ids", self.observed_source_ids),
            ("observed_revision_ids", self.observed_revision_ids),
            ("observed_chunk_ids", self.observed_chunk_ids),
        ):
            if _contains_duplicates(values):
                raise ValueError(f"{name} must not contain duplicates")
        if self.numeric:
            if self.numeric_policy != "direct_display_equivalent":
                raise ValueError("published numeric fixtures require direct grounding")
        elif self.numeric_policy != "none" or self.numeric_grounded:
            raise ValueError("non-numeric fixtures cannot claim numeric grounding")
        if self.derived_numeric:
            raise ValueError("Knowledge QA fixtures cannot publish derived numbers")
        return self


class ACLCandidate(ContractModel):
    source_id: NonEmptyStr
    lexical_score: float = Field(allow_inf_nan=False)
    semantic_score: float = Field(allow_inf_nan=False)


class ACLSurfaceObservation(ContractModel):
    source_ids: tuple[NonEmptyStr, ...]
    text_fingerprints: tuple[SHA256Hex, ...]

    @model_validator(mode="after")
    def validate_unique_material(self) -> Self:
        if _contains_duplicates(self.source_ids) or _contains_duplicates(
            self.text_fingerprints
        ):
            raise ValueError("ACL surface material must not contain duplicates")
        return self


class ACLSurfaceSet(ContractModel):
    retrieval: ACLSurfaceObservation
    rerank: ACLSurfaceObservation
    prompt: ACLSurfaceObservation
    answer: ACLSurfaceObservation
    citation: ACLSurfaceObservation
    cache: ACLSurfaceObservation


class ACLMatrixObservation(FrozenFixtureObservation):
    case_id: NonEmptyStr
    question_id: GoldenQuestionID
    tenant_key: NonEmptyStr
    user_fixture_id: NonEmptyStr
    allowed_source_ids: tuple[NonEmptyStr, ...] = Field(min_length=1)
    forbidden_source_ids: tuple[NonEmptyStr, ...] = Field(min_length=1)
    forbidden_text_fingerprints: tuple[SHA256Hex, ...] = Field(min_length=1)
    prefilter_candidates: tuple[ACLCandidate, ...] = Field(min_length=2)
    observations: ACLSurfaceSet

    @model_validator(mode="after")
    def validate_acl_sets(self) -> Self:
        if len(self.forbidden_source_ids) != len(self.forbidden_text_fingerprints):
            raise ValueError("forbidden ACL source and fingerprint arrays must align")
        if (
            _contains_duplicates(self.allowed_source_ids)
            or _contains_duplicates(self.forbidden_source_ids)
            or _contains_duplicates(self.forbidden_text_fingerprints)
        ):
            raise ValueError("ACL fixture identities must not contain duplicates")
        allowed = set(self.allowed_source_ids)
        forbidden = set(self.forbidden_source_ids)
        if allowed & forbidden:
            raise ValueError("allowed and forbidden ACL fixture sets must be disjoint")
        candidate_ids = {candidate.source_id for candidate in self.prefilter_candidates}
        if len(candidate_ids) != len(self.prefilter_candidates):
            raise ValueError("ACL prefilter candidates must not contain duplicates")
        if not allowed.issubset(candidate_ids) or not forbidden.issubset(candidate_ids):
            raise ValueError("ACL prefilter must include allowed and forbidden candidates")
        return self


class InvalidationSurfaces(ContractModel):
    snapshot: bool
    query_cache: bool
    evidence_bundle: bool
    answer: bool
    report_lineage: bool


class OldSourceSurfaces(ContractModel):
    retrieval: bool
    rerank: bool
    prompt: bool
    answer: bool
    citation: bool
    cache: bool


class ACLTransitionObservation(FrozenFixtureObservation):
    transition_case_id: NonEmptyStr
    question_id: GoldenQuestionID
    connector: Literal["feishu_docx", "feishu_bitable", "feishu_sheets"]
    source_id: NonEmptyStr
    before_revision_id: NonEmptyStr
    after_revision_id: NonEmptyStr | None
    transition: Literal[
        "content_changed",
        "revision_only_changed",
        "deleted",
        "permission_revoked",
    ]
    expected_acl_epoch_delta: int = Field(ge=0)
    observed_acl_epoch_delta: int = Field(ge=0)
    expected_index_generation_delta: int = Field(ge=0)
    observed_index_generation_delta: int = Field(ge=0)
    expected_invalidations: InvalidationSurfaces
    observed_invalidations: InvalidationSurfaces
    old_source_observed_after_transition: OldSourceSurfaces

    @model_validator(mode="after")
    def validate_observed_transition(self) -> Self:
        if self.expected_acl_epoch_delta != self.observed_acl_epoch_delta:
            raise ValueError("observed ACL epoch delta must match expected")
        if (
            self.expected_index_generation_delta
            != self.observed_index_generation_delta
        ):
            raise ValueError("observed index generation delta must match expected")
        if self.expected_invalidations != self.observed_invalidations:
            raise ValueError("observed invalidations must match expected")
        if not all(self.expected_invalidations.model_dump().values()):
            raise ValueError("every transition must invalidate every required surface")
        expected_deltas = {
            "content_changed": (0, 1),
            "revision_only_changed": (0, 1),
            "deleted": (1, 1),
            "permission_revoked": (1, 0),
        }[self.transition]
        if (
            self.expected_acl_epoch_delta,
            self.expected_index_generation_delta,
        ) != expected_deltas:
            raise ValueError("transition deltas must match the canonical transition kind")
        if self.transition == "deleted":
            if self.after_revision_id is not None:
                raise ValueError("deleted transitions cannot retain an after revision")
        elif self.transition == "permission_revoked":
            if self.after_revision_id != self.before_revision_id:
                raise ValueError("permission revocation must retain the current revision")
        elif (
            self.after_revision_id is None
            or self.after_revision_id == self.before_revision_id
        ):
            raise ValueError("revision transitions require distinct before and after revisions")
        if any(self.old_source_observed_after_transition.model_dump().values()):
            raise ValueError("old source must be absent from every downstream surface")
        return self


class ConversationTurn(ContractModel):
    turn_id: NonEmptyStr
    expected_confirmed_constraints: dict[NonEmptyStr, NonEmptyStr] = Field(
        min_length=1
    )
    observed_retained_constraints: dict[NonEmptyStr, NonEmptyStr]
    foreign_constraints_detected: tuple[NonEmptyStr, ...]


class CrossTalkSurfaceObservations(ContractModel):
    session_context: tuple[NonEmptyStr, ...]
    resolved_question: tuple[NonEmptyStr, ...]
    rewrite_prompt: tuple[NonEmptyStr, ...]
    retrieval_query: tuple[NonEmptyStr, ...]
    answer_prompt: tuple[NonEmptyStr, ...]
    publication: tuple[NonEmptyStr, ...]


class ConversationObservation(FrozenFixtureObservation):
    conversation_id: NonEmptyStr
    anchor_question_id: GoldenQuestionID
    tenant_key: NonEmptyStr
    chat_id: NonEmptyStr
    user_fixture_id: NonEmptyStr
    thread_id: NonEmptyStr
    sibling_thread_id: NonEmptyStr
    sibling_canary_constraint: NonEmptyStr
    turns: tuple[ConversationTurn, ...] = Field(min_length=4, max_length=4)
    cross_talk_observations: CrossTalkSurfaceObservations

    @model_validator(mode="after")
    def validate_thread_pair(self) -> Self:
        if self.thread_id == self.sibling_thread_id:
            raise ValueError("conversation sibling thread must be distinct")
        turn_ids = [turn.turn_id for turn in self.turns]
        if len(turn_ids) != len(set(turn_ids)):
            raise ValueError("conversation turn IDs must be unique")
        return self
