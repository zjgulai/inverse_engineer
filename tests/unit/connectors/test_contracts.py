from datetime import UTC, datetime
from uuid import UUID

import pytest
from pydantic import TypeAdapter, ValidationError

from app.connectors.contracts import (
    DiscoveredSource,
    RawArtifact,
    RevisionCursor,
    SourceRef,
    SourceTier,
)
from app.identity.contracts import AccessContext

TENANT_ID = UUID("00000000-0000-4000-8000-000000000101")
USER_ID = UUID("00000000-0000-4000-8000-000000000102")
RESOURCE_ID = UUID("00000000-0000-4000-8000-000000000103")
SOURCE_ID = UUID("00000000-0000-4000-8000-000000000104")
REVISION_ID = UUID("00000000-0000-4000-8000-000000000105")
CHUNK_ID = UUID("00000000-0000-4000-8000-000000000106")
TASK_ID = UUID("00000000-0000-4000-8000-000000000107")
CORRELATION_ID = UUID("00000000-0000-4000-8000-000000000108")
NOW = datetime(2026, 7, 30, 12, tzinfo=UTC)
HASH_A = "a" * 64
HASH_B = "b" * 64


def _source_payload(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "tenant_key": "tenant-a",
        "external_id": "doc-1",
        "source_id": SOURCE_ID,
        "connector_name": "feishu_docx",
        "source_locator": "docx://doc-1/block-7",
        "source_tier": SourceTier.T1,
        "resource_id": RESOURCE_ID,
        "root_source_id": None,
    }
    payload.update(overrides)
    return payload


def _access() -> AccessContext:
    return AccessContext(
        tenant_key="tenant-a",
        tenant_id=TENANT_ID,
        user_id=USER_ID,
        chat_principal_id=None,
        credential_id=None,
        acl_epoch=4,
    )


def test_connector_and_artifact_contracts_reject_unknown_wire_values() -> None:
    with pytest.raises(ValidationError, match="connector_name"):
        SourceRef.model_validate(_source_payload(connector_name="arbitrary_connector"))

    source = SourceRef.model_validate(_source_payload())
    with pytest.raises(ValidationError, match="state"):
        RawArtifact.model_validate(
            {
                "source": source,
                "state": "silently_skipped",
                "revision": RevisionCursor(
                    native_revision="7",
                    modified_at=NOW,
                    content_sha256=HASH_A,
                ),
                "media_type": "text/plain",
                "body": None,
                "captured_at": NOW,
                "event_time": None,
                "source_hash": HASH_A,
            }
        )

    active_payload = {
        "source": source,
        "state": "active",
        "revision": RevisionCursor(
            native_revision="7",
            modified_at=NOW,
            content_sha256=None,
        ),
        "media_type": "text/plain",
        "body": b"grounded",
        "captured_at": NOW,
        "event_time": None,
        "source_hash": None,
    }
    with pytest.raises(ValidationError, match="source_hash"):
        RawArtifact.model_validate(active_payload)
    with pytest.raises(ValidationError, match="cursor"):
        RawArtifact.model_validate(
            {
                **active_payload,
                "state": "not_modified",
                "body": None,
                "revision": RevisionCursor(
                    native_revision=None,
                    modified_at=None,
                    content_sha256=None,
                ),
            }
        )


def test_discovery_identity_is_external_until_acl_bound_resolution() -> None:
    discovered = DiscoveredSource(
        tenant_key="tenant-a",
        external_id="doc-1",
        connector_name="feishu_docx",
        source_locator="docx://doc-1",
        source_tier=SourceTier.T1,
        resource_external_id="docx:doc-1",
        root_external_id=None,
    )

    assert "source_id" not in discovered.model_dump()
    assert "resource_id" not in discovered.model_dump()
    assert discovered.external_id == "doc-1"

    with pytest.raises(ValidationError, match="resource_id"):
        SourceRef.model_validate(_source_payload(resource_id=None))


def test_connector_dtos_are_token_free_and_failures_are_typed() -> None:
    from app.connectors.contracts import DiscoveryRequest
    from app.connectors.errors import (
        ConnectorError,
        ConnectorFailure,
        ConnectorFailureCode,
    )

    with pytest.raises(ValidationError, match="access_token"):
        DiscoveryRequest.model_validate(
            {
                "access": _access(),
                "query": "launch plan",
                "connector_names": ["feishu_wiki"],
                "limit": 10,
                "access_token": "must-never-enter-a-dto",
            }
        )

    scoped_request = DiscoveryRequest.model_validate(
        {
            "access": _access(),
            "query": "launch plan",
            "connector_names": ["feishu_docx"],
            "approved_root_external_ids": ["doc-1"],
            "limit": 10,
        }
    )
    assert scoped_request.approved_root_external_ids == ("doc-1",)

    failure = ConnectorFailure(
        connector_name="feishu_docx",
        code=ConnectorFailureCode.RATE_LIMITED,
        source_locator="docx://doc-1",
        retryable=True,
        occurred_at=NOW,
        correlation_id=CORRELATION_ID,
    )

    assert failure.code is ConnectorFailureCode.RATE_LIMITED
    assert "token" not in failure.model_dump(mode="json")
    error = ConnectorError(failure)
    assert str(error) == "RATE_LIMITED"
    assert error.failure == failure

    retryable_codes = (
        ConnectorFailureCode.RATE_LIMITED,
        ConnectorFailureCode.QUOTA_EXCEEDED,
        ConnectorFailureCode.SOURCE_UNAVAILABLE,
        ConnectorFailureCode.TIMEOUT,
        ConnectorFailureCode.STALE_REVISION,
    )
    for code in retryable_codes:
        assert ConnectorFailure(
            connector_name="feishu_docx",
            code=code,
            source_locator=None,
            retryable=True,
            occurred_at=NOW,
            correlation_id=CORRELATION_ID,
        ).retryable is True
    with pytest.raises(ValidationError, match="retryable"):
        failure.model_copy(update={"retryable": False}, deep=True).model_validate(
            {**failure.model_dump(), "retryable": False}
        )
    with pytest.raises(ValidationError, match="retryable"):
        ConnectorFailure(
            connector_name="feishu_docx",
            code=ConnectorFailureCode.AMBIGUOUS_EMPTY,
            source_locator="bitable://base-1/table-1",
            retryable=True,
            occurred_at=NOW,
            correlation_id=CORRELATION_ID,
        )


def test_source_span_union_accepts_exact_locators_and_rejects_unknown_span() -> None:
    from app.normalization.contracts import (
        BitableSpan,
        DocxSpan,
        SheetSpan,
        SourceSpan,
        WikiSpan,
    )

    spans = (
        DocxSpan(
            span_kind="docx",
            document_id="doc-1",
            block_id="block-7",
            char_start=3,
            char_end=12,
        ),
        WikiSpan(
            span_kind="wiki",
            space_id="space-1",
            node_token="node-1",
            obj_token="doc-1",
        ),
        BitableSpan(
            span_kind="bitable",
            app_token="base-1",
            table_id="table-1",
            record_id="record-1",
            field_id="fld-revenue",
            field_name="Revenue",
        ),
        SheetSpan(
            span_kind="sheet",
            spreadsheet_token="sheet-1",
            sheet_id="tab-1",
            a1_range="A2:D8",
        ),
    )

    adapter = TypeAdapter(SourceSpan)
    assert tuple(adapter.validate_python(span.model_dump()) for span in spans) == spans
    with pytest.raises(ValidationError, match="union_tag_invalid"):
        adapter.validate_python({"span_kind": "web", "url": "https://example.com"})
    with pytest.raises(ValidationError, match="char_end"):
        DocxSpan(
            span_kind="docx",
            document_id="doc-1",
            block_id="block-7",
            char_start=12,
            char_end=12,
        )
    with pytest.raises(ValidationError, match="field_id"):
        BitableSpan.model_validate(
            {
                "span_kind": "bitable",
                "app_token": "base-1",
                "table_id": "table-1",
                "record_id": "record-1",
                "field_name": "Revenue",
            }
        )


def test_active_normalized_chunk_requires_revision_locator_and_untrusted_marker() -> None:
    from app.normalization.contracts import DocxSpan, NormalizedChunk

    payload: dict[str, object] = {
        "tenant_key": "tenant-a",
        "chunk_id": CHUNK_ID,
        "source_id": SOURCE_ID,
        "resource_id": RESOURCE_ID,
        "source_revision_id": REVISION_ID,
        "status": "active",
        "title": "Q2 Plan",
        "heading": "Budget",
        "text": "Approved budget is USD 120,000.",
        "source_locator": "docx://doc-1/block-7",
        "spans": [
            DocxSpan(
                span_kind="docx",
                document_id="doc-1",
                block_id="block-7",
                char_start=0,
                char_end=31,
            )
        ],
        "title_lexemes": ["q2", "plan"],
        "body_lexemes": ["approved", "budget", "usd", "120000"],
        "content_hash": HASH_A,
        "locator_hash": HASH_B,
        "untrusted_content": True,
        "created_at": NOW,
    }

    chunk = NormalizedChunk.model_validate(payload)
    assert chunk.source_revision_id == REVISION_ID
    assert chunk.untrusted_content is True

    for key in ("source_revision_id", "source_locator"):
        invalid = dict(payload)
        invalid.pop(key)
        with pytest.raises(ValidationError, match=key):
            NormalizedChunk.model_validate(invalid)
    with pytest.raises(ValidationError, match="untrusted_content"):
        NormalizedChunk.model_validate({**payload, "untrusted_content": False})
    with pytest.raises(ValidationError, match="UTC"):
        NormalizedChunk.model_validate(
            {**payload, "created_at": "2026-07-30T12:00:00"}
        )


def test_retrieval_answer_and_citation_contracts_are_strict_and_time_safe() -> None:
    from app.normalization.contracts import DocxSpan
    from app.retrieval.contracts import (
        AnswerDraft,
        AnswerOutcome,
        AnswerSentence,
        RetrievalHit,
    )
    from app.validation.contracts import CitationRef

    hit_payload: dict[str, object] = {
        "chunk_id": CHUNK_ID,
        "source_id": SOURCE_ID,
        "resource_id": RESOURCE_ID,
        "text": "Approved budget is USD 120,000.",
        "source_locator": "docx://doc-1/block-7",
        "event_time": None,
        "captured_at": NOW,
        "source_tier": "T1",
        "lexical_score": 0.8,
        "vector_score": 0.7,
        "rerank_score": 0.9,
    }
    hit = RetrievalHit.model_validate(hit_payload)
    sentence_id = UUID("00000000-0000-4000-8000-000000000109")
    citation_id = UUID("00000000-0000-4000-8000-000000000110")
    draft = AnswerDraft(
        task_id=TASK_ID,
        outcome=AnswerOutcome.ANSWER,
        sentences=(
            AnswerSentence(
                sentence_id=sentence_id,
                text="The approved budget is USD 120,000.",
                impact="normal",
                facet_ids=("budget",),
                citation_ids=(citation_id,),
            ),
        ),
        missing_facets=(),
        generated_at=NOW,
    )
    citation = CitationRef(
        citation_id=citation_id,
        chunk_id=CHUNK_ID,
        source_id=SOURCE_ID,
        source_revision_id=REVISION_ID,
        resource_id=RESOURCE_ID,
        quote="USD 120,000",
        quote_start=19,
        quote_end=30,
        span_index=0,
        span=DocxSpan(
            span_kind="docx",
            document_id="doc-1",
            block_id="block-7",
            char_start=19,
            char_end=30,
        ),
        source_locator="docx://doc-1/block-7",
        event_time=None,
        captured_at=NOW,
    )

    assert hit.source_tier is SourceTier.T1
    assert draft.outcome is AnswerOutcome.ANSWER
    assert citation.quote_end > citation.quote_start
    with pytest.raises(ValidationError, match="UTC"):
        RetrievalHit.model_validate(
            {**hit_payload, "captured_at": "2026-07-30T12:00:00"}
        )
    with pytest.raises(ValidationError, match="quote_end"):
        CitationRef.model_validate(
            {**citation.model_dump(), "quote_end": citation.quote_start}
        )
    with pytest.raises(ValidationError, match="quote length"):
        CitationRef.model_validate(
            {**citation.model_dump(), "quote_end": citation.quote_end + 1}
        )
    with pytest.raises(ValidationError, match="at least one sentence"):
        AnswerDraft(
            task_id=TASK_ID,
            outcome=AnswerOutcome.ANSWER,
            sentences=(),
            missing_facets=(),
            generated_at=NOW,
        )
    for score in (float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValidationError):
            RetrievalHit.model_validate({**hit_payload, "rerank_score": score})
    with pytest.raises(ValidationError, match="missing_facets"):
        AnswerDraft(
            task_id=TASK_ID,
            outcome=AnswerOutcome.ANSWER,
            sentences=draft.sentences,
            missing_facets=("pricing",),
            generated_at=NOW,
        )
    with pytest.raises(ValidationError, match="citation"):
        AnswerDraft(
            task_id=TASK_ID,
            outcome=AnswerOutcome.PARTIAL,
            sentences=(draft.sentences[0].model_copy(update={"citation_ids": ()}),),
            missing_facets=("pricing",),
            generated_at=NOW,
        )
    with pytest.raises(ValidationError, match="missing_facets"):
        AnswerDraft(
            task_id=TASK_ID,
            outcome=AnswerOutcome.PARTIAL,
            sentences=draft.sentences,
            missing_facets=(),
            generated_at=NOW,
        )
    with pytest.raises(ValidationError, match="sentences"):
        AnswerDraft(
            task_id=TASK_ID,
            outcome=AnswerOutcome.REFUSAL,
            sentences=draft.sentences,
            missing_facets=("pricing",),
            generated_at=NOW,
        )
    refusal = AnswerDraft(
        task_id=TASK_ID,
        outcome=AnswerOutcome.REFUSAL,
        sentences=(),
        missing_facets=("pricing",),
        generated_at=NOW,
    )
    assert refusal.outcome is AnswerOutcome.REFUSAL


def test_access_snapshot_and_citation_verification_are_token_free_frozen_contracts() -> None:
    from app.retrieval.contracts import (
        AnswerOutcome,
        AnswerSentence,
        RetrievalAccessSnapshot,
        access_snapshot_fingerprint,
    )
    from app.validation.contracts import (
        CitationVerdict,
        CitationVerdictCode,
        CitationVerification,
    )

    snapshot_payload: dict[str, object] = {
        "snapshot_id": UUID("00000000-0000-4000-8000-000000000111"),
        "tenant_key": "tenant-a",
        "user_id": USER_ID,
        "acl_epoch": 4,
        "allowed_resource_ids": [RESOURCE_ID],
        "checked_at": NOW,
        "fingerprint": access_snapshot_fingerprint((RESOURCE_ID,)),
    }
    snapshot = RetrievalAccessSnapshot.model_validate(snapshot_payload)
    sentence_id = UUID("00000000-0000-4000-8000-000000000112")
    citation_id = UUID("00000000-0000-4000-8000-000000000113")
    verification = CitationVerification(
        outcome=AnswerOutcome.ANSWER,
        publishable=True,
        sentences=(
            AnswerSentence(
                sentence_id=sentence_id,
                text="The approved budget is USD 120,000.",
                impact="normal",
                facet_ids=("budget",),
                citation_ids=(citation_id,),
            ),
        ),
        verdicts=(
            CitationVerdict(
                sentence_id=sentence_id,
                citation_id=citation_id,
                code=CitationVerdictCode.SUPPORTED,
                reason_code="EXACT_SPAN_SUPPORTED",
                entailment_verified=True,
                numeric_grounded=True,
            ),
        ),
        rejected_sentence_ids=(),
        verified_at=NOW,
    )

    assert snapshot.allowed_resource_ids == frozenset({RESOURCE_ID})
    assert verification.publishable is True
    with pytest.raises(ValidationError, match="fingerprint"):
        RetrievalAccessSnapshot.model_validate({**snapshot_payload, "fingerprint": HASH_A})
    with pytest.raises(ValidationError, match="access_token"):
        RetrievalAccessSnapshot.model_validate(
            {**snapshot_payload, "access_token": "must-not-cross-boundaries"}
        )
    with pytest.raises(ValidationError, match="UTC"):
        RetrievalAccessSnapshot.model_validate(
            {**snapshot_payload, "checked_at": "2026-07-30T12:00:00"}
        )

    with pytest.raises(ValidationError, match="entailment"):
        CitationVerdict(
            sentence_id=sentence_id,
            citation_id=citation_id,
            code=CitationVerdictCode.SUPPORTED,
            reason_code="CONTRADICTORY_FIXTURE",
            entailment_verified=False,
            numeric_grounded=None,
        )
    with pytest.raises(ValidationError, match="numeric"):
        CitationVerdict(
            sentence_id=sentence_id,
            citation_id=citation_id,
            code=CitationVerdictCode.SUPPORTED,
            reason_code="NUMERIC_MISMATCH",
            entailment_verified=True,
            numeric_grounded=False,
        )
    unsupported = CitationVerdict(
        sentence_id=sentence_id,
        citation_id=citation_id,
        code=CitationVerdictCode.UNSUPPORTED,
        reason_code="NO_ENTAILMENT",
        entailment_verified=False,
        numeric_grounded=None,
    )
    non_numeric_verdict = CitationVerdict(
        sentence_id=sentence_id,
        citation_id=citation_id,
        code=CitationVerdictCode.SUPPORTED,
        reason_code="NO_NUMERIC_CHECK",
        entailment_verified=True,
        numeric_grounded=None,
    )
    with pytest.raises(ValidationError, match="numeric grounding"):
        CitationVerification(
            outcome=AnswerOutcome.ANSWER,
            publishable=True,
            sentences=verification.sentences,
            verdicts=(non_numeric_verdict,),
            rejected_sentence_ids=(),
            verified_at=NOW,
        )
    with pytest.raises(ValidationError, match="supported"):
        CitationVerification(
            outcome=AnswerOutcome.ANSWER,
            publishable=True,
            sentences=verification.sentences,
            verdicts=(unsupported,),
            rejected_sentence_ids=(),
            verified_at=NOW,
        )
    with pytest.raises(ValidationError, match="rejected"):
        CitationVerification(
            outcome=AnswerOutcome.ANSWER,
            publishable=True,
            sentences=verification.sentences,
            verdicts=verification.verdicts,
            rejected_sentence_ids=(sentence_id,),
            verified_at=NOW,
        )
    with pytest.raises(ValidationError, match="refusal"):
        CitationVerification(
            outcome=AnswerOutcome.REFUSAL,
            publishable=True,
            sentences=(),
            verdicts=(),
            rejected_sentence_ids=(),
            verified_at=NOW,
        )


def test_repository_revision_contract_can_represent_stale_lineage() -> None:
    from app.evidence.repository import SourceRevisionRecord

    record = SourceRevisionRecord(
        tenant_key="tenant-a",
        source_id=SOURCE_ID,
        source_revision_id=REVISION_ID,
        root_source_id=None,
        revision_fingerprint=HASH_B,
        source_hash=HASH_A,
        native_revision="7",
        modified_at=NOW,
        event_time=None,
        captured_at=NOW,
        status="stale",
        media_type="text/plain",
        artifact_key=None,
    )

    assert record.status == "stale"


def test_knowledge_qa_contract_schemas_do_not_expose_secret_fields_recursively() -> None:
    from app.connectors.contracts import DiscoveryRequest, RawArtifact
    from app.connectors.errors import ConnectorFailure
    from app.retrieval.contracts import AnswerDraft, RetrievalAccessSnapshot
    from app.validation.contracts import CitationRef

    forbidden = {
        "access_token",
        "api_key",
        "authorization_header",
        "client_secret",
        "session_cookie",
        "tenant_access_token",
        "user_access_token",
        "refresh_token",
        "authorization",
        "cookie",
        "secret",
        "password",
    }

    def property_names(value: object) -> set[str]:
        if isinstance(value, dict):
            names = set(value.get("properties", {}).keys())
            return names | set().union(*(property_names(item) for item in value.values()))
        if isinstance(value, list):
            return set().union(*(property_names(item) for item in value))
        return set()

    for contract in (
        DiscoveryRequest,
        RawArtifact,
        ConnectorFailure,
        RetrievalAccessSnapshot,
        AnswerDraft,
        CitationRef,
    ):
        assert property_names(contract.model_json_schema()).isdisjoint(forbidden)
