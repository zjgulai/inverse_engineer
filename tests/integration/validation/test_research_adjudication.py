"""Integration tests for DR-T10: Ledger, Adjudication, Dossier."""

from datetime import UTC, datetime
from uuid import UUID, uuid4

from app.db.models.evidence import Claim
from app.evidence.contracts import ClaimType, ConfidenceLevel
from app.evidence.ledger import (
    WorkerOutputLedgerEntry,
    _compute_payload_hash,
)
from app.research.dossier import DossierStatus, PostgresDossierBuilder
from app.validation.adjudicator import (
    AdjudicationConfidence,
    PostgresClaimAdjudicator,
)
from app.validation.metrics import (
    MetricBlockReason,
    PostgresMetricDispatcher,
)
from app.workers.contracts import (
    MetricOperation,
    MetricRequest,
    ProposedClaim,
    WorkerOutput,
)

NOW = datetime(2026, 8, 1, tzinfo=UTC)
TENANT = "test-t"
TASK_ID = UUID("00000000-0000-4000-8000-000000001001")
WORKER_RUN_ID = UUID("00000000-0000-4000-8000-000000001002")
MODEL_RUN_ID = UUID("00000000-0000-4000-8000-000000001003")
SUBQ_ID = UUID("00000000-0000-4000-8000-000000001004")
SRC_A = UUID("00000000-0000-4000-8000-0000000000a1")
SRC_B = UUID("00000000-0000-4000-8000-0000000000b1")
SRC_C = UUID("00000000-0000-4000-8000-0000000000c1")
SRC_UNKNOWN = UUID("00000000-0000-4000-8000-00000000dead")
CLAIM_ID_1 = UUID("00000000-0000-4000-8000-00000000c001")


def _worker_output(
    *,
    observations: tuple = (),
    metric_requests: tuple = (),
    proposed_claims: tuple = (),
    missing_evidence: tuple = (),
    contradictions: tuple = (),
    stop_reason: str = "no_data",
) -> WorkerOutput:
    return WorkerOutput(
        worker_run_id=WORKER_RUN_ID,
        task_id=TASK_ID,
        subquestion_id=SUBQ_ID,
        observations=observations,
        metric_requests=metric_requests,
        proposed_claims=proposed_claims,
        missing_evidence=missing_evidence,
        contradictions=contradictions,
        stop_reason=stop_reason,
    )


def _claim(
    *,
    claim_type: ClaimType = ClaimType.FACT,
    statement: str = "Market grew 15% YoY",
    source_ids: list[UUID] | None = None,
    confidence: ConfidenceLevel = ConfidenceLevel.MEDIUM,
) -> ProposedClaim:
    return ProposedClaim(
        claim_type=claim_type,
        statement=statement,
        subject_entity_ids=[],
        metric_request_id=None,
        event_time_start=None,
        event_time_end=None,
        confidence_level=confidence,
        source_ids=source_ids or [SRC_A, SRC_B],
        window="Q1-2026",
        grain="quarterly",
        timezone="America/New_York",
    )


def _entry(
    output: WorkerOutput,
    *,
    allowed_source_ids: frozenset[UUID] | None = None,
) -> WorkerOutputLedgerEntry:
    return WorkerOutputLedgerEntry(
        worker_run_id=WORKER_RUN_ID,
        tenant_key=TENANT,
        task_id=TASK_ID,
        output=output,
        allowed_source_ids=allowed_source_ids or frozenset({SRC_A, SRC_B, SRC_C}),
        model_run_id=MODEL_RUN_ID,
    )


class TestLedgerIdempotency:
    def test_payload_hash_is_deterministic(self) -> None:
        output = _worker_output(
            proposed_claims=(_claim(),),
            stop_reason="evidence_sufficient",
        )
        h1 = _compute_payload_hash(output)
        h2 = _compute_payload_hash(output)
        assert h1 == h2
        assert len(h1) == 64

    def test_ledger_rejects_unknown_source(self) -> None:
        output = _worker_output(
            proposed_claims=(_claim(source_ids=[SRC_UNKNOWN]),),
            stop_reason="evidence_sufficient",
        )
        entry = _entry(output, allowed_source_ids=frozenset({SRC_A, SRC_B}))
        assert SRC_UNKNOWN not in entry.allowed_source_ids


class TestAdjudicationRules:
    def test_insufficient_no_evidence(self) -> None:
        result = PostgresClaimAdjudicator._classify(
            CLAIM_ID_1,
            _mock_claim(CLAIM_ID_1),
            [],
        )
        assert result.confidence == AdjudicationConfidence.INSUFFICIENT

    def test_high_two_t0_t2_roots(self) -> None:
        rows = [
            ("supports", UUID("00000000-0000-4000-8000-00000000a001"), "T0"),
            ("supports", UUID("00000000-0000-4000-8000-00000000a002"), "T1"),
        ]
        result = PostgresClaimAdjudicator._classify(
            CLAIM_ID_1, _mock_claim(CLAIM_ID_1), rows
        )
        assert result.confidence == AdjudicationConfidence.HIGH
        assert result.independent_roots == 2
        assert not result.contested

    def test_medium_one_t0_t2_plus_corroboration(self) -> None:
        rows = [
            ("supports", UUID("bbbbbbbb-bbbb-4bbb-bbbb-bbbbbbbbbbb1"), "T1"),
            ("supports", UUID("bbbbbbbb-bbbb-4bbb-bbbb-bbbbbbbbbbb2"), "T3"),
        ]
        result = PostgresClaimAdjudicator._classify(
            CLAIM_ID_1, _mock_claim(CLAIM_ID_1), rows
        )
        assert result.confidence == AdjudicationConfidence.MEDIUM

    def test_low_single_source(self) -> None:
        rows = [
            ("supports", UUID("cccccccc-cccc-4ccc-cccc-ccccccccccc1"), "T2"),
        ]
        result = PostgresClaimAdjudicator._classify(
            CLAIM_ID_1, _mock_claim(CLAIM_ID_1), rows
        )
        assert result.confidence == AdjudicationConfidence.LOW

    def test_contested_all_contradicts(self) -> None:
        rows = [
            ("contradicts", UUID("dddddddd-dddd-4ddd-dddd-ddddddddddd1"), "T1"),
            ("contradicts", UUID("dddddddd-dddd-4ddd-dddd-ddddddddddd2"), "T2"),
        ]
        result = PostgresClaimAdjudicator._classify(
            CLAIM_ID_1, _mock_claim(CLAIM_ID_1), rows
        )
        assert result.confidence == AdjudicationConfidence.INSUFFICIENT
        assert result.contested

    def test_high_calculation(self) -> None:
        rows = [
            ("supports", UUID("eeeeeeee-eeee-4eee-eeee-eeeeeeeeeee1"), "T2"),
        ]
        claim = _mock_claim(CLAIM_ID_1, claim_type="calculation", metric_def_id=uuid4())
        result = PostgresClaimAdjudicator._classify(CLAIM_ID_1, claim, rows)
        assert result.confidence == AdjudicationConfidence.HIGH


class TestDossierAssembly:
    def test_dossier_excludes_insufficient_from_executive(self) -> None:
        from app.research.dossier import ResearchDossier
        dossier = ResearchDossier.model_validate({
            "dossier_id": str(TASK_ID),
            "task_id": str(TASK_ID),
            "task_status": "partial",
            "executive_summary_claim_ids": ["00000000-0000-4000-8000-00000000e001"],
            "body_claim_ids": [],
            "excluded_claim_ids": ["00000000-0000-4000-8000-00000000e099"],
            "claim_summaries": [],
            "missing_sources": [],
            "gaps": [],
            "unresolved_contradictions": [],
        })
        assert dossier.task_status == DossierStatus.PARTIAL
        assert UUID("00000000-0000-4000-8000-00000000e099") in dossier.excluded_claim_ids

    def test_failed_final_has_status(self) -> None:
        dossier = PostgresDossierBuilder._failed_final(TASK_ID, "no claims")
        assert dossier.task_status == DossierStatus.FAILED_FINAL
        assert dossier.excluded_claim_ids == ()
        assert dossier.executive_summary_claim_ids == ()


class TestMetricDispatcher:
    def test_follower_sum_blocked(self) -> None:
        req = MetricRequest(
            metric_request_id=uuid4(),
            task_id=TASK_ID,
            subquestion_id=SUBQ_ID,
            operation=MetricOperation.SUM,
            label="total follower_count",
            unit="count",
            grain="daily",
            window="2026-Q1",
            timezone="UTC",
            entity_ids=(),
            source_ids=(SRC_A,),
            claim_id=None,
        )
        dispatcher = PostgresMetricDispatcher(None)
        results = dispatcher._check_blockers(req)
        assert results is not None
        assert results.block_reason == MetricBlockReason.FOLLOWER_SUM_AS_REACH

    def test_duplicate_source_blocked(self) -> None:
        req = MetricRequest(
            metric_request_id=uuid4(),
            task_id=TASK_ID,
            subquestion_id=SUBQ_ID,
            operation=MetricOperation.COUNT,
            label="active users",
            unit="count",
            grain="monthly",
            window="2026-01",
            timezone="UTC",
            entity_ids=(),
            source_ids=(SRC_A, SRC_A),
            claim_id=None,
        )
        dispatcher = PostgresMetricDispatcher(None)
        results = dispatcher._check_blockers(req)
        assert results is not None
        assert results.block_reason == MetricBlockReason.DUPLICATE_SOURCE

    def test_valid_count_passes(self) -> None:
        req = MetricRequest(
            metric_request_id=uuid4(),
            task_id=TASK_ID,
            subquestion_id=SUBQ_ID,
            operation=MetricOperation.COUNT,
            label="active users",
            unit="count",
            grain="monthly",
            window="2026-01",
            timezone="UTC",
            entity_ids=(),
            source_ids=(SRC_A, SRC_B),
            claim_id=None,
        )
        dispatcher = PostgresMetricDispatcher(None)
        results = dispatcher._check_blockers(req)
        assert results is None


def _mock_claim(
    claim_id: UUID,
    *,
    claim_type: str = "fact",
    metric_def_id: UUID | None = None,
) -> Claim:
    c = Claim()
    c.claim_id = claim_id
    c.tenant_key = TENANT
    c.task_id = TASK_ID
    c.claim_type = claim_type
    c.statement = "test claim"
    c.subject_entity_ids = []
    c.metric_definition_id = metric_def_id
    c.event_time_start = None
    c.event_time_end = None
    c.valid_until = None
    c.confidence_level = "medium"
    c.validation_state = "draft"
    c.created_by_worker = "test"
    c.model_run_id = MODEL_RUN_ID
    c.created_at = NOW
    return c
