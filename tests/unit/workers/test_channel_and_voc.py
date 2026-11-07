"""DR-T7: Worker contracts + Channel Radar + VOC/JTBD — comprehensive tests."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from pydantic import SecretStr, ValidationError

from app.evidence.contracts import (
    ClaimType,
    ConfidenceLevel,
    EvidenceRelation,
    Observation,
)
from app.models.contracts import ModelBudget
from app.models.openai_compatible import (
    ModelInvocationAudit,
    OpenAICompatibleModelGateway,
)
from app.workers.base import WorkerDraftError
from app.workers.channel_radar import ChannelRadarWorker, ChannelReachSemantics
from app.workers.contracts import (
    Contradiction,
    EvidenceGap,
    MetricOperand,
    MetricOperandRole,
    MetricOperation,
    MetricRequest,
    ProposedClaim,
    ProposedEvidenceRef,
    WorkerInput,
    WorkerOutput,
    WorkerRunContext,
)
from app.workers.voc_jtbd import VocJtbdWorker
from tests.integration.workers.test_worker_evidence_pipeline import (
    _context,
    _draft,
    _EvidenceReader,
    _Gateway,
    _input,
    _material,
    _Replay,
)


def _wired(worker_type):
    replay = _Replay()
    return worker_type(
        evidence_reader=_EvidenceReader(()),
        model_gateway=_Gateway(replay, {}),
        typed_output_replay=replay,
    )


def _make_model_budget() -> ModelBudget:
    return ModelBudget(
        max_input_tokens=4000,
        max_output_tokens=1000,
        max_cost_usd=Decimal("2.50"),
        max_wall_seconds=120,
    )


def _make_worker_input(**overrides: object) -> WorkerInput:
    defaults: dict[str, object] = {
        "task_id": uuid4(),
        "subquestion_id": uuid4(),
        "objective": "Analyze channel presence",
        "allowed_source_ids": (uuid4(), uuid4(), uuid4()),
        "source_budget": 5,
        "model_budget": _make_model_budget(),
        "required_output_claim_types": (ClaimType.FACT,),
    }
    defaults.update(overrides)
    return WorkerInput(**defaults)


def _make_context(**overrides: object) -> WorkerRunContext:
    now = datetime.now(UTC)
    defaults: dict[str, object] = {
        "tenant_key": "test-tenant",
        "worker_run_id": uuid4(),
        "market_country": "US",
        "market_locale": "en-US",
        "market_currency": "USD",
        "market_timezone": "America/Los_Angeles",
        "time_start": now - timedelta(days=90),
        "time_end": now,
        "allowed_connectors": ("web_page",),
        "evidence_bundle_version": 1,
        "deadline": now + timedelta(hours=1),
    }
    defaults.update(overrides)
    return WorkerRunContext(**defaults)


def _make_observation(tenant_key: str = "test-tenant") -> Observation:
    return Observation(
        observation_id=uuid4(),
        tenant_key=tenant_key,
        task_id=uuid4(),
        source_id=uuid4(),
        chunk_id=uuid4(),
        source_revision_id=uuid4(),
        source_locator="test://locator/1",
        statement="A test observation",
        event_time=None,
        captured_at=datetime.now(UTC),
    )


def _make_operand(role: MetricOperandRole = MetricOperandRole.VALUE) -> MetricOperand:
    return MetricOperand(
        operand_id=uuid4(),
        value=Decimal("1"),
        distinct_key=None,
        role=role,
        entity_id=None,
        source_id=uuid4(),
        chunk_id=uuid4(),
        unit="rate",
        grain="daily",
        window="2026-Q1",
        timezone="UTC",
    )


def _make_metric_request(
    operation: MetricOperation = MetricOperation.MEAN,
    operands: tuple[MetricOperand, ...] | None = None,
    top_k: int | None = None,
) -> MetricRequest:
    operands = operands or (_make_operand(),)
    first = operands[0]
    return MetricRequest(
        metric_request_id=uuid4(),
        metric_definition_id=uuid4(),
        task_id=uuid4(),
        subquestion_id=uuid4(),
        operation=operation,
        operands=operands,
        result_unit=first.unit,
        result_grain=first.grain,
        result_window=first.window,
        timezone=first.timezone,
        top_k=top_k,
        claim_id=None,
    )


def _make_claim(
    *,
    claim_type: ClaimType = ClaimType.FACT,
    confidence: ConfidenceLevel = ConfidenceLevel.LOW,
    metric_request_id: object | None = None,
    refs: tuple[ProposedEvidenceRef, ...] | None = None,
) -> ProposedClaim:
    refs = (
        refs
        if refs is not None
        else (ProposedEvidenceRef(chunk_id=uuid4(), relation=EvidenceRelation.SUPPORTS),)
    )
    return ProposedClaim(
        claim_type=claim_type,
        statement="Contract-valid claim",
        subject_entity_ids=[],
        metric_request_id=metric_request_id,
        event_time_start=None,
        event_time_end=None,
        confidence_level=confidence,
        evidence_refs=refs,
        window="2026-Q1",
        grain="quarterly",
        timezone="UTC",
    )


def _capture_constructors(monkeypatch: pytest.MonkeyPatch, module: object, *names: str) -> None:
    def constructor(**values: object) -> SimpleNamespace:
        return SimpleNamespace(**values)

    for name in names:
        monkeypatch.setattr(module, name, constructor)


class TestMetricOperationAllowlist:
    def test_only_allowed_operations_exist(self) -> None:
        allowed = {
            "count",
            "count_distinct",
            "sum",
            "mean",
            "median",
            "ratio",
            "percent_change",
            "share",
            "top_k_share",
        }
        assert {op.value for op in MetricOperation} == allowed

    def test_rejects_unknown_operation_literal(self) -> None:
        with pytest.raises(ValueError):
            MetricOperation("percentile")


class TestMetricRequestContracts:
    def test_ratio_requires_numerator_and_denominator(self) -> None:
        with pytest.raises(ValidationError, match="numerator and denominator"):
            _make_metric_request(MetricOperation.RATIO, (_make_operand(), _make_operand()))

    def test_percent_change_requires_baseline_and_current(self) -> None:
        with pytest.raises(ValidationError, match="baseline and current"):
            _make_metric_request(MetricOperation.PERCENT_CHANGE, (_make_operand(),))


class TestProposedClaimContracts:
    def test_rejects_forecast_claim_type(self) -> None:
        with pytest.raises(ValidationError, match="must be one of"):
            ProposedClaim(
                claim_type=ClaimType.FORECAST,
                statement="Will grow 30% Q3",
                subject_entity_ids=[],
                metric_request_id=None,
                event_time_start=None,
                event_time_end=None,
                confidence_level=ConfidenceLevel.LOW,
                evidence_refs=(
                    ProposedEvidenceRef(chunk_id=uuid4(), relation=EvidenceRelation.SUPPORTS),
                ),
                window="2026-Q3",
                grain="quarterly",
                timezone="UTC",
            )

    def test_accepts_recommendation_claim_type(self) -> None:
        claim = ProposedClaim(
            claim_type=ClaimType.RECOMMENDATION,
            statement="We recommend increasing ad spend",
            subject_entity_ids=[],
            metric_request_id=None,
            event_time_start=None,
            event_time_end=None,
            confidence_level=ConfidenceLevel.LOW,
            evidence_refs=(
                ProposedEvidenceRef(chunk_id=uuid4(), relation=EvidenceRelation.SUPPORTS),
            ),
            window="2026-Q3",
            grain="quarterly",
            timezone="UTC",
        )
        assert claim.claim_type == ClaimType.RECOMMENDATION

    def test_calculation_claim_requires_metric_request_id(self) -> None:
        with pytest.raises(ValidationError, match="calculation claim requires"):
            ProposedClaim(
                claim_type=ClaimType.CALCULATION,
                statement="Revenue grew 15%",
                subject_entity_ids=[],
                metric_request_id=None,
                event_time_start=None,
                event_time_end=None,
                confidence_level=ConfidenceLevel.MEDIUM,
                evidence_refs=(
                    ProposedEvidenceRef(chunk_id=uuid4(), relation=EvidenceRelation.SUPPORTS),
                ),
                window="2026-Q1",
                grain="quarterly",
                timezone="UTC",
            )

    def test_high_confidence_requires_two_sources(self) -> None:
        with pytest.raises(ValidationError, match="at least two exact evidence"):
            ProposedClaim(
                claim_type=ClaimType.FACT,
                statement="One source is not enough for HIGH confidence",
                subject_entity_ids=[],
                metric_request_id=None,
                event_time_start=None,
                event_time_end=None,
                confidence_level=ConfidenceLevel.HIGH,
                evidence_refs=(
                    ProposedEvidenceRef(chunk_id=uuid4(), relation=EvidenceRelation.SUPPORTS),
                ),
                window="2026-Q1",
                grain="quarterly",
                timezone="UTC",
            )

    def test_insufficient_confidence_cannot_cite_sources(self) -> None:
        with pytest.raises(ValidationError, match="INSUFFICIENT confidence cannot cite"):
            ProposedClaim(
                claim_type=ClaimType.INFERENCE,
                statement="No data to support this",
                subject_entity_ids=[],
                metric_request_id=None,
                event_time_start=None,
                event_time_end=None,
                confidence_level=ConfidenceLevel.INSUFFICIENT,
                evidence_refs=(
                    ProposedEvidenceRef(chunk_id=uuid4(), relation=EvidenceRelation.SUPPORTS),
                ),
                window="2026-Q1",
                grain="quarterly",
                timezone="UTC",
            )

    def test_non_insufficient_requires_at_least_one_source(self) -> None:
        with pytest.raises(ValidationError, match="at least one exact evidence"):
            ProposedClaim(
                claim_type=ClaimType.FACT,
                statement="No sources cited",
                subject_entity_ids=[],
                metric_request_id=None,
                event_time_start=None,
                event_time_end=None,
                confidence_level=ConfidenceLevel.MEDIUM,
                evidence_refs=(),
                window="2026-Q1",
                grain="quarterly",
                timezone="UTC",
            )

    def test_event_time_end_before_start(self) -> None:
        now = datetime.now(UTC)
        with pytest.raises(ValidationError, match="event_time_end cannot be earlier"):
            ProposedClaim(
                claim_type=ClaimType.FACT,
                statement="Bad time range",
                subject_entity_ids=[],
                metric_request_id=None,
                event_time_start=now,
                event_time_end=now - timedelta(days=1),
                confidence_level=ConfidenceLevel.LOW,
                evidence_refs=(
                    ProposedEvidenceRef(chunk_id=uuid4(), relation=EvidenceRelation.SUPPORTS),
                ),
                window="2026-Q2",
                grain="quarterly",
                timezone="UTC",
            )


class TestWorkerInputContracts:
    def test_rejects_unknown_claim_type_in_required_output(self) -> None:
        with pytest.raises(ValidationError, match="contains unknown type"):
            WorkerInput(
                task_id=uuid4(),
                subquestion_id=uuid4(),
                objective="Test",
                allowed_source_ids=(uuid4(),),
                source_budget=1,
                model_budget=_make_model_budget(),
                required_output_claim_types=("forecast",),
            )

    def test_rejects_negative_source_budget(self) -> None:
        with pytest.raises(ValidationError):
            _make_worker_input(source_budget=-1)

    def test_accepts_zero_source_budget(self) -> None:
        wi = _make_worker_input(source_budget=0)
        assert wi.source_budget == 0

    def test_rejects_negative_model_cost(self) -> None:
        with pytest.raises(ValidationError):
            _make_worker_input(
                model_budget=ModelBudget(
                    max_input_tokens=1000,
                    max_output_tokens=500,
                    max_cost_usd=Decimal("-0.01"),
                    max_wall_seconds=60,
                )
            )

    def test_valid_input_passes(self) -> None:
        wi = _make_worker_input()
        assert wi.task_id is not None
        assert wi.source_budget == 5


class TestWorkerOutputContracts:
    def test_output_without_evidence_needs_missing_or_stop(self) -> None:
        with pytest.raises(ValidationError):
            WorkerOutput(
                worker_run_id=uuid4(),
                task_id=uuid4(),
                subquestion_id=uuid4(),
                observations=(),
                metric_requests=(),
                proposed_claims=(),
                missing_evidence=(),
                contradictions=(),
                stop_reason="",
            )

    def test_output_with_evidence_requires_valid_stop_reason(self) -> None:
        task_id = uuid4()
        obs = Observation(**{**_make_observation().model_dump(), "task_id": task_id})
        with pytest.raises(ValidationError):
            WorkerOutput(
                worker_run_id=uuid4(),
                task_id=task_id,
                subquestion_id=uuid4(),
                observations=(obs,),
                metric_requests=(),
                proposed_claims=(),
                missing_evidence=(),
                contradictions=(),
                stop_reason="invalid_stop",
            )

    def test_output_with_missing_evidence_valid(self) -> None:
        gap = EvidenceGap(
            gap_id=uuid4(),
            tenant_key="test-tenant",
            task_id=uuid4(),
            subquestion_id=uuid4(),
            description="No data available",
            caused_by="NO_DATA",
        )
        kw = WorkerOutput(
            worker_run_id=uuid4(),
            task_id=gap.task_id,
            subquestion_id=gap.subquestion_id,
            observations=(),
            metric_requests=(),
            proposed_claims=(),
            missing_evidence=(gap,),
            contradictions=(),
            stop_reason="no_data",
        )
        assert kw.missing_evidence[0].caused_by == "NO_DATA"


class TestEvidenceGapContracts:
    def test_gap_creation(self) -> None:
        gap = EvidenceGap(
            gap_id=uuid4(),
            tenant_key="test-tenant",
            task_id=uuid4(),
            subquestion_id=uuid4(),
            description="Source unavailable for competitor analysis",
            caused_by="SOURCE_UNAVAILABLE",
        )
        assert gap.caused_by == "SOURCE_UNAVAILABLE"


class TestContradictionContracts:
    def test_contradiction_creation(self) -> None:
        c = Contradiction(
            contradiction_id=uuid4(),
            tenant_key="test-tenant",
            task_id=uuid4(),
            subquestion_id=uuid4(),
            claim_id_a=uuid4(),
            claim_id_b=uuid4(),
            dimension="revenue",
        )
        assert c.dimension == "revenue"


class TestChannelRadarExecution:
    @pytest.mark.asyncio
    async def test_public_execute_uses_exact_channel_material(self) -> None:
        material = _material(content_text="Channel share increased in the exact window")
        replay = _Replay()
        gateway = _Gateway(replay, _draft(material.chunk_id))
        worker = ChannelRadarWorker(
            evidence_reader=_EvidenceReader((material,)),
            model_gateway=gateway,
            typed_output_replay=replay,
        )

        output = await worker.execute(_input((material,)), _context())

        assert output.observations[0].chunk_id == material.chunk_id
        assert output.observations[0].source_id == material.source_id
        assert output.proposed_claims[0].claim_type is ClaimType.FACT
        assert worker.worker_name == "channel_radar"
        assert gateway.calls[0].prompt_template_version == (
            "m1a-channel-radar-prompt-v1"
        )
        assert gateway.calls[0].output_schema_version == "m1a-channel-radar-draft-v1"
        assert gateway.output_types[0].__name__ == "ChannelRadarDraft"

    @pytest.mark.asyncio
    async def test_invalid_channel_domain_draft_fails_closed(self) -> None:
        material = _material()
        payload = _draft(material.chunk_id)
        payload["channel_signal_kind"] = "invented_forecast"
        replay = _Replay()
        worker = ChannelRadarWorker(
            evidence_reader=_EvidenceReader((material,)),
            model_gateway=_Gateway(replay, payload),
            typed_output_replay=replay,
        )

        with pytest.raises(ValueError, match="WORKER_DRAFT_INVALID"):
            await worker.execute(_input((material,)), _context())

    @pytest.mark.asyncio
    async def test_public_execute_rejects_unrequested_claim_type(self) -> None:
        material = _material()
        payload = _draft(material.chunk_id)
        replay = _Replay()
        worker = ChannelRadarWorker(
            evidence_reader=_EvidenceReader((material,)),
            model_gateway=_Gateway(replay, payload),
            typed_output_replay=replay,
        )

        with pytest.raises(WorkerDraftError, match="WORKER_DRAFT_INVALID") as error:
            await worker.execute(
                _input((material,), required_output_claim_types=("inference",)),
                _context(),
            )

        assert "required output Claim types" in error.value.detail

    @pytest.mark.asyncio
    async def test_public_execute_enforces_channel_metric_semantics(self) -> None:
        material = _material()
        payload = _draft(material.chunk_id)
        payload["proposed_claims"][0]["semantics"] = {
            "kind": "trend",
            "period_count": 2,
        }
        replay = _Replay()
        worker = ChannelRadarWorker(
            evidence_reader=_EvidenceReader((material,)),
            model_gateway=_Gateway(replay, payload),
            typed_output_replay=replay,
        )

        with pytest.raises(WorkerDraftError, match="WORKER_DRAFT_INVALID"):
            await worker.execute(_input((material,)), _context())


class TestChannelRadarTrendRules:
    def test_two_periods_cannot_establish_trend(self) -> None:
        worker = _wired(ChannelRadarWorker)
        with pytest.raises(ValueError, match="at least 3 periods"):
            worker._reject_trend_from_two_periods(2)
        worker._reject_trend_from_two_periods(3)

    def test_sum_followers_never_reach(self) -> None:
        with pytest.raises(ValidationError, match="potential audience"):
            ChannelReachSemantics(
                kind="reach",
                reach_basis="direct_reach",
                aggregation="sum_follower_counts",
            )

    def test_sum_followers_valid_for_audience_sum(self) -> None:
        semantics = ChannelReachSemantics(
            kind="reach",
            reach_basis="potential_audience",
            aggregation="sum_follower_counts",
        )
        assert semantics.reach_basis == "potential_audience"

    def test_mean_without_median_or_topk_rejected(self) -> None:
        worker = _wired(ChannelRadarWorker)
        mean_only = [_make_metric_request()]
        with pytest.raises(ValueError, match="mean without median or top-k"):
            worker._reject_mean_without_median_or_topk(mean_only)

    def test_mean_with_median_passes(self) -> None:
        worker = _wired(ChannelRadarWorker)
        requests = [_make_metric_request(), _make_metric_request(MetricOperation.MEDIAN)]
        worker._reject_mean_without_median_or_topk(requests)

    def test_mean_with_topk_share_passes(self) -> None:
        worker = _wired(ChannelRadarWorker)
        requests = [
            _make_metric_request(),
            _make_metric_request(MetricOperation.TOP_K_SHARE, top_k=1),
        ]
        worker._reject_mean_without_median_or_topk(requests)


class TestVocJtbdCoverageRules:
    def test_coverage_is_classified_over_total(self) -> None:
        worker = _wired(VocJtbdWorker)
        coverage = worker.assert_coverage_rule(193, 364)
        assert coverage == pytest.approx(193 / 364)

    def test_multi_label_totals_rejected_as_denominator(self) -> None:
        worker = _wired(VocJtbdWorker)
        multi_label_sum = 297
        with pytest.raises(ValueError, match="multi-label"):
            worker.assert_coverage_rule(193, 364, misused_denominator=multi_label_sum)

    def test_total_zero_raises_error(self) -> None:
        worker = _wired(VocJtbdWorker)
        with pytest.raises(ValueError, match="total must be positive"):
            worker.assert_coverage_rule(0, 0)

    def test_single_anecdote_cannot_produce_above_low(self) -> None:
        worker = _wired(VocJtbdWorker)
        result_low = worker.assert_single_anecdote_confidence(1)
        assert result_low is ConfidenceLevel.LOW
        result_med = worker.assert_single_anecdote_confidence(2)
        assert result_med is ConfidenceLevel.MEDIUM


class TestVocJtbdWorkerExecution:
    @pytest.mark.asyncio
    async def test_public_execute_uses_exact_voc_material(self) -> None:
        material = _material(content_text="Customers report onboarding friction")
        payload = _draft(material.chunk_id)
        payload["voc_signal_kind"] = "pain_point"
        del payload["channel_signal_kind"]
        payload["proposed_claims"][0].update(
            {
                "claim_type": "inference",
                "statement": "Onboarding friction appears in the exact VOC material.",
                "semantics": {"kind": "pain_point", "source_count": 1},
            }
        )
        replay = _Replay()
        gateway = _Gateway(replay, payload)
        worker = VocJtbdWorker(
            evidence_reader=_EvidenceReader((material,)),
            model_gateway=gateway,
            typed_output_replay=replay,
        )

        output = await worker.execute(
            _input((material,), required_output_claim_types=("inference",)),
            _context(),
        )

        assert output.observations[0].chunk_id == material.chunk_id
        assert output.proposed_claims[0].claim_type is ClaimType.INFERENCE
        assert "onboarding" in output.proposed_claims[0].statement.lower()
        assert worker.worker_name == "voc_jtbd"
        assert gateway.calls[0].prompt_template_version == "m1a-voc-jtbd-prompt-v1"
        assert gateway.calls[0].output_schema_version == "m1a-voc-jtbd-draft-v1"
        assert gateway.output_types[0].__name__ == "VocJtbdDraft"

    @pytest.mark.asyncio
    async def test_invalid_voc_domain_draft_fails_closed(self) -> None:
        material = _material()
        payload = _draft(material.chunk_id)
        payload["voc_signal_kind"] = "demographic_profile"
        del payload["channel_signal_kind"]
        replay = _Replay()
        worker = VocJtbdWorker(
            evidence_reader=_EvidenceReader((material,)),
            model_gateway=_Gateway(replay, payload),
            typed_output_replay=replay,
        )

        with pytest.raises(ValueError, match="WORKER_DRAFT_INVALID"):
            await worker.execute(
                _input((material,), required_output_claim_types=("inference",)),
                _context(),
            )

    @pytest.mark.asyncio
    async def test_public_execute_requires_gap_for_unavailable_voc_metric(self) -> None:
        material = _material()
        payload = _draft(material.chunk_id)
        payload["voc_signal_kind"] = "metric"
        del payload["channel_signal_kind"]
        payload["proposed_claims"][0]["claim_type"] = "inference"
        payload["proposed_claims"][0]["semantics"] = {
            "kind": "metric",
            "metric_label": "linkedin_sov",
            "availability": "unavailable",
            "gap_ordinal": 0,
        }
        replay = _Replay()
        worker = VocJtbdWorker(
            evidence_reader=_EvidenceReader((material,)),
            model_gateway=_Gateway(replay, payload),
            typed_output_replay=replay,
        )

        with pytest.raises(WorkerDraftError, match="WORKER_DRAFT_INVALID") as error:
            await worker.execute(
                _input((material,), required_output_claim_types=("inference",)),
                _context(),
            )

        assert "exact EvidenceGap ordinal" in error.value.detail

    @pytest.mark.asyncio
    async def test_public_execute_pseudonymizes_voc_before_typed_audit(self) -> None:
        raw_email = "analyst@example.com"
        raw_handle = "@support_user"
        material = _material(content_text=f"Contact {raw_email} via {raw_handle}")
        payload = _draft(material.chunk_id)
        payload["voc_signal_kind"] = "pain_point"
        del payload["channel_signal_kind"]
        payload["observations"][0]["statement"] = (
            f"{raw_email} reported friction to {raw_handle}."
        )
        payload["proposed_claims"][0].update(
            {
                "claim_type": "inference",
                "statement": f"{raw_email} and {raw_handle} reported friction.",
                "semantics": {"kind": "pain_point", "source_count": 1},
            }
        )

        class AuditSink:
            def __init__(self) -> None:
                self.audits: list[ModelInvocationAudit] = []

            async def record(self, audit: ModelInvocationAudit) -> None:
                self.audits.append(audit)

        sink = AuditSink()

        def handler(_: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                json={
                    "model": "m1a-worker-structured@revision-a",
                    "choices": [
                        {"message": {"content": json.dumps(payload)}}
                    ],
                    "usage": {
                        "prompt_tokens": 10,
                        "completion_tokens": 4,
                        "total_tokens": 14,
                    },
                },
            )

        replay = _Replay()
        async with httpx.AsyncClient(
            base_url="https://approved-model.example.test",
            transport=httpx.MockTransport(handler),
        ) as client:
            gateway = OpenAICompatibleModelGateway(
                client=client,
                api_key=SecretStr("test-key"),
                provider="approved-provider",
                input_cost_per_million_usd=Decimal("1"),
                output_cost_per_million_usd=Decimal("1"),
                audit_sink=sink,
            )
            output = await VocJtbdWorker(
                evidence_reader=_EvidenceReader((material,)),
                model_gateway=gateway,
                typed_output_replay=replay,
            ).execute(
                _input((material,), required_output_claim_types=("inference",)),
                _context(),
            )

        assert len(sink.audits) == 1
        typed_output = sink.audits[0].typed_output
        assert typed_output is not None
        typed_rendered = typed_output.model_dump_json()
        output_rendered = output.model_dump_json()
        downstream_rendered = json.dumps(
            {
                "ledger": output.model_dump(mode="json"),
                "dossier": {
                    "claim_summaries": [
                        claim.statement for claim in output.proposed_claims
                    ]
                },
            },
            sort_keys=True,
        )
        for raw_identifier in (raw_email, raw_handle):
            assert raw_identifier not in typed_rendered
            assert raw_identifier not in output_rendered
            assert raw_identifier not in downstream_rendered
        typed_pseudonyms = set(
            re.findall(r"\[VOC-PII:[0-9a-f]{12}\]", typed_rendered)
        )
        assert len(typed_pseudonyms) == 2
        assert typed_pseudonyms.issubset(
            set(re.findall(r"\[VOC-PII:[0-9a-f]{12}\]", output_rendered))
        )

    @pytest.mark.asyncio
    async def test_typed_replay_applies_same_voc_pseudonyms(self) -> None:
        raw_email = "analyst@example.com"
        raw_handle = "@support_user"
        material = _material()
        payload = _draft(material.chunk_id)
        payload["voc_signal_kind"] = "pain_point"
        del payload["channel_signal_kind"]
        payload["observations"][0]["statement"] = (
            f"{raw_email} reported friction to {raw_handle}."
        )
        payload["proposed_claims"][0].update(
            {
                "claim_type": "inference",
                "statement": f"{raw_email} and {raw_handle} reported friction.",
                "semantics": {"kind": "pain_point", "source_count": 1},
            }
        )
        replay = _Replay()
        gateway = _Gateway(replay, payload)
        worker_input = _input(
            (material,),
            required_output_claim_types=("inference",),
        )
        context = _context()
        worker = VocJtbdWorker(
            evidence_reader=_EvidenceReader((material,)),
            model_gateway=gateway,
            typed_output_replay=replay,
        )

        first = await worker.execute(worker_input, context)
        replay.payload_by_request[context.worker_run_id] = payload
        second = await worker.execute(worker_input, context)

        assert len(gateway.calls) == 1
        assert first == second
        replayed = second.model_dump_json()
        assert raw_email not in replayed
        assert raw_handle not in replayed
        assert len(set(re.findall(r"\[VOC-PII:[0-9a-f]{12}\]", replayed))) == 2

    def test_detects_raw_pii_before_draft_publication(self) -> None:
        worker = _wired(VocJtbdWorker)
        assert worker._scan_for_pii("User @john_doe123 reported issue") == [
            "@john_doe123"
        ]

    def test_pseudonymize_removes_pii(self) -> None:
        worker = _wired(VocJtbdWorker)
        result = worker._pseudonymize("Contact @user123 or user@example.com")
        assert "@user123" not in result
        assert "user@example.com" not in result
        assert len(set(re.findall(r"\[VOC-PII:[0-9a-f]{12}\]", result))) == 2

    def test_no_pii_input_requires_no_redaction(self) -> None:
        worker = _wired(VocJtbdWorker)
        text = "The onboarding flow is confusing for new users"
        assert worker._scan_for_pii(text) == []
        assert worker._pseudonymize(text) == text
