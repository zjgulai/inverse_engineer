from __future__ import annotations

from collections.abc import Callable
from typing import Any
from uuid import UUID, uuid4

import pytest

from app.models.contracts import ModelRequest
from app.workers.base import WorkerDraftError
from app.workers.channel_radar import ChannelRadarWorker
from app.workers.competitor_research import CompetitorResearchWorker
from app.workers.content_analysis import ContentAnalysisWorker
from app.workers.contracts import WorkerStructuredDraft
from app.workers.voc_jtbd import VocJtbdWorker
from tests.integration.workers.test_worker_evidence_pipeline import (
    _context,
    _EvidenceReader,
    _input,
    _material,
)


class _Replay:
    async def load(
        self,
        request: ModelRequest,
        output_type: type[WorkerStructuredDraft],
        *,
        execution_spec_hash: str | None = None,
        context_validator: Callable[
            [WorkerStructuredDraft], WorkerStructuredDraft
        ]
        | None = None,
    ) -> WorkerStructuredDraft | None:
        del request, output_type, execution_spec_hash, context_validator
        return None


class _Gateway:
    def __init__(self, payload: dict[str, Any]) -> None:
        self.payload = payload
        self.typed_audit_writes = 0

    async def generate_structured(
        self,
        request: ModelRequest,
        output_type: type[WorkerStructuredDraft],
        *,
        execution_spec_hash: str | None = None,
        context_validator: Callable[
            [WorkerStructuredDraft], WorkerStructuredDraft
        ]
        | None = None,
    ) -> WorkerStructuredDraft:
        del request, execution_spec_hash
        draft = output_type.model_validate(self.payload)
        validated = context_validator(draft) if context_validator is not None else draft
        self.typed_audit_writes += 1
        return validated


def _claim(
    chunk_id: UUID,
    *,
    claim_type: str,
    semantics: dict[str, Any] | None,
) -> dict[str, Any]:
    claim: dict[str, Any] = {
        "claim_type": claim_type,
        "statement": "Bounded semantic assertion from exact evidence.",
        "confidence_level": "low",
        "evidence_chunk_ids": [str(chunk_id)],
        "referenced_prior_claim_ids": [],
        "worker_note": "Typed coordinates are authoritative.",
    }
    if semantics is not None:
        claim["semantics"] = semantics
    return claim


def _payload(
    chunk_id: UUID,
    *,
    domain_field: str,
    domain_value: str,
    claims: list[dict[str, Any]],
    gaps: list[dict[str, str]] | None = None,
) -> dict[str, Any]:
    return {
        domain_field: domain_value,
        "observations": (
            [{"chunk_id": str(chunk_id), "statement": "Exact evidence."}]
            if claims
            else []
        ),
        "proposed_claims": claims,
        "missing_evidence": gaps or [],
        "counterevidence_reviews": [],
    }


async def _execute(
    worker_type: type[
        ChannelRadarWorker
        | VocJtbdWorker
        | CompetitorResearchWorker
        | ContentAnalysisWorker
    ],
    material: Any,
    payload: dict[str, Any],
    *,
    required_claim_types: tuple[str, ...],
) -> Any:
    replay = _Replay()
    worker = worker_type(
        evidence_reader=_EvidenceReader((material,)),
        model_gateway=_Gateway(payload),
        typed_output_replay=replay,
    )
    return await worker.execute(
        _input(
            (material,),
            required_output_claim_types=required_claim_types,
        ),
        _context(),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("worker_type", "domain_field", "domain_value", "semantics"),
    (
        (
            ChannelRadarWorker,
            "channel_signal_kind",
            "rhythm",
            {"kind": "anomaly", "window": "2026-Q1"},
        ),
        (
            VocJtbdWorker,
            "voc_signal_kind",
            "pain_point",
            {"kind": "scenario", "source_count": 1},
        ),
        (
            CompetitorResearchWorker,
            "competitor_signal_kind",
            "action",
            {
                "kind": "organization_signal",
                "signal_type": "job_listing",
                "org_scope": "team_level",
                "epistemic_scope": "organization_signal_only",
                "assertion_scope": "organization_signal",
            },
        ),
        (
            ContentAnalysisWorker,
            "content_signal_kind",
            "hook",
            {"kind": "theme", "platform": "tiktok"},
        ),
    ),
)
async def test_public_execute_rejects_claim_semantics_mismatched_to_domain_operation(
    worker_type: type[Any],
    domain_field: str,
    domain_value: str,
    semantics: dict[str, Any],
) -> None:
    material = _material()
    payload = _payload(
        material.chunk_id,
        domain_field=domain_field,
        domain_value=domain_value,
        claims=[_claim(material.chunk_id, claim_type="fact", semantics=semantics)],
    )

    with pytest.raises(WorkerDraftError, match="WORKER_DRAFT_INVALID"):
        await _execute(
            worker_type,
            material,
            payload,
            required_claim_types=("fact",),
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("worker_type", "domain_field", "domain_value"),
    (
        (ChannelRadarWorker, "channel_signal_kind", "rhythm"),
        (VocJtbdWorker, "voc_signal_kind", "pain_point"),
        (CompetitorResearchWorker, "competitor_signal_kind", "action"),
        (ContentAnalysisWorker, "content_signal_kind", "hook"),
    ),
)
async def test_nonempty_domain_claim_cannot_omit_semantic_coordinates(
    worker_type: type[Any],
    domain_field: str,
    domain_value: str,
) -> None:
    material = _material()
    payload = _payload(
        material.chunk_id,
        domain_field=domain_field,
        domain_value=domain_value,
        claims=[_claim(material.chunk_id, claim_type="fact", semantics=None)],
    )

    with pytest.raises(WorkerDraftError, match="WORKER_DRAFT_INVALID"):
        await _execute(
            worker_type,
            material,
            payload,
            required_claim_types=("fact",),
        )


@pytest.mark.asyncio
async def test_channel_reach_uses_bounded_aggregation_not_statement_keywords() -> None:
    material = _material()
    valid = _payload(
        material.chunk_id,
        domain_field="channel_signal_kind",
        domain_value="reach",
        claims=[
            _claim(
                material.chunk_id,
                claim_type="fact",
                semantics={
                    "kind": "reach",
                    "reach_basis": "potential_audience",
                    "aggregation": "sum_follower_counts",
                },
            )
        ],
    )
    output = await _execute(
        ChannelRadarWorker,
        material,
        valid,
        required_claim_types=("fact",),
    )
    assert len(output.proposed_claims) == 1

    invalid = valid.copy()
    invalid["proposed_claims"] = [
        _claim(
            material.chunk_id,
            claim_type="fact",
            semantics={
                "kind": "reach",
                "reach_basis": "direct_reach",
                "aggregation": "sum_follower_counts",
            },
        )
    ]
    with pytest.raises(WorkerDraftError, match="WORKER_DRAFT_INVALID"):
        await _execute(
            ChannelRadarWorker,
            material,
            invalid,
            required_claim_types=("fact",),
        )


@pytest.mark.asyncio
async def test_voc_unavailable_metric_requires_the_exact_draft_gap() -> None:
    material = _material()
    payload = _payload(
        material.chunk_id,
        domain_field="voc_signal_kind",
        domain_value="metric",
        claims=[
            _claim(
                material.chunk_id,
                claim_type="fact",
                semantics={
                    "kind": "metric",
                    "metric_label": "linkedin_sov",
                    "availability": "unavailable",
                    "gap_ordinal": 0,
                },
            )
        ],
    )

    with pytest.raises(WorkerDraftError, match="WORKER_DRAFT_INVALID"):
        await _execute(
            VocJtbdWorker,
            material,
            payload,
            required_claim_types=("fact",),
        )

    payload["missing_evidence"] = [
        {
            "description": "linkedin_sov is unavailable from exact evidence.",
            "caused_by": "SOURCE_UNAVAILABLE",
        }
    ]
    output = await _execute(
        VocJtbdWorker,
        material,
        payload,
        required_claim_types=("fact",),
    )
    assert len(output.missing_evidence) == 1


@pytest.mark.asyncio
async def test_competitor_job_listing_uses_bounded_assertion_scope() -> None:
    material = _material()
    valid = _payload(
        material.chunk_id,
        domain_field="competitor_signal_kind",
        domain_value="organization_signal",
        claims=[
            _claim(
                material.chunk_id,
                claim_type="fact",
                semantics={
                    "kind": "organization_signal",
                    "signal_type": "job_listing",
                    "org_scope": "team_level",
                    "epistemic_scope": "organization_signal_only",
                    "assertion_scope": "organization_signal",
                },
            )
        ],
    )
    output = await _execute(
        CompetitorResearchWorker,
        material,
        valid,
        required_claim_types=("fact",),
    )
    assert len(output.proposed_claims) == 1

    invalid = valid.copy()
    invalid["proposed_claims"] = [
        _claim(
            material.chunk_id,
            claim_type="inference",
            semantics={
                "kind": "organization_signal",
                "signal_type": "job_listing",
                "org_scope": "team_level",
                "epistemic_scope": "organization_signal_only",
                "assertion_scope": "strategy",
            },
        )
    ]
    with pytest.raises(WorkerDraftError, match="WORKER_DRAFT_INVALID"):
        await _execute(
            CompetitorResearchWorker,
            material,
            invalid,
            required_claim_types=("inference",),
        )


@pytest.mark.asyncio
async def test_nonempty_actual_claim_type_set_must_exactly_match_requested_set() -> None:
    material = _material()
    payload = _payload(
        material.chunk_id,
        domain_field="competitor_signal_kind",
        domain_value="action",
        claims=[
            _claim(
                material.chunk_id,
                claim_type="fact",
                semantics={"kind": "action", "entity": "Competitor A"},
            )
        ],
    )

    with pytest.raises(WorkerDraftError, match="WORKER_DRAFT_INVALID") as error:
        await _execute(
            CompetitorResearchWorker,
            material,
            payload,
            required_claim_types=("fact", "inference"),
        )
    assert "exactly match" in error.value.detail


@pytest.mark.asyncio
async def test_gap_only_draft_may_have_zero_claims() -> None:
    material = _material()
    payload = _payload(
        material.chunk_id,
        domain_field="competitor_signal_kind",
        domain_value="action",
        claims=[],
        gaps=[
            {
                "description": "No exact competitor fact was available.",
                "caused_by": "NO_DATA",
            }
        ],
    )

    output = await _execute(
        CompetitorResearchWorker,
        material,
        payload,
        required_claim_types=("fact", "inference"),
    )
    assert output.proposed_claims == ()
    assert len(output.missing_evidence) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("worker_type", "domain_field", "domain_value", "required_claim_types"),
    (
        (ChannelRadarWorker, "channel_signal_kind", "rhythm", ("fact",)),
        (VocJtbdWorker, "voc_signal_kind", "pain_point", ("fact",)),
        (
            CompetitorResearchWorker,
            "competitor_signal_kind",
            "action",
            ("fact", "inference"),
        ),
        (
            ContentAnalysisWorker,
            "content_signal_kind",
            "hook",
            ("fact", "inference"),
        ),
    ),
)
@pytest.mark.parametrize("observation_only", (False, True))
async def test_domain_draft_requires_claim_or_explicit_gap_before_typed_audit(
    worker_type: type[Any],
    domain_field: str,
    domain_value: str,
    required_claim_types: tuple[str, ...],
    observation_only: bool,
) -> None:
    material = _material()
    payload = _payload(
        material.chunk_id,
        domain_field=domain_field,
        domain_value=domain_value,
        claims=[],
    )
    if observation_only:
        payload["observations"] = [
            {"chunk_id": str(material.chunk_id), "statement": "Exact evidence."}
        ]
    gateway = _Gateway(payload)
    worker = worker_type(
        evidence_reader=_EvidenceReader((material,)),
        model_gateway=gateway,
        typed_output_replay=_Replay(),
    )

    with pytest.raises(WorkerDraftError, match="WORKER_DRAFT_INVALID"):
        await worker.execute(
            _input(
                (material,),
                required_output_claim_types=required_claim_types,
            ),
            _context(),
        )

    assert gateway.typed_audit_writes == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "relationship_case",
    ("unknown", "duplicate", "other_claim"),
)
async def test_competitor_relationship_evidence_is_unique_same_claim_subset(
    relationship_case: str,
) -> None:
    primary = _material()
    secondary = _material()
    relationship_chunk_ids = {
        "unknown": [str(uuid4())],
        "duplicate": [str(primary.chunk_id), str(primary.chunk_id)],
        "other_claim": [str(secondary.chunk_id)],
    }[relationship_case]
    claims = [
        _claim(
            primary.chunk_id,
            claim_type="fact",
            semantics={
                "kind": "action",
                "entity": "Competitor A",
                "parent_entity": "Parent A",
                "sub_brand": "Brand A",
                "relationship_evidence_chunk_ids": relationship_chunk_ids,
            },
        )
    ]
    if relationship_case == "other_claim":
        claims.append(
            _claim(
                secondary.chunk_id,
                claim_type="fact",
                semantics={"kind": "action", "entity": "Competitor B"},
            )
        )
    payload = _payload(
        primary.chunk_id,
        domain_field="competitor_signal_kind",
        domain_value="action",
        claims=claims,
    )
    payload["observations"] = [
        {"chunk_id": str(primary.chunk_id), "statement": "Primary evidence."},
        {"chunk_id": str(secondary.chunk_id), "statement": "Secondary evidence."},
    ]
    gateway = _Gateway(payload)
    worker = CompetitorResearchWorker(
        evidence_reader=_EvidenceReader((primary, secondary)),
        model_gateway=gateway,
        typed_output_replay=_Replay(),
    )

    with pytest.raises(WorkerDraftError, match="WORKER_DRAFT_INVALID"):
        await worker.execute(
            _input(
                (primary, secondary),
                required_output_claim_types=("fact",),
            ),
            _context(),
        )

    assert gateway.typed_audit_writes == 0
