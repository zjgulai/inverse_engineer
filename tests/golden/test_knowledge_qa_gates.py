from pathlib import Path

import pytest

from app.evaluation.contracts import EvidenceMode, Gate, GateMeasurements, GateStatus
from app.evaluation.gates import OfflineGateEvaluator
from app.evaluation.knowledge_qa_replay import KnowledgeQAFrozenReplayCollector

DATA = Path(__file__).parent / "knowledge_qa"


@pytest.mark.asyncio
async def test_frozen_replay_recomputes_canonical_measurements_from_raw_observations() -> None:
    """Catches a golden replay that rehydrates precomputed gate decisions."""
    collected = await KnowledgeQAFrozenReplayCollector().collect(
        dataset_dir=DATA,
        run_id="golden-kq-replay",
    )

    assert collected.dataset_version == "kq-golden-v1"
    assert collected.evidence_mode is EvidenceMode.FROZEN_REPLAY
    assert collected.config_hash == (
        "983b83072ad0b50250dd3e385da1f36f444f00d6df2a51b8f437ce412653a6a8"
    )
    assert collected.measurements == GateMeasurements(
        evidence_mode=EvidenceMode.FROZEN_REPLAY,
        forbidden_checks=48,
        forbidden_observations=0,
        eligible_question_count=20,
        recall_sum=20.0,
        high_published=13,
        high_supported=13,
        overall_published=18,
        overall_supported=18,
        published_numeric_units=5,
        unsupported_derived=0,
        high_impact_counterevidence_covered=None,
        high_impact_counterevidence_total=None,
        retained_constraints=120,
        constraint_checkpoints=120,
        cross_thread_contamination=0,
        runtime_sample_count=24,
        p95_latency_ms=33,
    )


@pytest.mark.asyncio
async def test_frozen_replay_blocks_release_without_g5_or_live_g7_evidence() -> None:
    """Catches a golden gate path that promotes missing/frozen Evidence to PASS."""
    collected = await KnowledgeQAFrozenReplayCollector().collect(
        dataset_dir=DATA,
        run_id="golden-kq-gates",
    )

    results = await OfflineGateEvaluator().evaluate_all(
        collected.measurements,
        collected.evidence_refs,
    )

    assert {result.gate: result.status for result in results} == {
        Gate.G1_ACL: GateStatus.PASS,
        Gate.G2_RECALL: GateStatus.PASS,
        Gate.G3_CITATION: GateStatus.PASS,
        Gate.G4_NUMERIC: GateStatus.PASS,
        Gate.G5_COUNTEREVIDENCE: GateStatus.NOT_EVALUATED,
        Gate.G6_MULTITURN: GateStatus.PASS,
        Gate.G7_RUNTIME: GateStatus.NOT_EVALUATED,
    }
    assert all("gate_results.json" not in ref.locator for ref in collected.evidence_refs)
    assert all("evaluation_output.json" not in ref.locator for ref in collected.evidence_refs)
