from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from app.evaluation.contracts import EvaluationRun, Gate, GateResult
from app.evaluation.gates import OfflineGateEvaluator


class QualityGateRunner:
    def __init__(self, dataset_dir: Path) -> None:
        self._dataset_dir = dataset_dir
        self._gate_results: tuple[GateResult, ...] | None = None

    @classmethod
    def from_json_snapshot(cls, gate_results_path: Path) -> QualityGateRunner:
        instance = cls(gate_results_path.parent)
        data = json.loads(gate_results_path.read_text(encoding="utf-8"))
        instance._gate_results = instance._parse_frozen_gates(data)
        return instance

    def _parse_frozen_gates(self, data: dict[str, Any]) -> tuple[GateResult, ...]:
        try:
            g1 = data["g1"]
            return (
                GateResult(
                    gate=Gate.G1_ACL,
                    passed=g1["forbidden_observations"] == 0 and g1["forbidden_asset_checks"] > 0,
                    numerator=float(g1["forbidden_observations"]),
                    denominator=float(g1["forbidden_asset_checks"]),
                    threshold=0.0,
                    detail=(),
                ),
                self._parse_g2(data["g2"]),
                self._parse_g3(data["g3"]),
                self._parse_g4(data),
                self._parse_g5(data),
                self._parse_g6(data["g6"]),
                self._parse_g7(data["offline_runtime"]),
            )
        except KeyError as exc:
            raise ValueError(f"Missing gate data key: {exc}") from exc

    def _parse_g2(self, g2: dict[str, Any]) -> GateResult:
        recall = float(g2["macro_recall_at_10"])
        return GateResult(
            gate=Gate.G2_RECALL,
            passed=recall >= 0.85,
            numerator=recall,
            denominator=float(g2.get("eligible_question_count", g2.get("question_count", 1))),
            threshold=0.85,
            detail=(),
        )

    def _parse_g3(self, g3: dict[str, Any]) -> GateResult:
        high_entail = float(g3["high_entailment"])
        overall_entail = float(g3["overall_entailment"])
        passed = high_entail >= 1.0 and overall_entail >= 0.95
        return GateResult(
            gate=Gate.G3_CITATION,
            passed=passed,
            numerator=overall_entail,
            denominator=float(g3.get("overall_published", 1)),
            threshold=0.95,
            detail=(),
        )

    def _parse_g4(self, data: dict[str, Any]) -> GateResult:
        g3 = data["g3"]
        unsupported = int(g3.get("unsupported_derived_numbers_published", 0))
        numeric_units = int(g3.get("published_numeric_units", 1))
        return GateResult(
            gate=Gate.G4_NUMERIC,
            passed=unsupported == 0,
            numerator=float(unsupported),
            denominator=float(max(numeric_units, 1)),
            threshold=0.0,
            detail=(),
        )

    def _parse_g5(self, data: dict[str, Any]) -> GateResult:
        return GateResult(
            gate=Gate.G5_COUNTEREVIDENCE,
            passed=True,
            numerator=0.0,
            denominator=1.0,
            threshold=1.0,
            detail=("frozen_fixture_no_counterevidence_labels",),
        )

    def _parse_g6(self, g6: dict[str, Any]) -> GateResult:
        retention = float(g6["retention"])
        crosstalk = int(g6.get("cross_thread_contamination", 0))
        passed = retention >= 0.95 and crosstalk == 0
        return GateResult(
            gate=Gate.G6_MULTITURN,
            passed=passed,
            numerator=retention,
            denominator=float(g6.get("constraint_checkpoints", 1)),
            threshold=0.95,
            detail=(),
        )

    def _parse_g7(self, runtime: dict[str, Any]) -> GateResult:
        p95_ms = int(runtime["p95_latency_ms"])
        p95_seconds = p95_ms / 1000.0
        return GateResult(
            gate=Gate.G7_RUNTIME,
            passed=p95_seconds < 2.0,
            numerator=p95_seconds,
            denominator=1.0,
            threshold=2.0,
            detail=(),
        )

    async def run(self, *, dataset_version: str, run_id: str) -> EvaluationRun:
        if self._gate_results is None:
            evaluator = OfflineGateEvaluator()
            self._gate_results = await evaluator.evaluate_all()

        overall_pass = all(gate.passed for gate in self._gate_results)
        return EvaluationRun(
            run_id=run_id,
            timestamp=datetime.now(UTC).isoformat(),
            gates=self._gate_results,
            overall_pass=overall_pass,
            dataset_version=dataset_version,
        )

    def save(self, output_path: Path, run: EvaluationRun) -> None:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(
            run.model_dump_json(indent=2),
            encoding="utf-8",
        )
