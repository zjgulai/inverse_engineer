from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

from app.evaluation.runner import QualityGateRunner


def main() -> None:
    parser = argparse.ArgumentParser(description="Run quality gates against a golden dataset.")
    parser.add_argument(
        "--dataset",
        required=True,
        help="Path to the golden dataset directory (e.g., tests/golden/knowledge_qa).",
    )
    parser.add_argument(
        "--mode",
        choices=("offline",),
        default="offline",
        help="Execution mode (currently only offline).",
    )
    parser.add_argument(
        "--output",
        default=None,
        help="Output path for gate_results.json.",
    )
    parser.add_argument(
        "--dataset-version",
        default="kq-golden-v1",
        help="Dataset version label.",
    )
    parser.add_argument(
        "--run-id",
        default="cli-run",
        help="Evaluation run identifier.",
    )
    args = parser.parse_args()

    dataset_dir = Path(args.dataset)
    gate_results_file = dataset_dir / "gate_results.json"

    if not gate_results_file.exists():
        print(f"Error: gate_results.json not found in {dataset_dir}", file=sys.stderr)
        sys.exit(1)

    runner = QualityGateRunner.from_json_snapshot(gate_results_file)
    run = asyncio.run(runner.run(dataset_version=args.dataset_version, run_id=args.run_id))

    output_path = Path(args.output) if args.output else dataset_dir / "evaluation_output.json"
    runner.save(output_path, run)

    print(run.model_dump_json(indent=2))

    if not run.overall_pass:
        sys.exit(1)


if __name__ == "__main__":
    main()
