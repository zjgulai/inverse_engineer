from __future__ import annotations

import argparse
import asyncio
import os
import re
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import NoReturn

from app.evaluation.contracts import GateStatus
from app.evaluation.gates import OfflineGateEvaluator
from app.evaluation.knowledge_qa_replay import KnowledgeQAFrozenReplayCollector
from app.evaluation.runner import QualityGateRunner

_PROJECT_ROOT = Path(__file__).resolve().parents[1]
_ARTIFACTS_ROOT = _PROJECT_ROOT / "artifacts"
_SAFE_RUN_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
_SAFE_ERROR = "QUALITY_GATE_ERROR: evaluation could not be completed safely\n"


class _CLIArgumentError(ValueError):
    pass


class _ArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        del message
        raise _CLIArgumentError("invalid quality gate arguments")


def _parser() -> argparse.ArgumentParser:
    parser = _ArgumentParser(description="Run quality gates from typed frozen Evidence.")
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--mode", required=True, choices=("frozen-replay",))
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--build-id", required=True)
    parser.add_argument("--output", default=None)
    return parser


def _contains_existing_symlink(path: Path) -> bool:
    relative = path.relative_to(_PROJECT_ROOT)
    current = _PROJECT_ROOT
    for component in relative.parts:
        current /= component
        if current.is_symlink():
            return True
    return False


def _validated_paths(args: argparse.Namespace) -> tuple[Path, Path]:
    run_id = str(args.run_id)
    build_id = str(args.build_id)
    if _SAFE_RUN_ID.fullmatch(run_id) is None or not build_id.strip():
        raise _CLIArgumentError("invalid quality gate identity")

    dataset_dir = Path(str(args.dataset)).absolute()
    if not dataset_dir.is_dir():
        raise _CLIArgumentError("invalid quality gate dataset")

    if args.output is None:
        output_path = _ARTIFACTS_ROOT / "evaluations" / run_id / "evaluation.json"
    else:
        candidate = Path(str(args.output))
        if ".." in candidate.parts:
            raise _CLIArgumentError("quality gate output path is not canonical")
        output_path = candidate if candidate.is_absolute() else _PROJECT_ROOT / candidate
    output_path = output_path.absolute()
    normalized_output = Path(os.path.abspath(output_path))
    if output_path != normalized_output:
        raise _CLIArgumentError("quality gate output path is not canonical")

    artifacts_root = _ARTIFACTS_ROOT.absolute()
    if not output_path.is_relative_to(artifacts_root):
        raise _CLIArgumentError("quality gate output must be inside artifacts")
    if _contains_existing_symlink(output_path):
        raise _CLIArgumentError("quality gate output cannot use symlinks")

    resolved_output = output_path.resolve(strict=False)
    resolved_artifacts = artifacts_root.resolve(strict=False)
    resolved_dataset = dataset_dir.resolve(strict=False)
    if output_path != resolved_output:
        raise _CLIArgumentError("quality gate output path is not canonical")
    if not resolved_output.is_relative_to(resolved_artifacts):
        raise _CLIArgumentError("quality gate output escaped artifacts")
    if resolved_output == resolved_dataset or resolved_output.is_relative_to(resolved_dataset):
        raise _CLIArgumentError("quality gate output cannot be inside the dataset")
    if output_path.exists() and not output_path.is_file():
        raise _CLIArgumentError("quality gate output leaf must be a regular file")
    return dataset_dir, output_path


def main(argv: Sequence[str] | None = None) -> int:
    try:
        args = _parser().parse_args(argv)
        dataset_dir, output_path = _validated_paths(args)
        runner = QualityGateRunner(
            collector=KnowledgeQAFrozenReplayCollector(),
            evaluator=OfflineGateEvaluator(),
        )
        run = asyncio.run(
            runner.run(
                dataset_dir=dataset_dir,
                run_id=str(args.run_id),
                build_id=str(args.build_id),
            )
        )
        runner.save(output_path=output_path, run=run)
        if run.overall_status is GateStatus.PASS:
            return 0
        if run.overall_status is GateStatus.FAIL:
            return 1
        return 2
    except Exception:
        sys.stderr.write(_SAFE_ERROR)
        return 3


if __name__ == "__main__":
    raise SystemExit(main())
