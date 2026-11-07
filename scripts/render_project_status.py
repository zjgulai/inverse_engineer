from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path

from app.governance.project_status import ProjectStatusRegister, load_and_verify_status

_PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _markdown(register: ProjectStatusRegister) -> str:
    generated_at = register.generated_at.isoformat().replace("+00:00", "Z")
    lines = [
        "# Canonical Project Status Register",
        "",
        "This generated view is read-only. The canonical source is `project-status.json`; "
        "Evidence hashes are verified before rendering.",
        "",
        f"- Schema version: `{register.schema_version}`",
        f"- Baseline commit: `{register.baseline_commit}`",
        f"- Generated at: `{generated_at}`",
        "",
        "| Capability | Implementation | Verification | Scope | Limitations |",
        "| --- | --- | --- | --- | --- |",
    ]
    for entry in sorted(register.entries, key=lambda candidate: candidate.capability_id):
        limitations = "<br>".join(
            f"`{limitation.code}`: {limitation.detail} "
            f"(blocks live acceptance: `{str(limitation.blocks_live_acceptance).lower()}`)"
            for limitation in entry.limitations
        )
        lines.append(
            "| "
            f"`{entry.capability_id}` | `{entry.implementation}` | `{entry.verification}` | "
            f"{entry.scope} | {limitations} |"
        )

    lines.extend(["", "## Hash-bound Evidence", ""])
    for entry in sorted(register.entries, key=lambda candidate: candidate.capability_id):
        for evidence in entry.evidence_refs:
            lines.append(
                f"- `{entry.capability_id}` — `{evidence.path}` — SHA-256 `{evidence.sha256}`: "
                f"{evidence.assertion}"
            )
    return "\n".join(lines) + "\n"


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Render the verified project status register.")
    parser.add_argument("--register", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args(argv)

    register = load_and_verify_status(
        project_root=_PROJECT_ROOT,
        register_path=arguments.register,
    )
    arguments.output.write_text(_markdown(register), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
