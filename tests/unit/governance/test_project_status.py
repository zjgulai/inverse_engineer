from __future__ import annotations

import hashlib
from pathlib import Path

import pytest
from pydantic import ValidationError

from app.governance.project_status import (
    ProjectStatusRegister,
    load_and_verify_status,
)

PROJECT_ROOT = Path(__file__).resolve().parents[3]
PROJECT_STATUS_REGISTER = PROJECT_ROOT / "docs" / "evaluation" / "project-status.json"

_EVIDENCE_SHA256 = "a970eede6ce857d375dfeb01b110ae97833e4cc1a2d424d10c66c0c6d0b4486a"
_SECOND_EVIDENCE_SHA256 = "74c1816038f044c0636970e1c6f4dd9eac8b8edc3416f98484adc683bb4e7822"
_OUTSIDE_EVIDENCE_SHA256 = "6b7b03f04082c6cb9253b189d86297a4156cc094722b7c6a4c6a291923e18c98"


def _evidence_ref(**overrides: str) -> dict[str, str]:
    return {
        "path": "docs/evidence.txt",
        "sha256": _EVIDENCE_SHA256,
        "assertion": "Offline contract validation passed.",
        **overrides,
    }


def _limitation(**overrides: object) -> dict[str, object]:
    return {
        "code": "live_transport_not_executed",
        "detail": "Live transport was not executed.",
        "blocks_live_acceptance": True,
        **overrides,
    }


def _entry(**overrides: object) -> dict[str, object]:
    return {
        "capability_id": "foundation",
        "implementation": "implemented",
        "verification": "accepted_offline",
        "scope": "offline contract validation",
        "evidence_refs": [_evidence_ref()],
        "limitations": [_limitation()],
        **overrides,
    }


def _register(*entries: dict[str, object]) -> dict[str, object]:
    return {
        "schema_version": "project-status-v1",
        "baseline_commit": "5d1b0ff7c5f20508eabb0ecfe8d4f0d95039cfd0",
        "generated_at": "2026-08-09T00:00:00Z",
        "entries": list(entries),
    }


def _write_register(path: Path, *entries: dict[str, object]) -> None:
    import json

    path.write_text(json.dumps(_register(*entries)), encoding="utf-8")


def _project_root(tmp_path: Path) -> Path:
    project_root = tmp_path / "project"
    evidence = project_root / "docs" / "evidence.txt"
    evidence.parent.mkdir(parents=True)
    evidence.write_bytes(b"known status evidence\n")
    return project_root


def test_register_rejects_duplicate_capability_ids() -> None:
    duplicate = _entry(capability_id="foundation")

    with pytest.raises(ValidationError, match="capability_id values must be unique"):
        ProjectStatusRegister.model_validate(_register(_entry(), duplicate))


@pytest.mark.parametrize("verification", ["accepted_offline", "accepted_live"])
def test_register_rejects_accepted_entry_without_evidence(verification: str) -> None:
    entry = _entry(verification=verification, evidence_refs=[])

    with pytest.raises(ValidationError, match="accepted entries require evidence"):
        ProjectStatusRegister.model_validate(_register(entry))


def test_register_rejects_disputed_entry_without_limitation() -> None:
    entry = _entry(verification="disputed", limitations=[])

    with pytest.raises(ValidationError, match="disputed entries require a limitation"):
        ProjectStatusRegister.model_validate(_register(entry))


def test_register_rejects_disputed_absent_entry() -> None:
    entry = _entry(implementation="absent", verification="disputed")

    with pytest.raises(ValidationError, match="disputed entries cannot be absent"):
        ProjectStatusRegister.model_validate(_register(entry))


@pytest.mark.parametrize(
    "detail",
    [
        "Live transport was not executed.",
        "Feishu transport was not executed.",
        "飞书传输未执行。",
        "Live delivery is deferred.",
    ],
)
def test_register_rejects_blocking_accepted_live_limitation_regardless_of_detail(
    detail: str,
) -> None:
    # Catches mutation: inspect detail instead of the explicit blocking flag.
    entry = _entry(
        verification="accepted_live",
        limitations=[_limitation(detail=detail, blocks_live_acceptance=True)],
    )

    with pytest.raises(ValidationError, match="accepted live entries cannot contain blocking"):
        ProjectStatusRegister.model_validate(_register(entry))


@pytest.mark.parametrize(
    "detail",
    [
        "Live transport was not executed.",
        "Feishu transport was not executed.",
        "飞书传输未执行。",
        "Live delivery is deferred.",
    ],
)
def test_register_accepts_nonblocking_live_limitation_regardless_of_detail(detail: str) -> None:
    # Catches mutation: keyword-match or otherwise inspect human-readable detail.
    entry = _entry(
        verification="accepted_live",
        limitations=[_limitation(detail=detail, blocks_live_acceptance=False)],
    )

    register = ProjectStatusRegister.model_validate(_register(entry))

    assert register.entries[0].limitations[0].detail == detail
    assert register.entries[0].limitations[0].blocks_live_acceptance is False


@pytest.mark.parametrize("evidence_path", ["/tmp/evidence.txt", "../outside.txt"])
def test_loader_rejects_absolute_and_escaping_evidence_paths(
    tmp_path: Path, evidence_path: str
) -> None:
    project_root = _project_root(tmp_path)
    register_path = tmp_path / "register.json"
    _write_register(register_path, _entry(evidence_refs=[_evidence_ref(path=evidence_path)]))

    with pytest.raises(ValueError, match="status evidence path must be relative"):
        load_and_verify_status(project_root=project_root, register_path=register_path)


def test_loader_rejects_missing_evidence_file(tmp_path: Path) -> None:
    project_root = _project_root(tmp_path)
    register_path = tmp_path / "register.json"
    _write_register(
        register_path,
        _entry(evidence_refs=[_evidence_ref(path="docs/missing.txt")]),
    )

    with pytest.raises(ValueError, match="status evidence must be a file inside project root"):
        load_and_verify_status(project_root=project_root, register_path=register_path)


def test_loader_rejects_symlinked_evidence_file(tmp_path: Path) -> None:
    project_root = _project_root(tmp_path)
    outside_file = tmp_path / "outside.txt"
    outside_file.write_bytes(b"known status evidence\n")
    symlink = project_root / "docs" / "linked-evidence.txt"
    symlink.symlink_to(outside_file)
    register_path = tmp_path / "register.json"
    _write_register(
        register_path,
        _entry(evidence_refs=[_evidence_ref(path="docs/linked-evidence.txt")]),
    )

    with pytest.raises(ValueError, match="status evidence cannot be a symlink"):
        load_and_verify_status(project_root=project_root, register_path=register_path)


def test_loader_rejects_symlinked_evidence_ancestor(tmp_path: Path) -> None:
    # Catches mutation: open only the final evidence path with no-follow semantics.
    project_root = _project_root(tmp_path)
    evidence = project_root / "docs" / "evidence.txt"
    outside_directory = tmp_path / "outside-docs"
    outside_directory.mkdir()
    (outside_directory / "evidence.txt").write_bytes(b"known status evidence\n")
    evidence.unlink()
    evidence.parent.rmdir()
    (project_root / "docs").symlink_to(outside_directory, target_is_directory=True)
    register_path = tmp_path / "register.json"
    _write_register(register_path, _entry())

    with pytest.raises(ValueError, match="status evidence"):
        load_and_verify_status(project_root=project_root, register_path=register_path)


def test_loader_rejects_directory_as_evidence(tmp_path: Path) -> None:
    # Catches mutation: accept an opened directory as hash-bound evidence.
    project_root = _project_root(tmp_path)
    evidence = project_root / "docs" / "evidence.txt"
    evidence.unlink()
    evidence.mkdir()
    register_path = tmp_path / "register.json"
    _write_register(register_path, _entry())

    with pytest.raises(ValueError, match="status evidence must be a file inside project root"):
        load_and_verify_status(project_root=project_root, register_path=register_path)


def test_loader_rejects_mismatched_evidence_sha256(tmp_path: Path) -> None:
    project_root = _project_root(tmp_path)
    register_path = tmp_path / "register.json"
    _write_register(
        register_path,
        _entry(evidence_refs=[_evidence_ref(sha256="0" * 64)]),
    )

    with pytest.raises(ValueError, match=r"status evidence hash mismatch: docs/evidence\.txt"):
        load_and_verify_status(project_root=project_root, register_path=register_path)


def test_loader_rejects_later_evidence_ref_with_mismatched_hash(tmp_path: Path) -> None:
    # Catches mutation: return after validating only the first Evidence ref.
    project_root = _project_root(tmp_path)
    second_evidence = project_root / "docs" / "second-evidence.txt"
    second_evidence.write_bytes(b"second status evidence\n")
    register_path = tmp_path / "register.json"
    _write_register(
        register_path,
        _entry(
            evidence_refs=[
                _evidence_ref(),
                _evidence_ref(path="docs/second-evidence.txt", sha256="0" * 64),
            ]
        ),
    )

    with pytest.raises(
        ValueError,
        match=r"status evidence hash mismatch: docs/second-evidence\.txt",
    ):
        load_and_verify_status(project_root=project_root, register_path=register_path)


def test_loader_never_follows_path_replaced_after_validation(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # Catches mutation: hash a Path after validation instead of an opened no-follow descriptor.
    project_root = _project_root(tmp_path)
    evidence = project_root / "docs" / "evidence.txt"
    outside_file = tmp_path / "outside.txt"
    outside_file.write_bytes(b"outside status evidence\n")
    replacement = project_root / "docs" / "replacement"
    replacement.symlink_to(outside_file)
    register_path = tmp_path / "register.json"
    _write_register(
        register_path,
        _entry(evidence_refs=[_evidence_ref(sha256=_OUTSIDE_EVIDENCE_SHA256)]),
    )
    original_read_bytes = Path.read_bytes

    def replace_before_path_read(path: Path) -> bytes:
        if path == evidence:
            replacement.replace(evidence)
        return original_read_bytes(path)

    monkeypatch.setattr(Path, "read_bytes", replace_before_path_read)

    with pytest.raises(ValueError, match=r"status evidence hash mismatch: docs/evidence\.txt"):
        load_and_verify_status(project_root=project_root, register_path=register_path)


def test_loader_returns_register_after_verifying_every_evidence_file(tmp_path: Path) -> None:
    # Catches mutation: return before validating all Evidence refs.
    project_root = _project_root(tmp_path)
    second_evidence = project_root / "docs" / "second-evidence.txt"
    second_evidence.write_bytes(b"second status evidence\n")
    register_path = tmp_path / "register.json"
    _write_register(
        register_path,
        _entry(
            evidence_refs=[
                _evidence_ref(),
                _evidence_ref(
                    path="docs/second-evidence.txt",
                    sha256=_SECOND_EVIDENCE_SHA256,
                ),
            ]
        ),
    )

    register = load_and_verify_status(project_root=project_root, register_path=register_path)

    assert register.entries[0].capability_id == "foundation"


def test_canonical_register_loads_and_binds_accepted_status_to_exact_evidence() -> None:
    register = load_and_verify_status(
        project_root=PROJECT_ROOT,
        register_path=PROJECT_STATUS_REGISTER,
    )

    entries = {entry.capability_id: entry for entry in register.entries}
    assert set(entries) == {
        "m0_fact_baseline",
        "m1a_quality_gates",
        "m1a_runtime_evidence",
        "m1a_report_correctness",
        "foundation",
        "knowledge_qa",
        "deep_research_task_1",
        "deep_research_task_2",
        "deep_research_task_3",
        "deep_research_task_4",
        "deep_research_task_5",
        "deep_research_task_6",
        "deep_research_task_7",
        "deep_research_task_8",
        "deep_research_task_9",
        "deep_research_task_10",
        "report_and_pilot",
        "reverse_draft",
        "reverse_core",
        "m1b_pbk_vertical_slice",
    }
    assert all(
        limitation.blocks_live_acceptance
        for entry in entries.values()
        for limitation in entry.limitations
    )
    assert {
        capability_id: (
            entry.implementation.value,
            entry.verification.value,
            entry.limitations[0].code,
            entry.limitations[0].detail,
        )
        for capability_id, entry in entries.items()
    } == {
        "m0_fact_baseline": (
            "implemented",
            "accepted_offline",
            "integration_ci_deployment_live_not_accepted",
            "local and integration environments are not READY; CI, deployment, "
            "Live, and production are not evaluated",
        ),
        "m1a_quality_gates": (
            "implemented",
            "accepted_offline",
            "kq_g5_g7_ci_deployment_live_not_accepted",
            "G5 and G7 remain not evaluated; CI, deployment, Live, and production "
            "are not evaluated",
        ),
        "m1a_runtime_evidence": (
            "implemented",
            "accepted_offline",
            "composition_report_ci_deployment_live_not_accepted",
            "production composition root, Report 0019, Shadow/Pilot, real "
            "model/connector/Feishu, CI, deployment and live environments are "
            "not evaluated by this subsystem acceptance",
        ),
        "m1a_report_correctness": (
            "implemented",
            "accepted_offline",
            "auth_bridge_pilot_ci_deployment_live_not_accepted",
            "real report domain and Feishu-to-Web auth bridge (RP-D1 "
            "unapproved, no clickable links), Shadow/Pilot, CI, deployment, "
            "live environments and production migrator identity are not "
            "evaluated; historical report/pilot acceptance remains disputed",
        ),
        "foundation": (
            "implemented",
            "accepted_offline",
            "live_feishu_and_production_deferred",
            "real Feishu/production deferred",
        ),
        "knowledge_qa": (
            "implemented",
            "accepted_offline",
            "synthetic_fixture_only",
            "synthetic fixture only",
        ),
        "deep_research_task_1": (
            "implemented",
            "accepted_offline",
            "live_model_and_transport_excluded",
            "live model/transport excluded",
        ),
        "deep_research_task_2": (
            "implemented",
            "accepted_offline",
            "live_model_and_transport_excluded",
            "live model/transport excluded",
        ),
        "deep_research_task_3": (
            "implemented",
            "accepted_offline",
            "multinode_prefork_dr_deferred",
            "multi-node/prefork/DR deferred",
        ),
        **{
            f"deep_research_task_{task_number}": (
                "draft",
                "not_evaluated",
                "implementation_not_accepted",
                "code presence is not Acceptance",
            )
            for task_number in range(4, 11)
        },
        "report_and_pilot": (
            "draft",
            "disputed",
            "disputed_frozen_and_mock_evidence",
            "frozen/vacuous Gate and mock Shadow",
        ),
        "reverse_draft": (
            "draft",
            "not_evaluated",
            "noncanonical_fixed_template_draft",
            "non-canonical fixed templates/self-reflection",
        ),
        "reverse_core": (
            "absent",
            "not_evaluated",
            "blocked_until_m1a",
            "starts only after M1-A",
        ),
        "m1b_pbk_vertical_slice": (
            "implemented",
            "accepted_offline",
            "holdout_pending_release_blocked",
            "B-D5 holdout not provided; generalization dimension NOT_EVALUATED; "
            "weighted total None; skill release blocked; CI, deployment, live, "
            "and production not evaluated",
        ),
    }
    for capability_id in (
        "m0_fact_baseline",
        "m1a_quality_gates",
        "m1a_runtime_evidence",
        "m1a_report_correctness",
        "foundation",
        "knowledge_qa",
        "deep_research_task_1",
        "deep_research_task_2",
        "deep_research_task_3",
    ):
        assert entries[capability_id].evidence_refs
    assert entries["m0_fact_baseline"].evidence_refs[0].path == (
        "docs/evaluation/2026-08-09-m0-fact-baseline-acceptance.md"
    )
    assert entries["m1a_runtime_evidence"].evidence_refs[0].path == (
        "docs/evaluation/2026-08-09-m1a-runtime-evidence-acceptance.md"
    )
    assert entries["m1a_report_correctness"].evidence_refs[0].path == (
        "docs/evaluation/2026-08-09-m1a-report-correctness-acceptance.md"
    )


def test_canonical_register_fails_closed_when_copied_evidence_changes_one_byte(
    tmp_path: Path,
) -> None:
    register = load_and_verify_status(
        project_root=PROJECT_ROOT,
        register_path=PROJECT_STATUS_REGISTER,
    )
    evidence = register.entries[0].evidence_refs[0]
    copied_root = tmp_path / "project"
    copied_evidence = copied_root / evidence.path
    copied_evidence.parent.mkdir(parents=True)
    source_evidence = PROJECT_ROOT / evidence.path
    copied_bytes = bytearray(source_evidence.read_bytes())
    copied_bytes[0] ^= 1
    copied_evidence.write_bytes(copied_bytes)
    copied_register = tmp_path / "project-status.json"
    copied_register.write_bytes(PROJECT_STATUS_REGISTER.read_bytes())

    with pytest.raises(
        ValueError,
        match=rf"status evidence hash mismatch: {evidence.path}",
    ):
        load_and_verify_status(project_root=copied_root, register_path=copied_register)


def test_renderer_writes_a_deterministic_sorted_status_register(tmp_path: Path) -> None:
    from scripts.render_project_status import main

    output = tmp_path / "status-register.md"
    arguments = [
        "--register",
        str(PROJECT_STATUS_REGISTER),
        "--output",
        str(output),
    ]

    assert main(arguments) == 0
    first_render = output.read_bytes()
    assert main(arguments) == 0
    assert output.read_bytes() == first_render
    assert hashlib.sha256(first_render).hexdigest() == hashlib.sha256(
        (PROJECT_ROOT / "docs" / "evaluation" / "status-register.md").read_bytes()
    ).hexdigest()
    canonical_view = PROJECT_ROOT / "docs" / "evaluation" / "status-register.md"
    assert first_render.decode("utf-8") == canonical_view.read_text(encoding="utf-8")
    rows = [
        line
        for line in first_render.decode("utf-8").splitlines()
        if line.startswith("| `")
    ]
    capability_ids = [line.split("`")[1] for line in rows]
    assert capability_ids == sorted(capability_ids)
