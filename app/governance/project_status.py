from __future__ import annotations

import errno
import hashlib
import os
import stat
from enum import StrEnum
from pathlib import Path
from typing import Annotated, Literal, Self

from pydantic import StringConstraints, model_validator

from app.core.types import AwareUTCDateTime, ContractModel, NonEmptyStr, SHA256Hex

SHA1Hex = Annotated[
    str,
    StringConstraints(strip_whitespace=True, to_lower=True, pattern=r"^[0-9a-f]{40}$"),
]


class ImplementationState(StrEnum):
    ABSENT = "absent"
    DRAFT = "draft"
    IMPLEMENTED = "implemented"


class VerificationState(StrEnum):
    NOT_EVALUATED = "not_evaluated"
    DISPUTED = "disputed"
    ACCEPTED_OFFLINE = "accepted_offline"
    ACCEPTED_LIVE = "accepted_live"
    DEFERRED = "deferred"


class StatusEvidenceRef(ContractModel):
    path: NonEmptyStr
    sha256: SHA256Hex
    assertion: NonEmptyStr


class StatusLimitation(ContractModel):
    code: NonEmptyStr
    detail: NonEmptyStr
    blocks_live_acceptance: bool


class ProjectStatusEntry(ContractModel):
    capability_id: NonEmptyStr
    implementation: ImplementationState
    verification: VerificationState
    scope: NonEmptyStr
    evidence_refs: tuple[StatusEvidenceRef, ...]
    limitations: tuple[StatusLimitation, ...]

    @model_validator(mode="after")
    def validate_status_semantics(self) -> Self:
        if self.verification in {
            VerificationState.ACCEPTED_OFFLINE,
            VerificationState.ACCEPTED_LIVE,
        } and not self.evidence_refs:
            raise ValueError("accepted entries require evidence")
        if self.verification is VerificationState.DISPUTED:
            if not self.limitations:
                raise ValueError("disputed entries require a limitation")
            if self.implementation is ImplementationState.ABSENT:
                raise ValueError("disputed entries cannot be absent")
        if self.verification is VerificationState.ACCEPTED_LIVE and any(
            limitation.blocks_live_acceptance for limitation in self.limitations
        ):
            raise ValueError("accepted live entries cannot contain blocking limitations")
        return self


class ProjectStatusRegister(ContractModel):
    schema_version: Literal["project-status-v1"]
    baseline_commit: SHA1Hex
    generated_at: AwareUTCDateTime
    entries: tuple[ProjectStatusEntry, ...]

    @model_validator(mode="after")
    def validate_unique_capability_ids(self) -> Self:
        capability_ids = {entry.capability_id for entry in self.entries}
        if len(capability_ids) != len(self.entries):
            raise ValueError("capability_id values must be unique")
        return self


def load_and_verify_status(
    *, project_root: Path, register_path: Path
) -> ProjectStatusRegister:
    project_root = project_root.resolve(strict=True)
    if not project_root.is_dir():
        raise ValueError("project root must be a directory")

    register = ProjectStatusRegister.model_validate_json(register_path.read_text(encoding="utf-8"))
    for entry in register.entries:
        for evidence in entry.evidence_refs:
            _verify_evidence(project_root=project_root, evidence=evidence)
    return register


def _verify_evidence(*, project_root: Path, evidence: StatusEvidenceRef) -> None:
    evidence_path = Path(evidence.path)
    if evidence_path.is_absolute() or ".." in evidence_path.parts:
        raise ValueError("status evidence path must be relative and remain inside project root")
    if not evidence_path.parts:
        raise ValueError("status evidence must be a file inside project root")

    try:
        project_root_fd = _open_directory_no_follow(project_root)
    except OSError as exc:
        raise ValueError("project root must be a directory") from exc
    try:
        evidence_fd = _open_evidence_no_follow(
            project_root_fd=project_root_fd,
            relative_path=evidence_path,
        )
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise ValueError("status evidence cannot be a symlink") from exc
        raise ValueError("status evidence must be a file inside project root") from exc
    finally:
        os.close(project_root_fd)

    try:
        evidence_stat = os.fstat(evidence_fd)
        if not stat.S_ISREG(evidence_stat.st_mode):
            raise ValueError("status evidence must be a file inside project root")
        with os.fdopen(evidence_fd, "rb") as evidence_file:
            evidence_fd = -1
            actual_sha256 = hashlib.sha256(evidence_file.read()).hexdigest()
    finally:
        if evidence_fd != -1:
            os.close(evidence_fd)

    if actual_sha256 != evidence.sha256:
        raise ValueError(f"status evidence hash mismatch: {evidence.path}")


def _open_directory_no_follow(path: Path) -> int:
    return os.open(
        path,
        os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_DIRECTORY", 0),
    )


def _open_evidence_no_follow(*, project_root_fd: int, relative_path: Path) -> int:
    directory_fd = os.dup(project_root_fd)
    try:
        for component in relative_path.parts[:-1]:
            next_directory_fd = os.open(
                component,
                os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_DIRECTORY", 0),
                dir_fd=directory_fd,
            )
            os.close(directory_fd)
            directory_fd = next_directory_fd
        return os.open(relative_path.parts[-1], os.O_RDONLY | os.O_NOFOLLOW, dir_fd=directory_fd)
    finally:
        os.close(directory_fd)
