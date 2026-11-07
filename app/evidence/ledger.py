"""Evidence Ledger — all-or-nothing transactional write of WorkerOutput.

Every WorkerOutput is written as a single atomic PostgreSQL transaction:
observations, metric_requests, proposed_claims, gaps, and contradictions
are all committed together or not at all.  Idempotency is enforced via
(tenant_key, worker_run_id, payload_hash).

Allowed source IDs are validated against the contract whitelist before
any row is inserted — unknown sources reject the entire batch.
"""

from __future__ import annotations

import hashlib
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Protocol, Self
from uuid import UUID

from pydantic import Field, model_validator
from sqlalchemy import and_, func, insert, select, text
from sqlalchemy.engine import RowMapping
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.types import ContractModel, NonEmptyStr, SHA256Hex
from app.db.models.evidence import (
    ACLCheckEntry,
    ACLCheckRun,
    Chunk,
    Claim,
    ClaimEvidence,
    ModelRun,
    Observation,
    Source,
    SourceRevision,
    SourceSyncState,
)
from app.db.models.research import (
    claim_contradictions,
    counterevidence_reviews,
    evidence_gaps,
    metric_request_operands,
    metric_requests,
    research_evidence_bundle_members,
    research_evidence_bundle_versions,
    research_work_item_dependencies,
    research_work_items,
    research_worker_execution_specs,
    research_worker_runs,
    worker_counterreview_attestations,
    worker_model_output_uses,
    worker_model_outputs,
    worker_output_commit_manifests,
    worker_output_commit_manifests_v2,
    worker_output_commits,
)
from app.evidence import identity
from app.evidence.contracts import ClaimRecord, CounterevidenceRecord
from app.models.contracts import TypedModelOutputRecord, canonical_typed_model_output
from app.workers.contracts import (
    WorkerExecutionSpec,
    WorkerOutput,
    WorkerRunContext,
    canonical_worker_execution_spec_hash,
)
from app.workers.dependencies import (
    DatabaseWorkerEvidenceReader,
    WorkerEvidenceMaterial,
)
from app.workers.projector import WorkerDraftError, WorkerOutputProjector
from app.workers.red_team import RedTeamDraft

_DOMAIN_WORK_KINDS = frozenset(
    ("channel_radar", "voc_jtbd", "competitor_research", "content_analysis")
)


class LedgerWriteStatus(StrEnum):
    COMMITTED = "committed"
    IDEMPOTENT_ALREADY_EXISTS = "idempotent_already_exists"
    REJECTED_UNKNOWN_SOURCE = "rejected_unknown_source"
    REJECTED_INVALID_CONTRACT = "rejected_invalid_contract"


class LedgerWriteResult(ContractModel):
    status: LedgerWriteStatus
    worker_run_id: UUID
    payload_hash: SHA256Hex
    claim_ids: tuple[UUID, ...] = Field(default_factory=tuple)
    claim_evidence_ids: tuple[UUID, ...] = Field(default_factory=tuple)
    observation_ids: tuple[UUID, ...] = Field(default_factory=tuple)
    metric_request_ids: tuple[UUID, ...] = Field(default_factory=tuple)
    gap_ids: tuple[UUID, ...] = Field(default_factory=tuple)
    contradiction_ids: tuple[UUID, ...] = Field(default_factory=tuple)
    counterevidence_review_ids: tuple[UUID, ...] = Field(default_factory=tuple)
    counterreview_attestation_ids: tuple[UUID, ...] = Field(default_factory=tuple)
    detail: str = ""


class WorkerOutputLedgerEntry(ContractModel):
    """Wrapper binding a WorkerOutput to its contract-scoped source whitelist."""

    tenant_key: NonEmptyStr
    task_id: UUID
    worker_run_id: UUID
    evidence_bundle_version: int = Field(ge=1)
    output: WorkerOutput
    allowed_source_ids: frozenset[UUID]

    @model_validator(mode="after")
    def _validate_runtime_identity(self) -> Self:
        if self.output.task_id != self.task_id:
            raise ValueError("task_id must match WorkerOutput task_id")
        if self.output.worker_run_id != self.worker_run_id:
            raise ValueError("worker_run_id must match WorkerOutput worker_run_id")
        if any(
            observation.tenant_key != self.tenant_key
            for observation in self.output.observations
        ) or any(
            gap.tenant_key != self.tenant_key
            for gap in self.output.missing_evidence
        ) or any(
            contradiction.tenant_key != self.tenant_key
            for contradiction in self.output.contradictions
        ):
            raise ValueError("all WorkerOutput facts must match entry tenant_key")
        cited_sources = {item.source_id for item in self.output.observations}
        if not cited_sources.issubset(self.allowed_source_ids):
            raise ValueError("WorkerOutput source is outside allowed_source_ids")
        return self


def _compute_payload_hash(output: WorkerOutput) -> str:
    """Deterministic SHA-256 of the logical WorkerOutput payload."""
    canonical = _canonical_json(output.model_dump(mode="python"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


_canonical_decimal = identity.canonical_decimal_string
_canonical_value = identity.canonical_logical_value
_canonical_json = identity.canonical_logical_json
_logical_hash = identity.logical_hash
_derive_output_id = identity.derive_output_id


@dataclass(frozen=True)
class _LedgerWritePlan:
    payload_hash: str
    claim_ids: tuple[UUID, ...]
    claim_evidence_ids: tuple[UUID, ...]
    observation_ids: tuple[UUID, ...]
    metric_request_ids: tuple[UUID, ...]
    metric_operand_keys: tuple[tuple[UUID, UUID], ...]
    gap_ids: tuple[UUID, ...]
    contradiction_ids: tuple[UUID, ...]
    counterevidence_review_ids: tuple[UUID, ...]
    counterreview_attestation_ids: tuple[UUID, ...]
    request_claim_ids: tuple[tuple[UUID, UUID], ...]


def _build_write_plan(entry: WorkerOutputLedgerEntry) -> _LedgerWritePlan:
    claim_ids = tuple(
        _derive_output_id(
            entry.worker_run_id,
            output_class="claim",
            ordinal=ordinal,
            logical_value=claim.model_dump(mode="python"),
        )
        for ordinal, claim in enumerate(entry.output.proposed_claims)
    )
    calculation_claim_by_request = {
        claim.metric_request_id: claim_ids[ordinal]
        for ordinal, claim in enumerate(entry.output.proposed_claims)
        if claim.metric_request_id is not None
    }
    request_claim_ids: list[tuple[UUID, UUID]] = []
    for request in entry.output.metric_requests:
        derived_claim_id = calculation_claim_by_request.get(request.metric_request_id)
        if request.claim_id is not None and request.claim_id != derived_claim_id:
            raise ValueError(
                "metric request claim_id must be null or equal its deterministic Claim ID"
            )
        if derived_claim_id is not None:
            request_claim_ids.append((request.metric_request_id, derived_claim_id))

    claim_evidence_ids: list[UUID] = []
    for claim_ordinal, (claim_id, claim) in enumerate(
        zip(claim_ids, entry.output.proposed_claims, strict=True)
    ):
        for evidence_ordinal, evidence_ref in enumerate(claim.evidence_refs):
            claim_evidence_ids.append(
                _derive_output_id(
                    entry.worker_run_id,
                    output_class="claim_evidence",
                    ordinal=claim_ordinal * 1_000_000 + evidence_ordinal,
                    logical_value={
                        "claim_id": claim_id,
                        "evidence_ref": evidence_ref.model_dump(mode="python"),
                    },
                )
            )

    return _LedgerWritePlan(
        payload_hash=_compute_payload_hash(entry.output),
        claim_ids=claim_ids,
        claim_evidence_ids=tuple(claim_evidence_ids),
        observation_ids=tuple(
            observation.observation_id for observation in entry.output.observations
        ),
        metric_request_ids=tuple(
            request.metric_request_id for request in entry.output.metric_requests
        ),
        metric_operand_keys=tuple(
            (request.metric_request_id, operand.operand_id)
            for request in entry.output.metric_requests
            for operand in request.operands
        ),
        gap_ids=tuple(
            _derive_output_id(
                entry.worker_run_id,
                output_class="evidence_gap",
                ordinal=ordinal,
                logical_value=gap.model_dump(
                    mode="python",
                    exclude={"gap_id"},
                ),
            )
            for ordinal, gap in enumerate(entry.output.missing_evidence)
        ),
        contradiction_ids=tuple(
            _derive_output_id(
                entry.worker_run_id,
                output_class="claim_contradiction",
                ordinal=ordinal,
                logical_value=contradiction.model_dump(
                    mode="python",
                    exclude={"contradiction_id"},
                ),
            )
            for ordinal, contradiction in enumerate(entry.output.contradictions)
        ),
        counterevidence_review_ids=tuple(
            review.counterevidence_id
            for review in entry.output.counterevidence_reviews
        ),
        counterreview_attestation_ids=(
            (entry.output.counterreview_attestation.attestation_id,)
            if entry.output.counterreview_attestation is not None
            else ()
        ),
        request_claim_ids=tuple(request_claim_ids),
    )


def _is_gap_only_output(output: WorkerOutput) -> bool:
    return (
        not output.observations
        and not output.metric_requests
        and not output.proposed_claims
        and bool(output.missing_evidence)
        and not output.contradictions
        and not output.counterevidence_reviews
        and output.counterreview_attestation is None
        and output.stop_reason == "no_data"
    )


class EvidenceLedger(Protocol):
    async def write_worker_output(self, entry: WorkerOutputLedgerEntry) -> LedgerWriteResult:
        ...

    def prepare_runtime_write(
        self,
        entry: WorkerOutputLedgerEntry,
        *,
        work_item_id: UUID,
        attempt: int,
        lease_owner: str,
        worker_name: str,
        lease_generation: UUID,
    ) -> PreparedWorkerOutputWrite: ...


@dataclass(frozen=True)
class PreparedWorkerOutputWrite:
    """Deferred Ledger write owned by the fenced WorkItem completion transaction."""

    canonical_result: Any
    payload_hash: str
    persist: Callable[[AsyncSession], Awaitable[None]]


@dataclass(frozen=True)
class _RuntimeWriteFence:
    work_item_id: UUID
    attempt: int
    lease_owner: str
    worker_name: str
    lease_generation: UUID


class LedgerWriteError(RuntimeError):
    safe_error_code = "LEDGER_WRITE_INVALID"

    def __init__(self, detail: str) -> None:
        super().__init__(self.safe_error_code)
        self.detail = detail


class LedgerOutputConflict(LedgerWriteError):
    safe_error_code = "LEDGER_OUTPUT_CONFLICT"


class LedgerOutputMembershipConflict(LedgerWriteError):
    safe_error_code = "LEDGER_OUTPUT_MEMBERSHIP_CONFLICT"


class LedgerBindingError(LedgerWriteError):
    safe_error_code = "LEDGER_BINDING_INVALID"


class LedgerPersistenceError(LedgerWriteError):
    safe_error_code = "LEDGER_PERSISTENCE_FAILED"


@dataclass(frozen=True)
class _ValidatedLedgerContext:
    model_run_id: UUID | None
    worker_name: str
    root_source_by_chunk: dict[UUID, UUID]


MEMBERSHIP_SCHEMA_VERSION = "worker-output-membership-v1"
MEMBERSHIP_SCHEMA_VERSION_V2 = "worker-output-membership-v2"
_MEMBERSHIP_KEYS = (
    "observation_ids",
    "claim_ids",
    "claim_evidence_ids",
    "metric_request_ids",
    "metric_operand_keys",
    "gap_ids",
    "contradiction_ids",
)


@dataclass(frozen=True)
class VerifiedWorkerOutputCommit:
    tenant_key: str
    task_id: UUID
    worker_run_id: UUID
    output_hash: str
    model_run_id: UUID | None
    evidence_bundle_version: int
    schema_version: str
    observation_ids: tuple[UUID, ...]
    claim_ids: tuple[UUID, ...]
    claim_evidence_ids: tuple[UUID, ...]
    metric_request_ids: tuple[UUID, ...]
    metric_operand_keys: tuple[tuple[UUID, UUID], ...]
    gap_ids: tuple[UUID, ...]
    contradiction_ids: tuple[UUID, ...]
    counterevidence_review_ids: tuple[UUID, ...]
    counterreview_attestation_ids: tuple[UUID, ...]
    manifest_hash: str


def _sorted_uuid_strings(values: tuple[UUID, ...]) -> list[str]:
    rendered = sorted(str(value) for value in values)
    if len(rendered) != len(set(rendered)):
        raise ValueError("worker output membership contains duplicate UUIDs")
    return rendered


def _canonical_uuid_members(values: tuple[UUID, ...]) -> tuple[UUID, ...]:
    """The persisted manifest membership order for one UUID family: sorted, unique."""
    return tuple(UUID(value) for value in _sorted_uuid_strings(values))


def _membership_payload(plan: _LedgerWritePlan) -> dict[str, list[Any]]:
    operand_keys = sorted(
        (
            {
                "metric_request_id": str(metric_request_id),
                "operand_id": str(operand_id),
            }
            for metric_request_id, operand_id in plan.metric_operand_keys
        ),
        key=_canonical_json,
    )
    if len(operand_keys) != len({_canonical_json(item) for item in operand_keys}):
        raise ValueError("worker output membership contains duplicate operand keys")
    return {
        "observation_ids": _sorted_uuid_strings(plan.observation_ids),
        "claim_ids": _sorted_uuid_strings(plan.claim_ids),
        "claim_evidence_ids": _sorted_uuid_strings(plan.claim_evidence_ids),
        "metric_request_ids": _sorted_uuid_strings(plan.metric_request_ids),
        "metric_operand_keys": operand_keys,
        "gap_ids": _sorted_uuid_strings(plan.gap_ids),
        "contradiction_ids": _sorted_uuid_strings(plan.contradiction_ids),
    }


def _membership_payload_v2(plan: _LedgerWritePlan) -> dict[str, list[Any]]:
    return {
        **_membership_payload(plan),
        "counterevidence_review_ids": _sorted_uuid_strings(
            plan.counterevidence_review_ids
        ),
        "counterreview_attestation_ids": _sorted_uuid_strings(
            plan.counterreview_attestation_ids
        ),
    }


def _compute_membership_manifest_hash(
    *,
    tenant_key: str,
    task_id: UUID,
    worker_run_id: UUID,
    output_hash: str,
    model_run_id: UUID | None,
    evidence_bundle_version: int,
    membership_payload: dict[str, list[object]],
    schema_version: str = MEMBERSHIP_SCHEMA_VERSION,
) -> str:
    domains = {
        MEMBERSHIP_SCHEMA_VERSION: "m1a-worker-output-membership-manifest-v1",
        MEMBERSHIP_SCHEMA_VERSION_V2: "m1a-worker-output-membership-manifest-v2",
    }
    try:
        domain = domains[schema_version]
    except KeyError as error:
        raise ValueError("unsupported worker output membership schema") from error
    return _logical_hash(
        {
            "domain": domain,
            "schema_version": schema_version,
            "commit": {
                "tenant_key": tenant_key,
                "task_id": task_id,
                "worker_run_id": worker_run_id,
                "output_hash": output_hash,
                "model_run_id": model_run_id,
                "evidence_bundle_version": evidence_bundle_version,
            },
            "membership_payload": membership_payload,
        }
    )


def _verified_membership_payload(
    verified: VerifiedWorkerOutputCommit,
) -> dict[str, list[object]]:
    payload: dict[str, list[object]] = {
        "observation_ids": [str(value) for value in verified.observation_ids],
        "claim_ids": [str(value) for value in verified.claim_ids],
        "claim_evidence_ids": [str(value) for value in verified.claim_evidence_ids],
        "metric_request_ids": [str(value) for value in verified.metric_request_ids],
        "metric_operand_keys": [
            {
                "metric_request_id": str(metric_request_id),
                "operand_id": str(operand_id),
            }
            for metric_request_id, operand_id in verified.metric_operand_keys
        ],
        "gap_ids": [str(value) for value in verified.gap_ids],
        "contradiction_ids": [str(value) for value in verified.contradiction_ids],
    }
    if verified.schema_version == MEMBERSHIP_SCHEMA_VERSION_V2:
        payload["counterevidence_review_ids"] = [
            str(value) for value in verified.counterevidence_review_ids
        ]
        payload["counterreview_attestation_ids"] = [
            str(value) for value in verified.counterreview_attestation_ids
        ]
    return payload


def _parse_uuid_members(
    membership_payload: dict[str, Any],
    key: str,
) -> tuple[UUID, ...]:
    raw_values = membership_payload.get(key)
    if not isinstance(raw_values, list) or any(
        not isinstance(value, str) for value in raw_values
    ):
        raise LedgerOutputMembershipConflict("manifest UUID membership is invalid")
    try:
        parsed = tuple(UUID(value) for value in raw_values)
    except ValueError as error:
        raise LedgerOutputMembershipConflict(
            "manifest UUID membership is invalid"
        ) from error
    if raw_values != sorted(raw_values) or len(raw_values) != len(set(raw_values)):
        raise LedgerOutputMembershipConflict(
            "manifest UUID membership is not sorted and unique"
        )
    if raw_values != [str(value) for value in parsed]:
        raise LedgerOutputMembershipConflict(
            "manifest UUID membership is not canonical"
        )
    return parsed


def _parse_operand_members(
    membership_payload: dict[str, Any],
) -> tuple[tuple[UUID, UUID], ...]:
    raw_values = membership_payload.get("metric_operand_keys")
    if not isinstance(raw_values, list):
        raise LedgerOutputMembershipConflict("manifest operand membership is invalid")
    canonical_values: list[str] = []
    parsed: list[tuple[UUID, UUID]] = []
    for item in raw_values:
        if not isinstance(item, dict) or set(item) != {
            "metric_request_id",
            "operand_id",
        }:
            raise LedgerOutputMembershipConflict(
                "manifest operand membership is invalid"
            )
        request_value = item["metric_request_id"]
        operand_value = item["operand_id"]
        if not isinstance(request_value, str) or not isinstance(operand_value, str):
            raise LedgerOutputMembershipConflict(
                "manifest operand membership is invalid"
            )
        try:
            request_id = UUID(request_value)
            operand_id = UUID(operand_value)
        except ValueError as error:
            raise LedgerOutputMembershipConflict(
                "manifest operand membership is invalid"
            ) from error
        if request_value != str(request_id) or operand_value != str(operand_id):
            raise LedgerOutputMembershipConflict(
                "manifest operand membership is not canonical"
            )
        parsed.append((request_id, operand_id))
        canonical_values.append(_canonical_json(item))
    if canonical_values != sorted(canonical_values) or len(canonical_values) != len(
        set(canonical_values)
    ):
        raise LedgerOutputMembershipConflict(
            "manifest operand membership is not sorted and unique"
        )
    return tuple(parsed)


def _parse_membership_payload(
    *,
    schema_version: str,
    membership_payload: dict[str, Any],
) -> dict[str, Any]:
    expected_keys = set(_MEMBERSHIP_KEYS)
    if schema_version == MEMBERSHIP_SCHEMA_VERSION_V2:
        expected_keys.add("counterevidence_review_ids")
        expected_keys.add("counterreview_attestation_ids")
    elif schema_version != MEMBERSHIP_SCHEMA_VERSION:
        raise LedgerOutputMembershipConflict("manifest schema version is invalid")
    if set(membership_payload) != expected_keys:
        raise LedgerOutputMembershipConflict("manifest payload keys are invalid")
    return {
        "observation_ids": _parse_uuid_members(
            membership_payload, "observation_ids"
        ),
        "claim_ids": _parse_uuid_members(membership_payload, "claim_ids"),
        "claim_evidence_ids": _parse_uuid_members(
            membership_payload, "claim_evidence_ids"
        ),
        "metric_request_ids": _parse_uuid_members(
            membership_payload, "metric_request_ids"
        ),
        "metric_operand_keys": _parse_operand_members(membership_payload),
        "gap_ids": _parse_uuid_members(membership_payload, "gap_ids"),
        "contradiction_ids": _parse_uuid_members(
            membership_payload, "contradiction_ids"
        ),
        "counterevidence_review_ids": (
            _parse_uuid_members(
                membership_payload,
                "counterevidence_review_ids",
            )
            if schema_version == MEMBERSHIP_SCHEMA_VERSION_V2
            else ()
        ),
        "counterreview_attestation_ids": (
            _parse_uuid_members(
                membership_payload,
                "counterreview_attestation_ids",
            )
            if schema_version == MEMBERSHIP_SCHEMA_VERSION_V2
            else ()
        ),
    }


async def verify_worker_output_commit_membership(
    session: AsyncSession,
    *,
    tenant_key: str,
    task_id: UUID,
    worker_run_id: UUID,
    expected_evidence_bundle_version: int,
) -> VerifiedWorkerOutputCommit:
    """Verify one persisted WorkerOutput commit without opening another transaction."""

    commit = (
        await session.execute(
            select(worker_output_commits).where(
                worker_output_commits.c.tenant_key == tenant_key,
                worker_output_commits.c.task_id == task_id,
                worker_output_commits.c.worker_run_id == worker_run_id,
            )
        )
    ).mappings().one_or_none()
    v2_exists = await session.scalar(
        text("SELECT to_regclass('public.worker_output_commit_manifests_v2')")
    )
    v2_manifest = None
    if v2_exists is not None:
        v2_manifest = (
            await session.execute(
                select(worker_output_commit_manifests_v2).where(
                    worker_output_commit_manifests_v2.c.tenant_key == tenant_key,
                    worker_output_commit_manifests_v2.c.task_id == task_id,
                    worker_output_commit_manifests_v2.c.worker_run_id == worker_run_id,
                )
            )
        ).mappings().one_or_none()
    legacy_manifest = (
        await session.execute(
            select(worker_output_commit_manifests).where(
                worker_output_commit_manifests.c.tenant_key == tenant_key,
                worker_output_commit_manifests.c.task_id == task_id,
                worker_output_commit_manifests.c.worker_run_id == worker_run_id,
            )
        )
    ).mappings().one_or_none()
    if commit is None or (v2_manifest is None) == (legacy_manifest is None):
        raise LedgerOutputMembershipConflict(
            "worker output commit or membership manifest is missing"
        )
    manifest = v2_manifest or legacy_manifest
    assert manifest is not None
    if commit["evidence_bundle_version"] != expected_evidence_bundle_version:
        raise LedgerOutputMembershipConflict(
            "worker output commit belongs to a different Evidence Bundle"
        )
    membership_payload = manifest["membership_payload"]
    if not isinstance(membership_payload, dict):
        raise LedgerOutputMembershipConflict("manifest payload keys are invalid")
    schema_version = manifest["schema_version"]
    parsed = _parse_membership_payload(
        schema_version=schema_version,
        membership_payload=membership_payload,
    )
    observation_ids = parsed["observation_ids"]
    claim_ids = parsed["claim_ids"]
    claim_evidence_ids = parsed["claim_evidence_ids"]
    metric_request_ids = parsed["metric_request_ids"]
    metric_operand_keys = parsed["metric_operand_keys"]
    gap_ids = parsed["gap_ids"]
    contradiction_ids = parsed["contradiction_ids"]
    counterevidence_review_ids = parsed["counterevidence_review_ids"]
    counterreview_attestation_ids = parsed["counterreview_attestation_ids"]

    expected_manifest_hash = _compute_membership_manifest_hash(
        tenant_key=tenant_key,
        task_id=task_id,
        worker_run_id=worker_run_id,
        output_hash=commit["output_hash"],
        model_run_id=commit["model_run_id"],
        evidence_bundle_version=commit["evidence_bundle_version"],
        membership_payload=membership_payload,
        schema_version=schema_version,
    )
    if manifest["manifest_hash"] != expected_manifest_hash:
        raise LedgerOutputMembershipConflict("manifest hash is invalid")

    actual_claim_ids: tuple[UUID, ...] = ()
    if commit["model_run_id"] is not None:
        actual_claim_ids = tuple(
            sorted(
                (
                    await session.execute(
                        select(Claim.claim_id).where(
                            Claim.tenant_key == tenant_key,
                            Claim.task_id == task_id,
                            Claim.model_run_id == commit["model_run_id"],
                        )
                    )
                ).scalars(),
                key=str,
            )
        )
    actual_claim_evidence_ids: tuple[UUID, ...] = ()
    if claim_ids:
        actual_claim_evidence_ids = tuple(
            sorted(
                (
                    await session.execute(
                        select(ClaimEvidence.claim_evidence_id).where(
                            ClaimEvidence.tenant_key == tenant_key,
                            ClaimEvidence.claim_id.in_(claim_ids),
                        )
                    )
                ).scalars(),
                key=str,
            )
        )
    actual_observation_ids: tuple[UUID, ...] = ()
    if observation_ids:
        actual_observation_ids = tuple(
            sorted(
                (
                    await session.execute(
                        select(Observation.observation_id).where(
                            Observation.tenant_key == tenant_key,
                            Observation.task_id == task_id,
                            Observation.observation_id.in_(observation_ids),
                        )
                    )
                ).scalars(),
                key=str,
            )
        )
    actual_metric_request_ids = tuple(
        sorted(
            (
                await session.execute(
                    select(metric_requests.c.metric_request_id).where(
                        metric_requests.c.tenant_key == tenant_key,
                        metric_requests.c.task_id == task_id,
                        metric_requests.c.worker_run_id == worker_run_id,
                    )
                )
            ).scalars(),
            key=str,
        )
    )
    actual_metric_operand_keys = tuple(
        sorted(
            (
                await session.execute(
                    select(
                        metric_request_operands.c.metric_request_id,
                        metric_request_operands.c.operand_id,
                    )
                    .join(
                        metric_requests,
                        (
                            metric_requests.c.tenant_key
                            == metric_request_operands.c.tenant_key
                        )
                        & (
                            metric_requests.c.task_id
                            == metric_request_operands.c.task_id
                        )
                        & (
                            metric_requests.c.metric_request_id
                            == metric_request_operands.c.metric_request_id
                        ),
                    )
                    .where(
                        metric_requests.c.tenant_key == tenant_key,
                        metric_requests.c.task_id == task_id,
                        metric_requests.c.worker_run_id == worker_run_id,
                    )
                )
            ).tuples(),
            key=lambda item: (str(item[0]), str(item[1])),
        )
    )
    actual_gap_ids = tuple(
        sorted(
            (
                await session.execute(
                    select(evidence_gaps.c.gap_id).where(
                        evidence_gaps.c.tenant_key == tenant_key,
                        evidence_gaps.c.task_id == task_id,
                        evidence_gaps.c.worker_run_id == worker_run_id,
                    )
                )
            ).scalars(),
            key=str,
        )
    )
    actual_contradiction_ids = tuple(
        sorted(
            (
                await session.execute(
                    select(claim_contradictions.c.contradiction_id).where(
                        claim_contradictions.c.tenant_key == tenant_key,
                        claim_contradictions.c.task_id == task_id,
                        claim_contradictions.c.worker_run_id == worker_run_id,
                    )
                )
            ).scalars(),
            key=str,
        )
    )
    actual_counterevidence_review_ids: tuple[UUID, ...] = ()
    actual_counterreview_attestation_ids: tuple[UUID, ...] = ()
    if schema_version == MEMBERSHIP_SCHEMA_VERSION_V2:
        review_rows = (
            await session.execute(
                select(counterevidence_reviews).where(
                    counterevidence_reviews.c.tenant_key == tenant_key,
                    counterevidence_reviews.c.task_id == task_id,
                    counterevidence_reviews.c.worker_run_id == worker_run_id,
                )
            )
        ).mappings().all()
        verified_review_ids: list[UUID] = []
        for row in review_rows:
            payload = row["result_payload"]
            try:
                if not isinstance(payload, dict):
                    raise ValueError("counterevidence payload is invalid")
                review = CounterevidenceRecord.model_validate(payload)
                canonical_payload = review.model_dump(mode="json")
            except (TypeError, ValueError):
                raise LedgerOutputMembershipConflict(
                    "persisted counterevidence review is invalid"
                ) from None
            expected_query_hash = _logical_hash(
                {
                    "target_claim_id": review.target_claim_id,
                    "category": review.category,
                    "evidence_reference": review.evidence_reference,
                }
            )
            if not (
                row["counterevidence_review_id"] == review.counterevidence_id
                and row["task_id"] == review.task_id == task_id
                and row["claim_id"] == review.target_claim_id
                and row["evidence_bundle_version"]
                == expected_evidence_bundle_version
                and row["schema_version"] == "counterevidence-v1"
                and row["status"] == "completed"
                and row["completed_at"] is not None
                and row["result_hash"] == _logical_hash(canonical_payload)
                and row["query_hash"] == expected_query_hash
                and _canonical_json(payload) == _canonical_json(canonical_payload)
            ):
                raise LedgerOutputMembershipConflict(
                    "persisted counterevidence review is invalid"
                )
            verified_review_ids.append(review.counterevidence_id)
        actual_counterevidence_review_ids = tuple(
            sorted(verified_review_ids, key=str)
        )
        actual_counterreview_attestation_ids = tuple(
            sorted(
                (
                    await session.execute(
                        select(
                            worker_counterreview_attestations.c.attestation_id
                        ).where(
                            worker_counterreview_attestations.c.tenant_key
                            == tenant_key,
                            worker_counterreview_attestations.c.task_id == task_id,
                            worker_counterreview_attestations.c.worker_run_id
                            == worker_run_id,
                        )
                    )
                ).scalars(),
                key=str,
            )
        )
    if (
        actual_observation_ids != observation_ids
        or actual_claim_ids != claim_ids
        or actual_claim_evidence_ids != claim_evidence_ids
        or actual_metric_request_ids != metric_request_ids
        or actual_metric_operand_keys != metric_operand_keys
        or actual_gap_ids != gap_ids
        or actual_contradiction_ids != contradiction_ids
        or actual_counterevidence_review_ids != counterevidence_review_ids
        or actual_counterreview_attestation_ids != counterreview_attestation_ids
    ):
        raise LedgerOutputMembershipConflict(
            "persisted worker output membership does not match manifest"
        )

    return VerifiedWorkerOutputCommit(
        tenant_key=tenant_key,
        task_id=task_id,
        worker_run_id=worker_run_id,
        output_hash=commit["output_hash"],
        model_run_id=commit["model_run_id"],
        evidence_bundle_version=commit["evidence_bundle_version"],
        schema_version=schema_version,
        observation_ids=observation_ids,
        claim_ids=claim_ids,
        claim_evidence_ids=claim_evidence_ids,
        metric_request_ids=metric_request_ids,
        metric_operand_keys=metric_operand_keys,
        gap_ids=gap_ids,
        contradiction_ids=contradiction_ids,
        counterevidence_review_ids=counterevidence_review_ids,
        counterreview_attestation_ids=counterreview_attestation_ids,
        manifest_hash=manifest["manifest_hash"],
    )


def _metric_request_input_hash(request: Any, claim_id: UUID | None) -> str:
    payload = request.model_dump(mode="python")
    payload["claim_id"] = claim_id
    payload["operands"] = sorted(
        payload["operands"],
        key=lambda operand: (
            str(operand["source_id"]),
            str(operand["chunk_id"]),
            str(operand["operand_id"]),
        ),
    )
    return _logical_hash(payload)


class PostgresEvidenceLedger:
    """Validate and atomically persist one exact canonical WorkerOutput."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        self._session_factory = session_factory

    def prepare_runtime_write(
        self,
        entry: WorkerOutputLedgerEntry,
        *,
        work_item_id: UUID,
        attempt: int,
        lease_owner: str,
        worker_name: str,
        lease_generation: UUID,
    ) -> PreparedWorkerOutputWrite:
        """Prepare a no-I/O write for WorkItemRepository.succeed's transaction."""

        if attempt < 1:
            raise ValueError("attempt must be positive")
        if not lease_owner.strip():
            raise ValueError("lease_owner is required")
        if not worker_name.strip():
            raise ValueError("worker_name is required")
        plan = _build_write_plan(entry)
        fence = _RuntimeWriteFence(
            work_item_id=work_item_id,
            attempt=attempt,
            lease_owner=lease_owner,
            worker_name=worker_name,
            lease_generation=lease_generation,
        )

        async def persist(session: AsyncSession) -> None:
            try:
                await self._write_worker_output_in_session(
                    session,
                    entry,
                    plan,
                    runtime_fence=fence,
                )
            except LedgerWriteError:
                raise
            except SQLAlchemyError as error:
                raise LedgerPersistenceError("database operation failed") from error

        return PreparedWorkerOutputWrite(
            canonical_result=_canonical_value(entry.output.model_dump(mode="python")),
            payload_hash=plan.payload_hash,
            persist=persist,
        )

    async def write_worker_output(
        self, entry: WorkerOutputLedgerEntry
    ) -> LedgerWriteResult:
        plan = _build_write_plan(entry)
        try:
            async with self._session_factory.begin() as session:
                return await self._write_worker_output_in_session(session, entry, plan)
        except LedgerWriteError:
            raise
        except SQLAlchemyError as error:
            raise LedgerPersistenceError("database operation failed") from error

    async def _write_worker_output_in_session(
        self,
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
        plan: _LedgerWritePlan,
        *,
        runtime_fence: _RuntimeWriteFence | None = None,
    ) -> LedgerWriteResult:
        context, existing_commit = await self._lock_and_validate_runtime(
            session,
            entry,
            plan,
            runtime_fence=runtime_fence,
        )
        context = await self._validate_database_bindings(
            session,
            entry,
            plan,
            context,
            existing_commit=existing_commit,
        )
        if existing_commit is not None:
            return await self._load_replay_result(
                session,
                entry,
                plan,
                context,
                existing_commit,
            )

        await self._insert_observations(session, entry)
        await self._insert_claims(session, entry, plan, context)
        await self._insert_claim_evidence(session, entry, plan, context)
        await self._insert_metric_requests(session, entry, plan)
        await self._insert_metric_operands(session, entry)
        await self._insert_gaps(session, entry, plan)
        await self._insert_contradictions(session, entry, plan)
        await self._insert_counterevidence_reviews(session, entry)
        await self._insert_counterreview_attestation(session, entry)
        await self._insert_output_manifest(session, entry, plan, context)
        await self._insert_output_commit(session, entry, plan, context)
        return self._result(LedgerWriteStatus.COMMITTED, entry, plan)

    @staticmethod
    async def _lock_and_validate_runtime(
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
        plan: _LedgerWritePlan,
        *,
        runtime_fence: _RuntimeWriteFence | None = None,
    ) -> tuple[_ValidatedLedgerContext, Any | None]:
        runtime_item: RowMapping | None = None
        if runtime_fence is not None:
            runtime_item = (
                await session.execute(
                    select(research_work_items)
                    .where(
                        research_work_items.c.tenant_key == entry.tenant_key,
                        research_work_items.c.task_id == entry.task_id,
                        research_work_items.c.work_item_id
                        == runtime_fence.work_item_id,
                    )
                    .with_for_update()
                )
            ).mappings().one_or_none()
            if (
                runtime_item is None
                or runtime_item["state"] != "running"
                or runtime_item["attempt"] != runtime_fence.attempt
                or runtime_item["lease_owner"] != runtime_fence.lease_owner
                or runtime_item["lease_generation"]
                != runtime_fence.lease_generation
                or runtime_item["lease_expires_at"] is None
                or not bool(
                    await session.scalar(
                        select(
                            func.statement_timestamp()
                            < runtime_item["lease_expires_at"]
                        )
                    )
                )
            ):
                raise LedgerBindingError("runtime WorkItem fence is not live and exact")

        lock_key = f"{entry.tenant_key}:{entry.task_id}:{entry.worker_run_id}"
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:lock_key, 0))"),
            {"lock_key": lock_key},
        )
        worker = (
            await session.execute(
                select(research_worker_runs)
                .where(
                    research_worker_runs.c.tenant_key == entry.tenant_key,
                    research_worker_runs.c.task_id == entry.task_id,
                    research_worker_runs.c.worker_run_id == entry.worker_run_id,
                )
                .with_for_update()
            )
        ).mappings().one_or_none()
        existing_commit = (
            await session.execute(
                select(worker_output_commits).where(
                    worker_output_commits.c.tenant_key == entry.tenant_key,
                    worker_output_commits.c.task_id == entry.task_id,
                    worker_output_commits.c.worker_run_id == entry.worker_run_id,
                )
            )
        ).mappings().one_or_none()
        if (
            existing_commit is not None
            and existing_commit["output_hash"] != plan.payload_hash
        ):
            raise LedgerOutputConflict("worker run already committed a different output")
        worker_item = runtime_item
        if worker is not None and worker_item is None:
            worker_item = (
                await session.execute(
                    select(research_work_items)
                    .where(
                        research_work_items.c.tenant_key == entry.tenant_key,
                        research_work_items.c.task_id == entry.task_id,
                        research_work_items.c.work_item_id == worker["work_item_id"],
                    )
                    .with_for_update()
                )
            ).mappings().one_or_none()
        if runtime_fence is None:
            if (
                worker is None
                or worker["status"] != "succeeded"
                or worker["output_hash"] != plan.payload_hash
                or worker_item is None
                or worker_item["state"] != "succeeded"
                or worker_item["attempt"] != worker["attempt"]
                or worker_item["payload_hash"] != worker["input_hash"]
                or worker_item["result_hash"] != plan.payload_hash
            ):
                raise LedgerBindingError("worker run is not the exact succeeded output")
        elif (
            existing_commit is not None
            or worker is None
            or worker["status"] != "running"
            or worker["output_hash"] is not None
            or worker["work_item_id"] != runtime_fence.work_item_id
            or worker["attempt"] != runtime_fence.attempt
            or worker["worker_name"] != runtime_fence.lease_owner
            or runtime_item is None
            or runtime_item["work_kind"] != runtime_fence.worker_name
            or worker["input_hash"] != runtime_item["payload_hash"]
        ):
            raise LedgerBindingError("worker run is not the exact running runtime fence")

        if worker_item is None:
            raise LedgerBindingError("worker run WorkItem binding is missing")
        logical_worker_name = (
            runtime_fence.worker_name
            if runtime_fence is not None
            else str(worker_item["work_kind"])
        )
        if not logical_worker_name.strip():
            raise LedgerBindingError("logical worker identity is missing")

        bundle = (
            await session.execute(
                select(research_evidence_bundle_versions).where(
                    research_evidence_bundle_versions.c.tenant_key == entry.tenant_key,
                    research_evidence_bundle_versions.c.task_id == entry.task_id,
                    research_evidence_bundle_versions.c.evidence_bundle_version
                    == entry.evidence_bundle_version,
                )
            )
        ).mappings().one_or_none()
        if bundle is None:
            raise LedgerBindingError("evidence bundle version is missing")
        acl_status = await session.scalar(
            select(ACLCheckRun.status).where(
                ACLCheckRun.tenant_key == entry.tenant_key,
                ACLCheckRun.acl_check_run_id == bundle["acl_snapshot_id"],
            )
        )
        if acl_status != "succeeded":
            raise LedgerBindingError("evidence bundle ACL snapshot is not succeeded")

        gap_only = _is_gap_only_output(entry.output)
        model_run = await session.scalar(
            select(ModelRun).where(
                ModelRun.tenant_key == entry.tenant_key,
                ModelRun.task_id == entry.task_id,
                ModelRun.request_id == entry.worker_run_id,
            )
        )
        if not gap_only and model_run is None:
            model_run = await session.scalar(
                select(ModelRun)
                .join(
                    worker_model_outputs,
                    and_(
                        worker_model_outputs.c.tenant_key == ModelRun.tenant_key,
                        worker_model_outputs.c.task_id == ModelRun.task_id,
                        worker_model_outputs.c.model_run_id
                        == ModelRun.model_run_id,
                    ),
                )
                .join(
                    worker_model_output_uses,
                    and_(
                        worker_model_output_uses.c.tenant_key
                        == worker_model_outputs.c.tenant_key,
                        worker_model_output_uses.c.task_id
                        == worker_model_outputs.c.task_id,
                        worker_model_output_uses.c.typed_output_id
                        == worker_model_outputs.c.typed_output_id,
                    ),
                )
                .where(
                    worker_model_output_uses.c.tenant_key == entry.tenant_key,
                    worker_model_output_uses.c.task_id == entry.task_id,
                    worker_model_output_uses.c.worker_run_id
                    == entry.worker_run_id,
                )
            )
        if gap_only:
            if model_run is not None and (
                model_run.status != "failed" or model_run.output_hash is not None
            ):
                raise LedgerBindingError(
                    "gap-only output requires no ModelRun or the exact failed ModelRun"
                )
            if model_run is None and entry.allowed_source_ids:
                raise LedgerBindingError(
                    "gap-only output without a ModelRun requires empty allowed sources"
                )
            if model_run is not None and not entry.allowed_source_ids:
                raise LedgerBindingError(
                    "failed ModelRun gap requires exact nonempty allowed sources"
                )
        elif (
            model_run is None
            or model_run.status != "succeeded"
            or model_run.output_hash is None
        ):
            raise LedgerBindingError("succeeded ModelRun for worker request is missing")

        model_sources = (
            frozenset(model_run.input_source_ids)
            if model_run is not None
            else frozenset()
        )
        output_sources = frozenset(
            observation.source_id for observation in entry.output.observations
        )
        if model_run is not None and model_sources != entry.allowed_source_ids:
            raise LedgerBindingError(
                "allowed source set must equal the exact ModelRun input sources"
            )
        if not output_sources.issubset(model_sources):
            raise LedgerBindingError("WorkerOutput cites sources absent from ModelRun input")

        return (
            _ValidatedLedgerContext(
                model_run_id=(
                    model_run.model_run_id if model_run is not None else None
                ),
                worker_name=logical_worker_name,
                root_source_by_chunk={},
            ),
            existing_commit,
        )

    @staticmethod
    async def _validate_database_bindings(
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
        plan: _LedgerWritePlan,
        context: _ValidatedLedgerContext,
        *,
        existing_commit: RowMapping | None,
    ) -> _ValidatedLedgerContext:
        allowed_sources = set(entry.allowed_source_ids)
        if allowed_sources:
            persisted_allowed = set(
                (
                    await session.execute(
                        select(Source.source_id)
                        .where(
                            Source.tenant_key == entry.tenant_key,
                            Source.source_id.in_(allowed_sources),
                            Source.status == "active",
                        )
                        .order_by(Source.source_id)
                        .with_for_update(read=True, of=Source)
                    )
                ).scalars()
            )
            if persisted_allowed != allowed_sources:
                raise LedgerBindingError("allowed source set contains an unknown source")

        observed_chunk_ids = {
            observation.chunk_id for observation in entry.output.observations
        }
        lineage_rows: list[RowMapping] = []
        if observed_chunk_ids:
            lineage_result = await session.execute(
                select(
                    Chunk.chunk_id,
                    Chunk.source_revision_id,
                    Chunk.status.label("chunk_status"),
                    SourceRevision.source_id,
                    SourceRevision.status.label("revision_status"),
                    Source.root_source_id,
                    Source.source_locator,
                    Source.status.label("source_status"),
                )
                .join(
                    SourceRevision,
                    (SourceRevision.tenant_key == Chunk.tenant_key)
                    & (
                        SourceRevision.source_revision_id
                        == Chunk.source_revision_id
                    ),
                )
                .join(
                    Source,
                    (Source.tenant_key == SourceRevision.tenant_key)
                    & (Source.source_id == SourceRevision.source_id),
                )
                .where(
                    Chunk.tenant_key == entry.tenant_key,
                    Chunk.chunk_id.in_(observed_chunk_ids),
                )
                .order_by(Chunk.chunk_id)
                .with_for_update(read=True, of=(Chunk, SourceRevision, Source))
            )
            lineage_rows = list(lineage_result.mappings().all())
        lineage_by_chunk = {row["chunk_id"]: row for row in lineage_rows}
        if set(lineage_by_chunk) != observed_chunk_ids:
            raise LedgerBindingError("one or more observation chunks are missing")

        roots: dict[UUID, UUID] = {}
        for observation in entry.output.observations:
            row = lineage_by_chunk[observation.chunk_id]
            if (
                row["source_id"] != observation.source_id
                or row["source_revision_id"] != observation.source_revision_id
            ):
                raise LedgerBindingError(
                    "observation chunk/revision/source binding is invalid"
                )
            if row["source_locator"] != observation.source_locator:
                raise LedgerBindingError("locator is invalid")
            if (
                row["chunk_status"] != "active"
                or row["revision_status"] != "active"
                or row["source_status"] != "active"
            ):
                raise LedgerBindingError("observation source/revision/chunk is invalid")
            roots[observation.chunk_id] = row["root_source_id"] or row["source_id"]

        metric_definition_ids = {
            request.metric_definition_id for request in entry.output.metric_requests
        }
        if metric_definition_ids:
            from app.db.models.evidence import MetricDefinition

            definition_rows = (
                await session.execute(
                    select(
                        MetricDefinition.metric_definition_id,
                        MetricDefinition.unit,
                        MetricDefinition.grain,
                        MetricDefinition.window,
                    ).where(
                        MetricDefinition.tenant_key == entry.tenant_key,
                        MetricDefinition.metric_definition_id.in_(
                            metric_definition_ids
                        ),
                    )
                    .order_by(MetricDefinition.metric_definition_id)
                    .with_for_update(read=True, of=MetricDefinition)
                )
            ).mappings().all()
            definitions_by_id = {
                row["metric_definition_id"]: row for row in definition_rows
            }
            if set(definitions_by_id) != metric_definition_ids:
                raise LedgerBindingError("metric definition binding is missing")
            for request in entry.output.metric_requests:
                definition = definitions_by_id[request.metric_definition_id]
                if (
                    request.result_unit != definition["unit"]
                    or request.result_grain != definition["grain"]
                    or request.result_window != definition["window"]
                ):
                    raise LedgerBindingError("metric definition scope is invalid")

        referenced_claim_ids = {
            claim_id
            for contradiction in entry.output.contradictions
            for claim_id in (contradiction.claim_id_a, contradiction.claim_id_b)
        }
        external_claim_ids = referenced_claim_ids - set(plan.claim_ids)
        if external_claim_ids:
            persisted_claims = set(
                (
                    await session.execute(
                        select(Claim.claim_id).where(
                            Claim.tenant_key == entry.tenant_key,
                            Claim.task_id == entry.task_id,
                            Claim.claim_id.in_(external_claim_ids),
                        )
                    )
                ).scalars()
            )
            if persisted_claims != external_claim_ids:
                raise LedgerBindingError("contradiction references an unknown Claim")

        review_target_ids = {
            review.target_claim_id
            for review in entry.output.counterevidence_reviews
        }
        if review_target_ids:
            persisted_review_targets = set(
                (
                    await session.execute(
                        select(Claim.claim_id).where(
                            Claim.tenant_key == entry.tenant_key,
                            Claim.task_id == entry.task_id,
                            Claim.claim_id.in_(review_target_ids),
                        )
                    )
                ).scalars()
            )
            if persisted_review_targets != review_target_ids:
                raise LedgerBindingError(
                    "counterevidence review references an unknown prior Claim"
                )
        observed_chunk_ids = {
            observation.chunk_id for observation in entry.output.observations
        }
        if any(
            not set(review.evidence_chunk_ids).issubset(observed_chunk_ids)
            for review in entry.output.counterevidence_reviews
        ):
            raise LedgerBindingError(
                "counterevidence review references an unknown evidence chunk"
            )

        roots = await PostgresEvidenceLedger._validate_exact_bundle_membership(
            session,
            entry,
            existing_commit=existing_commit,
            fallback_roots=roots,
        )

        await PostgresEvidenceLedger._validate_worker_output_projection(
            session,
            entry,
            context,
            existing_commit=existing_commit,
        )
        await PostgresEvidenceLedger._validate_counterreview_binding(
            session,
            entry,
            context,
            existing_commit=existing_commit,
        )

        if existing_commit is None:
            await PostgresEvidenceLedger._require_output_ids_absent(session, entry, plan)
        return _ValidatedLedgerContext(
            model_run_id=context.model_run_id,
            worker_name=context.worker_name,
            root_source_by_chunk=roots,
        )

    @staticmethod
    async def _authoritative_predecessor_worker_runs(
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
        spec: WorkerExecutionSpec,
    ) -> tuple[UUID, ...]:
        dependency_ids = frozenset(
            UUID(str(value))
            for value in (
                await session.execute(
                    select(
                        research_work_item_dependencies.c.depends_on_work_item_id
                    ).where(
                        research_work_item_dependencies.c.tenant_key
                        == entry.tenant_key,
                        research_work_item_dependencies.c.task_id == entry.task_id,
                        research_work_item_dependencies.c.work_item_id
                        == spec.work_item_id,
                    )
                )
            ).scalars()
        )
        if spec.work_kind in _DOMAIN_WORK_KINDS:
            if dependency_ids or spec.context_seed.prior_claim_ids:
                raise LedgerBindingError("Worker dependency authority is invalid")
            return ()

        rows = (
            await session.execute(
                select(
                    research_work_items.c.work_item_id,
                    research_work_items.c.work_kind,
                    research_work_items.c.state,
                    research_work_items.c.result_hash,
                    research_worker_execution_specs.c.approved_subquestion_id,
                    research_worker_runs.c.worker_run_id,
                    research_worker_runs.c.status.label("worker_status"),
                    research_worker_runs.c.output_hash,
                    worker_output_commits.c.output_hash.label("commit_output_hash"),
                )
                .select_from(
                    research_work_items.join(
                        research_worker_execution_specs,
                        and_(
                            research_worker_execution_specs.c.tenant_key
                            == research_work_items.c.tenant_key,
                            research_worker_execution_specs.c.task_id
                            == research_work_items.c.task_id,
                            research_worker_execution_specs.c.work_item_id
                            == research_work_items.c.work_item_id,
                        ),
                    ).join(
                        research_worker_runs,
                        and_(
                            research_worker_runs.c.tenant_key
                            == research_work_items.c.tenant_key,
                            research_worker_runs.c.task_id
                            == research_work_items.c.task_id,
                            research_worker_runs.c.work_item_id
                            == research_work_items.c.work_item_id,
                            research_worker_runs.c.attempt
                            == research_work_items.c.attempt,
                        ),
                    ).join(
                        worker_output_commits,
                        and_(
                            worker_output_commits.c.tenant_key
                            == research_worker_runs.c.tenant_key,
                            worker_output_commits.c.task_id
                            == research_worker_runs.c.task_id,
                            worker_output_commits.c.worker_run_id
                            == research_worker_runs.c.worker_run_id,
                        ),
                    )
                )
                .where(
                    research_work_items.c.tenant_key == entry.tenant_key,
                    research_work_items.c.task_id == entry.task_id,
                    research_work_items.c.work_item_id.in_(dependency_ids),
                )
            )
        ).mappings().all()
        rows_by_id = {UUID(str(row["work_item_id"])): row for row in rows}
        rows_are_terminal = set(rows_by_id) == set(dependency_ids) and all(
            row["state"] == "succeeded"
            and row["worker_status"] == "succeeded"
            and row["result_hash"] is not None
            and row["result_hash"]
            == row["output_hash"]
            == row["commit_output_hash"]
            for row in rows
        )
        if spec.work_kind == "opportunity_scoring":
            shape_is_exact = (
                len(rows) == len(_DOMAIN_WORK_KINDS)
                and {str(row["work_kind"]) for row in rows} == _DOMAIN_WORK_KINDS
                and {
                    UUID(str(row["approved_subquestion_id"])) for row in rows
                }
                == {spec.approved_subquestion_id}
            )
        elif spec.work_kind == "red_team":
            shape_is_exact = (
                len(rows) == 1
                and str(rows[0]["work_kind"]) == "opportunity_scoring"
                and UUID(str(rows[0]["approved_subquestion_id"]))
                == spec.approved_subquestion_id
            )
        else:
            shape_is_exact = False
        if not rows_are_terminal or not shape_is_exact:
            raise LedgerBindingError("Worker dependency authority is invalid")
        return tuple(
            UUID(str(row["worker_run_id"]))
            for row in sorted(
                rows,
                key=lambda row: (str(row["work_kind"]), str(row["work_item_id"])),
            )
        )

    @staticmethod
    async def _validate_worker_output_projection(
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
        context: _ValidatedLedgerContext,
        *,
        existing_commit: RowMapping | None,
    ) -> None:
        if existing_commit is not None:
            legacy_manifest = await session.scalar(
                select(worker_output_commit_manifests.c.worker_run_id).where(
                    worker_output_commit_manifests.c.tenant_key == entry.tenant_key,
                    worker_output_commit_manifests.c.task_id == entry.task_id,
                    worker_output_commit_manifests.c.worker_run_id
                    == entry.worker_run_id,
                )
            )
            v2_manifest = await session.scalar(
                select(worker_output_commit_manifests_v2.c.worker_run_id).where(
                    worker_output_commit_manifests_v2.c.tenant_key
                    == entry.tenant_key,
                    worker_output_commit_manifests_v2.c.task_id == entry.task_id,
                    worker_output_commit_manifests_v2.c.worker_run_id
                    == entry.worker_run_id,
                )
            )
            if legacy_manifest is not None and v2_manifest is None:
                return

        spec_row = (
            await session.execute(
                select(
                    research_worker_execution_specs.c.work_item_id,
                    research_worker_execution_specs.c.work_kind,
                    research_worker_execution_specs.c.evidence_bundle_version,
                    research_worker_execution_specs.c.spec_payload_json,
                    research_worker_execution_specs.c.spec_hash,
                )
                .join(
                    research_worker_runs,
                    and_(
                        research_worker_runs.c.tenant_key
                        == research_worker_execution_specs.c.tenant_key,
                        research_worker_runs.c.task_id
                        == research_worker_execution_specs.c.task_id,
                        research_worker_runs.c.work_item_id
                        == research_worker_execution_specs.c.work_item_id,
                    ),
                )
                .where(
                    research_worker_runs.c.tenant_key == entry.tenant_key,
                    research_worker_runs.c.task_id == entry.task_id,
                    research_worker_runs.c.worker_run_id == entry.worker_run_id,
                )
            )
        ).mappings().one_or_none()
        if spec_row is None:
            raise LedgerBindingError("Worker execution spec is missing")
        try:
            spec = WorkerExecutionSpec.model_validate_json(
                spec_row["spec_payload_json"]
            )
        except (TypeError, ValueError):
            raise LedgerBindingError("Worker execution spec is invalid") from None
        if not (
            spec.task_id == entry.task_id
            and spec.work_item_id == spec_row["work_item_id"]
            and spec.work_kind == spec_row["work_kind"] == context.worker_name
            and spec.context_seed.evidence_bundle_version
            == spec_row["evidence_bundle_version"]
            == entry.evidence_bundle_version
            and canonical_worker_execution_spec_hash(spec) == spec_row["spec_hash"]
            and spec.worker_input.task_id == entry.task_id
            and spec.worker_input.subquestion_id == entry.output.subquestion_id
            and set(spec.worker_input.allowed_source_ids)
            == set(entry.allowed_source_ids)
        ):
            raise LedgerBindingError("Worker execution spec is invalid")

        run_context = WorkerRunContext(
            tenant_key=entry.tenant_key,
            worker_run_id=entry.worker_run_id,
            execution_spec_hash=spec_row["spec_hash"],
            **spec.context_seed.model_dump(mode="python"),
        )
        upstream_run_ids = (
            await PostgresEvidenceLedger._authoritative_predecessor_worker_runs(
                session,
                entry,
                spec,
            )
        )
        prior_claim_ids = spec.context_seed.prior_claim_ids
        prior_claims: tuple[ClaimRecord, ...] = ()
        verified_claim_ids: set[UUID] = set()
        authoritative_high_impact_claim_ids: set[UUID] = set()
        try:
            for upstream_run_id in upstream_run_ids:
                verified = await verify_worker_output_commit_membership(
                    session,
                    tenant_key=entry.tenant_key,
                    task_id=entry.task_id,
                    worker_run_id=upstream_run_id,
                    expected_evidence_bundle_version=entry.evidence_bundle_version,
                )
                if verified.schema_version != MEMBERSHIP_SCHEMA_VERSION_V2:
                    raise LedgerOutputMembershipConflict(
                        "upstream Worker membership is not v2"
                    )
                verified_claim_ids.update(verified.claim_ids)
        except LedgerOutputMembershipConflict:
            raise LedgerBindingError(
                "prior Claim verified membership is invalid"
            ) from None
        if verified_claim_ids != set(prior_claim_ids):
            raise LedgerBindingError("prior Claim dependency authority is invalid")
        if prior_claim_ids:
            claim_rows = (
                await session.execute(
                    select(Claim).where(
                        Claim.tenant_key == entry.tenant_key,
                        Claim.task_id == entry.task_id,
                        Claim.claim_id.in_(prior_claim_ids),
                        Claim.validation_state.in_(("draft", "supported", "contested")),
                        (
                            Claim.valid_until.is_(None)
                            | (Claim.valid_until > func.statement_timestamp())
                        ),
                    ).with_for_update(read=True, of=Claim)
                )
            ).scalars().all()
            by_claim_id = {row.claim_id: row for row in claim_rows}
            if set(by_claim_id) != set(prior_claim_ids):
                raise LedgerBindingError("prior Claim is not current and exact")
            authoritative_high_impact_claim_ids = {
                row.claim_id
                for row in claim_rows
                if row.claim_type in ("inference", "recommendation")
            }
            prior_claims = tuple(
                ClaimRecord(
                    claim_id=row.claim_id,
                    task_id=row.task_id,
                    claim_type=row.claim_type,
                    statement=row.statement,
                    subject_entity_ids=row.subject_entity_ids,
                    metric_definition_id=row.metric_definition_id,
                    event_time_start=row.event_time_start,
                    event_time_end=row.event_time_end,
                    valid_until=row.valid_until,
                    confidence_level=row.confidence_level,
                    validation_state=row.validation_state,
                    created_by_worker=row.created_by_worker,
                    model_run_id=row.model_run_id,
                )
                for claim_id in prior_claim_ids
                for row in (by_claim_id[claim_id],)
            )

        declared_high_impact_claim_ids = set(
            spec.context_seed.high_impact_claim_ids
        )
        if (
            spec.work_kind == "red_team"
            and declared_high_impact_claim_ids
            != authoritative_high_impact_claim_ids
        ) or (
            spec.work_kind != "red_team" and declared_high_impact_claim_ids
        ):
            raise LedgerBindingError(
                "high-impact Claim dependency authority is invalid"
            )

        allowed_sources = frozenset(spec.worker_input.allowed_source_ids)
        materials: tuple[WorkerEvidenceMaterial, ...] = ()
        if allowed_sources:
            expected_chunks = set(
                (
                    await session.execute(
                        select(research_evidence_bundle_members.c.chunk_id).where(
                            research_evidence_bundle_members.c.tenant_key
                            == entry.tenant_key,
                            research_evidence_bundle_members.c.task_id == entry.task_id,
                            research_evidence_bundle_members.c.evidence_bundle_version
                            == entry.evidence_bundle_version,
                            research_evidence_bundle_members.c.source_id.in_(
                                allowed_sources
                            ),
                        )
                    )
                ).scalars()
            )
            material_rows = (
                await session.execute(
                    DatabaseWorkerEvidenceReader._current_member_query(
                        tenant_key=entry.tenant_key,
                        task_id=entry.task_id,
                        evidence_bundle_version=entry.evidence_bundle_version,
                        allowed_source_ids=allowed_sources,
                    )
                )
            ).mappings().all()
            if {row["chunk_id"] for row in material_rows} != expected_chunks:
                raise LedgerBindingError(
                    "frozen Bundle material is missing or no longer exact"
                )
            try:
                materials = tuple(
                    WorkerEvidenceMaterial.model_validate(row)
                    for row in sorted(
                        material_rows,
                        key=lambda row: (str(row["source_id"]), str(row["chunk_id"])),
                    )
                )
            except (TypeError, ValueError):
                raise LedgerBindingError("frozen Bundle material is invalid") from None

        projector = WorkerOutputProjector.for_work_kind(context.worker_name)
        model_run = None
        if context.model_run_id is not None:
            model_run = await session.scalar(
                select(ModelRun).where(
                    ModelRun.tenant_key == entry.tenant_key,
                    ModelRun.task_id == entry.task_id,
                    ModelRun.model_run_id == context.model_run_id,
                )
            )
        typed_row = (
            await session.execute(
                select(worker_model_outputs)
                .select_from(
                    worker_model_output_uses.join(
                        worker_model_outputs,
                        and_(
                            worker_model_outputs.c.tenant_key
                            == worker_model_output_uses.c.tenant_key,
                            worker_model_outputs.c.task_id
                            == worker_model_output_uses.c.task_id,
                            worker_model_outputs.c.typed_output_id
                            == worker_model_output_uses.c.typed_output_id,
                        ),
                    )
                )
                .where(
                    worker_model_output_uses.c.tenant_key == entry.tenant_key,
                    worker_model_output_uses.c.task_id == entry.task_id,
                    worker_model_output_uses.c.worker_run_id == entry.worker_run_id,
                )
            )
        ).mappings().one_or_none()

        try:
            if model_run is None:
                if typed_row is not None:
                    raise LedgerBindingError(
                        "typed output exists without its exact ModelRun"
                    )
                projected = projector.gap_output(
                    worker_input=spec.worker_input,
                    context=run_context,
                    caused_by="NO_DATA",
                    description="No exact Evidence Bundle material is available.",
                )
            elif model_run.status == "failed":
                if typed_row is not None:
                    raise LedgerBindingError(
                        "failed ModelRun cannot bind a typed output"
                    )
                if not model_run.safe_error_code:
                    raise LedgerBindingError(
                        "failed ModelRun safe error code is missing"
                    )
                projected = projector.gap_output(
                    worker_input=spec.worker_input,
                    context=run_context,
                    caused_by=model_run.safe_error_code,
                    description="The structured model provider was unavailable.",
                )
            else:
                if model_run.status != "succeeded" or typed_row is None:
                    raise LedgerBindingError(
                        "succeeded ModelRun exact typed output is missing"
                    )
                typed_output = TypedModelOutputRecord(
                    output_schema_name=typed_row["output_schema_name"],
                    output_schema_version=typed_row["output_schema_version"],
                    output_payload=typed_row["output_payload"],
                    output_hash=typed_row["output_hash"],
                )
                typed_draft = projector.draft_type.model_validate(
                    typed_output.output_payload
                )
                expected_schema_version = (
                    f"m1a-{context.worker_name.replace('_', '-')}-draft-v1"
                )
                if not (
                    typed_row["work_item_id"] == spec.work_item_id
                    and typed_row["origin_worker_run_id"]
                    == model_run.request_id
                    and typed_row["model_run_id"] == model_run.model_run_id
                    and typed_row["execution_spec_hash"] == spec_row["spec_hash"]
                    and typed_row["prompt_template_version"]
                    == f"m1a-{context.worker_name.replace('_', '-')}-prompt-v1"
                    and typed_output.output_schema_name
                    == projector.draft_type.__name__
                    and typed_output.output_schema_version
                    == expected_schema_version
                    and canonical_typed_model_output(
                        typed_draft,
                        schema_version=expected_schema_version,
                    )
                    == typed_output
                ):
                    raise LedgerBindingError("exact typed output binding is invalid")
                projected = projector.project(
                    worker_input=spec.worker_input,
                    context=run_context,
                    materials=materials,
                    prior_claims=prior_claims,
                    draft=typed_draft,
                )
        except WorkerDraftError as error:
            raise LedgerBindingError(error.detail) from None
        except (TypeError, ValueError):
            raise LedgerBindingError("exact typed output is invalid") from None

        if _canonical_json(projected.model_dump(mode="json")) != _canonical_json(
            entry.output.model_dump(mode="json")
        ):
            raise LedgerBindingError(
                "WorkerOutput does not match exact typed projection"
            )

    @staticmethod
    async def _validate_counterreview_binding(
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
        context: _ValidatedLedgerContext,
        *,
        existing_commit: RowMapping | None,
    ) -> None:
        reviews = entry.output.counterevidence_reviews
        attestation = entry.output.counterreview_attestation
        if not reviews and attestation is None:
            return
        if context.worker_name != "red_team":
            raise LedgerBindingError(
                "counterreview output is restricted to the Red Team worker"
            )
        if not reviews or attestation is None:
            raise LedgerBindingError(
                "Red Team reviews require their exact counterreview attestation"
            )

        persisted_attestation = (
            await session.execute(
                select(worker_counterreview_attestations).where(
                    worker_counterreview_attestations.c.tenant_key
                    == entry.tenant_key,
                    worker_counterreview_attestations.c.task_id == entry.task_id,
                    worker_counterreview_attestations.c.worker_run_id
                    == entry.worker_run_id,
                )
            )
        ).mappings().one_or_none()
        if existing_commit is None:
            if persisted_attestation is not None:
                raise LedgerBindingError(
                    "counterreview attestation identity already exists"
                )
            return
        payload = attestation.model_dump(mode="json")
        if persisted_attestation is None or not (
            persisted_attestation["attestation_id"] == attestation.attestation_id
            and persisted_attestation["execution_spec_hash"]
            == attestation.execution_spec_hash
            and persisted_attestation["schema_version"]
            == "counterreview-attestation-v1"
            and _canonical_json(persisted_attestation["result_payload"])
            == _canonical_json(payload)
            and persisted_attestation["result_hash"] == _logical_hash(payload)
        ):
            raise LedgerBindingError(
                "persisted counterreview attestation is invalid"
            )
        spec_row = (
            await session.execute(
                select(
                    research_worker_execution_specs.c.work_item_id,
                    research_worker_execution_specs.c.work_kind,
                    research_worker_execution_specs.c.evidence_bundle_version,
                    research_worker_execution_specs.c.spec_payload_json,
                    research_worker_execution_specs.c.spec_hash,
                )
                .select_from(
                    research_worker_execution_specs.join(
                        research_worker_runs,
                        and_(
                            research_worker_runs.c.tenant_key
                            == research_worker_execution_specs.c.tenant_key,
                            research_worker_runs.c.task_id
                            == research_worker_execution_specs.c.task_id,
                            research_worker_runs.c.work_item_id
                            == research_worker_execution_specs.c.work_item_id,
                        ),
                    )
                )
                .where(
                    research_worker_runs.c.tenant_key == entry.tenant_key,
                    research_worker_runs.c.task_id == entry.task_id,
                    research_worker_runs.c.worker_run_id == entry.worker_run_id,
                )
            )
        ).mappings().one_or_none()
        if spec_row is None:
            raise LedgerBindingError("Red Team execution spec is missing")
        try:
            spec = WorkerExecutionSpec.model_validate_json(
                spec_row["spec_payload_json"]
            )
        except (TypeError, ValueError):
            raise LedgerBindingError("Red Team execution spec is invalid") from None
        if not (
            spec.work_kind == spec_row["work_kind"] == "red_team"
            and spec.task_id == entry.task_id
            and spec.work_item_id == spec_row["work_item_id"]
            and spec.context_seed.evidence_bundle_version
            == spec_row["evidence_bundle_version"]
            == entry.evidence_bundle_version
            and canonical_worker_execution_spec_hash(spec) == spec_row["spec_hash"]
            and set(spec.worker_input.allowed_source_ids)
            == set(entry.allowed_source_ids)
        ):
            raise LedgerBindingError("Red Team execution spec is invalid")

        expected_targets = set(spec.context_seed.high_impact_claim_ids)
        reviewed_targets = {review.target_claim_id for review in reviews}
        if not (
            attestation.execution_spec_hash == spec_row["spec_hash"]
            and set(attestation.expected_target_claim_ids) == expected_targets
            and set(attestation.reviewed_target_claim_ids) == expected_targets
            and reviewed_targets == expected_targets
        ):
            raise LedgerBindingError(
                "counterreview attestation does not match exact spec targets"
            )

        typed_row = (
            await session.execute(
                select(worker_model_outputs)
                .select_from(
                    worker_model_output_uses.join(
                        worker_model_outputs,
                        and_(
                            worker_model_outputs.c.tenant_key
                            == worker_model_output_uses.c.tenant_key,
                            worker_model_outputs.c.task_id
                            == worker_model_output_uses.c.task_id,
                            worker_model_outputs.c.typed_output_id
                            == worker_model_output_uses.c.typed_output_id,
                        ),
                    )
                )
                .where(
                    worker_model_output_uses.c.tenant_key == entry.tenant_key,
                    worker_model_output_uses.c.task_id == entry.task_id,
                    worker_model_output_uses.c.worker_run_id
                    == entry.worker_run_id,
                )
            )
        ).mappings().one_or_none()
        if typed_row is None:
            raise LedgerBindingError("Red Team typed model output is missing")
        try:
            typed_output = TypedModelOutputRecord(
                output_schema_name=typed_row["output_schema_name"],
                output_schema_version=typed_row["output_schema_version"],
                output_payload=typed_row["output_payload"],
                output_hash=typed_row["output_hash"],
            )
            typed_draft = RedTeamDraft.model_validate(typed_output.output_payload)
        except (TypeError, ValueError):
            raise LedgerBindingError("Red Team typed model output is invalid") from None
        if not (
            typed_row["model_run_id"] == context.model_run_id
            and typed_row["origin_worker_run_id"] == typed_row["request_id"]
            and typed_row["execution_spec_hash"] == spec_row["spec_hash"]
            and typed_row["prompt_template_version"]
            == "m1a-red-team-prompt-v1"
            and typed_output.output_schema_name == "RedTeamDraft"
            and typed_output.output_schema_version
            == "m1a-red-team-draft-v1"
            and canonical_typed_model_output(
                typed_draft,
                schema_version=typed_output.output_schema_version,
            )
            == typed_output
            and typed_draft.counter_search_completed
            == attestation.counter_search_completed
            and set(typed_draft.categories_checked)
            == set(attestation.categories_checked)
        ):
            raise LedgerBindingError("Red Team typed model output is invalid")

        typed_review_payloads = sorted(
            (
                review.model_dump(mode="json")
                for review in typed_draft.counterevidence_reviews
            ),
            key=_canonical_json,
        )
        output_review_payloads = sorted(
            (
                {
                    "target_claim_id": str(review.target_claim_id),
                    "category": review.category.value,
                    "description": review.description,
                    "severity": review.severity,
                    "evidence_reference": review.evidence_reference,
                    "evidence_chunk_ids": [
                        str(chunk_id) for chunk_id in review.evidence_chunk_ids
                    ],
                }
                for review in reviews
            ),
            key=_canonical_json,
        )
        if typed_review_payloads != output_review_payloads:
            raise LedgerBindingError(
                "WorkerOutput reviews do not match Red Team typed output"
            )

    @staticmethod
    async def _validate_exact_bundle_membership(
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
        *,
        existing_commit: RowMapping | None,
        fallback_roots: dict[UUID, UUID],
    ) -> dict[UUID, UUID]:
        v2_table = await session.scalar(
            text("SELECT to_regclass('public.worker_output_commit_manifests_v2')")
        )
        if v2_table is None:
            return fallback_roots
        if existing_commit is not None:
            v2_manifest = await session.scalar(
                select(worker_output_commit_manifests_v2.c.worker_run_id).where(
                    worker_output_commit_manifests_v2.c.tenant_key
                    == entry.tenant_key,
                    worker_output_commit_manifests_v2.c.task_id == entry.task_id,
                    worker_output_commit_manifests_v2.c.worker_run_id
                    == entry.worker_run_id,
                )
            )
            if v2_manifest is None:
                return fallback_roots

        member = research_evidence_bundle_members
        member_rows = (
            await session.execute(
                select(
                    member.c.chunk_id,
                    member.c.source_id,
                    member.c.root_source_id,
                    member.c.source_revision_id,
                    member.c.resource_id,
                    member.c.source_locator,
                    member.c.content_hash,
                    member.c.locator_hash,
                    member.c.event_time,
                    member.c.captured_at,
                )
                .where(
                    member.c.tenant_key == entry.tenant_key,
                    member.c.task_id == entry.task_id,
                    member.c.evidence_bundle_version
                    == entry.evidence_bundle_version,
                )
                .order_by(member.c.chunk_id)
            )
        ).mappings().all()
        member_source_ids = {row["source_id"] for row in member_rows}
        if not set(entry.allowed_source_ids).issubset(member_source_ids):
            raise LedgerBindingError(
                "allowed source set is not an exact Bundle member projection"
            )

        projected_rows = [
            row
            for row in member_rows
            if row["source_id"] in entry.allowed_source_ids
        ]
        if projected_rows:
            current_rows = (
                await session.execute(
                    select(member.c.chunk_id)
                    .select_from(
                        member.join(
                            research_evidence_bundle_versions,
                            and_(
                                research_evidence_bundle_versions.c.tenant_key
                                == member.c.tenant_key,
                                research_evidence_bundle_versions.c.task_id
                                == member.c.task_id,
                                research_evidence_bundle_versions.c.evidence_bundle_version
                                == member.c.evidence_bundle_version,
                            ),
                        )
                        .join(
                            ACLCheckEntry,
                            and_(
                                ACLCheckEntry.tenant_key == member.c.tenant_key,
                                ACLCheckEntry.acl_check_run_id
                                == research_evidence_bundle_versions.c.acl_snapshot_id,
                                ACLCheckEntry.resource_id == member.c.resource_id,
                                ACLCheckEntry.allowed.is_(True),
                            ),
                        )
                        .join(
                            Chunk,
                            and_(
                                Chunk.tenant_key == member.c.tenant_key,
                                Chunk.chunk_id == member.c.chunk_id,
                                Chunk.source_revision_id
                                == member.c.source_revision_id,
                            ),
                        )
                        .join(
                            SourceRevision,
                            and_(
                                SourceRevision.tenant_key == member.c.tenant_key,
                                SourceRevision.source_id == member.c.source_id,
                                SourceRevision.source_revision_id
                                == member.c.source_revision_id,
                            ),
                        )
                        .join(
                            Source,
                            and_(
                                Source.tenant_key == member.c.tenant_key,
                                Source.source_id == member.c.source_id,
                            ),
                        )
                        .join(
                            SourceSyncState,
                            and_(
                                SourceSyncState.tenant_key == member.c.tenant_key,
                                SourceSyncState.source_id == member.c.source_id,
                            ),
                        )
                    )
                    .where(
                        member.c.tenant_key == entry.tenant_key,
                        member.c.task_id == entry.task_id,
                        member.c.evidence_bundle_version
                        == entry.evidence_bundle_version,
                        member.c.source_id.in_(entry.allowed_source_ids),
                        Source.status == "active",
                        SourceRevision.status == "active",
                        Chunk.status == "active",
                        Chunk.untrusted_content.is_(True),
                        SourceSyncState.sync_status == "succeeded",
                        SourceSyncState.current_source_revision_id
                        == member.c.source_revision_id,
                        func.coalesce(Source.root_source_id, Source.source_id)
                        == member.c.root_source_id,
                        Source.resource_id.is_not_distinct_from(member.c.resource_id),
                        Source.source_locator == member.c.source_locator,
                        Chunk.content_hash == member.c.content_hash,
                        Chunk.locator_hash == member.c.locator_hash,
                        SourceRevision.event_time.is_not_distinct_from(
                            member.c.event_time
                        ),
                        SourceRevision.captured_at == member.c.captured_at,
                    )
                    .order_by(member.c.chunk_id)
                    .with_for_update(
                        read=True,
                        of=(Chunk, SourceRevision, Source, SourceSyncState),
                    )
                )
            ).scalars().all()
            if set(current_rows) != {
                row["chunk_id"] for row in projected_rows
            }:
                raise LedgerBindingError(
                    "Bundle member no longer matches ACL or current material"
                )

        member_by_chunk = {row["chunk_id"]: row for row in projected_rows}
        roots: dict[UUID, UUID] = {}
        for observation in entry.output.observations:
            row = member_by_chunk.get(observation.chunk_id)
            if row is None:
                raise LedgerBindingError(
                    "WorkerOutput observation is not an exact Bundle member"
                )
            if (
                row["source_id"] != observation.source_id
                or row["source_revision_id"] != observation.source_revision_id
                or row["source_locator"] != observation.source_locator
                or row["event_time"] != observation.event_time
                or row["captured_at"] != observation.captured_at
            ):
                raise LedgerBindingError(
                    "WorkerOutput observation does not match Bundle coordinates"
                )
            roots[observation.chunk_id] = row["root_source_id"]
        return roots

    @staticmethod
    async def _require_output_ids_absent(
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
        plan: _LedgerWritePlan,
    ) -> None:
        checks = (
            (Claim.claim_id, plan.claim_ids),
            (ClaimEvidence.claim_evidence_id, plan.claim_evidence_ids),
            (Observation.observation_id, plan.observation_ids),
            (metric_requests.c.metric_request_id, plan.metric_request_ids),
            (evidence_gaps.c.gap_id, plan.gap_ids),
            (claim_contradictions.c.contradiction_id, plan.contradiction_ids),
            (
                counterevidence_reviews.c.counterevidence_review_id,
                plan.counterevidence_review_ids,
            ),
            (
                worker_counterreview_attestations.c.attestation_id,
                plan.counterreview_attestation_ids,
            ),
        )
        for column, expected_ids in checks:
            if not expected_ids:
                continue
            existing = await session.scalar(
                select(column).where(
                    column.table.c.tenant_key == entry.tenant_key,
                    column.in_(expected_ids),
                ).limit(1)
            )
            if existing is not None:
                raise LedgerBindingError("deterministic output identity already exists")

    @staticmethod
    async def _load_replay_result(
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
        plan: _LedgerWritePlan,
        context: _ValidatedLedgerContext,
        existing_commit: Any,
    ) -> LedgerWriteResult:
        if (
            existing_commit["output_hash"] != plan.payload_hash
            or existing_commit["model_run_id"] != context.model_run_id
            or existing_commit["evidence_bundle_version"]
            != entry.evidence_bundle_version
        ):
            raise LedgerOutputConflict("worker run already committed a different output")

        verified = await verify_worker_output_commit_membership(
            session,
            tenant_key=entry.tenant_key,
            task_id=entry.task_id,
            worker_run_id=entry.worker_run_id,
            expected_evidence_bundle_version=entry.evidence_bundle_version,
        )
        if _canonical_json(_verified_membership_payload(verified)) != _canonical_json(
            _membership_payload_v2(plan)
            if verified.schema_version == MEMBERSHIP_SCHEMA_VERSION_V2
            else _membership_payload(plan)
        ):
            raise LedgerOutputMembershipConflict(
                "persisted manifest does not match replayed WorkerOutput"
            )

        checks = (
            (
                select(Claim.claim_id).where(
                    Claim.tenant_key == entry.tenant_key,
                    Claim.task_id == entry.task_id,
                    Claim.model_run_id == context.model_run_id,
                ),
                plan.claim_ids,
            ),
            (
                select(ClaimEvidence.claim_evidence_id).where(
                    ClaimEvidence.tenant_key == entry.tenant_key,
                    ClaimEvidence.claim_id.in_(plan.claim_ids),
                ),
                plan.claim_evidence_ids,
            ),
            (
                select(Observation.observation_id).where(
                    Observation.tenant_key == entry.tenant_key,
                    Observation.observation_id.in_(plan.observation_ids),
                ),
                plan.observation_ids,
            ),
            (
                select(metric_requests.c.metric_request_id).where(
                    metric_requests.c.tenant_key == entry.tenant_key,
                    metric_requests.c.task_id == entry.task_id,
                    metric_requests.c.worker_run_id == entry.worker_run_id,
                ),
                plan.metric_request_ids,
            ),
            (
                select(evidence_gaps.c.gap_id).where(
                    evidence_gaps.c.tenant_key == entry.tenant_key,
                    evidence_gaps.c.task_id == entry.task_id,
                    evidence_gaps.c.worker_run_id == entry.worker_run_id,
                ),
                plan.gap_ids,
            ),
            (
                select(claim_contradictions.c.contradiction_id).where(
                    claim_contradictions.c.tenant_key == entry.tenant_key,
                    claim_contradictions.c.task_id == entry.task_id,
                    claim_contradictions.c.worker_run_id == entry.worker_run_id,
                ),
                plan.contradiction_ids,
            ),
            (
                select(counterevidence_reviews.c.counterevidence_review_id).where(
                    counterevidence_reviews.c.tenant_key == entry.tenant_key,
                    counterevidence_reviews.c.task_id == entry.task_id,
                    counterevidence_reviews.c.worker_run_id == entry.worker_run_id,
                ),
                plan.counterevidence_review_ids,
            ),
        )
        for statement, expected in checks:
            persisted = set((await session.execute(statement)).scalars())
            if persisted != set(expected):
                raise LedgerBindingError("persisted replay identities are incomplete")
        return PostgresEvidenceLedger._result(
            LedgerWriteStatus.IDEMPOTENT_ALREADY_EXISTS,
            entry,
            plan,
        )

    @staticmethod
    def _result(
        status: LedgerWriteStatus,
        entry: WorkerOutputLedgerEntry,
        plan: _LedgerWritePlan,
    ) -> LedgerWriteResult:
        """Report the persisted commit truth in the manifest's canonical order."""
        return LedgerWriteResult(
            status=status,
            worker_run_id=entry.worker_run_id,
            payload_hash=plan.payload_hash,
            claim_ids=_canonical_uuid_members(plan.claim_ids),
            claim_evidence_ids=_canonical_uuid_members(plan.claim_evidence_ids),
            observation_ids=_canonical_uuid_members(plan.observation_ids),
            metric_request_ids=_canonical_uuid_members(plan.metric_request_ids),
            gap_ids=_canonical_uuid_members(plan.gap_ids),
            contradiction_ids=_canonical_uuid_members(plan.contradiction_ids),
            counterevidence_review_ids=_canonical_uuid_members(
                plan.counterevidence_review_ids
            ),
            counterreview_attestation_ids=_canonical_uuid_members(
                plan.counterreview_attestation_ids
            ),
        )

    async def _insert_observations(
        self,
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
    ) -> None:
        rows = [
            {
                "tenant_key": entry.tenant_key,
                "observation_id": observation.observation_id,
                "task_id": entry.task_id,
                "source_id": observation.source_id,
                "source_revision_id": observation.source_revision_id,
                "chunk_id": observation.chunk_id,
                "lineage_status": "bound",
                "source_locator": observation.source_locator,
                "statement": observation.statement,
                "event_time": observation.event_time,
                "captured_at": observation.captured_at,
            }
            for observation in entry.output.observations
        ]
        if rows:
            await session.execute(insert(Observation), rows)

    async def _insert_claims(
        self,
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
        plan: _LedgerWritePlan,
        context: _ValidatedLedgerContext,
    ) -> None:
        if entry.output.proposed_claims and context.model_run_id is None:
            raise LedgerBindingError("evidence output requires a succeeded ModelRun")
        requests = {
            request.metric_request_id: request
            for request in entry.output.metric_requests
        }
        rows = []
        for claim_id, claim in zip(
            plan.claim_ids,
            entry.output.proposed_claims,
            strict=True,
        ):
            request = (
                requests[claim.metric_request_id]
                if claim.metric_request_id is not None
                else None
            )
            rows.append(
                {
                    "tenant_key": entry.tenant_key,
                    "claim_id": claim_id,
                    "task_id": entry.task_id,
                    "claim_type": claim.claim_type.value,
                    "statement": claim.statement,
                    "subject_entity_ids": list(claim.subject_entity_ids),
                    "metric_definition_id": (
                        request.metric_definition_id if request is not None else None
                    ),
                    "event_time_start": claim.event_time_start,
                    "event_time_end": claim.event_time_end,
                    "valid_until": None,
                    "confidence_level": claim.confidence_level.value,
                    "validation_state": "draft",
                    "created_by_worker": context.worker_name,
                    "model_run_id": context.model_run_id,
                }
            )
        if rows:
            await session.execute(insert(Claim), rows)

    async def _insert_claim_evidence(
        self,
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
        plan: _LedgerWritePlan,
        context: _ValidatedLedgerContext,
    ) -> None:
        rows = []
        evidence_id_ordinal = 0
        for claim_id, claim in zip(
            plan.claim_ids,
            entry.output.proposed_claims,
            strict=True,
        ):
            for evidence_ref in claim.evidence_refs:
                rows.append(
                    {
                        "tenant_key": entry.tenant_key,
                        "claim_evidence_id": plan.claim_evidence_ids[
                            evidence_id_ordinal
                        ],
                        "claim_id": claim_id,
                        "chunk_id": evidence_ref.chunk_id,
                        "relation": evidence_ref.relation.value,
                        "root_source_id": context.root_source_by_chunk[
                            evidence_ref.chunk_id
                        ],
                        "entailment_verified": False,
                        "evidence_valid": True,
                        "numeric_reproduced": None,
                    }
                )
                evidence_id_ordinal += 1
        if rows:
            await session.execute(insert(ClaimEvidence), rows)

    async def _insert_metric_requests(
        self,
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
        plan: _LedgerWritePlan,
    ) -> None:
        request_claim_ids = dict(plan.request_claim_ids)
        rows = [
            {
                "tenant_key": entry.tenant_key,
                "task_id": entry.task_id,
                "metric_request_id": request.metric_request_id,
                "worker_run_id": entry.worker_run_id,
                "metric_definition_id": request.metric_definition_id,
                "subquestion_id": request.subquestion_id,
                "claim_id": request_claim_ids.get(request.metric_request_id),
                "operation": request.operation.value,
                "result_unit": request.result_unit,
                "result_grain": request.result_grain,
                "result_window": request.result_window,
                "timezone": request.timezone,
                "top_k": request.top_k,
                "input_hash": _metric_request_input_hash(
                    request,
                    request_claim_ids.get(request.metric_request_id),
                ),
                "status": "pending",
                "block_reason": None,
            }
            for request in entry.output.metric_requests
        ]
        if rows:
            await session.execute(insert(metric_requests), rows)

    async def _insert_metric_operands(
        self,
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
    ) -> None:
        rows = [
            {
                "tenant_key": entry.tenant_key,
                "task_id": entry.task_id,
                "metric_request_id": request.metric_request_id,
                "operand_id": operand.operand_id,
                "ordinal": ordinal,
                "role": operand.role.value,
                "value": operand.value,
                "distinct_key": operand.distinct_key,
                "entity_id": operand.entity_id,
                "source_id": operand.source_id,
                "chunk_id": operand.chunk_id,
                "unit": operand.unit,
                "grain": operand.grain,
                "window": operand.window,
                "timezone": operand.timezone,
            }
            for request in entry.output.metric_requests
            for ordinal, operand in enumerate(request.operands)
        ]
        if rows:
            await session.execute(insert(metric_request_operands), rows)

    async def _insert_gaps(
        self,
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
        plan: _LedgerWritePlan,
    ) -> None:
        rows = [
            {
                "tenant_key": entry.tenant_key,
                "task_id": entry.task_id,
                "gap_id": gap_id,
                "worker_run_id": entry.worker_run_id,
                "subquestion_id": gap.subquestion_id,
                "description": gap.description,
                "caused_by": gap.caused_by,
                "impact": None,
            }
            for gap_id, gap in zip(
                plan.gap_ids,
                entry.output.missing_evidence,
                strict=True,
            )
        ]
        if rows:
            await session.execute(insert(evidence_gaps), rows)

    async def _insert_contradictions(
        self,
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
        plan: _LedgerWritePlan,
    ) -> None:
        rows = [
            {
                "tenant_key": entry.tenant_key,
                "task_id": entry.task_id,
                "contradiction_id": contradiction_id,
                "worker_run_id": entry.worker_run_id,
                "subquestion_id": contradiction.subquestion_id,
                "claim_id_a": contradiction.claim_id_a,
                "claim_id_b": contradiction.claim_id_b,
                "dimension": contradiction.dimension,
                "detail": contradiction.detail,
            }
            for contradiction_id, contradiction in zip(
                plan.contradiction_ids,
                entry.output.contradictions,
                strict=True,
            )
        ]
        if rows:
            await session.execute(insert(claim_contradictions), rows)

    async def _insert_counterevidence_reviews(
        self,
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
    ) -> None:
        completed_at = await session.scalar(select(func.statement_timestamp()))
        rows = []
        for review in entry.output.counterevidence_reviews:
            payload = review.model_dump(mode="json")
            rows.append(
                {
                    "tenant_key": entry.tenant_key,
                    "counterevidence_review_id": review.counterevidence_id,
                    "task_id": entry.task_id,
                    "claim_id": review.target_claim_id,
                    "worker_run_id": entry.worker_run_id,
                    "evidence_bundle_version": entry.evidence_bundle_version,
                    "schema_version": "counterevidence-v1",
                    "result_hash": _logical_hash(payload),
                    "status": "completed",
                    "query_hash": _logical_hash(
                        {
                            "target_claim_id": review.target_claim_id,
                            "category": review.category,
                            "evidence_reference": review.evidence_reference,
                        }
                    ),
                    "result_payload": payload,
                    "completed_at": completed_at,
                }
            )
        if rows:
            await session.execute(insert(counterevidence_reviews), rows)

    async def _insert_counterreview_attestation(
        self,
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
    ) -> None:
        attestation = entry.output.counterreview_attestation
        if attestation is None:
            return
        payload = attestation.model_dump(mode="json")
        await session.execute(
            insert(worker_counterreview_attestations).values(
                tenant_key=entry.tenant_key,
                task_id=entry.task_id,
                attestation_id=attestation.attestation_id,
                worker_run_id=entry.worker_run_id,
                execution_spec_hash=attestation.execution_spec_hash,
                schema_version="counterreview-attestation-v1",
                result_payload=payload,
                result_hash=_logical_hash(payload),
            )
        )

    async def _insert_output_commit(
        self,
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
        plan: _LedgerWritePlan,
        context: _ValidatedLedgerContext,
    ) -> None:
        await session.execute(
            insert(worker_output_commits).values(
                tenant_key=entry.tenant_key,
                task_id=entry.task_id,
                worker_run_id=entry.worker_run_id,
                output_hash=plan.payload_hash,
                model_run_id=context.model_run_id,
                evidence_bundle_version=entry.evidence_bundle_version,
            )
        )

    async def _insert_output_manifest(
        self,
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
        plan: _LedgerWritePlan,
        context: _ValidatedLedgerContext,
    ) -> None:
        v2_exists = await session.scalar(
            text("SELECT to_regclass('public.worker_output_commit_manifests_v2')")
        )
        if v2_exists is None:
            membership_payload = _membership_payload(plan)
            manifest_table = worker_output_commit_manifests
            schema_version = MEMBERSHIP_SCHEMA_VERSION
        else:
            membership_payload = _membership_payload_v2(plan)
            manifest_table = worker_output_commit_manifests_v2
            schema_version = MEMBERSHIP_SCHEMA_VERSION_V2
        await session.execute(
            insert(manifest_table).values(
                tenant_key=entry.tenant_key,
                task_id=entry.task_id,
                worker_run_id=entry.worker_run_id,
                schema_version=schema_version,
                membership_payload=membership_payload,
                manifest_hash=_compute_membership_manifest_hash(
                    tenant_key=entry.tenant_key,
                    task_id=entry.task_id,
                    worker_run_id=entry.worker_run_id,
                    output_hash=plan.payload_hash,
                    model_run_id=context.model_run_id,
                    evidence_bundle_version=entry.evidence_bundle_version,
                    membership_payload=membership_payload,
                    schema_version=schema_version,
                ),
            )
        )
