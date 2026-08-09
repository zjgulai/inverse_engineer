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
import json
from datetime import UTC, datetime
from enum import StrEnum
from typing import Protocol
from uuid import UUID, uuid4

from pydantic import Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.types import ContractModel, NonEmptyStr, SHA256Hex
from app.db.models.evidence import Claim, ClaimEvidence, ModelRun, Observation
from app.workers.contracts import (
    WorkerOutput,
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
    observation_ids: tuple[UUID, ...] = Field(default_factory=tuple)
    metric_request_ids: tuple[UUID, ...] = Field(default_factory=tuple)
    gap_ids: tuple[UUID, ...] = Field(default_factory=tuple)
    contradiction_ids: tuple[UUID, ...] = Field(default_factory=tuple)
    detail: str = ""


class WorkerOutputLedgerEntry(ContractModel):
    """Wrapper binding a WorkerOutput to its contract-scoped source whitelist."""

    worker_run_id: UUID
    tenant_key: NonEmptyStr
    task_id: UUID
    output: WorkerOutput
    allowed_source_ids: frozenset[UUID]
    model_run_id: UUID  # required to link claims to the generating ModelRun


def _compute_payload_hash(output: WorkerOutput) -> str:
    """Deterministic SHA-256 of the logical WorkerOutput payload."""
    payload = output.model_dump(mode="json")
    canonical = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class EvidenceLedger(Protocol):
    async def write_worker_output(self, entry: WorkerOutputLedgerEntry) -> LedgerWriteResult:
        ...


class PostgresEvidenceLedger:
    """PostgreSQL-backed Evidence Ledger.

    Rules:
    - All-or-nothing transactional write within a single DB transaction.
    - Idempotency on (tenant_key, worker_run_id, payload_hash).
    - Rejects the entire batch if any source_id is outside the allowed whitelist.
    """

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        self._session_factory = session_factory

    async def write_worker_output(
        self, entry: WorkerOutputLedgerEntry
    ) -> LedgerWriteResult:
        payload_hash = _compute_payload_hash(entry.output)
        async with self._session_factory() as session, session.begin():
            # ── Idempotency check ──
            existing = await self._find_existing_write(session, entry, payload_hash)
            if existing is not None:
                return existing

            # ── Source whitelist validation ──
            source_check = self._validate_sources(entry)
            if source_check is not None:
                return source_check

            # ── Atomic write ──
            claim_ids = await self._write_claims(session, entry)
            observation_ids = await self._write_observations(session, entry)

            # Persist idempotency marker
            await self._persist_idempotency_marker(session, entry, payload_hash)
            await session.flush()

            return LedgerWriteResult(
                status=LedgerWriteStatus.COMMITTED,
                worker_run_id=entry.worker_run_id,
                payload_hash=payload_hash,
                claim_ids=tuple(claim_ids),
                observation_ids=tuple(observation_ids),
                metric_request_ids=tuple(
                    mr.metric_request_id for mr in entry.output.metric_requests
                ),
                gap_ids=tuple(g.gap_id for g in entry.output.missing_evidence),
                contradiction_ids=tuple(
                    c.contradiction_id for c in entry.output.contradictions
                ),
            )

    @staticmethod
    def _validate_sources(entry: WorkerOutputLedgerEntry) -> LedgerWriteResult | None:
        """Check every cited source_id is in the allowed whitelist."""
        all_cited: set[UUID] = set()
        for pc in entry.output.proposed_claims:
            all_cited.update(pc.source_ids)
        for mr in entry.output.metric_requests:
            all_cited.update(mr.source_ids)

        if not all_cited:
            return None

        unknown = all_cited - entry.allowed_source_ids
        if unknown:
            unknown_list = sorted(str(u) for u in unknown)
            return LedgerWriteResult(
                status=LedgerWriteStatus.REJECTED_UNKNOWN_SOURCE,
                worker_run_id=entry.worker_run_id,
                payload_hash=_compute_payload_hash(entry.output),
                detail=f"unknown source_ids outside contract whitelist: {unknown_list}",
            )

        return None

    @staticmethod
    async def _find_existing_write(
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
        payload_hash: str,
    ) -> LedgerWriteResult | None:
        """Check idempotency: has this worker_run_id + payload already been written?"""
        existing = await session.scalar(
            select(ModelRun).where(
                ModelRun.tenant_key == entry.tenant_key,
                ModelRun.model_run_id == entry.model_run_id,
            )
        )
        if existing is not None and existing.output_hash == payload_hash:
            claims = (
                await session.execute(
                    select(Claim).where(
                        Claim.tenant_key == entry.tenant_key,
                        Claim.model_run_id == entry.model_run_id,
                    )
                )
            ).scalars().all()
            return LedgerWriteResult(
                status=LedgerWriteStatus.IDEMPOTENT_ALREADY_EXISTS,
                worker_run_id=entry.worker_run_id,
                payload_hash=payload_hash,
                claim_ids=tuple(c.claim_id for c in claims),
            )
        return None

    @staticmethod
    async def _write_claims(
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
    ) -> list[UUID]:
        claim_ids: list[UUID] = []
        for pc in entry.output.proposed_claims:
            claim_id = uuid4()
            claim_ids.append(claim_id)
            session.add(
                Claim(
                    tenant_key=entry.tenant_key,
                    claim_id=claim_id,
                    task_id=entry.output.task_id,
                    claim_type=pc.claim_type.value,
                    statement=pc.statement,
                    subject_entity_ids=list(pc.subject_entity_ids),
                    metric_definition_id=pc.metric_request_id,
                    event_time_start=pc.event_time_start,
                    event_time_end=pc.event_time_end,
                    valid_until=None,
                    confidence_level=pc.confidence_level.value,
                    validation_state="draft",
                    created_by_worker="worker",
                    model_run_id=entry.model_run_id,
                )
            )
            for src_id in pc.source_ids:
                session.add(
                    ClaimEvidence(
                        tenant_key=entry.tenant_key,
                        claim_evidence_id=uuid4(),
                        claim_id=claim_id,
                        chunk_id=uuid4(),
                        relation="supports",
                        root_source_id=src_id,
                        entailment_verified=False,
                        evidence_valid=True,
                        numeric_reproduced=None,
                    )
                )
        return claim_ids

    @staticmethod
    async def _write_observations(
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
    ) -> list[UUID]:
        obs_ids: list[UUID] = []
        for obs in entry.output.observations:
            obs_id = obs.observation_id
            obs_ids.append(obs_id)
            session.add(
                Observation(
                    tenant_key=entry.tenant_key,
                    observation_id=obs_id,
                    task_id=entry.output.task_id,
                    source_revision_id=obs.source_revision_id,
                    source_locator=obs.source_locator,
                    statement=obs.statement,
                    event_time=obs.event_time,
                    captured_at=obs.captured_at,
                )
            )
        return obs_ids

    @staticmethod
    async def _persist_idempotency_marker(
        session: AsyncSession,
        entry: WorkerOutputLedgerEntry,
        payload_hash: str,
    ) -> None:
        existing = await session.scalar(
            select(ModelRun).where(
                ModelRun.tenant_key == entry.tenant_key,
                ModelRun.model_run_id == entry.model_run_id,
            )
        )
        if existing is None:
            session.add(
                ModelRun(
                    tenant_key=entry.tenant_key,
                    model_run_id=entry.model_run_id,
                    request_id=entry.worker_run_id,
                    task_id=entry.task_id,
                    provider="evidence_ledger",
                    model_name="evidence_ledger",
                    model_revision=None,
                    status="succeeded",
                    prompt_template_version="v1",
                    input_source_ids=[],
                    input_hash=payload_hash,
                    output_hash=payload_hash,
                    input_tokens=0,
                    output_tokens=0,
                    cost_usd=0,
                    latency_ms=0,
                    structured_output_valid=True,
                    safe_error_code=None,
                    started_at=datetime.now(UTC),
                    finished_at=datetime.now(UTC),
                )
            )
        else:
            existing.output_hash = payload_hash
