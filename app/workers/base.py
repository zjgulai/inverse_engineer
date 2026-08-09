"""Base Worker — DRY shared logic inherited by every concrete AgentWorker."""

from __future__ import annotations

import re
from abc import ABC, abstractmethod

from app.evidence.contracts import Observation
from app.workers.contracts import (
    Contradiction,
    EvidenceGap,
    MetricRequest,
    ProposedClaim,
    WorkerInput,
    WorkerOutput,
    WorkerRunContext,
)

_PII_IDENTIFIER_RE = re.compile(
    r"@[\w.]+"
    r"|[\w.-]+@[\w.-]+"
    r"\+(?:[0-9]{2,}[-.\s]?[0-9]{3,})"
    r"|(?<!\w)id[:\s#]\w{4,}"
)
_NON_TERMINAL_STOP_REASONS: frozenset[str] = frozenset(
    {"evidence_sufficient", "budget_exhausted", "deadline", "no_data", "cancelled"}
)


class BaseWorker(ABC):
    """Abstract base for all analysis Workers."""

    @property
    @abstractmethod
    def worker_name(self) -> str: ...

    async def execute(
        self,
        input: WorkerInput,
        context: WorkerRunContext,
    ) -> WorkerOutput:
        observations, metric_requests, proposed_claims, gaps, contradictions, stop = (
            await self._execute_impl(input, context)
        )
        self._validate_outputs(
            observations, metric_requests, proposed_claims, gaps, contradictions, stop
        )
        return WorkerOutput(
            worker_run_id=context.worker_run_id,
            task_id=input.task_id,
            subquestion_id=input.subquestion_id,
            observations=tuple(observations),
            metric_requests=tuple(metric_requests),
            proposed_claims=tuple(proposed_claims),
            missing_evidence=tuple(gaps),
            contradictions=tuple(contradictions),
            stop_reason=stop,
        )

    @abstractmethod
    async def _execute_impl(
        self,
        input: WorkerInput,
        context: WorkerRunContext,
    ) -> tuple[
        list[Observation],
        list[MetricRequest],
        list[ProposedClaim],
        list[EvidenceGap],
        list[Contradiction],
        str,
    ]: ...

    def _validate_outputs(
        self,
        observations: list[Observation],
        metric_requests: list[MetricRequest],
        proposed_claims: list[ProposedClaim],
        gaps: list[EvidenceGap],
        contradictions: list[Contradiction],
        stop_reason: str,
    ) -> None:
        if not stop_reason or not stop_reason.strip():
            raise ValueError("Worker must provide a non-empty stop_reason")
        has_evidence = bool(observations or metric_requests or proposed_claims)
        if has_evidence and stop_reason not in _NON_TERMINAL_STOP_REASONS:
            raise ValueError(
                f"Worker with evidence must use one of "
                f"{sorted(_NON_TERMINAL_STOP_REASONS)} "
                f"stop_reason; received '{stop_reason}'"
            )
        self._check_unbounded_text(observations, metric_requests, proposed_claims)

    @staticmethod
    def _check_unbounded_text(
        observations: list[Observation],
        metric_requests: list[MetricRequest],
        proposed_claims: list[ProposedClaim],
    ) -> None:
        for obs in observations:
            if len(obs.statement.encode("utf-8")) > 10000:
                raise ValueError("observation statement exceeds 10 KiB limit")
        for claim in proposed_claims:
            if len(claim.statement.encode("utf-8")) > 10000:
                raise ValueError("proposed claim statement exceeds 10 KiB limit")

    @staticmethod
    def _scan_for_pii(text: str) -> list[str]:
        return _PII_IDENTIFIER_RE.findall(text)

    @staticmethod
    def _pseudonymize(text: str) -> str:
        return _PII_IDENTIFIER_RE.sub("[REDACTED]", text)
