from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable
from datetime import UTC, datetime
from decimal import ROUND_FLOOR, Decimal
from typing import Any, Protocol
from uuid import UUID, uuid4

from pydantic import Field
from sqlalchemy import and_, func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.audit.service import AuditService
from app.connectors.contracts import ConnectorKind
from app.core.types import ContractModel, NonEmptyStr, SHA256Hex
from app.db.models.evidence import ACLCheckRun, Claim
from app.db.models.research import (
    research_budgets,
    research_contract_approvals,
    research_contract_revisions,
    research_contracts,
    research_evidence_bundle_members,
    research_evidence_bundle_versions,
    research_source_leases,
    research_work_item_dependencies,
    research_work_items,
    research_worker_execution_specs,
    research_worker_model_policies,
    research_worker_runs,
)
from app.db.models.runtime import ResearchTask
from app.evidence.contracts import ClaimType
from app.evidence.ledger import (
    MEMBERSHIP_SCHEMA_VERSION_V2,
    LedgerOutputMembershipConflict,
    verify_worker_output_commit_membership,
)
from app.models.contracts import ModelBudget
from app.research.budget import (
    BudgetDenied,
    BudgetReservation,
    BudgetSnapshot,
    BudgetStore,
    PostgresBudgetStore,
)
from app.research.contracts import (
    MarketScope,
    PlannedSubquestion,
    PositiveDecimal,
    ResearchContract,
)
from app.tasks.contracts import TaskState
from app.tasks.work_items import WorkItemClaim, WorkItemRepository
from app.workers.contracts import (
    WorkerExecutionContextSeed,
    WorkerExecutionSpec,
    WorkerInput,
    WorkerModelPolicy,
    canonical_worker_execution_spec_hash,
    canonical_worker_execution_spec_json,
    canonical_worker_model_policy_hash,
    canonical_worker_model_policy_json,
)

_EXECUTABLE_TASK_STATES: frozenset[str] = frozenset(
    {TaskState.QUEUED.value, TaskState.RUNNING.value}
)

_DOMAIN_WORK_KINDS = (
    "channel_radar",
    "voc_jtbd",
    "competitor_research",
    "content_analysis",
)
_MODEL_WORK_KINDS = (*_DOMAIN_WORK_KINDS, "opportunity_scoring", "red_team")
_REQUIRED_OUTPUT_CLAIM_TYPES: dict[str, tuple[str, ...]] = {
    "channel_radar": (ClaimType.FACT.value,),
    "voc_jtbd": (ClaimType.FACT.value,),
    "competitor_research": (ClaimType.FACT.value, ClaimType.INFERENCE.value),
    "content_analysis": (ClaimType.FACT.value, ClaimType.INFERENCE.value),
    "opportunity_scoring": (
        ClaimType.INFERENCE.value,
        ClaimType.RECOMMENDATION.value,
    ),
    "red_team": (),
}


class OrchestratorError(RuntimeError):
    """Raised when the orchestrator cannot proceed with a dispatch."""


class DispatchResult(ContractModel):
    dispatched_work_items: int = Field(ge=0)
    budget_exhausted: bool = False
    task_not_runnable: bool = False
    wave_completed: bool = False


class ReconcileResult(ContractModel):
    action: str  # "advanced", "unchanged", "completed"
    dispatched_work_items: int = Field(ge=0)
    message: str = ""


class SourceLeaseRecord(ContractModel):
    source_lease_id: UUID
    task_id: UUID
    request_fingerprint: SHA256Hex
    lease_owner: NonEmptyStr


class SourceRequestFingerprint(ContractModel):
    connector_kind: ConnectorKind
    canonical_target: NonEmptyStr
    market: NonEmptyStr
    time_window: NonEmptyStr
    access_scope: NonEmptyStr

    @property
    def fingerprint(self) -> SHA256Hex:
        return _compute_fingerprint_hash(self)


class ResearchOrchestrator(Protocol):
    """Deterministic PostgreSQL-backed DAG orchestrator for Deep Research."""

    async def dispatch(self, task_id: UUID) -> DispatchResult: ...

    async def reconcile(self, task_id: UUID) -> ReconcileResult: ...

    async def ensure_source_lease(
        self,
        task_id: UUID,
        fingerprint: SourceRequestFingerprint,
        *,
        worker_id: str,
        worker_run_id: UUID | None = None,
    ) -> SourceLeaseRecord: ...

    async def reserve_budget(
        self,
        task_id: UUID,
        *,
        operation_key: str,
        estimated_cost_usd: PositiveDecimal,
        source_slots: int = 0,
    ) -> BudgetReservation | BudgetDenied: ...

    async def settle_budget(
        self,
        reservation_id: UUID,
        actual_cost_usd: PositiveDecimal,
    ) -> BudgetSnapshot: ...


def _compute_fingerprint_hash(fp: SourceRequestFingerprint) -> str:
    canonical = json.dumps(
        {
            "connector_kind": fp.connector_kind.value,
            "canonical_target": fp.canonical_target,
            "market": fp.market,
            "time_window": fp.time_window,
            "access_scope": fp.access_scope,
        },
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _worker_work_item_key(
    *,
    task_id: UUID,
    work_kind: str,
    approved_subquestion_id: UUID,
) -> str:
    return f"dr:{task_id}:{work_kind}:{approved_subquestion_id}"


def _adjudication_work_item_key(task_id: UUID) -> str:
    return f"dr:{task_id}:adjudication"


def _required_output_claim_types(work_kind: str) -> tuple[str, ...]:
    try:
        return _REQUIRED_OUTPUT_CLAIM_TYPES[work_kind]
    except KeyError as error:
        raise OrchestratorError("WORK_KIND_NOT_EXECUTABLE") from error


def _execution_market(contract: ResearchContract) -> MarketScope:
    if len(contract.markets) != 1:
        raise OrchestratorError("EXECUTION_MARKET_SCOPE_INVALID")
    return contract.markets[0]


def _effective_model_budget(
    policy: WorkerModelPolicy,
    *,
    remaining_cost_usd: Decimal,
    remaining_wall_seconds: int,
) -> ModelBudget:
    if remaining_cost_usd <= 0 or remaining_wall_seconds <= 0:
        raise OrchestratorError("RESEARCH_BUDGET_EXHAUSTED")
    return ModelBudget(
        max_input_tokens=policy.max_input_tokens,
        max_output_tokens=policy.max_output_tokens,
        max_cost_usd=min(policy.single_call_cost_cap_usd, remaining_cost_usd),
        max_wall_seconds=min(policy.wall_time_cap_seconds, remaining_wall_seconds),
    )


def _effective_source_budget(
    *,
    exact_bundle_member_count: int,
    remaining_source_slots: int,
) -> int:
    if exact_bundle_member_count < 0 or remaining_source_slots < 0:
        raise OrchestratorError("RESEARCH_BUDGET_INVALID")
    return min(exact_bundle_member_count, remaining_source_slots)


class PostgresResearchOrchestrator:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        tenant_key: str,
    ) -> None:
        if not tenant_key.strip():
            raise ValueError("tenant_key must not be blank")
        self._session_factory = session_factory
        self._tenant_key = tenant_key
        self._budget_store: BudgetStore = PostgresBudgetStore(
            session_factory, tenant_key=tenant_key
        )
        self._work_items = WorkItemRepository(
            session_factory,
            AuditService(session_factory),
        )

    async def dispatch(self, task_id: UUID) -> DispatchResult:
        async with self._session_factory() as session, session.begin():
            task = await self._lock_task(session, task_id)
            if task.state not in _EXECUTABLE_TASK_STATES:
                return DispatchResult(dispatched_work_items=0, task_not_runnable=True)
            database_now = await session.scalar(select(func.statement_timestamp()))
            if not isinstance(database_now, datetime):
                raise OrchestratorError("DATABASE_CLOCK_UNAVAILABLE")
            contract, remaining_cost, remaining_sources = (
                await self._load_execution_authority(
                    session,
                    task=task,
                    database_now=database_now,
                )
            )
            market = _execution_market(contract)
            policies = await self._load_all_worker_policies(session)
            existing_specs = await self._load_specs(session, task_id)
            await self._validate_dependency_authority(
                session,
                task_id=task_id,
                specs=existing_specs,
            )
            bundle_version, allowed_source_ids, bundle_member_count = (
                await self._execution_bundle(
                    session,
                    task_id=task_id,
                    existing_specs=existing_specs,
                )
            )
            remaining_wall_seconds = self._remaining_wall_seconds(
                task,
                database_now=database_now,
                policies=policies.values(),
            )
            source_budget = _effective_source_budget(
                exact_bundle_member_count=bundle_member_count,
                remaining_source_slots=remaining_sources,
            )
            if remaining_cost <= 0 or source_budget <= 0:
                return DispatchResult(dispatched_work_items=0, budget_exhausted=True)

            subquestions = tuple(contract.subquestions)
            created_domains = 0
            for subquestion in subquestions:
                for work_kind in _DOMAIN_WORK_KINDS:
                    identity = (work_kind, subquestion.subquestion_id)
                    if identity in existing_specs:
                        continue
                    await self._create_worker_execution(
                        session,
                        task=task,
                        contract=contract,
                        market=market,
                        subquestion=subquestion,
                        work_kind=work_kind,
                        policy=policies[work_kind],
                        evidence_bundle_version=bundle_version,
                        allowed_source_ids=allowed_source_ids,
                        source_budget=source_budget,
                        model_budget=_effective_model_budget(
                            policies[work_kind],
                            remaining_cost_usd=remaining_cost,
                            remaining_wall_seconds=remaining_wall_seconds,
                        ),
                        prior_claim_ids=(),
                        high_impact_claim_ids=(),
                        dependency_work_item_ids=(),
                        database_now=database_now,
                    )
                    created_domains += 1
            if created_domains:
                return DispatchResult(dispatched_work_items=created_domains)

            existing_specs = await self._load_specs(session, task_id)
            await self._validate_dependency_authority(
                session,
                task_id=task_id,
                specs=existing_specs,
            )
            created_opportunities = 0
            for subquestion in subquestions:
                identity = ("opportunity_scoring", subquestion.subquestion_id)
                if identity in existing_specs:
                    continue
                predecessors = self._exact_predecessors(
                    existing_specs,
                    work_kinds=_DOMAIN_WORK_KINDS,
                    subquestion_id=subquestion.subquestion_id,
                )
                if not self._all_succeeded(predecessors):
                    continue
                prior_claim_ids, _ = await self._authoritative_claim_ids(
                    session,
                    task_id=task_id,
                    predecessor_rows=predecessors,
                    evidence_bundle_version=bundle_version,
                )
                await self._create_worker_execution(
                    session,
                    task=task,
                    contract=contract,
                    market=market,
                    subquestion=subquestion,
                    work_kind="opportunity_scoring",
                    policy=policies["opportunity_scoring"],
                    evidence_bundle_version=bundle_version,
                    allowed_source_ids=allowed_source_ids,
                    source_budget=source_budget,
                    model_budget=_effective_model_budget(
                        policies["opportunity_scoring"],
                        remaining_cost_usd=remaining_cost,
                        remaining_wall_seconds=remaining_wall_seconds,
                    ),
                    prior_claim_ids=prior_claim_ids,
                    high_impact_claim_ids=(),
                    dependency_work_item_ids=tuple(
                        UUID(str(row["work_item_id"])) for row in predecessors
                    ),
                    database_now=database_now,
                )
                created_opportunities += 1
            if created_opportunities:
                return DispatchResult(dispatched_work_items=created_opportunities)

            existing_specs = await self._load_specs(session, task_id)
            await self._validate_dependency_authority(
                session,
                task_id=task_id,
                specs=existing_specs,
            )
            created_red_teams = 0
            for subquestion in subquestions:
                identity = ("red_team", subquestion.subquestion_id)
                if identity in existing_specs:
                    continue
                predecessors = self._exact_predecessors(
                    existing_specs,
                    work_kinds=("opportunity_scoring",),
                    subquestion_id=subquestion.subquestion_id,
                )
                if not self._all_succeeded(predecessors):
                    continue
                prior_claim_ids, high_impact_claim_ids = (
                    await self._authoritative_claim_ids(
                        session,
                        task_id=task_id,
                        predecessor_rows=predecessors,
                        evidence_bundle_version=bundle_version,
                    )
                )
                await self._create_worker_execution(
                    session,
                    task=task,
                    contract=contract,
                    market=market,
                    subquestion=subquestion,
                    work_kind="red_team",
                    policy=policies["red_team"],
                    evidence_bundle_version=bundle_version,
                    allowed_source_ids=allowed_source_ids,
                    source_budget=source_budget,
                    model_budget=_effective_model_budget(
                        policies["red_team"],
                        remaining_cost_usd=remaining_cost,
                        remaining_wall_seconds=remaining_wall_seconds,
                    ),
                    prior_claim_ids=prior_claim_ids,
                    high_impact_claim_ids=high_impact_claim_ids,
                    dependency_work_item_ids=tuple(
                        UUID(str(row["work_item_id"])) for row in predecessors
                    ),
                    database_now=database_now,
                )
                created_red_teams += 1
            if created_red_teams:
                return DispatchResult(dispatched_work_items=created_red_teams)

            existing_specs = await self._load_specs(session, task_id)
            await self._validate_dependency_authority(
                session,
                task_id=task_id,
                specs=existing_specs,
            )
            red_team_rows = self._exact_predecessors(
                existing_specs,
                work_kinds=("red_team",),
                subquestion_ids={item.subquestion_id for item in subquestions},
            )
            if len(red_team_rows) != len(subquestions) or not self._all_succeeded(
                red_team_rows
            ):
                return DispatchResult(dispatched_work_items=0)
            adjudication_created = await self._create_adjudication(
                session,
                task=task,
                dependency_work_item_ids=tuple(
                    UUID(str(row["work_item_id"])) for row in red_team_rows
                ),
                database_now=database_now,
            )
            if adjudication_created:
                return DispatchResult(dispatched_work_items=1)
            return DispatchResult(dispatched_work_items=0, wave_completed=True)

    async def reconcile(self, task_id: UUID) -> ReconcileResult:
        result = await self.dispatch(task_id)
        if result.task_not_runnable:
            return ReconcileResult(
                action="unchanged",
                dispatched_work_items=0,
                message="task is not in an executable state",
            )
        if result.budget_exhausted:
            return ReconcileResult(
                action="unchanged",
                dispatched_work_items=0,
                message="budget exhausted",
            )
        if result.dispatched_work_items > 0:
            return ReconcileResult(
                action="advanced",
                dispatched_work_items=result.dispatched_work_items,
                message=f"dispatched {result.dispatched_work_items} work items",
            )
        if result.wave_completed:
            return ReconcileResult(
                action="completed",
                dispatched_work_items=0,
                message="all waves complete",
            )
        return ReconcileResult(
            action="unchanged",
            dispatched_work_items=0,
            message="no changes",
        )

    async def ensure_source_lease(
        self,
        task_id: UUID,
        fingerprint: SourceRequestFingerprint,
        *,
        worker_id: str,
        worker_run_id: UUID | None = None,
    ) -> SourceLeaseRecord:
        fp_hash = fingerprint.fingerprint
        lease_id = uuid4()
        effective_wrid = worker_run_id or uuid4()
        now = datetime.now(UTC)
        async with self._session_factory() as session, session.begin():
            await session.execute(
                pg_insert(research_source_leases)
                .values(
                    tenant_key=self._tenant_key,
                    source_lease_id=lease_id,
                    task_id=task_id,
                    request_fingerprint=fp_hash,
                    worker_run_id=effective_wrid,
                    lease_owner=worker_id,
                    lease_expires_at=now.replace(hour=23, minute=59, second=59),
                    last_heartbeat_at=now,
                    created_at=now,
                )
                .on_conflict_do_nothing(
                    index_elements=[
                        research_source_leases.c.tenant_key,
                        research_source_leases.c.task_id,
                        research_source_leases.c.request_fingerprint,
                    ]
                )
            )
            row = await session.execute(
                select(research_source_leases)
                .where(
                    research_source_leases.c.tenant_key == self._tenant_key,
                    research_source_leases.c.task_id == task_id,
                    research_source_leases.c.request_fingerprint == fp_hash,
                )
            )
            existing = row.mappings().one()
            return SourceLeaseRecord(
                source_lease_id=UUID(str(existing["source_lease_id"])),
                task_id=task_id,
                request_fingerprint=fp_hash,
                lease_owner=str(existing["lease_owner"]),
            )

    async def reserve_budget(
        self,
        task_id: UUID,
        *,
        operation_key: str,
        estimated_cost_usd: PositiveDecimal,
        source_slots: int = 0,
    ) -> BudgetReservation | BudgetDenied:
        return await self._budget_store.reserve(
            task_id,
            operation_key=operation_key,
            estimated_cost_usd=estimated_cost_usd,
            source_slots=source_slots,
        )

    async def settle_budget(
        self,
        reservation_id: UUID,
        actual_cost_usd: PositiveDecimal,
    ) -> BudgetSnapshot:
        return await self._budget_store.settle(
            reservation_id,
            actual_cost_usd=actual_cost_usd,
        )

    async def load_worker_delivery_spec(
        self,
        claim: WorkItemClaim,
    ) -> WorkerExecutionSpec:
        """Reload and validate all PostgreSQL authority for one claimed delivery."""

        if (
            claim.tenant_key != self._tenant_key
            or claim.worker_run_id is None
            or claim.lease_owner is None
            or claim.lease_generation is None
        ):
            raise OrchestratorError("WORKER_DELIVERY_AUTHORITY_INVALID")
        async with self._session_factory() as session, session.begin():
            task = await self._lock_task(session, claim.task_id)
            database_now = await session.scalar(select(func.statement_timestamp()))
            if not isinstance(database_now, datetime):
                raise OrchestratorError("DATABASE_CLOCK_UNAVAILABLE")
            contract, _remaining_cost, _remaining_sources = (
                await self._load_execution_authority(
                    session,
                    task=task,
                    database_now=database_now,
                )
            )
            policies = await self._load_all_worker_policies(session)
            specs = await self._load_specs(session, claim.task_id)
            await self._validate_dependency_authority(
                session,
                task_id=claim.task_id,
                specs=specs,
            )
            matching_rows = [
                row
                for row in specs.values()
                if UUID(str(row["work_item_id"])) == claim.work_item_id
            ]
            if len(matching_rows) != 1:
                raise OrchestratorError("WORKER_DELIVERY_AUTHORITY_INVALID")
            row = matching_rows[0]
            spec = row["spec"]
            assert isinstance(spec, WorkerExecutionSpec)
            if (
                spec.task_id != claim.task_id
                or spec.work_item_id != claim.work_item_id
                or spec.work_kind != claim.work_kind
                or str(row["payload_hash"]) != claim.payload_hash
                or spec.approved_subquestion_id
                not in {item.subquestion_id for item in contract.subquestions}
            ):
                raise OrchestratorError("WORKER_DELIVERY_AUTHORITY_INVALID")
            policy = policies.get(spec.work_kind)
            if (
                policy is None
                or policy.policy_id != spec.worker_model_policy_id
                or canonical_worker_model_policy_hash(policy)
                != spec.worker_model_policy_hash
                or spec.worker_input.model_budget.max_input_tokens
                != policy.max_input_tokens
                or spec.worker_input.model_budget.max_output_tokens
                != policy.max_output_tokens
                or spec.worker_input.model_budget.max_cost_usd
                > policy.single_call_cost_cap_usd
                or spec.worker_input.model_budget.max_wall_seconds
                > policy.wall_time_cap_seconds
            ):
                raise OrchestratorError("WORKER_DELIVERY_AUTHORITY_INVALID")
            await self._execution_bundle(
                session,
                task_id=claim.task_id,
                existing_specs=specs,
            )
            runtime_row = (
                await session.execute(
                    select(
                        research_work_items.c.state,
                        research_work_items.c.attempt,
                        research_work_items.c.lease_owner,
                        research_work_items.c.lease_generation,
                        research_worker_runs.c.worker_run_id,
                        research_worker_runs.c.worker_name,
                        research_worker_runs.c.status,
                        research_worker_runs.c.input_hash,
                    )
                    .select_from(
                        research_work_items.join(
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
                        )
                    )
                    .where(
                        research_work_items.c.tenant_key == self._tenant_key,
                        research_work_items.c.task_id == claim.task_id,
                        research_work_items.c.work_item_id == claim.work_item_id,
                    )
                    .with_for_update()
                )
            ).mappings().one_or_none()
            if (
                runtime_row is None
                or str(runtime_row["state"]) != "running"
                or int(str(runtime_row["attempt"])) != claim.attempt
                or str(runtime_row["lease_owner"]) != claim.lease_owner
                or runtime_row["lease_generation"] != claim.lease_generation
                or runtime_row["worker_run_id"] != claim.worker_run_id
                or str(runtime_row["worker_name"]) != claim.lease_owner
                or str(runtime_row["status"]) != "running"
                or str(runtime_row["input_hash"]) != claim.payload_hash
            ):
                raise OrchestratorError("WORKER_DELIVERY_AUTHORITY_INVALID")

            predecessors = self._persisted_predecessors_for(
                specs,
                spec=spec,
                dependency_ids=await self._dependency_ids(
                    session,
                    task_id=claim.task_id,
                    work_item_id=claim.work_item_id,
                ),
            )
            if spec.work_kind in {"opportunity_scoring", "red_team"}:
                prior_claim_ids, high_impact_claim_ids = (
                    await self._authoritative_claim_ids(
                        session,
                        task_id=claim.task_id,
                        predecessor_rows=predecessors,
                        evidence_bundle_version=spec.context_seed.evidence_bundle_version,
                    )
                )
                expected_high_impact = (
                    high_impact_claim_ids if spec.work_kind == "red_team" else ()
                )
                if (
                    spec.context_seed.prior_claim_ids != prior_claim_ids
                    or spec.context_seed.high_impact_claim_ids
                    != expected_high_impact
                ):
                    raise OrchestratorError("WORKER_DELIVERY_AUTHORITY_INVALID")
            elif (
                spec.context_seed.prior_claim_ids
                or spec.context_seed.high_impact_claim_ids
            ):
                raise OrchestratorError("WORKER_DELIVERY_AUTHORITY_INVALID")
            return spec

    async def _lock_task(
        self, session: AsyncSession, task_id: UUID
    ) -> ResearchTask:
        task = (
            await session.execute(
                select(ResearchTask)
                .where(
                    ResearchTask.tenant_key == self._tenant_key,
                    ResearchTask.task_id == task_id,
                )
                .with_for_update()
            )
        ).scalar_one_or_none()
        if task is None:
            raise OrchestratorError("TASK_NOT_FOUND")
        return task

    async def _load_execution_authority(
        self,
        session: AsyncSession,
        *,
        task: ResearchTask,
        database_now: datetime,
    ) -> tuple[ResearchContract, Decimal, int]:
        contract_row = (
            await session.execute(
                select(research_contracts)
                .where(
                    research_contracts.c.tenant_key == self._tenant_key,
                    research_contracts.c.task_id == task.task_id,
                )
                .with_for_update()
            )
        ).mappings().one_or_none()
        if contract_row is None:
            raise OrchestratorError("RESEARCH_CONTRACT_MISSING")
        contract_id = UUID(str(contract_row["contract_id"]))
        revision = int(str(contract_row["current_revision"]))
        revision_row = (
            await session.execute(
                select(research_contract_revisions).where(
                    research_contract_revisions.c.tenant_key == self._tenant_key,
                    research_contract_revisions.c.task_id == task.task_id,
                    research_contract_revisions.c.contract_id == contract_id,
                    research_contract_revisions.c.revision == revision,
                )
            )
        ).mappings().one_or_none()
        approval_row = (
            await session.execute(
                select(research_contract_approvals).where(
                    research_contract_approvals.c.tenant_key == self._tenant_key,
                    research_contract_approvals.c.task_id == task.task_id,
                    research_contract_approvals.c.contract_id == contract_id,
                    research_contract_approvals.c.revision == revision,
                )
            )
        ).mappings().one_or_none()
        budget_row = (
            await session.execute(
                select(research_budgets)
                .where(
                    research_budgets.c.tenant_key == self._tenant_key,
                    research_budgets.c.task_id == task.task_id,
                )
                .with_for_update()
            )
        ).mappings().one_or_none()
        if revision_row is None or approval_row is None or budget_row is None:
            raise OrchestratorError("RESEARCH_APPROVAL_STALE")
        if (
            UUID(str(budget_row["contract_id"])) != contract_id
            or int(str(budget_row["contract_revision"])) != revision
        ):
            raise OrchestratorError("RESEARCH_APPROVAL_STALE")
        try:
            contract = ResearchContract.model_validate(revision_row["contract_payload"])
        except (TypeError, ValueError):
            raise OrchestratorError("RESEARCH_CONTRACT_INVALID") from None
        if (
            contract.task_id != task.task_id
            or contract.contract_id != contract_id
            or contract.revision != revision
            or contract.contract_hash != str(revision_row["contract_hash"])
        ):
            raise OrchestratorError("RESEARCH_CONTRACT_INVALID")
        if contract.approval_expires_at <= database_now:
            raise OrchestratorError("RESEARCH_APPROVAL_EXPIRED")
        _execution_market(contract)
        remaining_cost = (
            Decimal(str(budget_row["max_cost_usd"]))
            - Decimal(str(budget_row["spent_cost_usd"]))
            - Decimal(str(budget_row["reserved_cost_usd"]))
        )
        remaining_sources = (
            int(str(budget_row["source_limit"]))
            - int(str(budget_row["reserved_source_slots"]))
            - int(str(budget_row["consumed_source_slots"]))
        )
        return contract, remaining_cost, remaining_sources

    async def _load_all_worker_policies(
        self,
        session: AsyncSession,
    ) -> dict[str, WorkerModelPolicy]:
        rows = (
            await session.execute(
                select(research_worker_model_policies).where(
                    research_worker_model_policies.c.tenant_key == self._tenant_key
                )
            )
        ).mappings().all()
        policies: dict[str, WorkerModelPolicy] = {}
        for row in rows:
            try:
                policy = WorkerModelPolicy.model_validate_json(row["policy_payload_json"])
            except (TypeError, ValueError):
                raise OrchestratorError("WORKER_MODEL_POLICY_INVALID") from None
            if (
                policy.policy_id != UUID(str(row["policy_id"]))
                or policy.work_kind != str(row["work_kind"])
                or canonical_worker_model_policy_hash(policy) != str(row["policy_hash"])
                or canonical_worker_model_policy_json(policy)
                != str(row["policy_payload_json"])
            ):
                raise OrchestratorError("WORKER_MODEL_POLICY_INVALID")
            policies[policy.work_kind] = policy
        if set(policies) != set(_MODEL_WORK_KINDS):
            raise OrchestratorError("WORKER_MODEL_POLICY_MISSING")
        return policies

    async def _load_specs(
        self,
        session: AsyncSession,
        task_id: UUID,
    ) -> dict[tuple[str, UUID], dict[str, Any]]:
        rows = (
            await session.execute(
                select(
                    research_work_items.c.work_item_id,
                    research_work_items.c.work_item_key,
                    research_work_items.c.work_kind,
                    research_work_items.c.state,
                    research_work_items.c.payload_hash,
                    research_work_items.c.attempt,
                    research_work_items.c.result_hash,
                    research_worker_execution_specs.c.approved_subquestion_id,
                    research_worker_execution_specs.c.spec_payload_json,
                    research_worker_execution_specs.c.spec_hash,
                    research_worker_execution_specs.c.evidence_bundle_version,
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
                    )
                )
                .where(
                    research_work_items.c.tenant_key == self._tenant_key,
                    research_work_items.c.task_id == task_id,
                )
            )
        ).mappings().all()
        result: dict[tuple[str, UUID], dict[str, Any]] = {}
        for raw_row in rows:
            try:
                spec = WorkerExecutionSpec.model_validate_json(
                    raw_row["spec_payload_json"]
                )
            except (TypeError, ValueError):
                raise OrchestratorError("WORKER_EXECUTION_SPEC_INVALID") from None
            subquestion_id = UUID(str(raw_row["approved_subquestion_id"]))
            work_kind = str(raw_row["work_kind"])
            if (
                spec.task_id != task_id
                or spec.work_item_id != UUID(str(raw_row["work_item_id"]))
                or spec.work_kind != work_kind
                or spec.approved_subquestion_id != subquestion_id
                or canonical_worker_execution_spec_hash(spec)
                != str(raw_row["spec_hash"])
                or str(raw_row["payload_hash"]) != str(raw_row["spec_hash"])
                or spec.worker_input.required_output_claim_types
                != _required_output_claim_types(work_kind)
            ):
                raise OrchestratorError("WORKER_EXECUTION_SPEC_INVALID")
            key = (work_kind, subquestion_id)
            if key in result:
                raise OrchestratorError("WORKER_EXECUTION_SPEC_DUPLICATE")
            result[key] = {**raw_row, "spec": spec}
        return result

    async def _execution_bundle(
        self,
        session: AsyncSession,
        *,
        task_id: UUID,
        existing_specs: dict[tuple[str, UUID], dict[str, Any]],
    ) -> tuple[int, tuple[UUID, ...], int]:
        if existing_specs:
            versions = {
                int(row["spec"].context_seed.evidence_bundle_version)
                for row in existing_specs.values()
            }
            if len(versions) != 1:
                raise OrchestratorError("WORKER_EXECUTION_BUNDLE_CONFLICT")
            evidence_bundle_version = versions.pop()
        else:
            evidence_bundle_version = await session.scalar(
                select(func.max(research_evidence_bundle_versions.c.evidence_bundle_version))
                .select_from(
                    research_evidence_bundle_versions.join(
                        ACLCheckRun,
                        and_(
                            ACLCheckRun.tenant_key
                            == research_evidence_bundle_versions.c.tenant_key,
                            ACLCheckRun.acl_check_run_id
                            == research_evidence_bundle_versions.c.acl_snapshot_id,
                        ),
                    )
                )
                .where(
                    research_evidence_bundle_versions.c.tenant_key == self._tenant_key,
                    research_evidence_bundle_versions.c.task_id == task_id,
                    ACLCheckRun.status == "succeeded",
                )
            )
            if evidence_bundle_version is None:
                raise OrchestratorError("EVIDENCE_BUNDLE_NOT_VERIFIED")
            evidence_bundle_version = int(evidence_bundle_version)
        bundle_exists = await session.scalar(
            select(research_evidence_bundle_versions.c.evidence_bundle_version)
            .select_from(
                research_evidence_bundle_versions.join(
                    ACLCheckRun,
                    and_(
                        ACLCheckRun.tenant_key
                        == research_evidence_bundle_versions.c.tenant_key,
                        ACLCheckRun.acl_check_run_id
                        == research_evidence_bundle_versions.c.acl_snapshot_id,
                    ),
                )
            )
            .where(
                research_evidence_bundle_versions.c.tenant_key == self._tenant_key,
                research_evidence_bundle_versions.c.task_id == task_id,
                research_evidence_bundle_versions.c.evidence_bundle_version
                == evidence_bundle_version,
                ACLCheckRun.status == "succeeded",
            )
        )
        if bundle_exists is None:
            raise OrchestratorError("EVIDENCE_BUNDLE_NOT_VERIFIED")
        member_rows = (
            await session.execute(
                select(research_evidence_bundle_members.c.source_id).where(
                    research_evidence_bundle_members.c.tenant_key == self._tenant_key,
                    research_evidence_bundle_members.c.task_id == task_id,
                    research_evidence_bundle_members.c.evidence_bundle_version
                    == evidence_bundle_version,
                )
            )
        ).scalars().all()
        source_ids = tuple(sorted({UUID(str(value)) for value in member_rows}, key=str))
        if existing_specs:
            expected_source_ids = {
                tuple(row["spec"].worker_input.allowed_source_ids)
                for row in existing_specs.values()
            }
            if expected_source_ids != {source_ids}:
                raise OrchestratorError("WORKER_EXECUTION_BUNDLE_CONFLICT")
        return evidence_bundle_version, source_ids, len(member_rows)

    @staticmethod
    def _remaining_wall_seconds(
        task: ResearchTask,
        *,
        database_now: datetime,
        policies: Iterable[WorkerModelPolicy],
    ) -> int:
        if task.deadline_at is None:
            return max(policy.wall_time_cap_seconds for policy in policies)
        seconds = int(
            Decimal(str((task.deadline_at - database_now).total_seconds()))
            .to_integral_value(rounding=ROUND_FLOOR)
        )
        if seconds <= 0:
            raise OrchestratorError("RESEARCH_DEADLINE_EXPIRED")
        return seconds

    @staticmethod
    def _exact_predecessors(
        specs: dict[tuple[str, UUID], dict[str, Any]],
        *,
        work_kinds: tuple[str, ...],
        subquestion_id: UUID | None = None,
        subquestion_ids: set[UUID] | None = None,
    ) -> tuple[dict[str, Any], ...]:
        selected_ids = subquestion_ids or (
            {subquestion_id} if subquestion_id is not None else set()
        )
        rows = tuple(
            specs[(work_kind, selected_subquestion_id)]
            for selected_subquestion_id in sorted(selected_ids, key=str)
            for work_kind in work_kinds
            if (work_kind, selected_subquestion_id) in specs
        )
        expected_count = len(selected_ids) * len(work_kinds)
        if len(rows) not in {0, expected_count}:
            raise OrchestratorError("WORKER_DEPENDENCY_SET_INCOMPLETE")
        return rows

    async def _validate_dependency_authority(
        self,
        session: AsyncSession,
        *,
        task_id: UUID,
        specs: dict[tuple[str, UUID], dict[str, Any]],
    ) -> None:
        for row in specs.values():
            spec = row["spec"]
            assert isinstance(spec, WorkerExecutionSpec)
            self._persisted_predecessors_for(
                specs,
                spec=spec,
                dependency_ids=await self._dependency_ids(
                    session,
                    task_id=task_id,
                    work_item_id=spec.work_item_id,
                ),
            )

    async def _dependency_ids(
        self,
        session: AsyncSession,
        *,
        task_id: UUID,
        work_item_id: UUID,
    ) -> frozenset[UUID]:
        values = (
            await session.execute(
                select(
                    research_work_item_dependencies.c.depends_on_work_item_id
                ).where(
                    research_work_item_dependencies.c.tenant_key == self._tenant_key,
                    research_work_item_dependencies.c.task_id == task_id,
                    research_work_item_dependencies.c.work_item_id == work_item_id,
                )
            )
        ).scalars().all()
        return frozenset(UUID(str(value)) for value in values)

    @staticmethod
    def _persisted_predecessors_for(
        specs: dict[tuple[str, UUID], dict[str, Any]],
        *,
        spec: WorkerExecutionSpec,
        dependency_ids: frozenset[UUID],
    ) -> tuple[dict[str, Any], ...]:
        rows_by_id = {
            UUID(str(row["work_item_id"])): row for row in specs.values()
        }
        if dependency_ids - set(rows_by_id):
            raise OrchestratorError("WORKER_DEPENDENCY_AUTHORITY_INVALID")
        rows = tuple(rows_by_id[value] for value in dependency_ids)
        if spec.work_kind in _DOMAIN_WORK_KINDS:
            valid = not rows
        elif spec.work_kind == "opportunity_scoring":
            valid = (
                len(rows) == len(_DOMAIN_WORK_KINDS)
                and {str(row["work_kind"]) for row in rows}
                == set(_DOMAIN_WORK_KINDS)
                and {
                    UUID(str(row["approved_subquestion_id"])) for row in rows
                }
                == {spec.approved_subquestion_id}
            )
        elif spec.work_kind == "red_team":
            valid = (
                len(rows) == 1
                and str(rows[0]["work_kind"]) == "opportunity_scoring"
                and UUID(str(rows[0]["approved_subquestion_id"]))
                == spec.approved_subquestion_id
            )
        else:
            valid = False
        if not valid:
            raise OrchestratorError("WORKER_DEPENDENCY_AUTHORITY_INVALID")
        return tuple(
            sorted(
                rows,
                key=lambda row: (
                    str(row["work_kind"]),
                    str(row["work_item_id"]),
                ),
            )
        )

    @staticmethod
    def _all_succeeded(rows: tuple[dict[str, Any], ...]) -> bool:
        return bool(rows) and all(str(row["state"]) == "succeeded" for row in rows)

    async def _authoritative_claim_ids(
        self,
        session: AsyncSession,
        *,
        task_id: UUID,
        predecessor_rows: tuple[dict[str, Any], ...],
        evidence_bundle_version: int,
    ) -> tuple[tuple[UUID, ...], tuple[UUID, ...]]:
        claim_ids: set[UUID] = set()
        try:
            for row in predecessor_rows:
                worker_run_id = await session.scalar(
                    select(research_worker_runs.c.worker_run_id).where(
                        research_worker_runs.c.tenant_key == self._tenant_key,
                        research_worker_runs.c.task_id == task_id,
                        research_worker_runs.c.work_item_id == row["work_item_id"],
                        research_worker_runs.c.attempt == row["attempt"],
                        research_worker_runs.c.status == "succeeded",
                        research_worker_runs.c.output_hash == row["result_hash"],
                    )
                )
                if worker_run_id is None:
                    raise OrchestratorError("UPSTREAM_WORKER_RUN_NOT_SUCCEEDED")
                verified = await verify_worker_output_commit_membership(
                    session,
                    tenant_key=self._tenant_key,
                    task_id=task_id,
                    worker_run_id=UUID(str(worker_run_id)),
                    expected_evidence_bundle_version=evidence_bundle_version,
                )
                if verified.schema_version != MEMBERSHIP_SCHEMA_VERSION_V2:
                    raise OrchestratorError("UPSTREAM_WORKER_MANIFEST_NOT_V2")
                claim_ids.update(verified.claim_ids)
        except LedgerOutputMembershipConflict:
            raise OrchestratorError("UPSTREAM_WORKER_MANIFEST_INVALID") from None
        ordered_claim_ids = tuple(sorted(claim_ids, key=str))
        if not ordered_claim_ids:
            return (), ()
        rows = (
            await session.execute(
                select(Claim.claim_id, Claim.claim_type).where(
                    Claim.tenant_key == self._tenant_key,
                    Claim.task_id == task_id,
                    Claim.claim_id.in_(ordered_claim_ids),
                )
            )
        ).all()
        if {UUID(str(row.claim_id)) for row in rows} != set(ordered_claim_ids):
            raise OrchestratorError("UPSTREAM_CLAIM_SET_INVALID")
        high_impact = tuple(
            sorted(
                (
                    UUID(str(row.claim_id))
                    for row in rows
                    if str(row.claim_type)
                    in {ClaimType.INFERENCE.value, ClaimType.RECOMMENDATION.value}
                ),
                key=str,
            )
        )
        return ordered_claim_ids, high_impact

    async def _create_worker_execution(
        self,
        session: AsyncSession,
        *,
        task: ResearchTask,
        contract: ResearchContract,
        market: MarketScope,
        subquestion: PlannedSubquestion,
        work_kind: str,
        policy: WorkerModelPolicy,
        evidence_bundle_version: int,
        allowed_source_ids: tuple[UUID, ...],
        source_budget: int,
        model_budget: ModelBudget,
        prior_claim_ids: tuple[UUID, ...],
        high_impact_claim_ids: tuple[UUID, ...],
        dependency_work_item_ids: tuple[UUID, ...],
        database_now: datetime,
    ) -> None:
        work_item_id = uuid4()
        work_item_key = _worker_work_item_key(
            task_id=task.task_id,
            work_kind=work_kind,
            approved_subquestion_id=subquestion.subquestion_id,
        )
        spec = WorkerExecutionSpec(
            schema_version="m1a-worker-execution-spec-v1",
            task_id=task.task_id,
            work_item_id=work_item_id,
            work_kind=work_kind,
            approved_subquestion_id=subquestion.subquestion_id,
            worker_model_policy_id=policy.policy_id,
            worker_model_policy_hash=canonical_worker_model_policy_hash(policy),
            worker_input=WorkerInput(
                task_id=task.task_id,
                subquestion_id=subquestion.subquestion_id,
                objective=f"{contract.objective}\n{subquestion.question}",
                allowed_source_ids=allowed_source_ids,
                source_budget=source_budget,
                model_budget=model_budget,
                required_output_claim_types=_required_output_claim_types(work_kind),
            ),
            context_seed=WorkerExecutionContextSeed(
                market_country=market.country,
                market_locale=market.locale,
                market_currency=market.currency,
                market_timezone=market.timezone,
                time_start=contract.time_range.start_at,
                time_end=contract.time_range.end_at,
                allowed_connectors=tuple(
                    sorted(connector.value for connector in contract.included_sources)
                ),
                evidence_bundle_version=evidence_bundle_version,
                deadline=task.deadline_at,
                prior_claim_ids=prior_claim_ids,
                high_impact_claim_ids=high_impact_claim_ids,
            ),
        )
        spec_payload = canonical_worker_execution_spec_json(spec)
        spec_hash = canonical_worker_execution_spec_hash(spec)
        await self._work_items.create_once_in_session(
            session,
            task=task,
            tenant_key=self._tenant_key,
            task_id=task.task_id,
            work_item_id=work_item_id,
            work_item_key=work_item_key,
            work_kind=work_kind,
            payload_hash=spec_hash,
            max_attempts=3,
            now=database_now,
            dispatch=False,
        )
        await session.execute(
            pg_insert(research_worker_execution_specs).values(
                tenant_key=self._tenant_key,
                task_id=task.task_id,
                work_item_id=work_item_id,
                schema_version=spec.schema_version,
                work_kind=work_kind,
                approved_subquestion_id=subquestion.subquestion_id,
                worker_model_policy_id=policy.policy_id,
                worker_model_policy_hash=spec.worker_model_policy_hash,
                evidence_bundle_version=evidence_bundle_version,
                spec_payload_json=spec_payload,
                spec_hash=spec_hash,
            )
        )
        for dependency_work_item_id in sorted(dependency_work_item_ids, key=str):
            await session.execute(
                pg_insert(research_work_item_dependencies).values(
                    tenant_key=self._tenant_key,
                    task_id=task.task_id,
                    work_item_id=work_item_id,
                    depends_on_work_item_id=dependency_work_item_id,
                    created_at=database_now,
                )
            )
        if await self._dependency_ids(
            session,
            task_id=task.task_id,
            work_item_id=work_item_id,
        ) != frozenset(dependency_work_item_ids):
            raise OrchestratorError("WORKER_DEPENDENCY_AUTHORITY_INVALID")
        await self._work_items.dispatch_once_in_session(
            session,
            task=task,
            work_item_key=work_item_key,
            available_at=database_now,
        )

    async def _create_adjudication(
        self,
        session: AsyncSession,
        *,
        task: ResearchTask,
        dependency_work_item_ids: tuple[UUID, ...],
        database_now: datetime,
    ) -> bool:
        work_item_key = _adjudication_work_item_key(task.task_id)
        existing = (
            await session.execute(
                select(research_work_items.c.work_item_id).where(
                    research_work_items.c.tenant_key == self._tenant_key,
                    research_work_items.c.task_id == task.task_id,
                    research_work_items.c.work_item_key == work_item_key,
                )
            )
        ).scalar_one_or_none()
        if existing is not None:
            return False
        work_item_id = uuid4()
        payload = json.dumps(
            {
                "dependency_work_item_ids": sorted(
                    str(value) for value in dependency_work_item_ids
                ),
                "task_id": str(task.task_id),
                "work_kind": "adjudication",
            },
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )
        payload_hash = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        await self._work_items.create_once_in_session(
            session,
            task=task,
            tenant_key=self._tenant_key,
            task_id=task.task_id,
            work_item_id=work_item_id,
            work_item_key=work_item_key,
            work_kind="adjudication",
            payload_hash=payload_hash,
            max_attempts=3,
            now=database_now,
            dispatch=False,
        )
        for dependency_work_item_id in sorted(dependency_work_item_ids, key=str):
            await session.execute(
                pg_insert(research_work_item_dependencies).values(
                    tenant_key=self._tenant_key,
                    task_id=task.task_id,
                    work_item_id=work_item_id,
                    depends_on_work_item_id=dependency_work_item_id,
                    created_at=database_now,
                )
            )
        if await self._dependency_ids(
            session,
            task_id=task.task_id,
            work_item_id=work_item_id,
        ) != frozenset(dependency_work_item_ids):
            raise OrchestratorError("WORKER_DEPENDENCY_AUTHORITY_INVALID")
        await self._work_items.dispatch_once_in_session(
            session,
            task=task,
            work_item_key=work_item_key,
            available_at=database_now,
        )
        return True
