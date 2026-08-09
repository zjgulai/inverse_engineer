from datetime import datetime, timedelta

from pydantic import Field

from app.core.types import ContractModel
from app.tasks.work_items import WorkItemRepository


class RecoveryStats(ContractModel):
    inspected: int = Field(ge=0)
    requeued: int = Field(ge=0)
    skipped_cancelled: int = Field(ge=0)
    failed_final: int = Field(ge=0)


class WorkItemRecovery:
    """Reconcile Redis delivery loss and stale leases from PostgreSQL only."""

    def __init__(
        self,
        repository: WorkItemRepository,
        *,
        tenant_key: str | None = None,
    ) -> None:
        self._repository = repository
        self._tenant_key = tenant_key

    async def reconcile(
        self,
        *,
        now: datetime,
        minimum_dispatch_age: timedelta,
        limit: int,
    ) -> RecoveryStats:
        if minimum_dispatch_age < timedelta(0):
            raise ValueError("minimum_dispatch_age cannot be negative")
        if limit < 1:
            raise ValueError("limit must be positive")
        candidates = await self._repository.recovery_candidates(
            now=now,
            minimum_dispatch_age=minimum_dispatch_age,
            limit=limit,
            tenant_key=self._tenant_key,
        )
        counts = {
            "requeued": 0,
            "skipped_cancelled": 0,
            "failed_final": 0,
        }
        for work_item_id in candidates:
            outcome = await self._repository.recover_one(
                work_item_id=work_item_id,
                now=now,
                minimum_dispatch_age=minimum_dispatch_age,
            )
            if outcome in counts:
                counts[outcome] += 1
        return RecoveryStats(
            inspected=len(candidates),
            requeued=counts["requeued"],
            skipped_cancelled=counts["skipped_cancelled"],
            failed_final=counts["failed_final"],
        )
