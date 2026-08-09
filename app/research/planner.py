from dataclasses import dataclass
from decimal import Decimal

from app.config import Settings
from app.research.contracts import ResearchContract


class DeepResearchDisabled(RuntimeError):
    """Raised when planner startup has no complete administrator budget policy."""


class PlannerLimitExceeded(ValueError):
    """Raised when a contract attempts to widen administrator limits."""


@dataclass(frozen=True, slots=True)
class ResearchPlannerPolicy:
    max_cost_usd: Decimal
    max_wall_minutes: int
    default_cost_usd: Decimal = Decimal("5.00")
    default_wall_minutes: int = 30
    default_source_budget: int = 30
    max_subquestions: int = 8
    max_expansion_rounds: int = 2

    @classmethod
    def from_settings(cls, settings: Settings) -> "ResearchPlannerPolicy":
        if not settings.deep_research_enabled:
            raise DeepResearchDisabled("Deep Research requires administrator cost and wall limits")
        assert settings.deep_research_max_cost_usd is not None
        assert settings.deep_research_max_wall_minutes is not None
        return cls(
            max_cost_usd=settings.deep_research_max_cost_usd,
            max_wall_minutes=settings.deep_research_max_wall_minutes,
            default_cost_usd=settings.deep_research_default_cost_usd,
            default_wall_minutes=settings.deep_research_default_wall_minutes,
            default_source_budget=settings.deep_research_default_source_budget,
        )

    def validate_contract(self, contract: ResearchContract) -> ResearchContract:
        if contract.max_cost_usd > self.max_cost_usd:
            raise PlannerLimitExceeded("contract cost exceeds administrator cap")
        if contract.max_wall_minutes > self.max_wall_minutes:
            raise PlannerLimitExceeded("contract wall time exceeds administrator cap")
        return contract
