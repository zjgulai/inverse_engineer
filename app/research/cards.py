from __future__ import annotations

from collections.abc import Mapping
from decimal import Decimal
from enum import StrEnum
from typing import Any, Self
from uuid import UUID

from pydantic import Field, PositiveInt, SecretStr, model_validator

from app.core.types import ContractModel, NonEmptyStr, SHA256Hex
from app.research.contracts import ResearchContract


class ResearchAction(StrEnum):
    APPROVE = "approve"
    MODIFY = "modify"
    CANCEL = "cancel"


class ResearchCardAction(ContractModel):
    kind: str = Field(default="research_plan", pattern=r"^research_plan$")
    action: ResearchAction
    task_id: UUID
    contract_id: UUID
    contract_revision: PositiveInt
    contract_hash: SHA256Hex
    task_row_version: PositiveInt
    action_token: SecretStr
    replacement_contract: ResearchContract | None = None

    @model_validator(mode="after")
    def validate_modification(self) -> Self:
        if self.action is ResearchAction.MODIFY and self.replacement_contract is None:
            raise ValueError("modify requires a replacement_contract")
        if (
            self.action is not ResearchAction.MODIFY
            and self.replacement_contract is not None
        ):
            raise ValueError("replacement_contract is allowed only for modify")
        return self

    def to_action_value(self) -> dict[str, object]:
        value: dict[str, object] = {
            "kind": self.kind,
            "action": self.action.value,
            "task_id": str(self.task_id),
            "contract_id": str(self.contract_id),
            "contract_revision": self.contract_revision,
            "contract_hash": self.contract_hash,
            "task_row_version": self.task_row_version,
            "action_token": self.action_token.get_secret_value(),
        }
        if self.replacement_contract is not None:
            value["replacement_contract"] = self.replacement_contract.model_dump(mode="json")
        return value


class ResearchPlanCard(ContractModel):
    idempotency_key: NonEmptyStr
    payload: dict[str, object]

    def action_values(self) -> list[dict[str, object]]:
        values: list[dict[str, object]] = []

        def visit(value: object) -> None:
            if isinstance(value, dict):
                action_value = value.get("value")
                if isinstance(action_value, dict) and action_value.get("kind") == "research_plan":
                    values.append(action_value)
                for child in value.values():
                    visit(child)
            elif isinstance(value, list):
                for child in value:
                    visit(child)

        visit(self.payload)
        return values


def _decimal_text(value: Decimal) -> str:
    text = format(value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text


def _action_value(
    contract: ResearchContract,
    *,
    task_row_version: int,
    action: ResearchAction,
    action_token: str,
    replacement_contract: ResearchContract | None = None,
) -> dict[str, object]:
    return ResearchCardAction(
        action=action,
        task_id=contract.task_id,
        contract_id=contract.contract_id,
        contract_revision=contract.revision,
        contract_hash=contract.contract_hash,
        task_row_version=task_row_version,
        action_token=action_token,
        replacement_contract=replacement_contract,
    ).to_action_value()


def _next_revision_candidate(contract: ResearchContract) -> ResearchContract:
    values = contract.model_dump(mode="python", exclude={"contract_hash"})
    values["revision"] = contract.revision + 1
    return ResearchContract.create(**values)


def build_research_plan_card(
    contract: ResearchContract,
    *,
    action_tokens: Mapping[ResearchAction, str],
    task_row_version: int = 1,
) -> ResearchPlanCard:
    """Project a persisted contract into a deterministic Feishu card payload."""

    if set(action_tokens) != set(ResearchAction):
        raise ValueError("one action token is required for approve, modify, and cancel")
    if task_row_version < 1:
        raise ValueError("task_row_version must be positive")
    replacement_candidate = _next_revision_candidate(contract)

    markets = "; ".join(
        f"{item.country} / {item.locale} / {item.currency} / {item.timezone}"
        for item in contract.markets
    )
    subquestions = "\n".join(
        f"{index}. {item.question}"
        for index, item in enumerate(contract.subquestions, start=1)
    )
    included = ", ".join(sorted(item.value for item in contract.included_sources))
    excluded = ", ".join(sorted(item.value for item in contract.excluded_sources)) or "无"
    limitations = (
        "\n".join(
            f"- {item.connector.value}: {item.code} — {item.detail}"
            for item in contract.access_limitations
        )
        or "- 未授权或不可访问的来源将标记 SOURCE_UNAVAILABLE, 并可能生成 PARTIAL。"
    )
    stop_conditions = ", ".join(
        sorted(item.value for item in contract.stop_conditions)
    )
    body: list[dict[str, Any]] = [
        {
            "tag": "markdown",
            "content": (
                f"**研究目标**\n{contract.objective}\n\n"
                f"**决策对象**\n{contract.decision_context}"
            ),
        },
        {
            "tag": "markdown",
            "content": (
                f"**市场**\n{markets}\n\n"
                f"**时间范围**\n{contract.time_range.start_at.date().isoformat()} 至 "
                f"{contract.time_range.end_at.date().isoformat()}"
            ),
        },
        {"tag": "markdown", "content": f"**子问题**\n{subquestions}"},
        {
            "tag": "markdown",
            "content": (
                f"**包含来源**\n{included}\n\n"
                f"**排除来源**\n{excluded}"
            ),
        },
        {
            "tag": "markdown",
            "content": (
                f"**预计与上限**\n{contract.estimated_minutes_low}-"
                f"{contract.estimated_minutes_high} 分钟; 最多 "
                f"{contract.source_budget} 个来源; 成本上限 USD "
                f"{_decimal_text(contract.max_cost_usd)}; 墙钟上限 "
                f"{contract.max_wall_minutes} 分钟。"
            ),
        },
        {
            "tag": "markdown",
            "content": (
                f"**访问限制**\n{limitations}\n\n"
                f"**停止条件**\n{stop_conditions}\n\n"
                "仅使用已批准的只读来源; 确认后开始, 可修改计划或取消。"
            ),
        },
        {
            "tag": "form",
            "name": "research_plan_modification",
            "elements": [
                {
                    "tag": "input",
                    "element_id": "contract_patch",
                    "name": "contract_patch",
                    "required": False,
                    "input_type": "multiline_text",
                    "rows": 4,
                    "auto_resize": True,
                    "max_rows": 8,
                    "max_length": 1000,
                    "default_value": "{}",
                    "label": {
                        "tag": "plain_text",
                        "content": "修改合同字段 (JSON object, 仅填写变化项)",
                    },
                    "placeholder": {
                        "tag": "plain_text",
                        "content": '{"source_budget": 20, "max_cost_usd": "4.00"}',
                    },
                },
                {
                    "tag": "button",
                    "action_type": "form_submit",
                    "name": "modify_plan",
                    "text": {"tag": "plain_text", "content": "提交修改"},
                    "value": _action_value(
                        contract,
                        task_row_version=task_row_version,
                        action=ResearchAction.MODIFY,
                        action_token=action_tokens[ResearchAction.MODIFY],
                        replacement_contract=replacement_candidate,
                    ),
                },
            ],
        },
        {
            "tag": "action",
            "actions": [
                {
                    "tag": "button",
                    "type": "primary",
                    "text": {"tag": "plain_text", "content": "确认启动"},
                    "value": _action_value(
                        contract,
                        task_row_version=task_row_version,
                        action=ResearchAction.APPROVE,
                        action_token=action_tokens[ResearchAction.APPROVE],
                    ),
                },
                {
                    "tag": "button",
                    "type": "danger",
                    "text": {"tag": "plain_text", "content": "取消"},
                    "value": _action_value(
                        contract,
                        task_row_version=task_row_version,
                        action=ResearchAction.CANCEL,
                        action_token=action_tokens[ResearchAction.CANCEL],
                    ),
                },
            ],
        },
    ]
    return ResearchPlanCard(
        idempotency_key=(
            f"research-plan-card:{contract.task_id}:{contract.contract_id}:"
            f"{contract.revision}:{task_row_version}"
        ),
        payload={
            "schema": "2.0",
            "header": {
                "title": {"tag": "plain_text", "content": "Deep Research 计划确认"}
            },
            "body": {"elements": body},
        },
    )
