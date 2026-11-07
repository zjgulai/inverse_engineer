from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

import pytest

from app.tasks import runtime

WORKER_KINDS = (
    "channel_radar",
    "voc_jtbd",
    "competitor_research",
    "content_analysis",
    "opportunity_scoring",
    "red_team",
)


async def _adjudication_executor(*_args: object) -> Any:
    raise AssertionError("composition test must not execute adjudication")


def _build_registry() -> Any:
    builder = getattr(runtime, "build_m1a_work_item_registry", None)
    assert callable(builder), "production M1-A work-item registry is missing"
    return builder(
        session_factory=object(),
        model_gateway=object(),
        typed_output_replay=object(),
        ledger=object(),
        adjudication_executor=_adjudication_executor,
    )


def test_registry_constructs_exact_six_workers_and_explicit_adjudication() -> None:
    registry = _build_registry()

    for work_kind in (*WORKER_KINDS, "adjudication"):
        executor = registry.require(work_kind)
        assert isinstance(executor, Callable)

    with pytest.raises(RuntimeError, match="WORK_ITEM_EXECUTOR_UNREGISTERED"):
        registry.require("unknown")


def test_registry_fails_closed_when_any_worker_constructor_is_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    worker_types = getattr(runtime, "_M1A_WORKER_TYPES", None)
    assert isinstance(worker_types, dict), "closed Worker constructor map is missing"
    incomplete = dict(worker_types)
    incomplete.pop("voc_jtbd")
    monkeypatch.setattr(runtime, "_M1A_WORKER_TYPES", incomplete)

    with pytest.raises(RuntimeError, match="M1A_WORKER_REGISTRY_INCOMPLETE"):
        _build_registry()


def test_registry_rejects_missing_composition_dependency() -> None:
    builder: Callable[..., Awaitable[Any]] | None = getattr(
        runtime,
        "build_m1a_work_item_registry",
        None,
    )
    assert callable(builder), "production M1-A work-item registry is missing"

    with pytest.raises(ValueError, match="M1A_WORKER_COMPOSITION_INCOMPLETE"):
        builder(
            session_factory=object(),
            model_gateway=None,
            typed_output_replay=object(),
            ledger=object(),
            adjudication_executor=_adjudication_executor,
        )
