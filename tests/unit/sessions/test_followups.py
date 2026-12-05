"""Pure follow-up decision coverage: five-part isolation and revision matrix.

The cross-thread flip (`test_cross_thread_followup_never_reuses_bundle`) pins
the corrected semantics: a follow-up resolved to a different five-part session
never reuses an earlier bundle. PostgreSQL resolution and persistence are
covered by tests/integration/sessions/test_report_followups.py; this module
covers the decision rules themselves.
"""

from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError

from app.sessions.contracts import SessionKey
from app.sessions.followups import (
    FollowUpRequest,
    ReferenceFacts,
    classify_follow_up_reason,
    decide_follow_up,
)


def _key(
    *,
    tenant: str = "tenant-x",
    chat: str = "chat-1",
    thread: str = "thread-alpha",
    user: UUID | None = None,
    profile: str = "gtm",
) -> SessionKey:
    return SessionKey(
        tenant_key=tenant,
        chat_id=chat,
        thread_key=thread,
        user_id=user or uuid4(),
        agent_profile=profile,
    )


def _request(**overrides: object) -> FollowUpRequest:
    values: dict[str, object] = {
        "session_key": _key(),
        "original_session_id": uuid4(),
        "original_thread_key": "thread-alpha",
        "question": "Explain the ROAS calculation in more detail",
    }
    values.update(overrides)
    return FollowUpRequest.model_validate(values)


HEALTHY = ReferenceFacts(
    exists=True,
    stale=False,
    grant_exists=True,
    grant_current=True,
    evidence_valid=True,
)


def _decide(**overrides: object):
    values: dict[str, object] = {
        "same_session": True,
        "explicit_reference": False,
        "forged_original": False,
        "reference": HEALTHY,
        "reason_hint": "explain",
    }
    values.update(overrides)
    return decide_follow_up(**values)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("tenant", "tenant-y"),
        ("chat", "chat-2"),
        ("thread", "thread-beta"),
        ("user", UUID("00000000-0000-4700-8000-000000000009")),
        ("profile", "other-agent"),
    ],
)
def test_five_part_key_isolation_flips_with_each_component(
    field: str,
    value: UUID | str,
) -> None:
    base = _key()
    drifted = _key(**{field: value})
    assert base != drifted


def test_five_part_key_equality_requires_every_component_equal() -> None:
    key = _key()
    assert key == _key(
        tenant=key.tenant_key,
        chat=key.chat_id,
        thread=key.thread_key,
        user=key.user_id,
        profile=key.agent_profile,
    )


def test_request_rejects_explicit_version_without_explicit_report() -> None:
    with pytest.raises(ValidationError):
        _request(explicit_report_version=2)


def test_request_rejects_non_positive_explicit_version() -> None:
    with pytest.raises(ValidationError):
        _request(explicit_report_id=uuid4(), explicit_report_version=0)


def test_cross_thread_followup_never_reuses_bundle() -> None:
    decision = _decide(same_session=False, explicit_reference=False, reference=None)
    assert decision.mode == "reject"
    assert decision.reason_code == "cross_thread"
    assert decision.requires_new_task is True


def test_cross_thread_implicit_reuse_is_refused_even_with_a_healthy_reference() -> None:
    decision = _decide(
        same_session=False,
        explicit_reference=False,
        reference=HEALTHY,
        report_id=uuid4(),
        base_version=1,
    )
    assert decision.mode == "reject"
    assert decision.reason_code == "cross_thread"


def test_forged_original_session_id_fails_closed_even_with_valid_reference() -> None:
    decision = _decide(
        forged_original=True,
        explicit_reference=True,
        reference=HEALTHY,
        report_id=uuid4(),
        base_version=1,
    )
    assert decision.mode == "reject"
    assert decision.reason_code == "uncertain"
    assert decision.requires_new_task is False


def test_cross_thread_explicit_reference_reuses_ids_only_when_gate_passes() -> None:
    report_id = uuid4()
    decision = _decide(
        same_session=False,
        explicit_reference=True,
        reference=HEALTHY,
        report_id=report_id,
        base_version=1,
    )
    assert decision.mode == "reuse"
    assert decision.reason_code == "cross_thread"
    assert decision.requires_new_task is False
    assert decision.report_id == report_id
    assert decision.base_version == 1


def test_cross_thread_explicit_stale_reference_revises() -> None:
    stale = HEALTHY.model_copy(update={"stale": True})
    decision = _decide(
        same_session=False,
        explicit_reference=True,
        reference=stale,
        report_id=uuid4(),
        base_version=1,
    )
    assert decision.mode == "revise"
    assert decision.reason_code == "stale"
    assert decision.requires_new_task is True


def test_cross_thread_explicit_without_grant_is_rejected() -> None:
    ungranted = HEALTHY.model_copy(update={"grant_exists": False})
    decision = _decide(
        same_session=False,
        explicit_reference=True,
        reference=ungranted,
        report_id=uuid4(),
        base_version=1,
    )
    assert decision.mode == "reject"
    assert decision.reason_code == "cross_thread"
    assert decision.requires_new_task is False


def test_same_thread_explain_reuses_when_gate_passes() -> None:
    decision = _decide(reason_hint="explain", report_id=uuid4(), base_version=3)
    assert decision.mode == "reuse"
    assert decision.reason_code == "explain"
    assert decision.requires_new_task is False
    assert decision.base_version == 3


def test_same_thread_reformat_reuses_when_gate_passes() -> None:
    decision = _decide(reason_hint="reformat", report_id=uuid4(), base_version=1)
    assert decision.mode == "reuse"
    assert decision.reason_code == "reformat"
    assert decision.requires_new_task is False


def test_same_thread_stale_version_forces_revision() -> None:
    stale = HEALTHY.model_copy(update={"stale": True})
    decision = _decide(reference=stale, report_id=uuid4(), base_version=1)
    assert decision.mode == "revise"
    assert decision.reason_code == "stale"
    assert decision.requires_new_task is True


def test_same_thread_moved_acl_epoch_blocks_reuse() -> None:
    moved = HEALTHY.model_copy(update={"grant_current": False})
    decision = _decide(reference=moved, report_id=uuid4(), base_version=1)
    assert decision.mode == "revise"
    assert decision.reason_code == "stale"
    assert decision.requires_new_task is True


def test_same_thread_invalidated_evidence_blocks_reuse() -> None:
    invalidated = HEALTHY.model_copy(update={"evidence_valid": False})
    decision = _decide(reference=invalidated, report_id=uuid4(), base_version=1)
    assert decision.mode == "revise"
    assert decision.reason_code == "stale"
    assert decision.requires_new_task is True


def test_same_thread_never_granted_reference_is_rejected() -> None:
    ungranted = HEALTHY.model_copy(update={"grant_exists": False})
    decision = _decide(reference=ungranted, report_id=uuid4(), base_version=1)
    assert decision.mode == "reject"
    assert decision.reason_code == "uncertain"
    assert decision.requires_new_task is False


def test_unresolvable_same_thread_reference_is_rejected() -> None:
    decision = _decide(reference=None)
    assert decision.mode == "reject"
    assert decision.reason_code == "uncertain"
    assert decision.requires_new_task is False


@pytest.mark.parametrize(
    ("hint",),
    [("new_source",), ("new_window",), ("new_metric",), ("uncertain",)],
)
def test_revision_hints_revise_with_new_task_even_when_healthy(hint: str) -> None:
    decision = _decide(reason_hint=hint, report_id=uuid4(), base_version=1)
    assert decision.mode == "revise"
    assert decision.reason_code == hint
    assert decision.requires_new_task is True


def test_staleness_dominates_revision_hints() -> None:
    stale = HEALTHY.model_copy(update={"stale": True})
    decision = _decide(reference=stale, reason_hint="new_metric")
    assert decision.mode == "revise"
    assert decision.reason_code == "stale"


def test_contradicts_prior_classifies_as_new_source_revision() -> None:
    assert classify_follow_up_reason(_request(contradicts_prior=True)) == "new_source"


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        ({}, "explain"),
        ({"wants_reformat": True}, "reformat"),
        ({"new_time_range": True}, "new_window"),
        ({"new_metric": True}, "new_metric"),
        ({"new_source_count": 2}, "new_source"),
        ({"uncertain": True}, "uncertain"),
        ({"uncertain": True, "contradicts_prior": True}, "uncertain"),
        ({"contradicts_prior": True, "new_source_count": 1}, "new_source"),
        ({"new_time_range": True, "new_metric": True}, "new_window"),
        ({"new_metric": True, "wants_reformat": True}, "new_metric"),
    ],
)
def test_classification_precedence(overrides: dict[str, object], expected: str) -> None:
    assert classify_follow_up_reason(_request(**overrides)) == expected
