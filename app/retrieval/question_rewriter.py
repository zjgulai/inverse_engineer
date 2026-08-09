from __future__ import annotations

import json
from uuid import UUID

from pydantic import Field, SecretStr, model_validator

from app.core.types import ContractModel, NonEmptyStr
from app.models.contracts import ModelBudget, ModelRequest
from app.models.gateway import ModelGateway
from app.sessions.qa_context import ConfirmedConstraint


class RequestedFacet(ContractModel):
    facet_id: NonEmptyStr
    description: NonEmptyStr
    requires_numeric: bool = False


class RewriteCandidate(ContractModel):
    normalized_question: NonEmptyStr
    constraint_echoes: tuple[ConfirmedConstraint, ...]
    facet_ids: tuple[NonEmptyStr, ...]


class ResolvedQuestion(ContractModel):
    original_question: NonEmptyStr
    normalized_question: NonEmptyStr
    constraints: tuple[ConfirmedConstraint, ...]
    requested_facets: tuple[RequestedFacet, ...] = Field(min_length=1)
    retrieval_query: NonEmptyStr

    @model_validator(mode="after")
    def validate_unique_scope(self) -> ResolvedQuestion:
        constraint_keys = [
            (constraint.kind, constraint.value) for constraint in self.constraints
        ]
        if len(constraint_keys) != len(set(constraint_keys)):
            raise ValueError("resolved constraints must be unique")
        facet_ids = [facet.facet_id for facet in self.requested_facets]
        if len(facet_ids) != len(set(facet_ids)):
            raise ValueError("requested facet IDs must be unique")
        return self


class QuestionRewriteRequest(ContractModel):
    request_id: UUID
    task_id: UUID
    tenant_key: NonEmptyStr
    model_name: NonEmptyStr
    credential_id: UUID | None
    prompt_template_version: NonEmptyStr
    original_question: NonEmptyStr
    explicit_constraints: tuple[ConfirmedConstraint, ...]
    memory_constraints: tuple[ConfirmedConstraint, ...]
    requested_facets: tuple[RequestedFacet, ...] = Field(min_length=1)
    budget: ModelBudget


class ScopeDriftError(RuntimeError):
    safe_error_code = "QUESTION_SCOPE_DRIFT"

    def __init__(self) -> None:
        super().__init__(self.safe_error_code)


def _merge_constraints(
    memory: tuple[ConfirmedConstraint, ...],
    explicit: tuple[ConfirmedConstraint, ...],
) -> tuple[ConfirmedConstraint, ...]:
    result: list[ConfirmedConstraint] = []
    seen: set[tuple[object, str]] = set()
    for constraint in (*memory, *explicit):
        identity = (constraint.kind, constraint.value)
        if identity not in seen:
            seen.add(identity)
            result.append(constraint)
    return tuple(result)


def _same_constraints(
    candidate: tuple[ConfirmedConstraint, ...],
    expected: tuple[ConfirmedConstraint, ...],
) -> bool:
    candidate_keys = [(item.kind, item.value) for item in candidate]
    expected_keys = [(item.kind, item.value) for item in expected]
    return (
        len(candidate_keys) == len(set(candidate_keys))
        and set(candidate_keys) == set(expected_keys)
    )


class QuestionRewriter:
    def __init__(self, gateway: ModelGateway) -> None:
        self._gateway = gateway

    async def resolve(self, request: QuestionRewriteRequest) -> ResolvedQuestion:
        constraints = _merge_constraints(
            request.memory_constraints,
            request.explicit_constraints,
        )
        prompt_payload = {
            "instruction": (
                "Normalize wording only. Echo every supplied confirmed constraint and "
                "every supplied facet ID exactly. Do not add, remove, or reinterpret scope."
            ),
            "original_question": request.original_question,
            "confirmed_constraints": [
                constraint.model_dump(mode="json") for constraint in constraints
            ],
            "requested_facets": [
                facet.model_dump(mode="json") for facet in request.requested_facets
            ],
        }
        model_request = ModelRequest(
            request_id=request.request_id,
            tenant_key=request.tenant_key,
            task_id=request.task_id,
            model_name=request.model_name,
            prompt_template_version=request.prompt_template_version,
            prompt=SecretStr(
                json.dumps(
                    prompt_payload,
                    ensure_ascii=False,
                    separators=(",", ":"),
                )
            ),
            input_source_ids=(),
            credential_id=request.credential_id,
            budget=request.budget,
        )
        candidate = await self._gateway.generate_structured(
            model_request,
            RewriteCandidate,
        )
        expected_facet_ids = tuple(
            facet.facet_id for facet in request.requested_facets
        )
        if not _same_constraints(candidate.constraint_echoes, constraints):
            raise ScopeDriftError
        if (
            len(candidate.facet_ids) != len(set(candidate.facet_ids))
            or set(candidate.facet_ids) != set(expected_facet_ids)
        ):
            raise ScopeDriftError

        retrieval_parts = [
            request.original_question,
            *(facet.description for facet in request.requested_facets),
            *(constraint.value for constraint in constraints),
        ]
        return ResolvedQuestion(
            original_question=request.original_question,
            normalized_question=candidate.normalized_question,
            constraints=constraints,
            requested_facets=request.requested_facets,
            retrieval_query=" | ".join(retrieval_parts),
        )
