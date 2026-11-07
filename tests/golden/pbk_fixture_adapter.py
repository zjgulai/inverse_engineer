"""Test-only adapter from the PBK golden manifest to production validators."""

from __future__ import annotations

import copy
import hashlib
from pathlib import Path
from typing import Any, Literal, Self
from uuid import UUID

from pydantic import Field, model_validator

from app.core.types import ContractModel, NonEmptyStr, SHA256Hex
from app.evidence.contracts import ClaimRecord, CounterevidenceRecord
from app.validation.counterevidence import (
    CounterevidencePayload,
    validate_counterevidence,
)
from app.validation.independence import PostgresIndependenceChecker
from app.validation.metrics import evaluate_metric_request
from app.validation.temporality import TemporalityObservation, validate_temporality
from app.workers.contracts import MetricRequest


class SpanDeclaration(ContractModel):
    span_id: NonEmptyStr
    start_marker: NonEmptyStr
    end_marker: NonEmptyStr
    sha256: SHA256Hex


class ExtractedSpan(ContractModel):
    span_id: NonEmptyStr
    text: NonEmptyStr
    start: int
    end: int
    sha256: SHA256Hex


class FieldMutation(ContractModel):
    path: NonEmptyStr
    replacement: Any


class ValidatorDeclaration(ContractModel):
    kind: Literal["counterevidence", "temporality", "independence", "metric"]
    input: dict[str, Any]
    expected: dict[str, Any]
    mutations: tuple[FieldMutation, ...] = Field(min_length=1)


class PBKCase(ContractModel):
    case_id: NonEmptyStr
    title: NonEmptyStr
    section_ref: NonEmptyStr
    epistemic_limitation: NonEmptyStr
    claim: ClaimRecord
    source_spans: tuple[SpanDeclaration, ...] = Field(min_length=1)
    validators: tuple[ValidatorDeclaration, ...] = Field(min_length=1)


class PBKManifest(ContractModel):
    provenance: Literal["synthetic_contract_fixture"]
    dataset_version: NonEmptyStr
    description: NonEmptyStr
    cases: tuple[PBKCase, ...]

    @model_validator(mode="after")
    def _require_eight_unique_cases(self) -> Self:
        case_ids = tuple(case.case_id for case in self.cases)
        if len(case_ids) != 8 or len(set(case_ids)) != 8:
            raise ValueError("PBK golden manifest requires eight unique case_id values")
        return self


class IndependenceInput(ContractModel):
    claim_id: UUID
    root_source_ids: frozenset[UUID]
    total_evidence_count: int


def load_manifest(path: Path) -> PBKManifest:
    return PBKManifest.model_validate_json(path.read_text(encoding="utf-8"))


def extract_case_spans(case: PBKCase, html: str) -> tuple[ExtractedSpan, ...]:
    extracted: list[ExtractedSpan] = []
    for declaration in case.source_spans:
        if html.count(declaration.start_marker) != 1:
            raise ValueError(f"span {declaration.span_id} start marker is not unique")
        start = html.index(declaration.start_marker)
        end_marker_start = html.find(declaration.end_marker, start)
        if end_marker_start < 0:
            raise ValueError(f"span {declaration.span_id} end marker was not found")
        if html.find(declaration.end_marker, end_marker_start + 1) >= 0:
            raise ValueError(f"span {declaration.span_id} end marker is not unique")
        end = end_marker_start + len(declaration.end_marker)
        text = html[start:end]
        digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
        if digest != declaration.sha256:
            raise ValueError(f"span {declaration.span_id} sha256 mismatch")
        extracted.append(
            ExtractedSpan(
                span_id=declaration.span_id,
                text=text,
                start=start,
                end=end,
                sha256=digest,
            )
        )
    return tuple(extracted)


def run_validator(case: PBKCase, declaration: ValidatorDeclaration) -> Any:
    if declaration.kind == "counterevidence":
        payload = CounterevidencePayload.model_validate(declaration.input["payload"])
        record_input = dict(declaration.input["record"])
        record_input["evidence_reference"] = payload.model_dump_json()
        observation = CounterevidenceRecord.model_validate(record_input)
        return validate_counterevidence(
            target_claim=case.claim,
            observations=(observation,),
        )
    if declaration.kind == "temporality":
        observation = TemporalityObservation.model_validate(declaration.input)
        return validate_temporality(target_claim=case.claim, observation=observation)
    if declaration.kind == "independence":
        validator_input = IndependenceInput.model_validate(declaration.input)
        return PostgresIndependenceChecker._result(
            validator_input.claim_id,
            validator_input.root_source_ids,
            validator_input.total_evidence_count,
        )
    request = MetricRequest.model_validate(declaration.input)
    return evaluate_metric_request(request)


def result_as_json(value: Any) -> Any:
    if isinstance(value, tuple):
        return [item.model_dump(mode="json") for item in value]
    return value.model_dump(mode="json")


def with_mutation(
    declaration: ValidatorDeclaration, mutation: FieldMutation
) -> ValidatorDeclaration:
    raw = declaration.model_dump(mode="python")
    target: Any = raw["input"]
    parts = mutation.path.split(".")
    for part in parts[:-1]:
        target = target[int(part)] if isinstance(target, list) else target[part]
    final = parts[-1]
    if isinstance(target, list):
        target[int(final)] = copy.deepcopy(mutation.replacement)
    else:
        target[final] = copy.deepcopy(mutation.replacement)
    return ValidatorDeclaration.model_validate(raw)


__all__ = [
    "PBKCase",
    "PBKManifest",
    "ValidatorDeclaration",
    "extract_case_spans",
    "load_manifest",
    "result_as_json",
    "run_validator",
    "with_mutation",
]
