from __future__ import annotations

import re
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from enum import StrEnum

from pydantic import Field

from app.core.types import ContractModel, NonEmptyStr


class NumericKind(StrEnum):
    NUMBER = "number"
    PERCENT = "percent"
    PERCENTAGE_POINT = "percentage_point"


class NumericGroundingCode(StrEnum):
    NO_NUMERIC_TOKENS = "NO_NUMERIC_TOKENS"
    DIRECTLY_GROUNDED = "DIRECTLY_GROUNDED"
    DIRECT_VALUE_MISSING = "DIRECT_VALUE_MISSING"
    CURRENCY_MISMATCH = "CURRENCY_MISMATCH"
    UNIT_MISMATCH = "UNIT_MISMATCH"
    PERCENT_SEMANTICS_MISMATCH = "PERCENT_SEMANTICS_MISMATCH"


class NumericToken(ContractModel):
    raw: NonEmptyStr
    value: Decimal
    kind: NumericKind
    currency: NonEmptyStr | None
    unit: NonEmptyStr | None
    start: int = Field(ge=0)
    end: int = Field(gt=0)


class NumericGroundingResult(ContractModel):
    grounded: bool
    code: NumericGroundingCode
    unsupported_tokens: tuple[NumericToken, ...]


_CURRENCY_ALIASES = {
    "$": "USD",
    "us$": "USD",
    "usd": "USD",
    "¥": "CNY",
    "￥": "CNY",
    "cny": "CNY",
    "rmb": "CNY",
    "€": "EUR",
    "eur": "EUR",
    "£": "GBP",
    "gbp": "GBP",
}

_UNIT_ALIASES = {
    "follower": "followers",
    "followers": "followers",
    "粉丝": "followers",
    "reach": "reach",
    "触达": "reach",
    "触达人数": "reach",
    "message": "messages",
    "messages": "messages",
    "消息": "messages",
    "day": "days",
    "days": "days",
    "天": "days",
    "year": "years",
    "years": "years",
    "年": "years",
    "view": "views",
    "views": "views",
    "播放": "views",
    "impression": "impressions",
    "impressions": "impressions",
    "曝光": "impressions",
}

_METRIC_ALIASES = {
    "revenue": "revenue",
    "收入": "revenue",
    "营收": "revenue",
    "budget": "budget",
    "预算": "budget",
    "conversion": "conversion",
    "转化": "conversion",
    "转化率": "conversion",
    "follower": "followers",
    "followers": "followers",
    "粉丝": "followers",
    "reach": "reach",
    "触达": "reach",
    "message": "messages",
    "messages": "messages",
    "消息": "messages",
    "view": "views",
    "views": "views",
    "播放": "views",
    "impression": "impressions",
    "impressions": "impressions",
    "曝光": "impressions",
}

_PERCENT_SUFFIXES = {"%", "percent", "percentage", "百分比"}
_PERCENTAGE_POINT_SUFFIXES = {
    "pp",
    "p.p.",
    "percentage point",
    "percentage points",
    "百分点",
    "个百分点",
}

_CURRENCY_PATTERN = r"(?:US\$|USD|CNY|RMB|EUR|GBP|[$€£¥￥])"
_SEMANTIC_SUFFIX_PATTERN = "|".join(
    sorted(
        (
            *(re.escape(value) for value in _PERCENTAGE_POINT_SUFFIXES),
            *(re.escape(value) for value in _PERCENT_SUFFIXES),
            *(re.escape(value) for value in _UNIT_ALIASES),
            _CURRENCY_PATTERN,
        ),
        key=len,
        reverse=True,
    )
)
_TOKEN_RE = re.compile(
    rf"(?<![\w.,])"
    rf"(?P<prefix>{_CURRENCY_PATTERN})?\s*"
    r"(?P<number>[+-]?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?)"
    rf"(?:\s*(?P<suffix>{_SEMANTIC_SUFFIX_PATTERN}))?"
    r"(?![\w])",
    re.IGNORECASE,
)
_CLAUSE_SPLIT_RE = re.compile(r"[;\uFF1B\u3002\uFF01\uFF1F!?\n]+|\.(?=\s|$)")
_NUMBER_FORM = r"[+-]?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?"
_RATIO_RE = re.compile(
    rf"(?P<numerator>{_NUMBER_FORM})\s*(?:/|of|out\s+of)\s*"
    rf"(?P<denominator>{_NUMBER_FORM})\s*"
    r"(?P<unit>messages?|消息)?",
    re.IGNORECASE,
)
_WINDOW_RE = re.compile(
    rf"(?P<value>{_NUMBER_FORM})\s*[-\u2013\u2014]?\s*"
    r"(?P<unit>days?|天|years?|年)",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class _NumericClause:
    tokens: tuple[NumericToken, ...]
    metrics: frozenset[str]
    ratios: frozenset[tuple[Decimal, Decimal, str | None]]
    windows: frozenset[tuple[Decimal, str]]


def _normalized(value: str | None) -> str | None:
    return value.strip().casefold() if value is not None and value.strip() else None


def _semantics(
    prefix: str | None, suffix: str | None
) -> tuple[NumericKind, str | None, str | None]:
    normalized_prefix = _normalized(prefix)
    normalized_suffix = _normalized(suffix)
    currency = _CURRENCY_ALIASES.get(normalized_prefix or "")
    if normalized_suffix in _CURRENCY_ALIASES:
        currency = _CURRENCY_ALIASES[normalized_suffix]
        normalized_suffix = None
    if normalized_suffix in _PERCENTAGE_POINT_SUFFIXES:
        return NumericKind.PERCENTAGE_POINT, currency, None
    if normalized_suffix in _PERCENT_SUFFIXES:
        return NumericKind.PERCENT, currency, None
    return NumericKind.NUMBER, currency, _UNIT_ALIASES.get(normalized_suffix or "")


def extract_numeric_tokens(text: str) -> tuple[NumericToken, ...]:
    tokens: list[NumericToken] = []
    for match in _TOKEN_RE.finditer(text):
        try:
            value = Decimal(match.group("number").replace(",", ""))
        except InvalidOperation as exc:  # pragma: no cover - regex only admits Decimal forms
            raise ValueError("numeric token could not be parsed as Decimal") from exc
        kind, currency, unit = _semantics(match.group("prefix"), match.group("suffix"))
        tokens.append(
            NumericToken(
                raw=match.group(0).strip(),
                value=value,
                kind=kind,
                currency=currency,
                unit=unit,
                start=match.start(),
                end=match.end(),
            )
        )
    return tuple(tokens)


def _matches(answer: NumericToken, evidence: NumericToken) -> bool:
    return (
        answer.value == evidence.value
        and answer.kind is evidence.kind
        and answer.currency == evidence.currency
        and answer.unit == evidence.unit
    )


def _decimal(value: str) -> Decimal:
    return Decimal(value.replace(",", ""))


def _metrics(text: str) -> frozenset[str]:
    folded = text.casefold()
    found: set[str] = set()
    for raw, canonical in _METRIC_ALIASES.items():
        folded_raw = raw.casefold()
        if folded_raw.isascii():
            if re.search(rf"(?<!\w){re.escape(folded_raw)}(?!\w)", folded):
                found.add(canonical)
        elif folded_raw in folded:
            found.add(canonical)
    return frozenset(found)


def _ratio_unit(value: str | None) -> str | None:
    normalized = _normalized(value)
    return _UNIT_ALIASES.get(normalized or "")


def _window_unit(value: str) -> str:
    normalized = _normalized(value)
    unit = _UNIT_ALIASES.get(normalized or "")
    if unit not in {"days", "years"}:
        raise ValueError("unsupported numeric window unit")
    return unit


def _clauses(text: str) -> tuple[_NumericClause, ...]:
    clauses: list[_NumericClause] = []
    for raw_clause in _CLAUSE_SPLIT_RE.split(text):
        clause = raw_clause.strip()
        if not clause:
            continue
        tokens = extract_numeric_tokens(clause)
        if not tokens:
            continue
        ratios = frozenset(
            (
                _decimal(match.group("numerator")),
                _decimal(match.group("denominator")),
                _ratio_unit(match.group("unit")),
            )
            for match in _RATIO_RE.finditer(clause)
        )
        windows = frozenset(
            (
                _decimal(match.group("value")),
                _window_unit(match.group("unit")),
            )
            for match in _WINDOW_RE.finditer(clause)
        )
        clauses.append(
            _NumericClause(
                tokens=tokens,
                metrics=_metrics(clause),
                ratios=ratios,
                windows=windows,
            )
        )
    return tuple(clauses)


def _unsupported_for_clause(
    answer: _NumericClause,
    evidence_clauses: tuple[_NumericClause, ...],
) -> tuple[NumericToken, ...]:
    best = answer.tokens
    for evidence in evidence_clauses:
        if (
            answer.metrics != evidence.metrics
            or not answer.ratios.issubset(evidence.ratios)
            or not answer.windows.issubset(evidence.windows)
        ):
            continue
        unsupported = tuple(
            token
            for token in answer.tokens
            if not any(_matches(token, candidate) for candidate in evidence.tokens)
        )
        if len(unsupported) < len(best):
            best = unsupported
    return best


def _mismatch_code(
    unsupported: tuple[NumericToken, ...],
    evidence: tuple[NumericToken, ...],
) -> NumericGroundingCode:
    for token in unsupported:
        same_value = tuple(item for item in evidence if item.value == token.value)
        if any(item.kind is not token.kind for item in same_value):
            return NumericGroundingCode.PERCENT_SEMANTICS_MISMATCH
        if any(item.currency != token.currency for item in same_value):
            return NumericGroundingCode.CURRENCY_MISMATCH
        if any(item.unit != token.unit for item in same_value):
            return NumericGroundingCode.UNIT_MISMATCH
    return NumericGroundingCode.DIRECT_VALUE_MISSING


def verify_numeric_grounding(
    sentence: str,
    evidence_quotes: tuple[str, ...],
) -> NumericGroundingResult:
    """Require every displayed value to occur directly in one exact citation quote."""

    answer_tokens = extract_numeric_tokens(sentence)
    if not answer_tokens:
        return NumericGroundingResult(
            grounded=True,
            code=NumericGroundingCode.NO_NUMERIC_TOKENS,
            unsupported_tokens=(),
        )

    answer_clauses = _clauses(sentence)
    best_unsupported = answer_tokens
    best_evidence: tuple[NumericToken, ...] = ()
    for quote in evidence_quotes:
        evidence_clauses = _clauses(quote)
        unsupported = tuple(
            token
            for answer_clause in answer_clauses
            for token in _unsupported_for_clause(answer_clause, evidence_clauses)
        )
        if not unsupported:
            return NumericGroundingResult(
                grounded=True,
                code=NumericGroundingCode.DIRECTLY_GROUNDED,
                unsupported_tokens=(),
            )
        if len(unsupported) < len(best_unsupported):
            best_unsupported = unsupported
            best_evidence = tuple(
                token for evidence_clause in evidence_clauses for token in evidence_clause.tokens
            )

    return NumericGroundingResult(
        grounded=False,
        code=_mismatch_code(best_unsupported, best_evidence),
        unsupported_tokens=best_unsupported,
    )
