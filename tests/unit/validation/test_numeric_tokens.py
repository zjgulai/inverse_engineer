from decimal import Decimal

import pytest

from app.validation.numeric_tokens import (
    NumericGroundingCode,
    extract_numeric_tokens,
    verify_numeric_grounding,
)


@pytest.mark.parametrize(
    ("sentence", "quote"),
    [
        ("Approved budget is USD 1,200.", "Approved budget: $1200.00."),
        ("收入为 CNY 12,000。", "收入: ￥12000.0。"),
        ("Follower count is 1,200 followers.", "Followers: 1200.00 followers."),
        ("Conversion was 12.50% in 2025.", "2025 conversion: 12.5%."),
    ],
)
def test_display_equivalent_direct_values_require_same_semantics(
    sentence: str,
    quote: str,
) -> None:
    result = verify_numeric_grounding(sentence, (quote,))

    assert result.grounded is True
    assert result.code is NumericGroundingCode.DIRECTLY_GROUNDED
    assert result.unsupported_tokens == ()


def test_numeric_token_parser_uses_decimal_without_float_rounding() -> None:
    tokens = extract_numeric_tokens("USD 1,200.00 and 12.50%")

    assert [token.value for token in tokens] == [Decimal("1200.00"), Decimal("12.50")]
    assert tokens[0].currency == "USD"
    assert tokens[1].kind.value == "percent"


@pytest.mark.parametrize(
    ("sentence", "quotes"),
    [
        ("The improvement was 2 percentage points.", ("Improvement: 2%.",)),
        ("Reach was 79 reach.", ("Audience: 79 followers.",)),
        ("Revenue was CNY 1,200.", ("Revenue: USD 1,200.",)),
        ("30-day reach was 1,200 reach.", ("7-day reach was 1,200 reach.",)),
        ("193 of 245 messages were classified.", ("193 of 364 messages were classified.",)),
        ("Combined reach was 158 reach.", ("US: 79 followers.", "UK: 79 followers.")),
        ("Revenue grew 20%.", ("2024 revenue: USD 100. 2025 revenue: USD 120.",)),
    ],
)
def test_semantic_or_derived_numeric_changes_are_rejected(
    sentence: str,
    quotes: tuple[str, ...],
) -> None:
    result = verify_numeric_grounding(sentence, quotes)

    assert result.grounded is False
    assert result.code is not NumericGroundingCode.DIRECTLY_GROUNDED
    assert result.unsupported_tokens


def test_each_number_must_be_directly_supported_by_one_exact_quote() -> None:
    result = verify_numeric_grounding(
        "Revenue was USD 1,200 in 2025.",
        ("Revenue was USD 1,200.",),
    )

    assert result.grounded is False
    assert [token.value for token in result.unsupported_tokens] == [Decimal("2025")]


@pytest.mark.parametrize(
    ("sentence", "quote"),
    [
        (
            "30-day reach was 1,200 reach.",
            "7-day reach was 1,200 reach; 30-day audience was 1,200 followers.",
        ),
        (
            "193 of 245 messages were classified.",
            "193 of 364 messages were classified; 100 of 245 messages were reviewed.",
        ),
        (
            "Budget was USD 1,200.",
            "Revenue was USD 1,200; budget was CNY 1,200.",
        ),
    ],
)
def test_values_cannot_be_recombined_across_metric_window_or_denominator_context(
    sentence: str,
    quote: str,
) -> None:
    result = verify_numeric_grounding(sentence, (quote,))

    assert result.grounded is False
