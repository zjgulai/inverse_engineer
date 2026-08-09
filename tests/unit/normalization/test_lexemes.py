from app.normalization.lexemes import tokenize_lexemes


def test_lexemes_preserve_cjk_ascii_identifiers_numeric_currency_and_dates() -> None:
    text = "母婴 Brand-X SKU_42 12.5% USD 1,200.00 2026-07-30\uff0c增长\uff01母婴"

    tokens = tokenize_lexemes(text)

    assert tokens == tokenize_lexemes(text)
    assert len(tokens) == len(set(tokens))
    assert {"母", "婴", "母婴", "增", "长", "增长"}.issubset(tokens)
    assert {"brand-x", "sku_42", "12.5%", "usd", "1,200.00", "2026-07-30"}.issubset(
        tokens
    )
    assert all("\uff0c" not in token and "\uff01" not in token for token in tokens)


def test_lexemes_do_not_drop_blank_vs_zero_or_repeat_duplicates() -> None:
    tokens = tokenize_lexemes("Amount 0 0 0.00 空值")

    assert tokens.count("0") == 1
    assert "0.00" in tokens
    assert {"空", "值", "空值"}.issubset(tokens)
