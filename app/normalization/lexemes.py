from __future__ import annotations

import re
import unicodedata

_CJK = r"\u3400-\u4DBF\u4E00-\u9FFF\uF900-\uFAFF"
_TOKEN = re.compile(
    rf"(?P<cjk>[{_CJK}]+)"
    r"|(?P<date>\d{4}-\d{1,2}-\d{1,2})"
    r"|(?P<number>\d{1,3}(?:,\d{3})+(?:\.\d+)?%?|\d+(?:\.\d+)?%?)"
    r"|(?P<identifier>[A-Za-z][A-Za-z0-9_-]*)"
)


def tokenize_lexemes(text: str) -> tuple[str, ...]:
    normalized = unicodedata.normalize("NFC", text)
    tokens: list[str] = []
    seen: set[str] = set()

    def append(token: str) -> None:
        folded = token.casefold()
        if folded and folded not in seen:
            seen.add(folded)
            tokens.append(folded)

    for match in _TOKEN.finditer(normalized):
        cjk = match.group("cjk")
        if cjk is None:
            append(match.group(0))
            continue
        for character in cjk:
            append(character)
        for index in range(len(cjk) - 1):
            append(cjk[index : index + 2])
    return tuple(tokens)
