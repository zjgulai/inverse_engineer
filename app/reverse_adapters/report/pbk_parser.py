"""Deterministic PBK report HTML parser (no model calls; plan B-D4 boundary).

Parses heading/paragraph/list/table/tile/stat elements into AST nodes that keep
the raw source segment (for exact golden-span sha256 binding) plus a
tag-stripped text copy. Non-content regions (script/style/title) stay visible
as unparsed regions for RG2 completeness.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from html.parser import HTMLParser

from app.reverse_adapters.report.report_ast import (
    ParsedReport,
    ReportNode,
    ReportNodeKind,
    UnparsedRegion,
)
from app.reverse_core.base import ParserIdentity

PARSER_NAME = "pbk_html_parser"
PARSER_VERSION = "1.0.0"
PARSER_SCHEMA_VERSION = "1"

_ELEMENT_KINDS: dict[str, ReportNodeKind] = {
    "h1": ReportNodeKind.HEADING,
    "h2": ReportNodeKind.HEADING,
    "h3": ReportNodeKind.HEADING,
    "h4": ReportNodeKind.HEADING,
    "h5": ReportNodeKind.HEADING,
    "h6": ReportNodeKind.HEADING,
    "p": ReportNodeKind.PARAGRAPH,
    "li": ReportNodeKind.LIST_ITEM,
    "tr": ReportNodeKind.TABLE_ROW,
    "td": ReportNodeKind.TABLE_CELL,
    "th": ReportNodeKind.TABLE_CELL,
}

_CLASS_KINDS: dict[str, ReportNodeKind] = {
    "tile": ReportNodeKind.METRIC_TILE,
    "pv": ReportNodeKind.STAT,
    "num": ReportNodeKind.STAT,
    "k": ReportNodeKind.STAT_LABEL,
    "v": ReportNodeKind.STAT_VALUE,
    "s": ReportNodeKind.STAT_SUB,
}

_NONCONTENT_TAGS = ("script", "style", "title")


@dataclass
class _Capture:
    tag: str
    kind: ReportNodeKind
    start_char: int
    start_line: int
    depth: int = 1
    text_parts: list[str] = field(default_factory=list)


@dataclass
class _SkipRegion:
    tag: str
    start_char: int
    start_line: int


class _PBKReportHTMLParser(HTMLParser):
    def __init__(self, source: str, path: str) -> None:
        super().__init__(convert_charrefs=False)
        self._source = source
        self._path = path
        self._line_offsets: list[int] = [0]
        for index, char in enumerate(source):
            if char == "\n":
                self._line_offsets.append(index + 1)
        self.nodes: list[ReportNode] = []
        self.regions: list[UnparsedRegion] = []
        self._captures: list[_Capture] = []
        self._skip: _SkipRegion | None = None
        self._ordinal = 0

    def _char_offset(self, line: int, col: int) -> int:
        base = self._line_offsets[min(line, len(self._line_offsets)) - 1]
        return min(base + col, len(self._source))

    def _end_of_tag(self, offset: int) -> int:
        close = self._source.find(">", offset)
        return close + 1 if close >= 0 else len(self._source)

    def _classify(self, tag: str, attrs: list[tuple[str, str | None]]) -> ReportNodeKind | None:
        kind = _ELEMENT_KINDS.get(tag)
        if kind is not None:
            return kind
        if tag == "div":
            class_value = dict(attrs).get("class") or ""
            for class_token in class_value.split():
                matched = _CLASS_KINDS.get(class_token)
                if matched is not None:
                    return matched
        return None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        line, col = self.getpos()
        offset = self._char_offset(line, col)
        if self._skip is not None:
            return
        if tag in _NONCONTENT_TAGS:
            self._skip = _SkipRegion(tag, offset, line)
            return
        kind = self._classify(tag, attrs)
        if kind is not None:
            self._captures.append(_Capture(tag, kind, offset, line))

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        return

    def handle_endtag(self, tag: str) -> None:
        line, col = self.getpos()
        offset = self._char_offset(line, col)
        if self._skip is not None:
            if tag == self._skip.tag:
                self.regions.append(
                    UnparsedRegion(
                        region_kind=self._skip.tag,
                        path=self._path,
                        line_start=self._skip.start_line,
                        line_end=max(self._skip.start_line, line),
                    )
                )
                self._skip = None
            return
        for index in range(len(self._captures) - 1, -1, -1):
            capture = self._captures[index]
            if capture.tag == tag:
                end = self._end_of_tag(offset)
                raw_html = self._source[capture.start_char:end]
                text = "".join(capture.text_parts)
                self.nodes.append(
                    ReportNode(
                        node_ordinal=self._ordinal,
                        node_kind=capture.kind,
                        tag=capture.tag,
                        raw_html=raw_html,
                        text=text,
                        path=self._path,
                        line_start=capture.start_line,
                        line_end=max(capture.start_line, line),
                    )
                )
                self._ordinal += 1
                del self._captures[index]
                return

    def handle_data(self, data: str) -> None:
        for capture in self._captures:
            capture.text_parts.append(data)


class PBKReportParser:
    """Deterministic parser identity is part of every produced snapshot."""

    parser = ParserIdentity(
        parser_name=PARSER_NAME,
        parser_version=PARSER_VERSION,
        parser_schema_version=PARSER_SCHEMA_VERSION,
    )

    def parse(self, html: str, *, path: str) -> ParsedReport:
        walker = _PBKReportHTMLParser(html, path)
        walker.feed(html)
        walker.close()
        return ParsedReport(
            path=path,
            parser=ParserIdentity(
                parser_name=PARSER_NAME,
                parser_version=PARSER_VERSION,
                parser_schema_version=PARSER_SCHEMA_VERSION,
            ),
            nodes=tuple(walker.nodes),
            unparsed_regions=tuple(walker.regions),
        )