"""Report AST value objects shared by deterministic report parsers.

Nodes keep the raw HTML segment so golden spans (exact source substrings) can
be bound to evidence with sha256 equality; ``text`` carries the tag-stripped
copy for downstream claim mapping.
"""

from __future__ import annotations

from enum import StrEnum

from pydantic import Field

from app.core.types import ContractModel, NonEmptyStr
from app.reverse_core.base import ParserIdentity


class ReportNodeKind(StrEnum):
    HEADING = "heading"
    PARAGRAPH = "paragraph"
    LIST_ITEM = "list_item"
    METRIC_TILE = "metric_tile"
    STAT = "stat"
    STAT_LABEL = "stat_label"
    STAT_VALUE = "stat_value"
    STAT_SUB = "stat_sub"
    TABLE_ROW = "table_row"
    TABLE_CELL = "table_cell"


class ReportNode(ContractModel):
    node_ordinal: int = Field(ge=0)
    node_kind: ReportNodeKind
    tag: NonEmptyStr
    raw_html: NonEmptyStr
    text: str
    path: NonEmptyStr
    line_start: int = Field(ge=1)
    line_end: int = Field(ge=1)


class UnparsedRegion(ContractModel):
    """Non-content source region kept visible for RG2 parser completeness."""

    region_kind: NonEmptyStr
    path: NonEmptyStr
    line_start: int = Field(ge=1)
    line_end: int = Field(ge=1)


class ParsedReport(ContractModel):
    path: NonEmptyStr
    parser: ParserIdentity
    nodes: tuple[ReportNode, ...] = ()
    unparsed_regions: tuple[UnparsedRegion, ...] = ()

    def find_containing(self, span_text: str) -> ReportNode | None:
        """First node whose raw HTML contains the exact span text (document order)."""
        for node in self.nodes:
            if span_text in node.raw_html:
                return node
        return None
