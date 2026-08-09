"""Immutable report artifact boundaries."""

from app.reports.contracts import (
    RenderedReport,
    ReportBundle,
    ReportClaim,
    ReportClaimType,
    ReportEvidence,
    ReportRecommendation,
    ReportSection,
    SourceFailure,
    SourceFailureCode,
    UnpublishableReportError,
    ValidationSummary,
)
from app.reports.renderer import ReportRenderer

__all__ = [
    "RenderedReport",
    "ReportBundle",
    "ReportClaim",
    "ReportClaimType",
    "ReportEvidence",
    "ReportRecommendation",
    "ReportRenderer",
    "ReportSection",
    "SourceFailure",
    "SourceFailureCode",
    "UnpublishableReportError",
    "ValidationSummary",
]
