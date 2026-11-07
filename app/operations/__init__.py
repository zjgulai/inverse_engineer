"""Read-only operational diagnostics."""

from app.operations.preflight import (
    PreflightCheck,
    PreflightReport,
    PreflightStatus,
    collect_preflight,
)

__all__ = [
    "PreflightCheck",
    "PreflightReport",
    "PreflightStatus",
    "collect_preflight",
]
