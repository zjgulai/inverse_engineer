"""Shared card copy formatting helpers."""

from datetime import timedelta


def format_duration(seconds: int) -> str:
    if seconds < 0:
        raise ValueError("duration_seconds must be non-negative")
    whole = int(timedelta(seconds=seconds).total_seconds())
    hours, remainder = divmod(whole, 3600)
    minutes, secs = divmod(remainder, 60)
    return f"{hours:02d}:{minutes:02d}:{secs:02d}"
