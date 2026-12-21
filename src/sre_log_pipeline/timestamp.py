from datetime import datetime, timezone
from typing import Literal


def format_utc_datetime(dt: datetime) -> str:
    """Format a timezone-aware datetime as ISO-8601 UTC with a Z suffix.

    Fractional seconds are preserved when microseconds are non-zero; trailing
    zeros within the fractional part are stripped.  Whole-second values emit
    no fractional component.  Naive datetimes are rejected with ValueError.
    """
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"Naive datetime cannot be formatted as UTC: {dt!r}")
    utc = dt.astimezone(timezone.utc)
    if utc.microsecond:
        frac = f"{utc.microsecond:06d}".rstrip("0")
        return utc.strftime(f"%Y-%m-%dT%H:%M:%S.{frac}Z")
    return utc.strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_aware_datetime(value: str) -> datetime:
    """Parse an ISO-8601 timezone-aware datetime string and return it in UTC.

    Raises ValueError for empty input, malformed strings, or naive timestamps
    (those without timezone information). Does not assume the machine's local timezone.
    """
    stripped = value.strip() if value else ""
    if not stripped:
        raise ValueError("Empty timestamp string")

    try:
        dt = datetime.fromisoformat(stripped)
    except ValueError:
        raise ValueError(f"Cannot parse timestamp: {value!r}")

    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"Naive timestamp (no timezone info): {value!r}")

    return dt.astimezone(timezone.utc)


BenchmarkClass = Literal["included", "excluded", "missing", "invalid"]


def classify_timestamp(
    ts_str: str | None,
    start: datetime,
    end: datetime,
) -> BenchmarkClass:
    """Classify a record timestamp string against an inclusive benchmark window.

    start and end must be UTC-aware datetimes.
    Returns "included", "excluded", "missing", or "invalid".
    Missing means ts_str is None. Invalid means present but malformed or naive.
    """
    if ts_str is None:
        return "missing"
    try:
        dt = parse_aware_datetime(ts_str)
    except ValueError:
        return "invalid"
    return "included" if start <= dt <= end else "excluded"
