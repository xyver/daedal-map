"""Shared source and metric time-range helpers.

Explore and Research discover sources differently, but once a specific source
and metric are chosen they should use the same metadata contract to derive
effective year bounds.
"""

from __future__ import annotations

from numbers import Integral, Real
from typing import Any
from import_kit.time import epoch_ms_of, year_of


def metadata_metric_year_range(metadata: dict | None, metric_id: str | None) -> tuple[int | None, int | None]:
    if not isinstance(metadata, dict) or not metric_id:
        return None, None
    metrics = metadata.get("metrics")
    if not isinstance(metrics, dict):
        return None, None
    metric_info = metrics.get(str(metric_id))
    if not isinstance(metric_info, dict):
        return None, None
    years = metric_info.get("years")
    if not isinstance(years, list) or len(years) != 2:
        return None, None
    return year_of(years[0]), year_of(years[1])


def available_years_for_range(min_year: int | None, max_year: int | None, *, max_span: int = 200) -> list[int]:
    if min_year is None or max_year is None or max_year < min_year:
        return []
    if (max_year - min_year) > max_span:
        return []
    return list(range(min_year, max_year + 1))


GRANULARITY_ALIASES = {
    "annual": "yearly", "year": "yearly", "yearly": "yearly",
    "quarter": "quarterly", "quarterly": "quarterly",
    "month": "monthly", "monthly": "monthly",
    "week": "weekly", "weekly": "weekly",
    "day": "daily", "daily": "daily", "date": "daily",
    "hour": "timestamp", "hourly": "timestamp", "minute": "timestamp", "minutely": "timestamp",
    "second": "timestamp", "instant": "timestamp",
    "timestamp": "timestamp", "datetime": "timestamp", "event": "timestamp", "events": "timestamp",
}


def normalize_time_granularity(value: str | None) -> str | None:
    """The runtime granularity name for a source's declared time granularity."""
    text = str(value or "").strip().lower()
    if not text:
        return None
    return GRANULARITY_ALIASES.get(text, text)


def metadata_time_field(metadata: dict | None) -> str | None:
    if not isinstance(metadata, dict):
        return None
    temporal = metadata.get("temporal_coverage")
    if isinstance(temporal, dict):
        field = str(temporal.get("field") or "").strip()
        if field:
            return field
    field = str(metadata.get("time_field") or "").strip()
    return field or None


def resolve_temporal_axis(metadata: dict | None, available_columns: list[str] | set[str] | tuple[str, ...]) -> tuple[str | None, str | None, bool]:
    cols = {str(col).strip() for col in (available_columns or []) if str(col).strip()}
    field = metadata_time_field(metadata)
    if field and field not in cols:
        field = None
    if not field:
        for candidate in ("timestamp", "date", "time", "month", "week", "year"):
            if candidate in cols:
                field = candidate
                break
    if not field:
        return None, None, False

    temporal = metadata.get("temporal_coverage") if isinstance(metadata, dict) else {}
    granularity = normalize_time_granularity((temporal or {}).get("granularity") if isinstance(temporal, dict) else None)
    if not granularity:
        granularity = "yearly" if field == "year" else ("timestamp" if field in {"timestamp", "date", "time"} else None)

    # Annual sources commonly retain a UTC timestamp for provenance while the
    # integer ``year`` column is their authoritative display bucket.  Prefer
    # it when available: converting ``YYYY-01-01T00:00Z`` to a local timezone
    # otherwise labels the record as the preceding calendar year.
    if granularity == "yearly" and "year" in cols:
        return "year", "yearly", False

    use_timestamps = granularity in {"timestamp", "daily", "weekly", "monthly", "quarterly", "seconds",
                                     "12m", "1h", "2h", "6h", "12h", "2d"}
    return field, granularity, use_timestamps


def coerce_temporal_key(value: Any, granularity: str | None) -> int | None:
    """Time key for a row value: the year for yearly sources, else epoch ms."""
    if (normalize_time_granularity(granularity) or "yearly") == "yearly":
        return year_of(value)
    # pandas.unique can yield NumPy scalars rather than Python numbers.
    if isinstance(value, Real) and not isinstance(value, bool):
        value = int(value) if isinstance(value, Integral) else float(value)
    return epoch_ms_of(value)
