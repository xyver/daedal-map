"""Use the dataset-query runtime for Explore display row collection."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from mapmover.api_query_runtime import execute_dataset_query, get_api_source_columns, get_source_parquet_path
from mapmover.data_loading import load_source_metadata
from mapmover.runtime.execution_normalization import normalize_geo_level


def query_display_rows(
    spec,
    parquet_path,
    *,
    columns=None,
    exact_filters=None,
    in_filters=None,
    compare_filters=None,
    starts_with_filters=None,
    limit=None,
    count_only=False,
) -> pd.DataFrame:
    """Read display rows through the same validated query engine as the MCP API."""
    if Path(parquet_path).resolve() != get_source_parquet_path(spec).resolve():
        raise ValueError(f"Display file differs from dataset-query source for {spec.source_id}")
    available = get_api_source_columns(spec)
    if "event_count" in spec.metrics and "event_count" not in available:
        available = available | {"event_count"}
    selected = [column for column in dict.fromkeys(columns or []) if column in available]
    if not selected and not count_only:
        raise ValueError(f"No requested display columns exist for {spec.source_id}")
    exact = dict(exact_filters or {})
    # A source fixed at one declared geography need not repeat that value in
    # every row. Keep the filter only when the physical column exists.
    if "geo_level" in exact and "geo_level" not in available:
        metadata = load_source_metadata(spec.source_id) or {}
        requested = str(exact.pop("geo_level")).strip()
        level = normalize_geo_level(requested)
        declared = str(metadata.get("geographic_level") or "").strip()
        if level and "admin_level" in available:
            number = int(level[6:])
            if "admin_level" in exact and str(exact["admin_level"]) != str(number):
                raise ValueError("Conflicting geography and admin level filters")
            exact["admin_level"] = number
        elif requested != declared and (not level or level != normalize_geo_level(declared)):
            raise ValueError(f"Requested geography is unavailable for {spec.source_id}: {requested}")
    filter_columns = set(exact) | set(in_filters or {}) | set(starts_with_filters or {})
    filter_columns.update(column for column, _op, _value in (compare_filters or []))
    missing = filter_columns - set(available)
    if missing:
        raise ValueError(f"Display filter columns are absent from {spec.source_id}: {sorted(missing)}")
    prefixes = {
        field: [prefix]
        for field, prefix in (starts_with_filters or {}).items()
        if prefix
    }
    rows = execute_dataset_query(
        spec,
        select_columns=selected,
        exact_filters=exact or None,
        in_filters=in_filters,
        compare_filters=compare_filters,
        hierarchical_prefix_filters=prefixes or None,
        limit=limit,
        count_only=count_only,
    )
    return pd.DataFrame.from_records(rows, columns=["row_count"] if count_only else selected)


def count_display_rows(spec, parquet_path, **filters) -> int:
    """Count the same filtered rows without a separate Explore SQL path."""
    result = query_display_rows(
        spec,
        parquet_path,
        columns=[spec.location_field],
        count_only=True,
        **filters,
    )
    return int(result.iloc[0]["row_count"])
