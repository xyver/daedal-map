"""Dataset-query readers for data-pack parquet files.

The API layer validates requests and columns; every function here receives
already-validated identifiers and WHERE/ORDER fragments (with their bound
params) and owns the SQL text. Path objects go in, path_to_uri is applied here.
"""

from __future__ import annotations

from pathlib import Path
from dataclasses import dataclass
from typing import Any, Iterable

import pandas as pd

from ..duckdb_helpers import path_to_uri, quote_ident, run_df, run_rows


def time_coverage_by_year(parquet_path: Path) -> pd.DataFrame:
    """Per-year row and non-null timestamp counts (columns: year, row_count, timestamp_count)."""
    return run_df(
        "SELECT year, COUNT(*) AS row_count, COUNT(timestamp) AS timestamp_count "
        "FROM read_parquet(?) GROUP BY year",
        [path_to_uri(parquet_path)],
    )


def usa_admin1_by_iso_3166_2(geometry_path: Path, iso_3166_2: str) -> pd.DataFrame:
    """USA admin-1 rows (loc_id, admin_level, iso_3166_2) for an upper-case ISO 3166-2 code."""
    return run_df(
        "SELECT loc_id, admin_level, iso_3166_2 FROM read_parquet(?) "
        "WHERE admin_level = 1 AND upper(iso_3166_2) = ?",
        [path_to_uri(geometry_path), iso_3166_2],
    )


def usa_admin1_by_loc_id(geometry_path: Path, loc_id: str) -> pd.DataFrame:
    """Rows (loc_id, admin_level, iso_3166_2) whose upper-cased loc_id equals loc_id."""
    return run_df(
        "SELECT loc_id, admin_level, iso_3166_2 FROM read_parquet(?) WHERE upper(loc_id) = ?",
        [path_to_uri(geometry_path), loc_id],
    )


def monthly_timestamp_bounds(parquet_path: Path) -> tuple[Any, Any]:
    """Read exact UTC month stamps from the footer, or scan if any group lacks bounds."""
    # A raw MIN/MAX can require a range request for every group's timestamp
    # column. Only trust fixed-width timestamp statistics, never text bounds.
    low, high, complete = run_rows(
        """
        WITH stamps AS (
            SELECT type, min_is_exact, max_is_exact,
                   try_cast(stats_min_value AS TIMESTAMP) AS lo,
                   try_cast(stats_max_value AS TIMESTAMP) AS hi
            FROM parquet_metadata(?) WHERE path_in_schema = 'timestamp'
        )
        SELECT min(lo), max(hi),
               bool_and(type = 'INT64' AND min_is_exact IS NOT FALSE
                        AND max_is_exact IS NOT FALSE AND lo IS NOT NULL
                        AND hi IS NOT NULL AND lo <= hi)
        FROM stamps
        """,
        [path_to_uri(parquet_path)],
    )[0]
    if complete:
        return low, high
    return source_time_bounds(parquet_path, "timestamp", missing_stats=True)


def source_time_bounds(parquet_path: Path, time_column: str, *, missing_stats: bool = False) -> tuple[Any, Any]:
    """Return native bounds without pandas timestamp coercion."""
    time_col = quote_ident(time_column)
    # Bypass DuckDB's metadata-only MIN/MAX optimization only on known incomplete files.
    guard = f" FILTER (WHERE {time_col} IS NOT NULL)" if missing_stats else ""
    return run_rows(
        f"SELECT MIN({time_col}){guard}, MAX({time_col}){guard} FROM read_parquet(?)",
        [path_to_uri(parquet_path)],
    )[0]


@dataclass(frozen=True)
class RegionalEvents:
    """One row per event across all matching origin and affected regions."""
    path: Path
    predicate: str
    bindings: tuple
    columns: tuple[str, ...]


def _event_source(path: Path | RegionalEvents):
    if isinstance(path, RegionalEvents):
        projection = ", ".join(quote_ident(c) for c in path.columns)
        return (f"(SELECT DISTINCT {projection} FROM read_parquet(?) WHERE {path.predicate})",
                [path_to_uri(path.path), *path.bindings])
    return "read_parquet(?)", [path_to_uri(path)]


def grouped_event_count(
    parquet_path: Path | RegionalEvents,
    *,
    group_columns: Iterable[str],
    prefix_rollup_column: str | None = None,
    prefix_rollup_values: Iterable[str] = (),
    label_columns: Iterable[str] = (),
    match_reason: str | None = None,
    match_params: Iterable[Any] = (),
    matched_regions: str | None = None,
    matched_region_params: Iterable[Any] = (),
    where_parts: Iterable[str] = (),
    where_params: Iterable[Any] = (),
    having_parts: Iterable[str] = (),
    having_params: Iterable[Any] = (),
    order_parts: Iterable[str] = (),
    limit: int | None = None,
    offset: int = 0,
) -> pd.DataFrame:
    """COUNT(*) AS event_count grouped by validated columns.

    prefix_rollup_column (one of group_columns) is rolled up to the matching
    upper-case prefix values when it equals or descends from one of them.
    Labels are MIN()-aggregated, not grouped.
    """
    group_columns = list(group_columns)
    prefixes = [str(value) for value in prefix_rollup_values]
    select_parts: list[str] = []
    case_params: list[Any] = []
    for col in group_columns:
        if col == prefix_rollup_column and prefixes:
            case_parts = ["CASE"]
            for prefix in prefixes:
                case_parts.append(
                    f"WHEN upper({quote_ident(col)}) = ? OR starts_with(upper({quote_ident(col)}), ?) THEN ?"
                )
                case_params.extend([prefix, f"{prefix}-", prefix])
            case_parts.append(f"ELSE upper({quote_ident(col)}) END AS {quote_ident(col)}")
            select_parts.append(" ".join(case_parts))
        else:
            select_parts.append(quote_ident(col))
    for col in label_columns:
        select_parts.append(f"MIN({quote_ident(col)}) AS {quote_ident(col)}")
    select_parts.append("COUNT(*) AS event_count")
    if match_reason:
        select_parts.append(f"MIN({match_reason}) AS matched_via")
    if matched_regions:
        select_parts.append(
            f"list_sort(list_distinct(flatten(list({matched_regions})))) AS matched_region_ids"
        )

    source, source_params = _event_source(parquet_path)
    sql = f"SELECT {', '.join(select_parts)} FROM {source} AS event_rows"
    params: list[Any] = [*case_params, *match_params, *matched_region_params, *source_params, *where_params]
    where_parts = list(where_parts)
    having_parts = list(having_parts)
    order_parts = list(order_parts)
    if where_parts:
        sql += " WHERE " + " AND ".join(where_parts)
    if group_columns:
        sql += " GROUP BY " + ", ".join(str(index) for index in range(1, len(group_columns) + 1))
    if having_parts:
        sql += " HAVING " + " AND ".join(having_parts)
        params.extend(having_params)
    if order_parts:
        sql += " ORDER BY " + ", ".join(order_parts)
    if limit is not None and limit > 0:
        sql += " LIMIT ?"
        params.append(limit)
        if offset:
            sql += " OFFSET ?"
            params.append(offset)
    return run_df(sql, params)


def dataset_time_slice(
    parquet_path: Path | RegionalEvents,
    *,
    columns: Iterable[str],
    match_reason: str | None = None,
    match_params: Iterable[Any] = (),
    matched_regions: str | None = None,
    matched_region_params: Iterable[Any] = (),
    where_parts: Iterable[str] = (),
    where_params: Iterable[Any] = (),
    order_parts: Iterable[str] = (),
    limit: int | None = None,
    offset: int = 0,
    latest_by_place: tuple[str, str] | None = None,
) -> pd.DataFrame:
    """Selected validated columns of a dataset parquet under pre-built filters."""
    select_expr = ", ".join(quote_ident(col) for col in columns)
    if match_reason:
        select_expr += f", {match_reason} AS matched_via"
    if matched_regions:
        select_expr += f", {matched_regions} AS matched_region_ids"
    source, source_params = _event_source(parquet_path)
    sql = f"SELECT {select_expr} FROM {source} AS event_rows"
    params: list[Any] = [*match_params, *matched_region_params, *source_params, *where_params]
    where_parts = list(where_parts)
    order_parts = list(order_parts)
    if where_parts:
        sql += " WHERE " + " AND ".join(where_parts)
    if latest_by_place:
        place, stamp = map(quote_ident, latest_by_place)
        # Apply before pagination, preserving ties and the original observation period.
        sql += f" QUALIFY {stamp} = max({stamp}) OVER (PARTITION BY {place})"
    if order_parts:
        sql += " ORDER BY " + ", ".join(order_parts)
    if limit is not None and limit > 0:
        sql += " LIMIT ?"
        params.append(limit)
        if offset:
            sql += " OFFSET ?"
            params.append(offset)
    return run_df(sql, params)


def filtered_row_count(parquet_path: Path | RegionalEvents, *, where_parts=(), where_params=()) -> int:
    """Count rows using the dataset engine's already validated predicate."""
    source, source_params = _event_source(parquet_path)
    sql = f"SELECT COUNT(*) AS row_count FROM {source} AS event_rows"
    if where_parts:
        sql += " WHERE " + " AND ".join(where_parts)
    return int(run_df(sql, [*source_params, *where_params]).iloc[0]["row_count"])


def annual_region_bounds(parquet_path: Path, ids: list[str]):
    """Bounds for exact regional annual rows. Missing years remain missing."""
    if not ids:
        return []
    return run_rows(
        "SELECT loc_id, min(year), max(year), count(DISTINCT year) FROM read_parquet(?) "
        "WHERE loc_id IN (SELECT unnest(?)) AND year IS NOT NULL GROUP BY loc_id ORDER BY loc_id",
        [path_to_uri(parquet_path), ids],
    )
