"""Event-table readers: filtered event rows, linked ids, counts, and the disaster prewarm."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Iterable

import pandas as pd

from ..duckdb_helpers import (
    _normalize_ts_for_duckdb,
    cache_get,
    cache_set,
    is_cloud_mode,
    parquet_available,
    parquet_columns,
    path_to_uri,
    quote_ident,
    run_df,
    run_rows,
)

logger = logging.getLogger(__name__)
_MISSING_TIME_FILTER_WARNING_KEYS: set[tuple[str, tuple[str, ...]]] = set()


def select_filtered_event_rows(
    parquet_path: Path,
    *,
    columns: Iterable[str],
    year: int | None = None,
    start: str | None = None,
    end: str | None = None,
    min_value_filters: dict | None = None,
    exact_filters: dict | None = None,
    like_filters: dict | None = None,
    in_filters: dict | None = None,
    order_by_desc: str | None = None,
    limit: int | None = None,
) -> pd.DataFrame:
    if not parquet_available(parquet_path):
        return pd.DataFrame()

    uri = path_to_uri(parquet_path)
    available_cols = parquet_columns(parquet_path)
    where: list[str] = []
    params: list = [uri]

    if year is not None and "year" in available_cols:
        where.append('"year" = ?')
        params.append(year)
    if start is not None and "timestamp" in available_cols:
        where.append('"timestamp" >= CAST(? AS TIMESTAMP)')
        params.append(_normalize_ts_for_duckdb(start))
    if end is not None and "timestamp" in available_cols:
        where.append('"timestamp" <= CAST(? AS TIMESTAMP)')
        params.append(_normalize_ts_for_duckdb(end))
    if (start is not None or end is not None) and "timestamp" not in available_cols:
        warning_key = (str(parquet_path), tuple(sorted(available_cols)))
        if warning_key not in _MISSING_TIME_FILTER_WARNING_KEYS:
            _MISSING_TIME_FILTER_WARNING_KEYS.add(warning_key)
            logger.warning(
                "select_filtered_event_rows ignored start/end for %s because no timestamp column exists. Available time-like columns: %s",
                parquet_path,
                [col for col in ("year", "start_date", "end_date", "date", "datetime") if col in available_cols],
            )

    for col, value in (min_value_filters or {}).items():
        if col in available_cols and value is not None:
            where.append(f"{quote_ident(col)} >= ?")
            params.append(value)

    for col, value in (exact_filters or {}).items():
        if col in available_cols and value is not None:
            where.append(f"{quote_ident(col)} = ?")
            params.append(value)

    for col, value in (like_filters or {}).items():
        if col in available_cols and value is not None:
            where.append(f"{quote_ident(col)} LIKE ?")
            params.append(value)

    for col, values in (in_filters or {}).items():
        values = list(values or [])
        if col in available_cols and values:
            placeholders = ", ".join("?" for _ in values)
            where.append(f"{quote_ident(col)} IN ({placeholders})")
            params.extend(values)

    # Predicate and order fields join the projection so post-processing that
    # reads them stays valid when a caller requests a narrow payload.
    required = [
        *(str(col) for col in columns),
        *(str(col) for col in (exact_filters or {})),
        *(str(col) for col in (in_filters or {})),
        *(str(col) for col in (like_filters or {})),
        *(str(col) for col in (min_value_filters or {})),
    ]
    if year is not None:
        required.append("year")
    if start is not None or end is not None:
        required.append("timestamp")
    if order_by_desc:
        required.append(order_by_desc)
    selected = list(dict.fromkeys(col for col in required if col in available_cols))
    if not selected:
        raise ValueError(f"None of the requested columns exist in {parquet_path}: {list(columns)}")
    select_expr = ", ".join(quote_ident(col) for col in selected)
    sql = f"SELECT {select_expr} FROM read_parquet(?)"
    if where:
        sql += " WHERE " + " AND ".join(where)
    if order_by_desc and order_by_desc in available_cols:
        sql += f" ORDER BY {quote_ident(order_by_desc)} DESC NULLS LAST"
    if limit is not None and limit > 0:
        sql += " LIMIT ?"
        params.append(limit)

    return run_df(sql, params)


def select_filtered_event_rows_cached(
    parquet_path: Path,
    cache_key: str,
    ttl: int | None = None,
    permanent: bool = False,
    **kwargs,
) -> pd.DataFrame:
    """Like select_filtered_event_rows but checks/stores results in the TTL cache.

    Use this for default (no user-specific filters) queries to avoid cold R2
    fetches on every request. cached DataFrame is returned for cache_ttl seconds.
    """
    cached = cache_get(cache_key)
    if cached is not None:
        return cached
    df = select_filtered_event_rows(parquet_path, **kwargs)
    if not df.empty:
        cache_set(cache_key, df, ttl, permanent=permanent)
    return df


def select_filtered_partitioned_rows(
    parquet_paths: Iterable[Path],
    *,
    columns: Iterable[str],
    year: int | None = None,
    start: str | None = None,
    end: str | None = None,
    min_value_filters: dict | None = None,
    exact_filters: dict | None = None,
    like_filters: dict | None = None,
    in_filters: dict | None = None,
) -> pd.DataFrame:
    if is_cloud_mode():
        # In S3 mode, convert paths to s3:// URIs - skip local exists check
        uris = [path_to_uri(Path(p)) for p in parquet_paths]
    else:
        uris = [str(Path(p)) for p in parquet_paths if Path(p).exists()]

    if not uris:
        return pd.DataFrame()

    # Get columns from first reachable file to build WHERE clause
    available_cols: set[str] = set()
    if is_cloud_mode():
        for uri in uris:
            try:
                rows = run_rows("DESCRIBE SELECT * FROM read_parquet(?)", [uri])
                available_cols = {row[0] for row in rows}
                break
            except Exception:
                continue
    else:
        available_cols = parquet_columns(Path(uris[0]))

    # Resolve the shared schema before building the projection. Previously
    required = [
        *(str(col) for col in columns),
        *(str(col) for col in (exact_filters or {})),
        *(str(col) for col in (in_filters or {})),
        *(str(col) for col in (like_filters or {})),
        *(str(col) for col in (min_value_filters or {})),
    ]
    if year is not None:
        required.append("year")
    if start is not None or end is not None:
        required.append("timestamp")
    selected = list(dict.fromkeys(col for col in required if col in available_cols))
    if not selected:
        raise ValueError(f"None of the requested columns exist in {list(parquet_paths)}: {list(columns)}")
    select_expr = ", ".join(quote_ident(col) for col in selected)

    # Build WHERE clause and filter params (not including the URI placeholder)
    where: list[str] = []
    filter_params: list = []

    if year is not None and "year" in available_cols:
        where.append('"year" = ?')
        filter_params.append(year)
    if start is not None and "timestamp" in available_cols:
        where.append('"timestamp" >= CAST(? AS TIMESTAMP)')
        filter_params.append(_normalize_ts_for_duckdb(start))
    if end is not None and "timestamp" in available_cols:
        where.append('"timestamp" <= CAST(? AS TIMESTAMP)')
        filter_params.append(_normalize_ts_for_duckdb(end))

    for col, value in (min_value_filters or {}).items():
        if col in available_cols and value is not None:
            where.append(f"{quote_ident(col)} >= ?")
            filter_params.append(value)

    for col, value in (exact_filters or {}).items():
        if col in available_cols and value is not None:
            where.append(f"{quote_ident(col)} = ?")
            filter_params.append(value)

    for col, value in (like_filters or {}).items():
        if col in available_cols and value is not None:
            where.append(f"{quote_ident(col)} LIKE ?")
            filter_params.append(value)

    for col, values in (in_filters or {}).items():
        values = list(values or [])
        if col in available_cols and values:
            placeholders_w = ", ".join("?" for _ in values)
            where.append(f"{quote_ident(col)} IN ({placeholders_w})")
            filter_params.extend(values)

    where_clause = " WHERE " + " AND ".join(where) if where else ""

    if is_cloud_mode():
        # Query each file individually so missing S3 files are silently skipped
        dfs = []
        for uri in uris:
            try:
                df = run_df(f"SELECT {select_expr} FROM read_parquet(?){where_clause}", [uri] + filter_params)
                if not df.empty:
                    dfs.append(df)
            except Exception as e:
                err = str(e)
                if "No files found" in err or "404" in err or "HTTP" in err:
                    continue
                raise
        return pd.concat(dfs, ignore_index=True) if dfs else pd.DataFrame()
    else:
        placeholders = ", ".join("?" for _ in uris)
        sql = f"SELECT {select_expr} FROM read_parquet([{placeholders}]){where_clause}"
        return run_df(sql, list(uris) + filter_params)


def select_distinct_event_ids(areas_path: Path, affected_loc_id: str, exact: bool = False, limit: int | None = None) -> list[str]:
    if not parquet_available(areas_path):
        return []
    uri = path_to_uri(areas_path)
    comparator = "=" if exact else "LIKE"
    if exact:
        value = affected_loc_id
    else:
        escaped = (
            str(affected_loc_id)
            .replace("\\", "\\\\")
            .replace("%", "\\%")
            .replace("_", "\\_")
        )
        value = f"{escaped}%"
    sql = (
        "SELECT DISTINCT event_id "
        "FROM read_parquet(?) "
        f"WHERE affected_loc_id {comparator} ? "
        "ORDER BY event_id"
    )
    if not exact:
        sql = sql.replace("ORDER BY", "ESCAPE '\\' ORDER BY", 1)
    params: list = [uri, value]
    if limit is not None:
        sql += " LIMIT ?"
        params.append(limit)
    rows = run_rows(sql, params)
    return [row[0] for row in rows if row and row[0] is not None]


def select_event_ids_by_regions(parquet_path: Path, regions: Iterable[str]) -> list[str]:
    if not parquet_available(parquet_path):
        return []
    uri = path_to_uri(parquet_path)
    regions = list(regions)
    sql = "SELECT event_id FROM read_parquet(?)"
    params: list = [uri]
    if regions:
        prefixes = [f"{r}%" for r in regions]
        exacts = list(regions)
        like_parts = ['"loc_id" LIKE ?' for _ in prefixes]
        eq_parts = ['"loc_id" = ?' for _ in exacts]
        sql += " WHERE " + " OR ".join(like_parts + eq_parts)
        params.extend(prefixes + exacts)
    rows = run_rows(sql, params)
    return [row[0] for row in rows if row and row[0] is not None]


def count_rows(
    parquet_path: Path,
    *,
    exact_filters: dict | None = None,
    in_filters: dict | None = None,
    compare_filters: list[tuple[str, str, object]] | None = None,
    starts_with_filters: dict | None = None,
) -> int:
    if not parquet_available(parquet_path):
        return 0

    uri = path_to_uri(parquet_path)
    available_cols = parquet_columns(parquet_path)
    where: list[str] = []
    params: list = [uri]

    for col, value in (exact_filters or {}).items():
        if col in available_cols and value is not None:
            where.append(f"{quote_ident(col)} = ?")
            params.append(value)

    for col, values in (in_filters or {}).items():
        values = [v for v in (values or []) if v is not None]
        if col in available_cols and values:
            placeholders = ", ".join("?" for _ in values)
            where.append(f"{quote_ident(col)} IN ({placeholders})")
            params.extend(values)

    for col, op, value in (compare_filters or []):
        if col not in available_cols or value is None:
            continue
        if op not in {"=", "!=", ">", ">=", "<", "<="}:
            continue
        where.append(f"{quote_ident(col)} {op} ?")
        params.append(value)

    for col, prefix in (starts_with_filters or {}).items():
        if col in available_cols and prefix is not None:
            where.append(f"starts_with({quote_ident(col)}, ?)")
            params.append(prefix)

    sql = "SELECT COUNT(*) FROM read_parquet(?)"
    if where:
        sql += " WHERE " + " AND ".join(where)
    rows = run_rows(sql, params)
    if not rows:
        return 0
    try:
        return int(rows[0][0] or 0)
    except Exception:
        return 0


def select_linked_values(
    links_path: Path,
    *,
    source_column: str,
    source_value: str,
    target_column: str,
    link_type: str | None = None,
) -> list[str]:
    if not parquet_available(links_path):
        return []

    uri = path_to_uri(links_path)
    available_cols = parquet_columns(links_path)
    if source_column not in available_cols or target_column not in available_cols:
        return []

    sql = (
        f"SELECT DISTINCT {quote_ident(target_column)} "
        f"FROM read_parquet(?) "
        f"WHERE {quote_ident(source_column)} = ?"
    )
    params: list = [uri, source_value]
    if link_type is not None and "link_type" in available_cols:
        sql += ' AND "link_type" = ?'
        params.append(link_type)
    sql += f" ORDER BY {quote_ident(target_column)}"
    rows = run_rows(sql, params)
    return [row[0] for row in rows if row and row[0] is not None]


def select_peak_positions_by_storm_ids(positions_path: Path, storm_ids: Iterable[str]) -> pd.DataFrame:
    if not parquet_available(positions_path):
        return pd.DataFrame()

    storm_ids = [s for s in storm_ids if s]
    if not storm_ids:
        return pd.DataFrame()

    df = select_filtered_event_rows(
        positions_path,
        columns=["storm_id", "timestamp", "latitude", "longitude", "wind_kt"],
        in_filters={"storm_id": storm_ids},
    )
    if df.empty:
        return df

    df = df.dropna(subset=["latitude", "longitude"])
    if df.empty or "storm_id" not in df.columns:
        return pd.DataFrame()

    if "wind_kt" in df.columns:
        df["wind_sort"] = df["wind_kt"].fillna(-1)
        idx = df.groupby("storm_id")["wind_sort"].idxmax()
        df = df.loc[idx].drop(columns=["wind_sort"], errors="ignore")
    else:
        df = df.sort_values(["storm_id", "timestamp"] if "timestamp" in df.columns else ["storm_id"])
        df = df.groupby("storm_id").head(1)

    return df
