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


def _utc_frame(frame: pd.DataFrame) -> pd.DataFrame:
    """DuckDB hands back timestamptz in the session zone; the route contract is UTC."""
    for col in frame.columns:
        if isinstance(frame[col].dtype, pd.DatetimeTZDtype):
            frame[col] = frame[col].dt.tz_convert("UTC")
    return frame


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


def select_earthquake_event_slice(
    parquet_path: Path,
    *,
    columns: Iterable[str],
    year: int | None = None,
    start: str | None = None,
    end: str | None = None,
    min_magnitude: float | None = None,
    loc_prefix: str | None = None,
    sequence_id: str | None = None,
    event_id: str | None = None,
    source_event_id: str | None = None,
    mainshock_id: str | None = None,
    event_ids: Iterable[str] | None = None,
    limit: int | None = None,
) -> pd.DataFrame:
    """Earthquake event rows under optional filters; limit keeps the largest magnitudes."""
    if not parquet_available(parquet_path):
        return pd.DataFrame()
    available_cols = parquet_columns(parquet_path)
    where: list[str] = []
    params: list = [path_to_uri(parquet_path)]

    if year is not None:
        where.append('"year" = ?')
        params.append(year)
    if start is not None:
        where.append('"timestamp" >= CAST(? AS TIMESTAMP)')
        params.append(_normalize_ts_for_duckdb(start))
    if end is not None:
        where.append('"timestamp" <= CAST(? AS TIMESTAMP)')
        params.append(_normalize_ts_for_duckdb(end))
    if min_magnitude is not None:
        where.append('"magnitude" >= ?')
        params.append(min_magnitude)
    if loc_prefix is not None:
        where.append('"loc_id" LIKE ?')
        params.append(f"{loc_prefix}%")
    if sequence_id is not None:
        where.append('"sequence_id" = ?')
        params.append(sequence_id)
    if event_id is not None:
        where.append('"event_id" = ?')
        params.append(event_id)
    if source_event_id is not None and "source_event_id" in available_cols:
        where.append('"source_event_id" = ?')
        params.append(source_event_id)
    if mainshock_id is not None:
        where.append('"mainshock_id" = ?')
        params.append(mainshock_id)
    if event_ids is not None:
        event_ids = list(event_ids)
        if not event_ids:
            return pd.DataFrame()
        where.append('"event_id" IN (' + ", ".join("?" for _ in event_ids) + ")")
        params.extend(event_ids)

    selected = list(dict.fromkeys(str(col) for col in columns if str(col) in available_cols))
    sql = f"SELECT {', '.join(quote_ident(col) for col in selected)} FROM read_parquet(?)"
    if where:
        sql += " WHERE " + " AND ".join(where)
    if limit is not None and limit > 0:
        sql += ' ORDER BY "magnitude" DESC NULLS LAST LIMIT ?'
        params.append(limit)
    return run_df(sql, params)


def select_earthquakes_in_box(
    parquet_path: Path,
    *,
    columns: Iterable[str],
    lat_min: float,
    lat_max: float,
    lon_min: float,
    lon_max: float,
    min_magnitude: float,
    window_start: str | None = None,
    window_end: str | None = None,
    year: int | None = None,
) -> pd.DataFrame:
    """Earthquakes inside a lat/lon box, magnitude floor, and an optional time window or year.

    window_start/window_end are naive UTC 'YYYY-MM-DD HH:MM:SS[.ffffff]' strings
    and take precedence over year, matching the nearby-earthquakes route.
    """
    if not parquet_available(parquet_path):
        return pd.DataFrame()
    available_cols = parquet_columns(parquet_path)
    where = [
        '"latitude" >= ?', '"latitude" <= ?', '"longitude" >= ?', '"longitude" <= ?',
    ]
    params: list = [path_to_uri(parquet_path), lat_min, lat_max, lon_min, lon_max]
    if window_start is not None and window_end is not None:
        where.append('"timestamp" >= CAST(? AS TIMESTAMP)')
        params.append(window_start)
        where.append('"timestamp" <= CAST(? AS TIMESTAMP)')
        params.append(window_end)
    elif year is not None:
        if "year" in available_cols:
            where.append('"year" = ?')
        else:
            where.append('year(CAST("timestamp" AS TIMESTAMP)) = ?')
        params.append(year)
    where.append('"magnitude" >= ?')
    params.append(min_magnitude)

    selected = list(dict.fromkeys(str(col) for col in columns if str(col) in available_cols))
    sql = f"SELECT {', '.join(quote_ident(col) for col in selected)} FROM read_parquet(?) WHERE " + " AND ".join(where)
    return _utc_frame(run_df(sql, params))


def select_nws_playback_years(parquet_path: Path) -> list[int]:
    """Distinct event start years of the historical NWS events table, ascending."""
    rows = run_rows(
        "SELECT DISTINCT CAST(substr(start_time, 1, 4) AS INTEGER) AS year "
        "FROM read_parquet(?) "
        "WHERE start_time IS NOT NULL "
        "ORDER BY year",
        [path_to_uri(parquet_path)],
    )
    return [int(row[0]) for row in rows if row and row[0] is not None]


def _select_nws_events(parquet_path: Path, columns: Iterable[str], where_sql: str, params: list) -> pd.DataFrame:
    available = parquet_columns(parquet_path)
    select_expr = ", ".join(quote_ident(col) for col in columns if col in available)
    return run_df(
        f"SELECT {select_expr} FROM read_parquet(?) WHERE {where_sql}",
        [path_to_uri(parquet_path), *params],
    )


def select_nws_events_overlapping(
    parquet_path: Path, *, columns: Iterable[str], range_start: str, range_end: str
) -> pd.DataFrame:
    """Valid (end after start) events overlapping the range; ISO UTC text bounds, end exclusive."""
    return _select_nws_events(
        parquet_path,
        columns,
        "start_time < ? AND end_time >= ? AND end_time > start_time",
        [range_end, range_start],
    )


def select_nws_events_active_at(parquet_path: Path, *, columns: Iterable[str], moment: str) -> pd.DataFrame:
    """Events with start_time <= moment and end_time > moment; ISO UTC text moment."""
    return _select_nws_events(parquet_path, columns, "start_time <= ? AND end_time > ?", [moment, moment])


def select_volcanoes_in_box(
    parquet_path: Path,
    *,
    columns: Iterable[str],
    lat_min: float,
    lat_max: float,
    lon_min: float,
    lon_max: float,
    window_start: str | None = None,
    window_end: str | None = None,
    year: int | None = None,
    min_vei: int | None = None,
) -> pd.DataFrame:
    """Volcano eruptions inside a lat/lon box, with an optional time window or year and VEI floor.

    window_start/window_end are naive UTC 'YYYY-MM-DD HH:MM:SS[.ffffff]' strings
    and take precedence over year. The VEI floor reads "vei" or "VEI", whichever
    the file carries.
    """
    if not parquet_available(parquet_path):
        return pd.DataFrame()
    available_cols = parquet_columns(parquet_path)
    where = [
        '"latitude" >= ?', '"latitude" <= ?', '"longitude" >= ?', '"longitude" <= ?',
    ]
    params: list = [path_to_uri(parquet_path), lat_min, lat_max, lon_min, lon_max]
    if window_start is not None and window_end is not None:
        where.append('"timestamp" >= CAST(? AS TIMESTAMP)')
        params.append(window_start)
        where.append('"timestamp" <= CAST(? AS TIMESTAMP)')
        params.append(window_end)
    elif year is not None:
        if "year" in available_cols:
            where.append('"year" = ?')
        else:
            where.append('year(CAST("timestamp" AS TIMESTAMP)) = ?')
        params.append(year)
    if min_vei is not None:
        vei_col = "vei" if "vei" in available_cols else ("VEI" if "VEI" in available_cols else None)
        if vei_col:
            where.append(f"{quote_ident(vei_col)} >= ?")
            params.append(min_vei)

    selected = list(dict.fromkeys(str(col) for col in columns if str(col) in available_cols))
    sql = f"SELECT {', '.join(quote_ident(col) for col in selected)} FROM read_parquet(?) WHERE " + " AND ".join(where)
    return run_df(sql, params)


def select_event_rows_ordered(
    parquet_path: Path,
    *,
    columns: Iterable[str],
    where_clauses: list[str],
    where_params: list,
    sort_column: str | None,
    sort_order: str,
    limit: int,
) -> pd.DataFrame:
    """Event rows under prebuilt WHERE clauses, sorted descending/ascending with NULLs last, capped by limit.

    where_clauses carry only quoted identifiers and ? placeholders; where_params
    are their values in order. The caller guarantees sort_column is a file column.
    """
    select_columns = ", ".join(quote_ident(col) for col in columns)
    sql = f"SELECT {select_columns} FROM read_parquet(?)"
    if where_clauses:
        sql += " WHERE " + " AND ".join(where_clauses)
    if sort_column:
        order = "ASC" if str(sort_order).upper() == "ASC" else "DESC"
        sql += f" ORDER BY {quote_ident(sort_column)} {order} NULLS LAST"
    sql += " LIMIT ?"
    return run_df(sql, [path_to_uri(parquet_path), *where_params, limit])


def select_event_row_by_id(
    parquet_path: Path,
    *,
    columns: Iterable[str],
    event_id: str,
    id_column: str = "event_id",
) -> pd.DataFrame:
    """The first file-order row whose id column equals event_id, or an empty frame."""
    if not parquet_available(parquet_path):
        return pd.DataFrame()
    available_cols = parquet_columns(parquet_path)
    selected = list(dict.fromkeys(str(col) for col in columns if str(col) in available_cols))
    if not selected or id_column not in available_cols:
        return pd.DataFrame()
    sql = (
        f"SELECT {', '.join(quote_ident(col) for col in selected)} "
        f"FROM read_parquet(?, file_row_number = true) "
        f"WHERE {quote_ident(id_column)} = ? "
        "ORDER BY file_row_number LIMIT 1"
    )
    return _utc_frame(run_df(sql, [path_to_uri(parquet_path), event_id]))


_EVENT_SEARCH_NORMALIZE_SQL = (
    "trim(regexp_replace(regexp_replace(regexp_replace(regexp_replace("
    "lower(trim(COALESCE(CAST({col} AS VARCHAR), ''))), "
    r"'[^\p{{L}}\p{{N}}_\s-]', ' ', 'g'), "
    r"'\bmount\b', 'mt', 'g'), "
    r"'\bsaint\b', 'st', 'g'), "
    r"'\s+', ' ', 'g'))"
)


def select_named_events(
    parquet_path: Path,
    *,
    columns: Iterable[str],
    name_fields: Iterable[str],
    tokens: Iterable[str],
    limit: int,
) -> pd.DataFrame:
    """Events where some name field contains every token, newest first, capped by limit.

    Name fields are normalized the way the search variants are (lowercase,
    punctuation to spaces, mount to mt, saint to st, whitespace collapsed)
    before the substring test. Ties keep file order.
    """
    tokens = [token for token in tokens if token]
    if not tokens or not parquet_available(parquet_path):
        return pd.DataFrame()
    available_cols = parquet_columns(parquet_path)
    fields = [field for field in name_fields if field in available_cols]
    selected = list(dict.fromkeys(str(col) for col in columns if str(col) in available_cols))
    if not fields or not selected:
        return pd.DataFrame()

    field_tests: list[str] = []
    params: list = [path_to_uri(parquet_path)]
    for field in fields:
        normalized = _EVENT_SEARCH_NORMALIZE_SQL.format(col=quote_ident(field))
        field_tests.append("(" + " AND ".join(f"strpos({normalized}, ?) > 0" for _ in tokens) + ")")
        params.extend(tokens)
    sort_cols = [f"{quote_ident(col)} DESC NULLS LAST" for col in ("timestamp", "year") if col in available_cols]
    sort_cols.append("file_row_number")
    sql = (
        f"SELECT {', '.join(quote_ident(col) for col in selected)} "
        "FROM read_parquet(?, file_row_number = true) "
        f"WHERE {' OR '.join(field_tests)} "
        f"ORDER BY {', '.join(sort_cols)} LIMIT ?"
    )
    params.append(limit)
    return _utc_frame(run_df(sql, params))
