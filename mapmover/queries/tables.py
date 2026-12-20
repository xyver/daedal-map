"""Generic parquet table readers shared across domains.

Every function takes Path objects; path_to_uri is applied by the engine layer.
"""

from __future__ import annotations

from pathlib import Path
from typing import Iterable

import pandas as pd

from ..duckdb_helpers import parquet_available, parquet_columns, path_to_uri, quote_ident, run_df


def select_rows(
    parquet_path: Path,
    *,
    columns: Iterable[str],
    exact_filters: dict | None = None,
    in_filters: dict | None = None,
    compare_filters: list[tuple[str, str, object]] | None = None,
    starts_with_filters: dict | None = None,
    loc_id_scope_filters: dict[str, str] | None = None,
    order_by: str | tuple[str, ...] | None = None,
    limit: int | None = None,
    offset: int = 0,
    raw_geoparquet: bool = False,
    require_columns: bool = False,
) -> pd.DataFrame:
    if not parquet_available(parquet_path):
        return pd.DataFrame()

    uri = path_to_uri(parquet_path)
    columns = list(columns)
    requested_filter_columns = {
        *(exact_filters or {}).keys(),
        *(in_filters or {}).keys(),
        *(starts_with_filters or {}).keys(),
        *(loc_id_scope_filters or {}).keys(),
        *(column for column, _operator, _value in (compare_filters or [])),
    }
    order_columns = (order_by,) if isinstance(order_by, str) else order_by or ()
    # A pinned schema can rely on the query binder to enforce required columns
    # without opening the same remote file first for a schema discovery query.
    available_cols = (set(columns) | requested_filter_columns | set(order_columns)
                      if require_columns else parquet_columns(parquet_path, raw_geoparquet=raw_geoparquet))
    selected = [column for column in columns if column in available_cols]
    if not selected:
        raise ValueError(f"None of the requested columns exist in {parquet_path}: {columns}")
    select_expr = ", ".join(quote_ident(column) for column in selected)

    missing_filter_columns = sorted(requested_filter_columns - available_cols)
    if missing_filter_columns:
        raise ValueError(
            f"Parquet filter column(s) are absent from {parquet_path}: "
            + ", ".join(missing_filter_columns)
        )

    where: list[str] = []
    params: list = [uri]

    for col, value in (exact_filters or {}).items():
        if col in available_cols and value is not None:
            where.append(f"{quote_ident(col)} = ?")
            params.append(value)

    for col, values in (in_filters or {}).items():
        values = [v for v in (values or []) if v is not None]
        if not values:
            return pd.DataFrame(columns=selected or list(available_cols))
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

    for col, scope in (loc_id_scope_filters or {}).items():
        if col not in available_cols:
            return pd.DataFrame(columns=selected or list(available_cols))
        where.append(f"split_part({quote_ident(col)}, '-', 1) = ?")
        params.append(scope)

    sql = f"SELECT {select_expr} FROM read_parquet(?)"
    if where:
        sql += " WHERE " + " AND ".join(where)
    order_terms = [f"{quote_ident(column)} ASC NULLS LAST" for column in order_columns if column in available_cols]
    if order_terms:
        sql += " ORDER BY " + ", ".join(order_terms)
    if limit is not None and int(limit) > 0:
        sql += " LIMIT ?"
        params.append(int(limit))
    if offset > 0:
        sql += " OFFSET ?"
        params.append(offset)
    return run_df(sql, params, raw_geoparquet=raw_geoparquet)


def select_rows_by_exact_value(
    parquet_path: Path,
    column: str,
    value,
    *,
    columns: Iterable[str],
    limit: int | None = None,
    order_by: str | None = None,
) -> pd.DataFrame:
    if not parquet_available(parquet_path):
        return pd.DataFrame()

    uri = path_to_uri(parquet_path)
    available_cols = parquet_columns(parquet_path)
    if column not in available_cols:
        return pd.DataFrame()

    selected = list(dict.fromkeys(
        [str(value) for value in columns] + [column] + ([order_by] if order_by else [])
    ))
    selected = [name for name in selected if name in available_cols]
    select_expr = ", ".join(quote_ident(name) for name in selected)
    sql = f"SELECT {select_expr} FROM read_parquet(?) WHERE {quote_ident(column)} = ?"
    params: list = [uri, value]
    if order_by and order_by in available_cols:
        sql += f" ORDER BY {quote_ident(order_by)} ASC NULLS LAST"
    if limit is not None and int(limit) > 0:
        sql += " LIMIT ?"
        params.append(int(limit))
    return run_df(sql, params)


def select_columns_from_parquet(parquet_path: Path, columns: Iterable[str]) -> pd.DataFrame:
    if not parquet_available(parquet_path):
        return pd.DataFrame()

    uri = path_to_uri(parquet_path)
    available_cols = parquet_columns(parquet_path)
    selected = [c for c in columns if c in available_cols]
    if not selected:
        return pd.DataFrame()

    sql = "SELECT " + ", ".join(quote_ident(c) for c in selected) + " FROM read_parquet(?)"
    return run_df(sql, [uri])
