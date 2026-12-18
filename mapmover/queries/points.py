"""Named reads for point resolution over admitted geometry banks.

Every SQL statement and Parquet read behind point containment is one function
here: country admin-spine bbox candidates and exact rows, route-index reads,
descendant scope counts and pages, shallow identity prewarm, hash-sharded
global Admin0 reads, family bbox indexes, and the Marine bank reads. Runtime
modules choose which bank to read and apply the exact shape tests; they never
write SQL.

Layout admission guarantees the named columns. Readers therefore push the
requested projection and predicate directly into DuckDB instead of paying for
a separate remote schema query before every selective read.
"""

from __future__ import annotations

import hashlib
import os
from pathlib import Path
from typing import Any, Iterable, Mapping
from urllib.parse import urlparse

import pandas as pd
import pyarrow.fs as arrow_fs
import pyarrow.parquet as arrow_parquet

from ..duckdb_helpers import (
    is_cloud_mode,
    lease_query_connection,
    parquet_available,
    path_to_uri,
    quote_ident,
    run_df,
)


BBOX_COLUMNS = ("bbox_min_lon", "bbox_min_lat", "bbox_max_lon", "bbox_max_lat")

#: Metadata columns of an admin-spine layout row (identity, ancestry, bbox).
SPINE_META_COLUMNS = (
    "loc_id", "parent_id", "admin_level", "name",
    "admin_0_loc_id", "admin_1_loc_id", "admin_2_loc_id", "admin_3_loc_id",
    "admin_4_loc_id", "admin_5_loc_id", "admin_6_loc_id",
    "bbox_min_lon", "bbox_min_lat", "bbox_max_lon", "bbox_max_lat",
)
_SPINE_META_SQL = ", ".join(SPINE_META_COLUMNS)
#: The shallow identity cache serves only loc_id and admin_level lookups.
SPINE_IDENTITY_COLUMNS = ("loc_id", "admin_level")
#: Descendant pages feed row summaries, which read identity, parent, and bbox only.
DESCENDANT_PAGE_COLUMNS = (
    "loc_id", "parent_id", "admin_level", "name",
    "bbox_min_lon", "bbox_min_lat", "bbox_max_lon", "bbox_max_lat",
)
ROUTE_COLUMNS = ["loc_id", "admin_level", "admin_1_loc_id"]


def stable_hash_shard(value: str, shard_count: int) -> str:
    """Return a stable zero-padded SHA-256 modulo shard identifier."""
    count = int(shard_count)
    if count < 1:
        raise ValueError("shard_count must be positive")
    digest = hashlib.sha256(str(value).encode("utf-8")).digest()
    width = max(2, len(str(count - 1)))
    return f"{int.from_bytes(digest, 'big') % count:0{width}d}"


# ---------------------------------------------------------------------------
# Generic bbox and exact-id reads (family indexes, Global Admin0, Marine)
# ---------------------------------------------------------------------------


def read_bbox_candidates(
    path: Path,
    lon: float,
    lat: float,
    *,
    columns: Iterable[str],
    raw_geoparquet: bool = False,
) -> pd.DataFrame:
    """Read rows whose admitted WGS84 bounds can contain one point."""
    selected = list(dict.fromkeys([*columns, *BBOX_COLUMNS]))
    if not parquet_available(path):
        return pd.DataFrame(columns=selected)
    projection = ", ".join(quote_ident(column) for column in selected)
    return run_df(
        f"SELECT {projection} FROM read_parquet(?) "
        "WHERE bbox_min_lon <= ? AND bbox_max_lon >= ? "
        "AND bbox_min_lat <= ? AND bbox_max_lat >= ?",
        [path_to_uri(path), float(lon), float(lon), float(lat), float(lat)],
        raw_geoparquet=raw_geoparquet,
    )


def read_bbox_candidates_for_points(
    path: Path,
    points: Iterable[dict[str, Any]],
    *,
    columns: Iterable[str],
    raw_geoparquet: bool = False,
    family: str | None = None,
) -> pd.DataFrame:
    """Read bbox candidates for a point batch in one pushed-down scan."""
    point_rows: list[tuple[int, float, float]] = []
    for position, point in enumerate(points):
        try:
            point_rows.append((position, float(point["lon"]), float(point["lat"])))
        except (KeyError, TypeError, ValueError):
            continue
    selected = list(dict.fromkeys([*columns, *BBOX_COLUMNS]))
    result_columns = ["point_position", *selected]
    if not point_rows or not parquet_available(path):
        return pd.DataFrame(columns=result_columns)
    values_sql = ", ".join("(?, ?, ?)" for _ in point_rows)
    if family is not None and is_cloud_mode():
        # GLOBAL and MARINE each reuse a compact index across their families.
        # Let the existing verified cache hydrate it once, never the large banks.
        from ..paths import DATA_ROOT
        from ..runtime.published_artifacts import resolve_data_artifact_uri
        uri = resolve_data_artifact_uri(path, data_root=DATA_ROOT, lane="active", max_bytes=96 * 1024 * 1024)
    else:
        uri = path_to_uri(path)
    parameters: list[Any] = [uri]
    for position, lon, lat in point_rows:
        parameters.extend([position, lon, lat])
    projection = ", ".join(f"candidate.{quote_ident(column)}" for column in selected)
    candidate_projection = ", ".join(quote_ident(column) for column in selected)
    predicate = ""
    if family is not None:
        predicate = " WHERE family = ?"
        parameters.insert(1, family)
    return run_df(
        f"WITH candidate AS (SELECT {candidate_projection} FROM read_parquet(?){predicate}), "
        f"query_point(point_position, lon, lat) AS (VALUES {values_sql}) "
        f"SELECT query_point.point_position, {projection} "
        "FROM candidate JOIN query_point ON "
        "candidate.bbox_min_lon <= query_point.lon "
        "AND candidate.bbox_max_lon >= query_point.lon "
        "AND candidate.bbox_min_lat <= query_point.lat "
        "AND candidate.bbox_max_lat >= query_point.lat",
        parameters, raw_geoparquet=raw_geoparquet,
    )


def read_geojson_containment_for_points(
    path: Path,
    points: Iterable[dict[str, Any]],
    *,
    columns: Iterable[str],
) -> pd.DataFrame:
    """Exact-match a point batch against one compact GeoJSON geometry bank.

    The admitted bank still uses its bbox columns to prune pairs, but DuckDB
    performs the final point-in-polygon predicate in the same file scan. This
    avoids returning broad bbox candidates to Python for shape parsing. The
    spatial extension is installed with the engine at build time; this only
    loads it.
    """
    point_rows: list[tuple[int, float, float]] = []
    for position, point in enumerate(points):
        try:
            point_rows.append((position, float(point["lon"]), float(point["lat"])))
        except (KeyError, TypeError, ValueError):
            continue
    selected = list(dict.fromkeys([*columns, *BBOX_COLUMNS]))
    result_columns = ["point_position", *selected]
    if not point_rows or not parquet_available(path):
        return pd.DataFrame(columns=result_columns)

    values_sql = ", ".join("(?, ?, ?)" for _ in point_rows)
    parameters: list[Any] = [path_to_uri(path)]
    for position, lon, lat in point_rows:
        parameters.extend([position, lon, lat])
    projection = ", ".join(f"candidate.{quote_ident(column)}" for column in selected)
    # The CTE carries the returned columns plus the geometry the predicate tests.
    candidate_projection = ", ".join(
        quote_ident(column) for column in dict.fromkeys([*selected, "geometry"])
    )
    sql = (
        f"WITH candidate AS (SELECT {candidate_projection} FROM read_parquet(?)), "
        f"query_point(point_position, lon, lat) AS (VALUES {values_sql}) "
        f"SELECT query_point.point_position, {projection} "
        "FROM candidate JOIN query_point ON "
        "candidate.bbox_min_lon <= query_point.lon "
        "AND candidate.bbox_max_lon >= query_point.lon "
        "AND candidate.bbox_min_lat <= query_point.lat "
        "AND candidate.bbox_max_lat >= query_point.lat "
        "AND ST_Covers(ST_GeomFromGeoJSON(candidate.geometry), "
        "ST_Point(query_point.lon, query_point.lat))"
    )
    with lease_query_connection() as connection:
        connection.execute("LOAD spatial")
        return connection.execute(sql, parameters).fetchdf()


def read_rows_by_ids(
    path: Path | None,
    values: Iterable[str],
    *,
    id_column: str,
    columns: Iterable[str],
    raw_geoparquet: bool = False,
) -> pd.DataFrame:
    """Read a projected set of admitted geometry rows by exact identifier."""
    requested = sorted({str(value) for value in values if str(value)})
    selected = list(dict.fromkeys([id_column, *columns]))
    if path is None or not requested or not parquet_available(path):
        return pd.DataFrame(columns=selected)
    projection = ", ".join(quote_ident(column) for column in selected)
    placeholders = ", ".join("?" for _ in requested)
    return run_df(
        f"SELECT {projection} FROM read_parquet(?) "
        f"WHERE {quote_ident(id_column)} IN ({placeholders})",
        [path_to_uri(path), *requested], raw_geoparquet=raw_geoparquet,
    )


def read_hash_sharded_rows(
    shard_paths: Mapping[str, Path],
    values: Iterable[str],
    *,
    shard_count: int,
    id_column: str,
    columns: Iterable[str],
) -> pd.DataFrame:
    """Read every routed shard once through one DuckDB query."""
    by_shard: dict[str, set[str]] = {}
    for value in {str(item) for item in values if str(item)}:
        by_shard.setdefault(stable_hash_shard(value, shard_count), set()).add(value)
    selected = list(dict.fromkeys([id_column, *columns]))
    routed = [
        (shard, shard_paths.get(shard))
        for shard in sorted(by_shard)
        if shard_paths.get(shard) is not None
        and parquet_available(shard_paths[shard])
    ]
    requested = sorted({value for shard, _path in routed for value in by_shard[shard]})
    if not routed or not requested:
        return pd.DataFrame(columns=selected)

    # DuckDB accepts parameterized path lists. Keeping every selected shard in
    # one read_parquet relation avoids leasing and scheduling one query per
    # hash bucket while preserving the invariant that no shard is listed twice.
    path_placeholders = ", ".join("?" for _ in routed)
    value_placeholders = ", ".join("?" for _ in requested)
    projection = ", ".join(quote_ident(column) for column in selected)
    return run_df(
        f"SELECT {projection} FROM read_parquet([{path_placeholders}], union_by_name=true) "
        f"WHERE {quote_ident(id_column)} IN ({value_placeholders})",
        [*[path_to_uri(path) for _shard, path in routed], *requested],
    ).reset_index(drop=True)


# ---------------------------------------------------------------------------
# Marine bank reads
# ---------------------------------------------------------------------------


def read_all_rows(
    path: Path, columns: Iterable[str], *, raw_geoparquet: bool = False,
) -> pd.DataFrame:
    """Read a projected full bank (no row predicate)."""
    projection = ", ".join(quote_ident(column) for column in columns)
    return run_df(
        f"SELECT {projection} FROM read_parquet(?)", [path_to_uri(path)],
        raw_geoparquet=raw_geoparquet,
    )


def read_physical_land_wkb(path: Path) -> pd.DataFrame:
    """Read the release-pinned physical land mask as raw WKB."""
    return run_df(
        "SELECT geometry FROM read_parquet(?)", [path_to_uri(path)], raw_geoparquet=True,
    )


# ---------------------------------------------------------------------------
# Country admin-spine reads (callers lease the connection)
# ---------------------------------------------------------------------------


def read_spine_candidates_at_point(
    connection, path: Path, lon: float, lat: float,
    *, admin3: str = "", minimum_level: int = 0,
) -> list[tuple]:
    """Return bbox candidates and their WKB for one point in one read.

    Projecting WKB in this same read avoids reopening an unsorted remote shard
    for a second ``loc_id IN`` scan. Rows are the spine metadata columns then
    ``geometry_wkb``.
    """
    owner_clause = "" if not admin3 else " AND admin_3_loc_id = ?"
    parameters: list[Any] = [path_to_uri(path), lon, lon, lat, lat, minimum_level]
    if admin3:
        parameters.append(admin3)
    return connection.execute(f"""
        SELECT {_SPINE_META_SQL}, ST_AsWKB(geometry) AS geometry_wkb
        FROM read_parquet(?)
        WHERE bbox_max_lon >= ? AND bbox_min_lon <= ?
          AND bbox_max_lat >= ? AND bbox_min_lat <= ?
          AND admin_level >= ? {owner_clause}
        ORDER BY admin_level, loc_id
    """, parameters).fetchall()


def _spine_bbox_clauses(
    parameters: list[Any], maximum_level: int | None, minimum_level: int, admin3: str,
) -> list[str]:
    clauses = []
    if maximum_level is not None:
        clauses.append("admin_level <= ?")
        parameters.append(int(maximum_level))
    clauses.append("admin_level >= ?")
    parameters.append(int(minimum_level))
    if admin3:
        clauses.append("admin_3_loc_id = ?")
        parameters.append(admin3)
    clauses.extend([
        "bbox_min_lon <= ?", "bbox_max_lon >= ?",
        "bbox_min_lat <= ?", "bbox_max_lat >= ?",
    ])
    return clauses


def read_spine_candidates_for_point(
    connection, path: Path, lon: float, lat: float,
    *, maximum_level: int | None, minimum_level: int, admin3: str = "",
) -> pd.DataFrame:
    """Read one point's bbox candidates with metadata and WKB (``geometry``).

    Constant bbox bounds push down into the Parquet row-group scan.
    """
    parameters: list[Any] = [path_to_uri(path)]
    clauses = _spine_bbox_clauses(parameters, maximum_level, minimum_level, admin3)
    parameters.extend([lon, lon, lat, lat])
    return connection.execute(
        f"SELECT {_SPINE_META_SQL}, ST_AsWKB(geometry) AS geometry FROM read_parquet(?) "
        f"WHERE {' AND '.join(clauses)} ORDER BY admin_level, loc_id",
        parameters,
    ).fetchdf()


def read_spine_candidates_for_points(
    connection, path: Path, unique_points: list[tuple[float, float]],
    *, maximum_level: int | None, minimum_level: int, admin3: str = "",
) -> pd.DataFrame:
    """First pass for a batch: metadata and bbox only, never WKB.

    Matches each point to the shapes whose bbox contains it with a join plus
    ``DISTINCT`` (a correlated ``EXISTS`` is several times slower on DuckDB
    2.0). The batch envelope is added as constant bounds so row groups outside
    it are skipped.
    """
    parameters: list[Any] = [coordinate for point in unique_points for coordinate in point]
    parameters.append(path_to_uri(path))
    clauses = _spine_bbox_clauses(parameters, maximum_level, minimum_level, admin3)
    lons, lats = zip(*unique_points)
    parameters.extend([max(lons), min(lons), max(lats), min(lats)])
    point_values = ", ".join("(?, ?)" for _ in unique_points)
    sql = (
        f"WITH input_points(point_lon, point_lat) AS (VALUES {point_values}) "
        f"SELECT DISTINCT {_SPINE_META_SQL} FROM read_parquet(?) AS regions "
        "JOIN input_points ON bbox_min_lon <= point_lon AND bbox_max_lon >= point_lon "
        "AND bbox_min_lat <= point_lat AND bbox_max_lat >= point_lat "
        f"WHERE {' AND '.join(clauses)} ORDER BY admin_level, loc_id"
    )
    return connection.execute(sql, parameters).fetchdf()


def read_spine_geometry_by_ids(connection, path: Path, loc_ids: list[str]) -> pd.DataFrame:
    """Second pass for a batch: WKB (``geometry``) for the candidate ids."""
    placeholders = ", ".join("?" for _ in loc_ids)
    return connection.execute(
        f"SELECT loc_id, ST_AsWKB(geometry) AS geometry FROM read_parquet(?) "
        f"WHERE loc_id IN ({placeholders})",
        [path_to_uri(path), *loc_ids],
    ).fetchdf()


def read_spine_identity_rows(connection, path: Path, loc_ids: list[str]) -> list[tuple]:
    """Read exact spine metadata rows by loc_id without a spatial predicate."""
    placeholders = ",".join("?" for _ in loc_ids)
    return connection.execute(
        f"SELECT {_SPINE_META_SQL} FROM read_parquet(?) "
        f"WHERE loc_id IN ({placeholders})",
        [path_to_uri(path), *loc_ids],
    ).fetchall()


def read_spine_identity_slice(connection, path: Path, maximum_level: int) -> pd.DataFrame:
    """Read loc_id and level for every row at or above ``maximum_level``, no geometry."""
    columns = ", ".join(SPINE_IDENTITY_COLUMNS)
    return connection.execute(
        f"SELECT {columns} FROM read_parquet(?) "
        "WHERE admin_level <= ? ORDER BY admin_level, loc_id",
        [path_to_uri(path), maximum_level],
    ).fetchdf()


def read_spine_rows(
    connection, path: Path, admin_level: int, loc_ids: list[str], columns: list[str],
) -> pd.DataFrame:
    """Read a projected set of exact spine rows at one admin level."""
    projection = ", ".join(quote_ident(name) for name in columns)
    placeholders = ",".join("?" for _ in loc_ids)
    return connection.execute(
        f"SELECT {projection} FROM read_parquet(?) "
        f"WHERE admin_level = ? AND loc_id IN ({placeholders})",
        [path_to_uri(path), admin_level, *loc_ids],
    ).fetchdf()


def read_route_rows(connection, route_path: Path, loc_ids: list[str]) -> pd.DataFrame:
    """Read ``loc_id, admin_level, admin_1_loc_id`` from a country route index."""
    placeholders = ",".join("?" for _ in loc_ids)
    return connection.execute(
        f"SELECT {', '.join(ROUTE_COLUMNS)} FROM read_parquet(?) "
        f"WHERE loc_id IN ({placeholders})",
        [path_to_uri(route_path), *loc_ids],
    ).fetchdf()


def _descendant_where(
    path: Path, ancestry_column: str, target: int, parent: str,
    bbox: tuple[float, float, float, float] | None,
) -> tuple[str, list[Any]]:
    clauses = ["admin_level = ?", f"{quote_ident(ancestry_column)} = ?"]
    parameters: list[Any] = [path_to_uri(path), target, parent]
    if bbox is not None:
        min_lon, min_lat, max_lon, max_lat = bbox
        clauses.extend([
            "bbox_max_lon >= ?", "bbox_min_lon <= ?",
            "bbox_max_lat >= ?", "bbox_min_lat <= ?",
        ])
        parameters.extend([min_lon, max_lon, min_lat, max_lat])
    return " AND ".join(clauses), parameters


def count_descendants(
    connection, path: Path, ancestry_column: str, target: int, parent: str,
    bbox: tuple[float, float, float, float] | None = None,
) -> int:
    """Count descendants of ``parent`` at ``target`` level in one geometry bank."""
    where_clause, parameters = _descendant_where(path, ancestry_column, target, parent, bbox)
    return int(connection.execute(
        f"SELECT count(*) FROM read_parquet(?) WHERE {where_clause}", parameters,
    ).fetchone()[0])


def read_descendant_page(
    connection, path: Path, ancestry_column: str, target: int, parent: str,
    *, bbox: tuple[float, float, float, float] | None, limit: int | None, offset: int,
) -> pd.DataFrame:
    """Read one ordered page of descendants with a window ``__total_count``."""
    where_clause, parameters = _descendant_where(path, ancestry_column, target, parent, bbox)
    page_clause = ""
    if limit is not None:
        page_clause += " LIMIT ?"
        parameters.append(limit)
    if offset:
        page_clause += " OFFSET ?"
        parameters.append(offset)
    columns = ", ".join(DESCENDANT_PAGE_COLUMNS)
    return connection.execute(
        f"SELECT {columns}, count(*) OVER () AS __total_count "
        f"FROM read_parquet(?) WHERE {where_clause} ORDER BY loc_id{page_clause}",
        parameters,
    ).fetchdf()


# ---------------------------------------------------------------------------
# Arrow reads (outside DuckDB's buffer cap)
# ---------------------------------------------------------------------------


def _open_arrow_source(path: Path) -> Any:
    """Open a layout Parquet file locally or through ranged active-lane S3 reads."""
    if is_cloud_mode():
        from ..paths import DATA_ROOT
        from ..runtime.published_artifacts import artifact_ref

        relative = path.relative_to(Path(DATA_ROOT)).as_posix()
        ref = artifact_ref(relative, lane="active")
        endpoint = urlparse(ref.endpoint_url or "")
        filesystem = arrow_fs.S3FileSystem(
            access_key=os.environ.get("AWS_ACCESS_KEY_ID"),
            secret_key=os.environ.get("AWS_SECRET_ACCESS_KEY"),
            region=ref.region,
            endpoint_override=endpoint.netloc,
            scheme=endpoint.scheme or "https",
            force_virtual_addressing=False,
        )
        return filesystem.open_input_file(f"{ref.bucket}/{ref.key}")
    return path


def read_admin0_inline_geometry_bytes(path: Path) -> int:
    """Largest Admin0 WKB row-group size in a spine bank, from Parquet metadata."""
    source = _open_arrow_source(path)
    try:
        metadata = arrow_parquet.ParquetFile(source).metadata
        level_column = metadata.schema.names.index("admin_level")
        geometry_column = metadata.schema.names.index("geometry")
        sizes = []
        for index in range(metadata.num_row_groups):
            group = metadata.row_group(index)
            stats = group.column(level_column).statistics
            if stats and stats.has_min_max and int(stats.min) <= 0 <= int(stats.max):
                sizes.append(group.column(geometry_column).total_uncompressed_size)
        return max(sizes, default=0)
    finally:
        if source is not path:
            source.close()


def read_exact_shape_rows_arrow(path: Path, admin_level: int, loc_ids: list[str]) -> pd.DataFrame:
    """Read full rows with WKB by exact id, outside DuckDB's buffer cap.

    One Admin0 WKB value can exceed 256 MB, so Arrow reads the Parquet row
    group directly instead of asking DuckDB to hold two copies under a 512 MB
    budget. No column list on purpose: the full row is the response.
    """
    source = _open_arrow_source(path)
    try:
        table = arrow_parquet.read_table(
            source,
            filters=[("admin_level", "=", admin_level), ("loc_id", "in", loc_ids)],
            use_threads=False,
        )
        return table.to_pandas()
    finally:
        if source is not path:
            source.close()


def read_bounded_family_shape_rows(
    path: Path, loc_ids: list[str], *, max_decoded_bytes: int = 32 * 1024 * 1024,
) -> list[tuple] | None:
    """Prefetch only the selected ID row groups, within a decoded byte budget."""
    return _family_shape_rows(path, loc_ids, ("loc_id", "source_edition", "geometry"),
                              max_decoded_bytes=max_decoded_bytes)


def read_marine_point_rows(path: Path, ids: set[str], columns: list[str]) -> pd.DataFrame:
    """Retain only matching WKB and provider fields from each bounded read."""
    names = ("loc_id", *columns)
    rows = _family_shape_rows(path, sorted(ids), names, max_decoded_bytes=96 * 1024 * 1024,
                              chunked=True)
    if rows is None:
        raise ValueError("family_point_shape_budget_exceeded")
    return pd.DataFrame(rows, columns=names)


def _family_shape_rows(path: Path, loc_ids: list[str], names: tuple[str, ...], *,
                       max_decoded_bytes: int, chunked: bool = False) -> list[tuple] | None:
    from bisect import bisect_left
    import pyarrow.compute as pc
    from pyarrow import array as arrow_array
    from ..mcp_execution import record_mcp_artifact_io

    ids = sorted(set(loc_ids))
    if not ids:
        return []
    source = _open_arrow_source(path)
    try:
        parquet = arrow_parquet.ParquetFile(source, pre_buffer=True)
        columns = [parquet.metadata.schema.names.index(name) for name in names]
        batches = []
        selected, size = [], 0
        for index in range(parquet.num_row_groups):
            group = parquet.metadata.row_group(index)
            stats = group.column(columns[0]).statistics
            if not stats or not stats.has_min_max:
                return None
            position = bisect_left(ids, stats.min)
            if position == len(ids) or ids[position] > stats.max:
                continue
            group_size = sum(group.column(column).total_uncompressed_size for column in columns)
            if group_size > max_decoded_bytes:
                return None
            if size + group_size > max_decoded_bytes:
                if not chunked:
                    return None
                batches.append(selected)
                selected, size = [], 0
            selected.append(index)
            size += group_size
        if selected:
            batches.append(selected)
        hits = []
        for batch in batches:
            record_mcp_artifact_io("family_shape_row_groups", len(batch))
            rows = parquet.read_row_groups(batch, columns=list(names), use_threads=False)
            # Filter before converting binary columns to Python (some WKBs are tens of MB).
            rows = rows.filter(pc.is_in(rows["loc_id"], value_set=arrow_array(ids)))
            hits.extend(zip(*(rows[name].to_pylist() for name in names)))
            del rows
        return hits
    finally:
        if source is not path:
            source.close()
