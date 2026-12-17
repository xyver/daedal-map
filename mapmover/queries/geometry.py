"""Named reads of geometry banks.

Every SQL statement and Parquet read behind the geometry runtime is one
function here: country bank, display, subcounty and direct family bank reads,
location info and coverage aggregates, the released-id compatibility banks,
reference-graph shape partitions, GeoParquet schema probes, compact edition and
reverse history stores, the global Admin0 banks, and the overture and overlay
reads. Local and cloud sources take the same DuckDB path (``select_rows`` /
``run_df``). The runtime modules decide which files to read and what the rows
mean; they hand paths and ids to these functions and never write SQL.

PyArrow is used in four places, each because DuckDB cannot serve the
read inside its 488 MB runtime ceiling or cannot open the source:

* ``read_bank_viewport`` on a real local file: wide mixed-level row groups
  (the adopted AUS spine has a ~577 MB one) make DuckDB request a single
  allocation above the ceiling for a three-row point query, while Arrow
  stream-filters the same predicates.
* ``read_display_bank``: wide mixed-level cloud banks use bounded Arrow batches.
* ``select_bank``: a local file whose DuckDB read runs out of memory (the
  whole AUS spine, the 147 MB exact Admin0 bank, 100 MB+ geometry cells) is
  retried through Arrow with the same predicates.
* the in-memory Admin0 copies: published artifacts fetched as bytes have no
  URI DuckDB can open.
"""

from __future__ import annotations

import json
import os
import threading
import time
from io import BytesIO
from pathlib import Path
from typing import Iterable

import pandas as pd
import pyarrow.parquet as pq

from ..duckdb_helpers import (
    is_cloud_mode,
    parquet_available,
    parquet_columns,
    path_to_uri,
    quote_ident,
    run_df,
    run_rows,
)
from .tables import select_rows

#: Marker for "every column the published file has". It is expanded to the
#: file's own schema before any read, so no read is unnamed. Use it only where
#: the file row itself is the response.
FILE_SCHEMA = "*"

GEOMETRY_INDEX_COLUMNS = [
    "loc_id",
    "local_loc_id",
    "source_loc_id",
    "parent_id",
    "admin_level",
    "name",
    "code",
    "iso_3166_2",
    "bbox_min_lon",
    "bbox_min_lat",
    "bbox_max_lon",
    "bbox_max_lat",
    "centroid_lon",
    "centroid_lat",
    "has_polygon",
    "iso_a3",
]

GEOMETRY_METADATA_COLUMNS = [
    *GEOMETRY_INDEX_COLUMNS,
    "subtype",
    "source_native_subtype",
    "children_count",
    "children_by_level",
    "descendants_count",
    "descendants_by_level",
    "land_area",
    "water_area",
    "valid_from",
    "valid_to",
    "valid_from_date",
    "valid_to_date",
    "geometry_vintage",
    "source_vintage",
    "reference_date",
    "source_id",
    "source_system",
    "geometry_source",
    "geometry_bank",
    "bank_id",
    "release_id",
    "geography_release_id",
    "lifecycle_status",
    "superseded_by",
    "successor_loc_id",
    "lineage",
]

#: Used only when a file's schema cannot be probed and the caller asked for the
#: whole file row (FILE_SCHEMA).
_SCHEMA_FALLBACK_COLUMNS = [*GEOMETRY_METADATA_COLUMNS, "geometry"]

BBOX_COLUMNS = ("bbox_min_lon", "bbox_min_lat", "bbox_max_lon", "bbox_max_lat")

IDENTITY_VERSION_COLUMNS = ["loc_id", "geometry_partition", "shape_storage"]

#: Non-geometry shape-partition columns the metadata read selects. Banks that
#: store per-row bboxes supply them; no polygon is selected or decoded.
SHAPE_ATTRIBUTE_COLUMNS = (
    "loc_id", "name", "name_en", "name_fr", "family", "subtype",
    "source_id", "source_release", "source_edition", "frame_id", "frame_part_id",
    "valid_from", "valid_to", "validity_status",
    "bbox_min_lon", "bbox_min_lat", "bbox_max_lon", "bbox_max_lat",
    "centroid_lon", "centroid_lat",
)

_SHAPE_PARTITION_COLUMNS = (
    "loc_id", "name", "name_en", "name_fr", "family", "subtype",
    "source_id", "source_release", "frame_id",
    "frame_part_id", "valid_from", "valid_to", "validity_status",
)
_SINGLE_FILE_BANK_COLUMNS = (
    "loc_id", "name", "name_en", "name_fr", "family", "subtype",
    "source_id", "source_release", "geometry",
)

COMPACT_EDITION_INDEX_COLUMNS = ["loc_id", "geometry_hash", "source_id", "source_release"]
COMPACT_REVERSE_INDEX_COLUMNS = [
    "loc_id", "year", "admin_level", "source_code", "geometry_hash", "source_release_id",
]
_COMPACT_LINK_COLUMNS = ["old_geometry_hash", "newer_geometry_hash", "codec"]
_COMPACT_PATCH_COLUMNS = ["old_geometry_hash", "newer_geometry_hash", "codec", "payload"]

_OVERTURE_COLUMNS = [
    "loc_id", "overture_name", "daedalmap_name", "admin_level",
    "overture_subtype", "gers_division_id", "our_area_share",
    "their_area_share", "matched", "geometry",
]

#: The only factbook fields read repo-wide (location info).
FACTBOOK_COLUMNS = ("loc_id", "capital_name", "area_total_sq_km", "coastline_km")


# --- column and filter helpers -------------------------------------------------

_DATE_COLUMNS_CACHE: dict = {}
_DATE_COLUMNS_LOCK = threading.Lock()


def _date_columns(path: Path) -> frozenset[str]:
    """Names of the DATE-typed columns of ``path`` (cached like the schema probe)."""
    cloud = is_cloud_mode()
    if cloud:
        try:
            ttl = max(1, int(os.environ.get("PARQUET_SCHEMA_CACHE_SECONDS", "300")))
        except ValueError:
            ttl = 300
        stamp = None
    else:
        try:
            stat = path.stat()
        except OSError:
            return frozenset()
        ttl = None
        stamp = (int(stat.st_mtime_ns), int(stat.st_size))
    key = (str(path), cloud, stamp)
    now = time.monotonic()
    with _DATE_COLUMNS_LOCK:
        cached = _DATE_COLUMNS_CACHE.get(key)
        if cached is not None and (cached[0] is None or cached[0] > now):
            return cached[1]
    rows = run_rows(
        "DESCRIBE SELECT * FROM read_parquet(?)", [path_to_uri(path)], raw_geoparquet=True,
    )
    names = frozenset(row[0] for row in rows if str(row[1]).upper() == "DATE")
    with _DATE_COLUMNS_LOCK:
        _DATE_COLUMNS_CACHE[key] = (None if ttl is None else now + ttl, names)
    return names


def _dates_as_dates(frame: pd.DataFrame, path: Path) -> pd.DataFrame:
    """Return DATE columns as ``datetime.date`` objects, not midnight Timestamps.

    DuckDB hands DATE back as ``datetime64``; payloads must keep the date, and
    ``valid_from`` of ``2020-01-01`` must not serialize as a timestamp.
    """
    if frame is None or frame.empty:
        return frame
    for column in _date_columns(path):
        if column in frame.columns and pd.api.types.is_datetime64_any_dtype(frame[column]):
            frame[column] = pd.Series(
                [None if pd.isna(value) else value.date() for value in frame[column]],
                index=frame.index, dtype=object,
            )
    return frame


def select_available(available, columns: list[str]) -> list[str]:
    """Explicit read list: requested columns the file has, or its whole schema."""
    if FILE_SCHEMA in columns:
        selected = sorted(available)
    else:
        selected = [column for column in columns if column in available]
    return selected or ["loc_id"]


def physical_columns(path: Path, columns: list[str], *, raw_geoparquet: bool = False) -> list[str]:
    """Explicit read list for ``path``; a failed schema probe falls back to defaults."""
    try:
        available = parquet_columns(path, raw_geoparquet=raw_geoparquet)
    except Exception:
        return list(_SCHEMA_FALLBACK_COLUMNS) if FILE_SCHEMA in columns else list(columns)
    return select_available(available, columns)


def bbox_compare_filters(
    bbox: tuple,
    available=None,
    *,
    centroid_fallback: bool = False,
) -> list[tuple[str, str, float]]:
    """The four ``select_rows`` comparisons for rows intersecting ``bbox``.

    With ``available`` given, the comparisons apply only when the file has the
    bbox columns; ``centroid_fallback`` then selects rows whose centroid lies
    inside the bbox when it has no bbox columns. With ``available=None`` the
    bbox comparisons are always returned.
    """
    min_lon, min_lat, max_lon, max_lat = bbox
    if available is None or all(column in available for column in BBOX_COLUMNS):
        return [
            ("bbox_max_lon", ">=", min_lon),
            ("bbox_min_lon", "<=", max_lon),
            ("bbox_max_lat", ">=", min_lat),
            ("bbox_min_lat", "<=", max_lat),
        ]
    if centroid_fallback and "centroid_lon" in available and "centroid_lat" in available:
        return [
            ("centroid_lon", ">=", min_lon),
            ("centroid_lon", "<=", max_lon),
            ("centroid_lat", ">=", min_lat),
            ("centroid_lat", "<=", max_lat),
        ]
    return []


def ordered_columns(path: Path, *, raw_geoparquet: bool = False) -> list[str]:
    """Schema column names of ``path`` in file order."""
    rows = run_rows(
        "DESCRIBE SELECT * FROM read_parquet(?)", [path_to_uri(path)],
        raw_geoparquet=raw_geoparquet,
    )
    return [row[0] for row in rows]


def parquet_accessible(path: Path) -> bool:
    """True if a parquet file exists locally or is readable through S3/DuckDB."""
    if path.exists():
        return True
    if not is_cloud_mode():
        return False
    try:
        return bool(parquet_columns(path))
    except Exception:
        return False


def bank_has_schema(path: Path) -> bool:
    """True if ``path`` is a readable parquet file with at least one column."""
    return bool(parquet_columns(path))


def parquet_row_count(path: Path) -> int:
    """Row count from the Parquet footer."""
    rows = run_rows("SELECT num_rows FROM parquet_file_metadata(?)", [path_to_uri(path)])
    return int(rows[0][0])


# --- GeoParquet schema probes ------------------------------------------------------


def geoparquet_crs_declaration(path: Path):
    """Declared primary-geometry CRS value from GeoParquet metadata, or None.

    Geometry-bank paths are logical DATA_ROOT paths. In hosted mode the
    corresponding file normally exists only in object storage, so opening the
    logical path with PyArrow races temporary hydration or fails outright.
    DuckDB's parquet metadata function follows the same stable local-cache or
    S3 URI selected for the actual filtered geometry query.
    """
    try:
        rows = run_df(
            "SELECT value FROM parquet_kv_metadata(?) WHERE key = ? LIMIT 1",
            [path_to_uri(path), b"geo"],
        )
        if rows.empty:
            return None
        raw = rows.iloc[0]["value"]
        payload = json.loads(bytes(raw).decode("utf-8"))
        primary = str(payload.get("primary_column") or "geometry")
        return (payload.get("columns") or {}).get(primary, {}).get("crs") or None
    except Exception:
        return None


def parquet_geometry_type(path: Path) -> str:
    """Return DuckDB's physical geometry-column type without a local open."""
    try:
        rows = run_df(
            "SELECT duckdb_type FROM parquet_schema(?) WHERE name = ? LIMIT 1",
            [path_to_uri(path), "geometry"],
        )
        if not rows.empty:
            return str(rows.iloc[0]["duckdb_type"] or "").strip().upper()
    except Exception:
        pass
    return ""


_ARROW_OPERATORS = {"=": "=="}


def select_bank(
    path: Path,
    columns: list[str],
    *,
    exact_filters: dict | None = None,
    in_filters: dict | None = None,
    compare_filters: list | None = None,
) -> pd.DataFrame:
    """``select_rows`` over a geometry bank with DATE columns kept as dates.

    DuckDB runs out of memory on a few local banks (see the module docstring);
    that failure alone is retried through Arrow with the same predicates.
    """
    try:
        frame = select_rows(
            path,
            columns=columns,
            exact_filters=exact_filters,
            in_filters=in_filters,
            compare_filters=compare_filters,
            raw_geoparquet=True,
        )
    except Exception as exc:
        if "Out of Memory" not in str(exc) or not path.exists():
            raise
        filters = [(name, "==", value) for name, value in (exact_filters or {}).items()
                   if value is not None]
        filters += [(name, "in", [v for v in values if v is not None])
                    for name, values in (in_filters or {}).items()]
        filters += [(name, _ARROW_OPERATORS.get(op, op), value)
                    for name, op, value in (compare_filters or []) if value is not None]
        available = parquet_columns(path, raw_geoparquet=True)
        selected = [name for name in columns if name in available]
        return pd.read_parquet(path, columns=selected, filters=filters or None)
    return _dates_as_dates(frame, path)


# --- country, display, subcounty and family banks -------------------------------


def read_bank_rows(
    path: Path,
    columns: list[str],
    *,
    exact_filters: dict | None = None,
    in_filters: dict | None = None,
    compare_filters: list | None = None,
) -> pd.DataFrame:
    """Rows of a geometry bank; ``FILE_SCHEMA`` expands to the file's schema."""
    return select_bank(
        path,
        physical_columns(path, columns, raw_geoparquet=True),
        exact_filters=exact_filters,
        in_filters=in_filters,
        compare_filters=compare_filters,
    )


def read_country_bank(path: Path, columns: list[str], admin_level: int | None = None) -> pd.DataFrame:
    """A country bank, or one admin level of it."""
    return read_bank_rows(
        path, columns,
        exact_filters={"admin_level": admin_level} if admin_level is not None else None,
    )


def read_bank_viewport(
    path: Path,
    columns: list[str],
    admin_level: int | None,
    bbox: tuple,
) -> pd.DataFrame:
    """Bank rows whose bbox (else centroid) intersects ``bbox``.

    A real local file is read through Arrow rather than DuckDB. Arrow
    stream-filters very wide local row groups without first constructing
    DuckDB's full VARCHAR vector: the adopted AUS spine's first mixed-level row
    group is ~577 MB uncompressed, and a bounded three-row point query on
    DuckDB otherwise requests a 512 MB allocation under the runtime's 488 MB
    ceiling. Arrow also preserves GeoParquet's native GEOMETRY payload. Cloud
    URIs and non-local sources use DuckDB.
    """
    available = parquet_columns(path)
    read_columns = select_available(available, columns)
    compare_filters = bbox_compare_filters(bbox, available, centroid_fallback=True)
    if path.exists():
        filters = [("admin_level", "==", admin_level)] if admin_level is not None else []
        filters.extend(compare_filters)
        return pd.read_parquet(path, columns=read_columns, filters=filters or None)
    return select_bank(
        path,
        read_columns,
        exact_filters={"admin_level": admin_level} if admin_level is not None else None,
        compare_filters=compare_filters,
    )


_DISPLAY_STREAM_THRESHOLD = 256 * 1024**2


def read_display_bank(
    path: Path,
    columns: list[str],
    *,
    admin_level: int | None = None,
    in_filters: dict | None = None,
    bbox: tuple | None = None,
) -> pd.DataFrame:
    """Display-bank rows for an optional level, parent/loc_id set and viewport."""
    available = parquet_columns(path, raw_geoparquet=True)
    selected = select_available(available, columns)
    comparisons = (bbox_compare_filters(bbox, available) if bbox else None) or []
    exact = {"admin_level": admin_level} if admin_level is not None else {}
    if (is_cloud_mode() and path.name == "admin_0_3.parquet" and "geometry" in selected
            and (exact or in_filters or comparisons)):
        from .points import _open_arrow_source

        # The UK mixed-level Display bank has a 505 MB row group. Inspect
        # its footer before DuckDB can prefetch a single 337 MB remote range.
        with _open_arrow_source(path) as source:
            bank = pq.ParquetFile(source, pre_buffer=False, buffer_size=8 * 1024**2)
            if any(bank.metadata.row_group(i).total_byte_size > _DISPLAY_STREAM_THRESHOLD
                   for i in range(bank.num_row_groups)):
                filters = [(k, "==", v) for k, v in exact.items() if k in available]
                for name, values in (in_filters or {}).items():
                    values = [v for v in (values or []) if v is not None]
                    if not values:
                        return pd.DataFrame(columns=selected)
                    filters.append((name, "in", values))
                filters.extend(comparisons)
                if filters:
                    predicate = pq.filters_to_expression(filters)
                    projection = list(dict.fromkeys([*selected, *(f[0] for f in filters)]))
                    frames = []
                    for batch in bank.iter_batches(batch_size=128, columns=projection, use_threads=False):
                        matches = batch.filter(predicate)
                        if matches.num_rows:
                            frames.append(matches.select(selected).to_pandas())
                    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=selected)
    return select_bank(
        path, selected, exact_filters=exact or None,
        in_filters=in_filters or None, compare_filters=comparisons or None,
    )


def read_display_admin_level(path: Path, admin_level: int) -> pd.DataFrame:
    """Every column of one admin level of a Display bank."""
    return read_bank_rows(path, [FILE_SCHEMA], exact_filters={"admin_level": admin_level})


def read_bank_rows_by_loc_id(path: Path, columns: list[str], loc_ids: list[str]) -> pd.DataFrame:
    """Rows of a bank (direct family bank, county or country spine) for ``loc_ids``."""
    return read_bank_rows(path, columns, in_filters={"loc_id": loc_ids})


def read_subcounty_rows(
    path: Path,
    columns: list[str],
    *,
    loc_ids: list[str] | None = None,
    parent_loc_id: str | None = None,
    bbox: tuple | None = None,
) -> pd.DataFrame:
    """Deep-admin rows for exactly the request: ids, parent and viewport predicates.

    State block files can contain millions of features; the predicates and
    projection are pushed into the read so they never need an application-wide
    frame.
    """
    return read_bank_rows(
        path, columns,
        exact_filters={"parent_id": parent_loc_id} if parent_loc_id else None,
        in_filters={"loc_id": loc_ids} if loc_ids else None,
        compare_filters=bbox_compare_filters(bbox) if bbox else None,
    )


def read_parent_row(path: Path, loc_id: str) -> pd.DataFrame:
    """The ``loc_id``, ``name`` and ``parent_id`` of one bank row."""
    return select_rows(
        path, columns=["loc_id", "name", "parent_id"], exact_filters={"loc_id": loc_id},
    )


# --- location info and coverage ---------------------------------------------------


def location_info_row(source: Path, loc_id: str):
    """Read one bank row as metadata only, never its WKB.

    When the bank does not declare ``has_polygon``, polygon presence is derived
    with a ``geometry IS NOT NULL`` check in SQL.
    """
    available = parquet_columns(source)
    selected = [quote_ident(name) for name in GEOMETRY_METADATA_COLUMNS if name in available]
    if "has_polygon" not in available and "geometry" in available:
        selected.append('("geometry" IS NOT NULL) AS "__has_geometry"')
    frame = run_df(
        f"SELECT {', '.join(selected)} FROM read_parquet(?) WHERE \"loc_id\" = ?",
        [path_to_uri(source), loc_id],
    )
    return frame.iloc[0] if len(frame) else None


def country_bank_stats(source: Path, loc_id: str) -> dict:
    """Row count, deepest level, and direct-child count of a country bank."""
    frame = run_df(
        'SELECT count(*) AS row_count, max("admin_level") AS max_level, '
        'count(*) FILTER (WHERE "parent_id" = ?) AS child_count FROM read_parquet(?)',
        [loc_id, path_to_uri(source)],
    )
    return {
        "row_count": int(frame["row_count"].iloc[0]),
        "max_level": int(frame["max_level"].iloc[0]) if frame["row_count"].iloc[0] else 0,
        "child_count": int(frame["child_count"].iloc[0]),
    }


def level_coverage_counts(source: Path, from_level: int) -> pd.DataFrame:
    """Row and non-null geometry counts per level, aggregated so no WKB leaves SQL."""
    return run_df(
        'SELECT "admin_level" AS level, count(*) AS row_count, '
        'count("geometry") AS geometry_count FROM read_parquet(?) '
        'WHERE "admin_level" >= ? GROUP BY "admin_level" ORDER BY "admin_level"',
        [path_to_uri(source), int(from_level)],
    )


# --- released-id compatibility banks ------------------------------------------------


# --- reference-graph shape banks ------------------------------------------------------


def read_identity_versions(path: Path, loc_ids: list[str]) -> pd.DataFrame:
    """Identity-version rows naming each id's partition and shape storage."""
    return select_rows(path, columns=IDENTITY_VERSION_COLUMNS, in_filters={"loc_id": loc_ids})


def read_shape_partition(path: Path, loc_ids: list[str], *, declared_crs: bool) -> pd.DataFrame:
    """Shape rows for ``loc_ids``; the geometry arrives as ``__geometry_wkb`` or ``geometry``.

    ``declared_crs`` is True when the partition's GeoParquet metadata declares a
    CRS, in which case DuckDB's typed geometry is returned as WKB.
    """
    if not loc_ids or not parquet_available(path):
        return pd.DataFrame()
    available = parquet_columns(path)
    if "loc_id" not in available or "geometry" not in available:
        return pd.DataFrame()
    ordinary = [column for column in _SHAPE_PARTITION_COLUMNS if column in available]
    if declared_crs:
        geometry_expression = 'ST_AsWKB("geometry") AS __geometry_wkb'
    elif parquet_geometry_type(path) in {"BLOB", "BYTEA", "VARBINARY"}:
        geometry_expression = '"geometry" AS __geometry_wkb'
    else:
        geometry_expression = '"geometry"'
    selected = ", ".join(f'"{column}"' for column in ordinary)
    # On DuckDB 2.0 one IN list prunes geometry row groups of these sorted
    # banks as tightly as per-ID BETWEEN predicates, without their per-ID cost.
    unique_ids = sorted(set(loc_ids))
    try:
        placeholders = ", ".join("?" for _ in unique_ids)
        return run_df(
            f'SELECT {selected}, {geometry_expression} FROM read_parquet(?) WHERE "loc_id" IN ({placeholders})',
            [path_to_uri(path), *unique_ids],
            raw_geoparquet=geometry_expression.startswith('"geometry" AS'),
        )
    except Exception as exc:
        if "Out of Memory" not in str(exc):
            raise
        # A few official Canadian partitions contain single 100MB+ geometry
        # cells. DuckDB's guarded 512MB runtime connection can exhaust its
        # allocation while converting an otherwise small filtered result.
        # PyArrow applies the same loc_id predicate without weakening the
        # caller's bank/partition boundary.
        return pd.read_parquet(
            path, columns=[*ordinary, "geometry"],
            filters=[("loc_id", "in", loc_ids)],
        )


def read_shape_attributes(path: Path, loc_ids: list[str]) -> pd.DataFrame:
    """Read the non-geometry attribute columns of a shape partition for loc_ids."""
    if not loc_ids or not parquet_available(path):
        return pd.DataFrame()
    available = parquet_columns(path)
    if "loc_id" not in available or "geometry" not in available:
        return pd.DataFrame()
    columns = [column for column in SHAPE_ATTRIBUTE_COLUMNS if column in available]
    rows = select_rows(path, columns=columns, in_filters={"loc_id": sorted(set(loc_ids))})
    return rows if rows is not None else pd.DataFrame()


def read_single_file_bank(path: Path, loc_ids: list[str]) -> pd.DataFrame:
    """Read a legacy/adopted bank whose polygons live in one Parquet file."""
    if not loc_ids or not parquet_available(path):
        return pd.DataFrame()
    available = parquet_columns(path)
    if "loc_id" not in available or "geometry" not in available:
        return pd.DataFrame()
    columns = [column for column in _SINGLE_FILE_BANK_COLUMNS if column in available]
    try:
        return select_rows(path, columns=columns, in_filters={"loc_id": loc_ids})
    except Exception as exc:
        message = str(exc)
        if "Unsupported type" in message and "GEOMETRY" in message:
            return read_shape_partition(path, loc_ids, declared_crs=False)
        if "Out of Memory" not in message:
            raise
        return pd.read_parquet(
            path, columns=columns, filters=[("loc_id", "in", loc_ids)],
        )


# --- compact edition history and reverse geometry stores -------------------------------


def read_compact_edition_index(path: Path, loc_ids: list[str]) -> pd.DataFrame:
    """Edition index rows (geometry hash and source attributes) for ``loc_ids``."""
    return select_rows(
        path, columns=COMPACT_EDITION_INDEX_COLUMNS, in_filters={"loc_id": loc_ids},
    )


def read_compact_patch_links(path: Path, old_hashes: Iterable[str]) -> pd.DataFrame:
    """Patch rows (codec and the newer hash each depends on) for the old hashes."""
    return select_rows(
        path, columns=_COMPACT_LINK_COLUMNS, in_filters={"old_geometry_hash": old_hashes},
    )


def read_compact_patch_payloads(path: Path, old_hashes: Iterable[str]) -> pd.DataFrame:
    """Patch rows with their payload for the old hashes."""
    return select_rows(
        path, columns=_COMPACT_PATCH_COLUMNS, in_filters={"old_geometry_hash": old_hashes},
    )


def read_compact_baseline_shapes(path: Path, geometry_hashes: Iterable[str]) -> pd.DataFrame:
    """Baseline WKB objects for the hashes."""
    return select_rows(
        path, columns=["geometry_hash", "geometry"], in_filters={"geometry_hash": geometry_hashes},
    )


def _single_row(
    path: Path, *, columns: list[str], filters: dict, raw_geoparquet: bool = False,
) -> dict | None:
    frame = select_rows(
        path, columns=columns, exact_filters=filters, limit=2, raw_geoparquet=raw_geoparquet,
    )
    if frame.empty:
        return None
    if len(frame) != 1:
        raise ValueError(f"ambiguous compact geometry row: {path.name}/{filters}")
    return frame.iloc[0].to_dict()


def read_compact_reverse_index(path: Path, loc_ids: list[str]) -> pd.DataFrame:
    """Reverse-history index rows for ``loc_ids``."""
    return select_rows(path, columns=COMPACT_REVERSE_INDEX_COLUMNS, in_filters={"loc_id": loc_ids})


def read_compact_object(path: Path, geometry_hash: str) -> dict | None:
    """The single baseline object row for a geometry hash, or None."""
    return _single_row(
        path, columns=["geometry_hash", "geometry"], filters={"geometry_hash": geometry_hash},
    )


def read_compact_reverse_patches(path: Path, old_hash: str) -> pd.DataFrame:
    """Reverse patch rows whose old geometry hash is ``old_hash``."""
    return select_rows(
        path, columns=_COMPACT_PATCH_COLUMNS, exact_filters={"old_geometry_hash": old_hash},
    )


def read_compact_runtime_override(path: Path, source_code: str, year: int) -> dict | None:
    """The runtime override geometry row for one source code and year, or None."""
    return _single_row(
        path,
        columns=["source_code", "year", "source_geometry_hash", "runtime_geometry_hash", "geometry"],
        filters={"source_code": source_code, "year": year},
        raw_geoparquet=True,
    )


# --- global Admin0 banks and factbook ---------------------------------------------------


def read_admin0_source(
    source,
    *,
    only: list[str] | None = None,
    exclude: tuple[str, ...] = (),
    loc_ids: Iterable[str] | None = None,
) -> pd.DataFrame:
    """Rows of an Admin0 bank: a local path or an in-memory published copy.

    ``only`` names the columns, otherwise every schema column except
    ``exclude`` is named in file order. ``loc_ids`` restricts the rows. A path
    is read through DuckDB. A ``BytesIO`` copy is read with PyArrow because
    published artifacts fetched as bytes have no URI DuckDB can open.
    """
    if isinstance(source, BytesIO):
        source.seek(0)
        names = list(only) if only else [n for n in pq.read_schema(source).names if n not in exclude]
        source.seek(0)
        filters = None
        if loc_ids is not None:
            filters = [("loc_id", "in", sorted({str(item) for item in loc_ids}))]
        return pd.read_parquet(source, columns=names, filters=filters)
    names = list(only) if only else [
        n for n in ordered_columns(source, raw_geoparquet=True) if n not in exclude
    ]
    return select_bank(
        source,
        names,
        in_filters=(
            {"loc_id": sorted({str(item) for item in loc_ids})} if loc_ids is not None else None
        ),
    )


def read_world_factbook(path: Path) -> pd.DataFrame:
    """The static country-context fields location info reads."""
    return select_rows(path, columns=FACTBOOK_COLUMNS)


# --- overture and overlay reads -----------------------------------------------------------


def read_overture_divisions(path: Path, admin_level: int | None = None) -> pd.DataFrame:
    """Overture division rows (exactly the fields the comparison feature reads)."""
    return select_rows(
        path,
        columns=_OVERTURE_COLUMNS,
        exact_filters={"admin_level": admin_level} if admin_level is not None else None,
        raw_geoparquet=True,
    )
