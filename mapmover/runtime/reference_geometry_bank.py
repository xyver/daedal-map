"""Resolve shape-backed reference-graph identities to their adopted banks.

Reference families do not all live in one global marine file. An identity row
names its geometry-bank directory; that bank's identity-version row names the
partition containing the shape. This module follows that stored contract and
returns the same normalized frame consumed by the existing geometry tools.
"""
from __future__ import annotations

import json
from datetime import date
from functools import lru_cache
from pathlib import Path
from typing import Any, Iterable

import pandas as pd
from pyproj import CRS, Transformer
from pyproj.exceptions import ProjError
from shapely.geometry import mapping, shape
from shapely.ops import transform as transform_geometry, unary_union
from shapely.wkb import loads as load_wkb

from ..duckdb_helpers import parquet_available, parquet_columns, path_to_uri, run_df
from ..queries.tables import select_rows
from ..paths import DATA_ROOT
from .reference_graph import identities, identity_at
from .geometry_catalog import geometry_bank_lineage
from .compact_reverse_geometry import read_compact_reverse_rows
from .compact_edition_history import read_compact_edition_history_rows


IDENTITY_VERSION_COLUMNS = ["loc_id", "geometry_partition", "shape_storage"]
DIRECT_ADMIN_PARTITION_BANKS = {"dissemination_area", "dissemination_block", "deep"}


@lru_cache(maxsize=256)
def _geoparquet_crs(path_text: str) -> CRS | None:
    """Return the declared primary-geometry CRS through the DuckDB read path.

    Geometry-bank paths are logical DATA_ROOT paths.  In hosted mode the
    corresponding file normally exists only in object storage, so opening the
    logical path with PyArrow races temporary hydration or fails outright.
    DuckDB's parquet metadata function follows the same stable local-cache or
    S3 URI selected for the actual filtered geometry query.
    """
    try:
        uri = path_to_uri(Path(path_text))
        rows = run_df(
            "SELECT value FROM parquet_kv_metadata(?) WHERE key = ? LIMIT 1",
            [uri, b"geo"],
        )
        if rows.empty:
            return None
        raw = rows.iloc[0]["value"]
        payload = json.loads(bytes(raw).decode("utf-8"))
        primary = str(payload.get("primary_column") or "geometry")
        crs_value = (payload.get("columns") or {}).get(primary, {}).get("crs")
        return CRS.from_user_input(crs_value) if crs_value else None
    except Exception:
        return None


def _parquet_geometry_type(path: Path) -> str:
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


def _safe_bank_root(value: str | None) -> Path | None:
    text = str(value or "").strip().replace("\\", "/")
    if not text or Path(text).is_absolute():
        return None
    root = (DATA_ROOT / text).resolve()
    try:
        root.relative_to(DATA_ROOT.resolve())
    except ValueError:
        return None
    return root


def _safe_partition_path(bank_root: Path, value: str | None) -> Path | None:
    text = str(value or "").strip().replace("\\", "/")
    if not text or Path(text).is_absolute() or not text.lower().endswith(".parquet"):
        return None
    path = (bank_root / text).resolve()
    try:
        path.relative_to(bank_root.resolve())
    except ValueError:
        return None
    return path


def _read_shape_partition(path: Path, loc_ids: list[str]) -> pd.DataFrame:
    if not loc_ids or not parquet_available(path):
        return pd.DataFrame()
    available = parquet_columns(path)
    if "loc_id" not in available or "geometry" not in available:
        return pd.DataFrame()
    ordinary = [
        column for column in (
            "loc_id", "name", "name_en", "name_fr", "family", "subtype",
            "source_id", "source_release", "frame_id",
            "frame_part_id", "valid_from", "valid_to", "validity_status",
        ) if column in available
    ]
    if _geoparquet_crs(str(path.resolve())) is not None:
        geometry_expression = 'ST_AsWKB("geometry") AS __geometry_wkb'
    elif _parquet_geometry_type(path) in {"BLOB", "BYTEA", "VARBINARY"}:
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


#: Non-geometry shape-partition columns the metadata read selects. Banks that
#: store per-row bboxes supply them; no polygon is selected or decoded.
SHAPE_ATTRIBUTE_COLUMNS = (
    "loc_id", "name", "name_en", "name_fr", "family", "subtype",
    "source_id", "source_release", "frame_id", "frame_part_id",
    "valid_from", "valid_to", "validity_status",
    "bbox_min_lon", "bbox_min_lat", "bbox_max_lon", "bbox_max_lat",
)


def _read_shape_attributes(path: Path, loc_ids: list[str]) -> pd.DataFrame:
    """Read the non-geometry attribute columns of a shape partition for loc_ids."""
    if not loc_ids or not parquet_available(path):
        return pd.DataFrame()
    available = parquet_columns(path)
    if "loc_id" not in available or "geometry" not in available:
        return pd.DataFrame()
    columns = [column for column in SHAPE_ATTRIBUTE_COLUMNS if column in available]
    rows = select_rows(path, columns=columns, in_filters={"loc_id": sorted(set(loc_ids))})
    return rows if rows is not None else pd.DataFrame()


def _read_single_file_bank(path: Path, loc_ids: list[str]) -> pd.DataFrame:
    """Read a legacy/adopted bank whose polygons live in one Parquet file."""
    if _geoparquet_crs(str(path.resolve())) is not None:
        # Avoid DuckDB attempting to materialize a projected GeoParquet
        # extension type directly into NumPy/Pandas.
        return _read_shape_partition(path, loc_ids)
    if not loc_ids or not parquet_available(path):
        return pd.DataFrame()
    available = parquet_columns(path)
    if "loc_id" not in available or "geometry" not in available:
        return pd.DataFrame()
    columns = [
        column for column in (
            "loc_id", "name", "name_en", "name_fr", "family", "subtype",
            "source_id", "source_release", "geometry",
        ) if column in available
    ]
    try:
        return select_rows(path, columns=columns, in_filters={"loc_id": loc_ids})
    except Exception as exc:
        message = str(exc)
        if "Unsupported type" in message and "GEOMETRY" in message:
            return _read_shape_partition(path, loc_ids)
        if "Out of Memory" not in message:
            raise
        return pd.read_parquet(
            path, columns=columns, filters=[("loc_id", "in", loc_ids)],
        )


def _direct_admin_partitions(bank_root: Path, loc_ids: list[str]) -> dict[Path, list[str]]:
    """Map deep Canada admin ids to their province-sharded Parquet banks."""
    if bank_root.name not in DIRECT_ADMIN_PARTITION_BANKS:
        return {}
    partitions: dict[Path, list[str]] = {}
    for loc_id in loc_ids:
        parts = str(loc_id).split("-")
        if len(parts) < 2 or parts[0] != "CAN" or len(parts[1]) != 2:
            continue
        partitions.setdefault(bank_root / f"CAN-{parts[1]}.parquet", []).append(loc_id)
    return partitions


def _normalized_row(
    row: dict[str, Any], identity: dict[str, Any], *, source_crs: CRS | None = None,
) -> dict[str, Any] | None:
    """Return the normalized row with its decoded GeoJSON geometry."""
    raw_wkb = row.get("__geometry_wkb")
    raw_geometry = row.get("geometry")
    try:
        if raw_wkb:
            geometry = load_wkb(bytes(raw_wkb))
        elif isinstance(raw_geometry, str):
            geometry = shape(json.loads(raw_geometry))
        elif isinstance(raw_geometry, dict):
            geometry = shape(raw_geometry)
        elif raw_geometry:
            geometry = load_wkb(bytes(raw_geometry))
        else:
            return None
    except (TypeError, ValueError, json.JSONDecodeError):
        return None
    if source_crs is not None and not source_crs.equals(CRS.from_epsg(4326)):
        try:
            transformer = Transformer.from_crs(source_crs, "EPSG:4326", always_xy=True)
            geometry = transform_geometry(transformer.transform, geometry)
        except (ValueError, TypeError, ProjError):
            return None
    if geometry.is_empty:
        return None
    min_lon, min_lat, max_lon, max_lat = geometry.bounds
    centroid = geometry.centroid
    item = _row_fields(row, identity)
    item.update({
        "centroid_lon": float(centroid.x),
        "centroid_lat": float(centroid.y),
        "bbox_min_lon": float(min_lon),
        "bbox_min_lat": float(min_lat),
        "bbox_max_lon": float(max_lon),
        "bbox_max_lat": float(max_lat),
        "has_polygon": True,
        "geometry": mapping(geometry),
    })
    return item


def _metadata_row(row: dict[str, Any], identity: dict[str, Any]) -> dict[str, Any]:
    """Return the normalized row without a geometry decode.

    Bboxes come from the partition's stored bbox columns when the bank has
    them; centroids are only known from the polygon, so they are None here.
    """
    item = _row_fields(row, identity)
    for column in ("bbox_min_lon", "bbox_min_lat", "bbox_max_lon", "bbox_max_lat"):
        value = row.get(column)
        item[column] = float(value) if value is not None and pd.notna(value) else None
    item.update({"centroid_lon": None, "centroid_lat": None, "has_polygon": True})
    return item


def _row_fields(row: dict[str, Any], identity: dict[str, Any]) -> dict[str, Any]:
    """Fields shared by the geometry and metadata normalized rows."""
    bank = str(identity.get("geometry_bank") or "").strip()
    lineage = geometry_bank_lineage(bank)
    return {
        # The graph identity is canonical. ``geometry_loc_id`` may point at an
        # immutable shape row retained under a retired identifier.
        "loc_id": identity.get("loc_id") or row.get("loc_id"),
        "name": row.get("name") or row.get("name_en") or identity.get("name"),
        "name_local": row.get("name_fr"),
        # ``family`` is the public semantic family.  Shape partitions may
        # retain a source/package implementation family (for example a
        # vintage-specific Canadian water-body family), so it must not
        # override the graph's reviewed geography-family classification.
        "family": (
            identity.get("geography_family")
            or row.get("geography_family")
            or identity.get("family")
            or row.get("family")
        ),
        "subtype": row.get("subtype") or identity.get("subtype") or identity.get("source_native_subtype"),
        "source_native_subtype": identity.get("source_native_subtype"),
        "admin_level": identity.get("admin_level"),
        "parent_id": identity.get("parent_loc_id"),
        "source_id": row.get("source_id") or identity.get("native_id"),
        "source_system": identity.get("source_system"),
        "source_vintage": identity.get("source_vintage") or row.get("source_release"),
        "geometry_vintage": identity.get("source_vintage") or row.get("source_release"),
        "geometry_source": identity.get("source_system"),
        "bank_id": bank,
        "lineage": lineage,
        "frame_id": row.get("frame_id") or identity.get("frame_id"),
        "frame_part_id": row.get("frame_part_id"),
        "valid_from": row.get("valid_from") or identity.get("valid_from"),
        "valid_to": row.get("valid_to") or identity.get("valid_to"),
        "validity_status": row.get("validity_status"),
    }


def _merge_frame_parts(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Return one rendered row per logical loc/frame selection.

    Geometry rows union their parts; metadata rows (no ``geometry`` key) union
    only the stored bboxes.
    """
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for row in rows:
        key = (str(row.get("loc_id") or ""), str(row.get("frame_id") or ""))
        grouped.setdefault(key, []).append(row)
    merged: list[dict[str, Any]] = []
    for parts in grouped.values():
        item = dict(parts[0])
        item["frame_part_count"] = len(parts)
        if len(parts) > 1:
            item["frame_part_id"] = None
            if "geometry" in item:
                geometry = unary_union([shape(part["geometry"]) for part in parts])
                min_lon, min_lat, max_lon, max_lat = geometry.bounds
                centroid = geometry.centroid
                item.update({
                    "geometry": mapping(geometry),
                    "centroid_lon": float(centroid.x), "centroid_lat": float(centroid.y),
                    "bbox_min_lon": float(min_lon), "bbox_min_lat": float(min_lat),
                    "bbox_max_lon": float(max_lon), "bbox_max_lat": float(max_lat),
                })
            else:
                for low, high in (("bbox_min_lon", "bbox_max_lon"), ("bbox_min_lat", "bbox_max_lat")):
                    lows = [part[low] for part in parts if part.get(low) is not None]
                    highs = [part[high] for part in parts if part.get(high) is not None]
                    item[low] = min(lows) if len(lows) == len(parts) else None
                    item[high] = max(highs) if len(highs) == len(parts) else None
        merged.append(item)
    return merged


def _graph_bank_requests(
    requested: list[str], as_of: date | None,
) -> tuple[dict[Path, list[str]], dict[Path, dict[str, list[dict[str, Any]]]]]:
    """Group requested ids by the shape bank their graph identity names."""
    from mapmover.mcp_execution import mark_mcp_stage

    mark_mcp_stage("family_graph_identity")
    identity_rows = (
        [row for loc_id in requested if (row := identity_at(loc_id, as_of)) is not None]
        if as_of is not None else identities(requested)
    )
    by_id = {
        str(row.get("loc_id")): row
        for row in identity_rows
        if row.get("has_shape") is True and row.get("geometry_bank")
    }
    by_bank: dict[Path, list[str]] = {}
    bank_identities: dict[Path, dict[str, list[dict[str, Any]]]] = {}
    for loc_id in requested:
        identity_row = by_id.get(loc_id) or {}
        bank_root = _safe_bank_root(identity_row.get("geometry_bank"))
        if bank_root is not None:
            geometry_loc_id = str(identity_row.get("geometry_loc_id") or loc_id).strip()
            if not geometry_loc_id:
                geometry_loc_id = loc_id
            by_bank.setdefault(bank_root, []).append(geometry_loc_id)
            bank_identities.setdefault(bank_root, {}).setdefault(
                geometry_loc_id, [],
            ).append(identity_row)
    return by_bank, bank_identities


def _collect_graph_rows(
    by_bank: dict[Path, list[str]],
    bank_identities: dict[Path, dict[str, list[dict[str, Any]]]],
    *,
    with_geometry: bool,
) -> list[dict[str, Any]]:
    """Read every bank's shape rows; ``with_geometry=False`` never touches a polygon."""
    from mapmover.mcp_execution import mark_mcp_stage, record_mcp_file

    mark_mcp_stage("family_graph_shape_partitions")
    normalized: list[dict[str, Any]] = []

    def add_rows(shape_rows, by_geometry_id, *, source_crs=None, frame_filtered=True):
        for row in shape_rows.to_dict("records"):
            for identity_row in by_geometry_id.get(str(row.get("loc_id")), []):
                if frame_filtered:
                    selected_frame = str(identity_row.get("frame_id") or "")
                    if selected_frame and str(row.get("frame_id") or "") != selected_frame:
                        continue
                if with_geometry:
                    item = _normalized_row(row, identity_row, source_crs=source_crs)
                else:
                    item = _metadata_row(row, identity_row)
                if item is not None:
                    normalized.append(item)

    def read_file_bank(path: Path, ids: list[str]) -> pd.DataFrame:
        if with_geometry:
            return _read_single_file_bank(path, ids)
        return _read_shape_attributes(path, ids)

    def read_partition(path: Path, ids: list[str]) -> pd.DataFrame:
        if with_geometry:
            return _read_shape_partition(path, ids)
        return _read_shape_attributes(path, ids)

    def partition_crs(path: Path) -> CRS | None:
        return _geoparquet_crs(str(path.resolve())) if with_geometry else None

    for bank_root, bank_ids in by_bank.items():
        bank_ids = list(dict.fromkeys(bank_ids))
        identities_by_geometry_id = bank_identities[bank_root]
        if bank_root.suffix.lower() == ".parquet":
            record_mcp_file(bank_root)
            add_rows(
                read_file_bank(bank_root, bank_ids), identities_by_geometry_id,
                source_crs=partition_crs(bank_root),
            )
            continue
        direct_partitions = _direct_admin_partitions(bank_root, bank_ids)
        if direct_partitions:
            for partition, partition_ids in direct_partitions.items():
                record_mcp_file(partition)
                add_rows(
                    read_file_bank(partition, partition_ids), identities_by_geometry_id,
                    source_crs=partition_crs(partition),
                )
            continue
        versions_path = bank_root / "identity_versions.parquet"
        record_mcp_file(versions_path)
        version_rows = select_rows(
            versions_path,
            columns=IDENTITY_VERSION_COLUMNS,
            in_filters={"loc_id": bank_ids},
        )
        if version_rows is None or version_rows.empty:
            continue
        partitions: dict[Path, list[str]] = {}
        compact_ids: list[str] = []
        compact_edition_ids: list[str] = []
        for row in version_rows.to_dict("records"):
            if str(row.get("shape_storage") or "").strip() == "compact_reverse_wkb":
                compact_ids.append(str(row.get("loc_id")))
                continue
            if str(row.get("shape_storage") or "").strip() == "compact_edition_history_v1":
                compact_edition_ids.append(str(row.get("loc_id")))
                continue
            partition = _safe_partition_path(bank_root, row.get("geometry_partition"))
            if partition is not None and str(row.get("shape_storage") or "").strip() != "identity_only":
                partitions.setdefault(partition, []).append(str(row.get("loc_id")))
        # Compact banks store polygons as reverse deltas; their metadata comes
        # from the graph identity, so a metadata read decodes nothing.
        if compact_ids:
            shape_rows = (
                read_compact_reverse_rows(bank_root, compact_ids) if with_geometry
                else pd.DataFrame({"loc_id": compact_ids})
            )
            add_rows(shape_rows, identities_by_geometry_id, frame_filtered=False)
        if compact_edition_ids:
            shape_rows = (
                read_compact_edition_history_rows(bank_root, compact_edition_ids) if with_geometry
                else pd.DataFrame({"loc_id": compact_edition_ids})
            )
            add_rows(shape_rows, identities_by_geometry_id, frame_filtered=False)
        for partition, partition_ids in partitions.items():
            record_mcp_file(partition)
            add_rows(
                read_partition(partition, partition_ids), identities_by_geometry_id,
                source_crs=partition_crs(partition),
            )
    return normalized


def _finish_graph_frame(
    normalized: list[dict[str, Any]], columns: list[str] | None,
) -> pd.DataFrame:
    frame = pd.DataFrame(_merge_frame_parts(normalized))
    if frame.empty:
        return pd.DataFrame(columns=columns or [])
    if columns:
        keep = [column for column in columns if column in frame.columns]
        if "loc_id" not in keep:
            keep.insert(0, "loc_id")
        return frame[keep].copy()
    return frame


def load_reference_graph_geometry(
    loc_ids: Iterable[str],
    *,
    columns: list[str] | None = None,
    as_of: date | None = None,
) -> pd.DataFrame:
    """Load shapes for graph identities whose bank owns a shape partition.

    Every row carries a decoded GeoJSON ``geometry``. Callers that need only
    attributes use ``load_reference_graph_metadata``.
    """
    requested = list(dict.fromkeys(str(item).strip() for item in loc_ids if str(item).strip()))
    if not requested:
        return pd.DataFrame(columns=columns or [])
    by_bank, bank_identities = _graph_bank_requests(requested, as_of)
    return _finish_graph_frame(
        _collect_graph_rows(by_bank, bank_identities, with_geometry=True), columns,
    )


def load_reference_graph_metadata(
    loc_ids: Iterable[str],
    *,
    columns: list[str] | None = None,
    as_of: date | None = None,
) -> pd.DataFrame:
    """Load the same graph-identity rows as the geometry read, without shapes.

    No polygon column is selected or decoded. Rows carry the identity and
    shape-partition attributes; bbox values come from banks that store them,
    and ``centroid_lon``/``centroid_lat`` are None because a centroid exists
    only in the polygon.
    """
    requested = list(dict.fromkeys(str(item).strip() for item in loc_ids if str(item).strip()))
    if not requested:
        return pd.DataFrame(columns=columns or [])
    by_bank, bank_identities = _graph_bank_requests(requested, as_of)
    return _finish_graph_frame(
        _collect_graph_rows(by_bank, bank_identities, with_geometry=False), columns,
    )


def load_routed_family_geometry(candidate_rows: list[dict[str, Any]]) -> pd.DataFrame:
    """Read exact shapes from a release-pinned family point index.

    The index already carries the graph identity and exact partition route, so
    this path never performs graph discovery or probes unrelated shape banks.
    """
    if not candidate_rows:
        return pd.DataFrame()
    from mapmover.mcp_execution import record_mcp_file
    by_path: dict[Path, dict[str, list[dict[str, Any]]]] = {}
    root = DATA_ROOT.resolve()
    for identity in candidate_rows:
        relative = Path(str(identity.get("shape_path") or "").replace("\\", "/"))
        if relative.is_absolute() or ".." in relative.parts or relative.suffix != ".parquet":
            raise ValueError("Invalid family point shape route")
        path = (DATA_ROOT / relative).resolve()
        if not path.is_relative_to(root):
            raise ValueError("Family point shape route leaves the data root")
        geometry_id = str(identity.get("geometry_loc_id") or identity.get("loc_id") or "").strip()
        if not geometry_id:
            raise ValueError("Family point identity has no geometry loc_id")
        by_path.setdefault(path, {}).setdefault(geometry_id, []).append(identity)
    normalized: list[dict[str, Any]] = []
    for path, identities_by_geometry_id in by_path.items():
        if not parquet_available(path):
            raise FileNotFoundError(f"Family point shape route is unavailable: {path}")
        record_mcp_file(path)
        rows = _read_shape_partition(path, sorted(identities_by_geometry_id))
        source_crs = _geoparquet_crs(str(path))
        for row in rows.to_dict("records"):
            for identity in identities_by_geometry_id.get(str(row.get("loc_id")), []):
                selected_frame = str(identity.get("frame_id") or "")
                if selected_frame and str(row.get("frame_id") or "") != selected_frame:
                    continue
                identity_row = dict(identity)
                identity_row["geography_family"] = identity_row.get("family")
                item = _normalized_row(row, identity_row, source_crs=source_crs)
                if item is not None:
                    normalized.append(item)
    return pd.DataFrame(_merge_frame_parts(normalized))
