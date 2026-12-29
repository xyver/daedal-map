"""Predicate-first exact global Admin0 point resolution."""
from __future__ import annotations

import logging
import threading
from typing import Any, Iterable

import pandas as pd
from shapely.geometry import Point
from shapely.wkb import loads as load_wkb

from ..paths import GEOMETRY_DIR
from ..duckdb_helpers import is_cloud_mode, parquet_available
from .geometry_catalog import load_geometry_catalog
from .geometry_storage_layout import catalog_artifact_path, global_admin0_point_path
from ..queries.points import (
    read_bbox_candidates_for_points,
    read_hash_sharded_rows,
    read_rows_by_ids,
)
from .admin_spine_query import _geometry_review

logger = logging.getLogger(__name__)
_CACHE_LOCK = threading.Lock()
_CACHE_SIGNATURE: tuple[str, str] | None = None
_CACHE_LAYOUT: dict[str, Any] | None = None


def clear_global_admin0_query_cache() -> None:
    global _CACHE_SIGNATURE, _CACHE_LAYOUT
    with _CACHE_LOCK:
        _CACHE_SIGNATURE = None
        _CACHE_LAYOUT = None


def _active_layout() -> dict[str, Any] | None:
    global _CACHE_SIGNATURE, _CACHE_LAYOUT
    catalog = load_geometry_catalog()
    layout = (catalog.get("runtime_query_layouts") or {}).get("global_admin0_point")
    if not isinstance(layout, dict):
        return None
    signature = (
        str(catalog.get("catalog_fingerprint") or catalog.get("generated_at") or ""),
        str(layout.get("source_fingerprint") or ""),
    )
    with _CACHE_LOCK:
        if signature == _CACHE_SIGNATURE:
            return _CACHE_LAYOUT
    if (
        layout.get("representation") != "full"
        or layout.get("authoritative_for_containment") is not True
    ):
        return None
    point_bank = global_admin0_point_path(
        GEOMETRY_DIR.parent, layout.get("point_bank"), cloud_mode=is_cloud_mode(),
    )
    component_bbox_index = catalog_artifact_path(
        GEOMETRY_DIR.parent, layout.get("component_bbox_index"),
    )
    if layout.get("layout_id") == "global_admin0_point_query_v3" and (
        point_bank is None or component_bbox_index is None
        or not parquet_available(component_bbox_index)
    ):
        return None
    shard_count = int(layout.get("shard_count") or 0)
    bbox_index = catalog_artifact_path(GEOMETRY_DIR.parent, layout.get("bbox_index"))
    point_shards = {
        str(shard): path
        for shard, record in (layout.get("point_shards") or {}).items()
        if (path := catalog_artifact_path(GEOMETRY_DIR.parent, record)) is not None
    }
    value = None
    if point_bank is not None:
        value = {
            "layout_id": layout.get("layout_id"),
            "point_bank": point_bank,
            **({"component_bbox_index": component_bbox_index}
               if component_bbox_index is not None else {}),
        }
    elif (
        layout.get("shard_function") == "sha256_mod"
        and bbox_index is not None
        and shard_count > 0
        and len(point_shards) == shard_count
    ):
        value = {
            "layout_id": layout.get("layout_id"),
            "bbox_index": bbox_index,
            "point_shards": point_shards,
            "shard_count": shard_count,
        }
    with _CACHE_LOCK:
        _CACHE_SIGNATURE = signature
        _CACHE_LAYOUT = value
    return value


def resolve_global_admin0_query_points(
    points: Iterable[dict[str, Any]],
) -> list[pd.Series | None] | None:
    """Resolve points against Full-derived shards, or return None for fallback.

    MCP_UPGRADE_REMOVE: remove the None fallback signal once every supported
    release requires the compact Admin0 index; stale indexes must fail closed.
    """
    point_items = list(points)
    from ..mcp_execution import mark_mcp_stage, record_mcp_artifact_io, record_mcp_file

    mark_mcp_stage("point_global_layout")
    layout = _active_layout()
    if layout is None:
        return None
    try:
        candidate_path = (layout.get("component_bbox_index")
                          or layout.get("point_bank") or layout["bbox_index"])
        record_mcp_file(candidate_path)
        mark_mcp_stage(
            "point_global_component_bbox_candidates"
            if layout.get("component_bbox_index") else "point_global_bbox_candidates"
        )
        bbox = read_bbox_candidates_for_points(
            candidate_path, point_items,
            columns=["candidate_id"] if layout.get("component_bbox_index") else
                    ["candidate_id", "loc_id", "name", "source_kind", "area_sq_degrees"],
        )
        candidate_ids = set(bbox["candidate_id"].astype(str)) if not bbox.empty else set()
        record_mcp_artifact_io("point_global_candidate_ids", len(candidate_ids))
        exact_columns = [
            "loc_id", "name", "source_kind", "area_sq_degrees", "geometry_wkb",
            "bbox_min_lon", "bbox_min_lat", "bbox_max_lon", "bbox_max_lat",
        ]
        mark_mcp_stage("point_global_exact_shapes")
        if candidate_ids:
            if layout.get("point_bank"):
                record_mcp_file(layout["point_bank"])
            else:
                for path in layout["point_shards"].values():
                    record_mcp_file(path)
        exact = (
            read_rows_by_ids(
                layout["point_bank"], candidate_ids,
                id_column="candidate_id", columns=exact_columns,
            )
            if layout.get("point_bank") else
            read_hash_sharded_rows(
                layout["point_shards"], candidate_ids,
                shard_count=layout["shard_count"],
                id_column="candidate_id", columns=exact_columns,
            )
        )
    except Exception:
        logger.warning("Global Admin0 point-query layout failed; using Full CSV fallback", exc_info=True)
        return None

    rows_by_id = {
        str(row.get("candidate_id")): row
        for row in exact.to_dict("records")
    }
    geometries: dict[str, Any] = {}
    mark_mcp_stage("point_global_shape_cover")
    for candidate_id, row in rows_by_id.items():
        try:
            geometries[candidate_id] = load_wkb(bytes(row["geometry_wkb"]))
        except Exception:
            continue

    candidates_by_position: dict[int, set[str]] = {}
    for row in bbox.to_dict("records"):
        candidates_by_position.setdefault(int(row["point_position"]), set()).add(str(row["candidate_id"]))

    results: list[pd.Series | None] = []
    for position, item in enumerate(point_items):
        try:
            point = Point(float(item["lon"]), float(item["lat"]))
        except (KeyError, TypeError, ValueError):
            results.append(None)
            continue
        matches: list[tuple[float, str, str, dict[str, Any]]] = []
        for candidate_id in sorted(candidates_by_position.get(position, set())):
            row = rows_by_id.get(candidate_id)
            geometry = geometries.get(candidate_id)
            if row is None or geometry is None or not geometry.covers(point):
                continue
            matches.append((
                float(row.get("area_sq_degrees") or geometry.area),
                str(row.get("loc_id") or ""),
                candidate_id,
                row,
            ))
        if not matches:
            results.append(None)
            continue
        selected = min(matches, key=lambda value: value[:3])[3]
        geometry_review = _geometry_review({0: [match[1] for match in matches]})
        results.append(pd.Series({
            "loc_id": selected.get("loc_id"),
            "name": selected.get("name") or selected.get("loc_id"),
            "admin_level": 0,
            "source_system": selected.get("source_kind"),
            **({"geometry_review": geometry_review} if geometry_review else {}),
        }))
    return results


def _south_pole_result(coordinate, layout):
    """A geographic pole has no unique longitude. Do not infer a sector from a planar seam."""
    available = any(row.get("country_code") == "ATA" and row.get("geometry_status") == "available"
                    for row in load_geometry_catalog().get("global_admin_baseline") or [])
    if not available:
        return {"point": coordinate, "error": {"code": "no_point_overlap",
                "message": "The geographic South Pole is in Antarctica. This Global catalog has no available ATA identity."}}
    country = {"loc_id": "ATA", "name": "Antarctica"}
    selected = {**country, "admin_level": 0, "family": "administrative",
                "match_method": "geographic_south_pole",
                "scope_note": "Geographic South Pole. All longitudes meet here. Only Antarctica is identified."}
    return {"point": coordinate, "country": country, "matched": selected, "stack": [selected],
            "deepest_resolved_loc_id": "ATA", "deepest_resolved_admin_level": 0,
            "deepest_resolved_family": "administrative", "resolution_family": "administrative",
            "query_layout": layout}


def resolve_global_scope_points(points: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Resolve the selected Global Admin0-2 layout, or the active Admin0 predecessor."""
    point_items = list(points)
    from .global_admin_shallow_query import resolve_global_admin_shallow_points

    shallow = resolve_global_admin_shallow_points(point_items)
    if shallow is not None:
        return shallow
    matches = resolve_global_admin0_query_points(point_items)
    if matches is None:
        return [{"point": {"lon": float(point["lon"]), "lat": float(point["lat"])},
                 "error": {"code": "selected_scope_unavailable",
                           "message": "The selected Global point query layout is unavailable; no other scope was searched"}}
                for point in point_items]
    results: list[dict[str, Any]] = []
    for point, match in zip(point_items, matches):
        coordinate = {"lon": float(point["lon"]), "lat": float(point["lat"])}
        if coordinate["lat"] == -90:
            results.append(_south_pole_result(coordinate, "global_admin0_point"))
            continue
        if match is None:
            results.append({"point": coordinate, "error": {
                "code": "no_point_overlap", "message": "No Global administrative polygon covers this point. For an ocean point, try scope_id=MARINE with family=water_body or family=maritime_zone, depending on the feature you need."
            }})
            continue
        loc_id = str(match.get("loc_id") or "")
        name = str(match.get("name") or loc_id)
        selected = {"loc_id": loc_id, "name": name, "admin_level": 0, "family": "administrative"}
        results.append({
            "point": coordinate,
            "country": {"loc_id": loc_id, "name": name},
            "matched": selected,
            "stack": [selected],
            "deepest_resolved_loc_id": loc_id,
            "deepest_resolved_admin_level": 0,
            "deepest_resolved_family": "administrative",
            "resolution_family": "administrative",
            "query_layout": "global_admin0_point",
        })
    return results


def load_global_admin0_identities(loc_ids: Iterable[str]) -> dict[str, pd.Series]:
    """Use the same release-owned country names as every Display consumer."""
    from .global_admin0_display import load_global_identity_rows
    wanted = {str(value).strip().upper() for value in loc_ids if str(value).strip()}
    rows = load_global_identity_rows(wanted).assign(admin_level=0)
    return {str(row["loc_id"]): pd.Series(row) for row in rows.to_dict("records")}


def load_global_admin0_geometries(loc_ids: Iterable[str]) -> pd.DataFrame | None:
    """Read exact Full-derived Admin0 polygons by loc_id from selected shards.

    MCP_UPGRADE_REMOVE: remove the None fallback signal after compact Admin0
    shape coverage and local/hosted callers pass the release parity gate.
    """
    layout = _active_layout()
    if layout is None:
        return None
    wanted = {str(value).strip().upper() for value in loc_ids if str(value).strip()}
    if not wanted:
        return pd.DataFrame()
    try:
        index_rows = read_rows_by_ids(
            layout.get("point_bank") or layout["bbox_index"],
            wanted,
            id_column="loc_id",
            columns=["candidate_id", "name", "source_kind", "area_sq_degrees"],
        )
        candidate_ids = set(index_rows["candidate_id"].astype(str)) if not index_rows.empty else set()
        exact_columns = [
            "loc_id", "name", "source_kind", "area_sq_degrees", "geometry_wkb",
            "bbox_min_lon", "bbox_min_lat", "bbox_max_lon", "bbox_max_lat",
        ]
        exact = (
            read_rows_by_ids(
                layout["point_bank"], candidate_ids,
                id_column="candidate_id", columns=exact_columns,
            )
            if layout.get("point_bank") else
            read_hash_sharded_rows(
                layout["point_shards"], candidate_ids,
                shard_count=layout["shard_count"],
                id_column="candidate_id", columns=exact_columns,
            )
        )
    except Exception:
        logger.warning("Global Admin0 exact shape lookup failed; using Full CSV fallback", exc_info=True)
        return None
    if exact.empty:
        return exact
    # Overlap overrides can intentionally publish more than one candidate for
    # one loc_id. Match point resolution by selecting the smallest exact area.
    selected = (
        exact.sort_values(["loc_id", "area_sq_degrees", "candidate_id"])
        .drop_duplicates(subset=["loc_id"], keep="first")
        .rename(columns={"geometry_wkb": "geometry", "source_kind": "source_system"})
        .copy()
    )
    selected["admin_level"] = 0
    selected["has_polygon"] = True
    return selected.reset_index(drop=True)


def load_global_admin0_bounds(loc_ids: Iterable[str]) -> pd.DataFrame | None:
    """Return conservative bounds covering every selected candidate per ID."""
    layout = _active_layout()
    if layout is None:
        return None
    columns = ["bbox_min_lon", "bbox_min_lat", "bbox_max_lon", "bbox_max_lat"]
    rows = read_rows_by_ids(
        layout.get("point_bank") or layout["bbox_index"], loc_ids,
        id_column="loc_id", columns=columns,
    )
    if rows.empty:
        return rows
    if rows[columns].isna().any().any():
        return None
    return rows.groupby("loc_id", as_index=False).agg(
        {column: "min" if offset < 2 else "max" for offset, column in enumerate(columns)},
    )
