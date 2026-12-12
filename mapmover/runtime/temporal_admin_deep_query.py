"""Selected-edition deep Admin Detail queries within one Admin 1 owner."""
from __future__ import annotations

import hashlib
import json
from functools import lru_cache
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from shapely import from_wkb
from shapely.geometry import Point, box
from shapely.ops import transform

from ..duckdb_helpers import is_cloud_mode
from ..mcp_execution import mark_mcp_stage
from ..paths import DATA_ROOT
from .bbox_geometry import _AREA_TRANSFORM, MAX_BBOX_CANDIDATES, overlap_percentages, rectangle_bounds
from .detail_temporal_mcp import selected
from .detail_temporal_release import AsOfBeforeCoverage, read_shape, read_bbox_shapes, select_edition
from .geometry_catalog import load_geometry_catalog
from .published_artifacts import read_artifact_bytes, relative_data_path
from .temporal_admin_point_query import _presented_name, resolve_bbox as resolve_shallow_bbox, resolve_points as resolve_shallow_points


def _catalog_deep_index(country: str) -> tuple[str, str] | None:
    for profile in load_geometry_catalog().get("country_profiles") or []:
        if str(profile.get("country_code") or "").upper() == country:
            spec = profile.get("temporal_deep_index") or {}
            if spec:
                return str(spec.get("path") or ""), str(spec.get("sha256") or "")
    return None


def _artifact(path: Path) -> bytes:
    if is_cloud_mode():
        return read_artifact_bytes(relative_data_path(path, data_root=DATA_ROOT), lane="active")
    return path.read_bytes()


@lru_cache(maxsize=12)
def _open_owner_index(relative: str, expected_sha: str, source_sha: str,
                      country: str, owner: str) -> pd.DataFrame:
    base = DATA_ROOT.resolve(strict=not is_cloud_mode())
    manifest_path = (base / relative).resolve(strict=not is_cloud_mode())
    if not manifest_path.is_relative_to(base) or manifest_path.name != "manifest.json":
        raise ValueError("unsafe temporal deep index path")
    raw = _artifact(manifest_path)
    if hashlib.sha256(raw).hexdigest() != expected_sha:
        raise ValueError("selected temporal deep index manifest drift")
    manifest = json.loads(raw)
    if (manifest.get("contract") != "temporal_admin_deep_index_v1"
            or manifest.get("status") != "PASS"
            or manifest.get("source_temporal_manifest_sha256") != source_sha
            or manifest.get("unit") != country):
        raise ValueError("selected temporal deep index source differs")
    members = (manifest.get("partitions") or {}).get(owner)
    if not members:
        raise ValueError(f"selected {country} release has no temporal deep partition for {owner}")
    frames = []
    for member in members:
        path = (manifest_path.parent / str(member.get("path") or "")).resolve(strict=not is_cloud_mode())
        if (not path.is_relative_to(manifest_path.parent)
                or not str(member.get("path") or "").startswith(f"deep/admin_1_loc_id={owner}/")):
            raise ValueError("temporal deep index member escapes owner partition")
        data = _artifact(path)
        if hashlib.sha256(data).hexdigest() != member.get("sha256"):
            raise ValueError("selected temporal deep index bytes drift")
        table = pq.read_table(pa.BufferReader(data))
        if table.num_rows != member.get("rows"):
            raise ValueError("temporal deep index member row count differs")
        frames.append(table.to_pandas())
    frame = pd.concat(frames, ignore_index=True)
    if (not set(frame.admin_level).issubset({4, 5})
            or frame[["bbox_min_lon", "bbox_min_lat", "bbox_max_lon", "bbox_max_lat"]].isnull().any().any()):
        raise ValueError("temporal deep index owner or bounds differ")
    return frame


def _context(country: str, owner: str):
    match = selected(country)
    spec = _catalog_deep_index(country)
    if match is None or spec is None:
        raise ValueError(f"selected {country} release has no temporal deep index")
    release, declaration = match
    index = _open_owner_index(spec[0], spec[1], declaration["sha256"], country, owner)
    return release, index


def _link_returned_parents(rows, source_years, geometries, parent_field):
    """Bind mixed-edition rows only when a returned parent covers the whole child."""
    by_level = {}
    for row in rows:
        by_level.setdefault(row["admin_level"], []).append(row)
    for row in rows:
        level = row["admin_level"]
        source_parent = row.get(parent_field)
        parent_year = source_years.get(str(level - 1))
        if not source_parent or not parent_year or parent_year == row.get("source_year"):
            continue
        parents = by_level.get(level - 1, [])
        if any(parent["loc_id"] == source_parent for parent in parents):
            continue
        row["source_parent_loc_id"] = source_parent
        child = geometries.get(row["loc_id"])
        if child is None or not child.is_valid:
            row["parent_link_status"] = "source_parent_not_in_result"
            continue
        verified = [parent["loc_id"] for parent in parents
                    if parent["loc_id"] in geometries and geometries[parent["loc_id"]].is_valid
                    and geometries[parent["loc_id"]].covers(child)]
        if len(verified) == 1:
            row[parent_field] = verified[0]
            row["parent_link_status"] = "selected_parent_contains_shape"
        else:
            row["parent_link_status"] = "source_parent_not_in_result"


def resolve_points(country: str, owner: str, points: list[dict[str, Any]], *,
                   as_of: str, target_admin_level: int | None = None) -> list[dict[str, Any]]:
    upper = resolve_shallow_points(country, points, as_of=as_of)
    if all(row.get("error") for row in upper):
        return upper
    release, index = _context(country, owner)
    try:
        editions = {level: select_edition(release, level, as_of=as_of) for level in (4, 5)
                    if target_admin_level is None or level <= target_admin_level}
    except AsOfBeforeCoverage as exc:
        return [{"country": country, "point": row["point"], "as_of": as_of, "error": exc.error} if not row.get("error")
                else row for row in upper]
    slices = {level: index.loc[(index.admin_level == level) & (index.source_year == edition["source_year"])]
              for level, edition in editions.items()}
    results = []
    shape_cache: dict[tuple[int, int, str], dict] = {}
    parent_geometries = {}
    for point_row, shallow in zip(points, upper):
        if shallow.get("error"):
            results.append(shallow)
            continue
        if shallow.get("deep_scope_loc_id") != owner:
            results.append({"country": country, "point": {"lon": float(point_row["lon"]), "lat": float(point_row["lat"])},
                            "error": {"code": "selected_scope_no_match", "message": "Point is not inside the selected historical Admin 1 owner"},
                            "as_of": as_of})
            continue
        lon, lat = float(point_row["lon"]), float(point_row["lat"])
        point = Point(lon, lat)
        stack = list(shallow["stack"])
        geometries = {}
        review = list((shallow.get("geometry_review") or {}).get("issues") or [])
        for level, rows in slices.items():
            candidates = rows.loc[(rows.bbox_min_lon <= lon) & (rows.bbox_max_lon >= lon)
                                  & (rows.bbox_min_lat <= lat) & (rows.bbox_max_lat >= lat)]
            if len(candidates) > 32:
                raise ValueError(f"temporal Admin {level} envelope is insufficiently selective")
            matches = []
            for loc_id in candidates.loc_id:
                key = level, editions[level]["source_year"], str(loc_id)
                if key not in shape_cache:
                    try:
                        shape_cache[key] = read_shape(release, level, str(loc_id), as_of=as_of,
                                                      include_spatial_metadata=False)
                    except KeyError:
                        continue
                shape = shape_cache.get(key)
                if shape is not None and from_wkb(shape["geometry"]).covers(point):
                    matches.append(shape)
            if len(matches) > 1:
                review.append({"admin_level": level, "reason": "multiple_exact_matches",
                               "loc_ids": sorted(row["loc_id"] for row in matches)})
            if matches:
                chosen = sorted(matches, key=lambda row: row["loc_id"])[0]
                geometries[chosen["loc_id"]] = from_wkb(chosen["geometry"])
                previous = next((row for row in stack if row["admin_level"] == level - 1), None)
                if (previous and previous["loc_id"] != chosen["parent_loc_id"]
                        and previous["source_year"] != chosen["source_year"]
                        and previous["loc_id"] not in geometries):
                    parent_id = previous["loc_id"]
                    if parent_id not in parent_geometries:
                        parent = read_shape(release, level - 1, parent_id, as_of=as_of,
                                            include_spatial_metadata=False)
                        parent_geometries[parent_id] = from_wkb(parent["geometry"])
                    geometries[parent_id] = parent_geometries[parent_id]
                stack.append({"loc_id": chosen["loc_id"], "admin_level": level,
                              **_presented_name(chosen, country), "parent_id": chosen["parent_loc_id"],
                              "source_year": chosen["source_year"], "source_edition": chosen["source_edition"],
                              "geometry_hash": chosen["geometry_hash"]})
        source_years = {str(row["admin_level"]): row["source_year"] for row in stack}
        _link_returned_parents(stack, source_years, geometries, "parent_id")
        results.append({"country": country, "point": {"lon": lon, "lat": lat},
                        "matched": stack[-1], "stack": stack, "deep_scope_loc_id": owner,
                        "deepest_resolved_family": "administrative",
                        "shallow_loc_id": owner, "resolution_mode": "selected_source_edition_exact",
                        "as_of": as_of, "query_layout": "country_admin_spine_temporal_deep",
                        "selected_source_years": source_years,
                        **({"geometry_review": {"issues": review}} if review else {})})
    return results


def resolve_bbox(country: str, owner: str, corners: list[dict[str, Any]], *, as_of: str) -> dict[str, Any]:
    mark_mcp_stage("temporal_deep_bbox_index")
    release, index = _context(country, owner)
    west, south, east, north = rectangle_bounds(corners)
    viewport = transform(_AREA_TRANSFORM, box(west, south, east, north))
    if viewport.area <= 0:
        raise ValueError("viewport has zero projected area")
    # Require the owner to exist in the selected source edition, even if its
    # latest-layout identifier happens to be the same.
    mark_mcp_stage("temporal_deep_bbox_owner")
    try:
        owner_shape = read_shape(release, 1, owner, as_of=as_of, include_spatial_metadata=False)
    except KeyError:
        return {"error": {"code": "selected_scope_unavailable", "message": "Admin 1 owner is absent from the selected source edition"}}
    mark_mcp_stage("temporal_deep_bbox_shallow")
    geometries = {}
    shallow = resolve_shallow_bbox(country, corners, as_of=as_of, owner=owner, owner_shape=owner_shape,
                                   matched_geometries=geometries)
    if shallow.get("error"):
        return shallow
    matches = [row for rows in shallow["matches_by_admin_level"].values() for row in rows]
    candidate_count = len(matches)
    editions = {level: select_edition(release, level, as_of=as_of) for level in (4, 5)}
    for level, edition in editions.items():
        rows = index.loc[(index.admin_level == level) & (index.source_year == edition["source_year"])]
        candidates = rows.loc[(rows.bbox_min_lon < east) & (rows.bbox_max_lon > west)
                              & (rows.bbox_min_lat < north) & (rows.bbox_max_lat > south)]
        candidate_count += len(candidates)
        if candidate_count > MAX_BBOX_CANDIDATES:
            return {"error": {"code": "bbox_too_broad", "message": "Viewport intersects too many country admin candidates; zoom in"},
                    "candidate_limit": MAX_BBOX_CANDIDATES}
        mark_mcp_stage(f"temporal_deep_bbox_admin_{level}")
        for shape in read_bbox_shapes(release, level, list(candidates.loc_id), as_of=as_of):
            geometry = from_wkb(shape["geometry"])
            percentages = overlap_percentages(geometry, viewport)
            if percentages is None:
                continue
            geometries[shape["loc_id"]] = geometry
            matches.append({"loc_id": shape["loc_id"], **_presented_name(shape, country),
                            "admin_level": level, "parent_loc_id": shape["parent_loc_id"],
                            "source_year": shape["source_year"], "source_edition": shape["source_edition"],
                            "geometry_hash": shape["geometry_hash"], **percentages})
    matches.sort(key=lambda row: (-row["intersection_over_union_pct"],
                                  -row["view_coverage_pct"], row["loc_id"]))
    by_level = {str(level): [row for row in matches if row["admin_level"] == level][:5]
                for level in range(1, 6)}
    source_years = {**shallow["selected_source_years"],
                    **{str(level): edition["source_year"] for level, edition in editions.items()}}
    _link_returned_parents([row for group in by_level.values() for row in group], source_years,
                           geometries, "parent_loc_id")
    return {"bbox": {"west": west, "south": south, "east": east, "north": north},
            "shallow_loc_id": owner, "admin_1_scope": owner, "as_of": as_of,
            **({"as_of_after_latest_edition": True} if shallow.get("as_of_after_latest_edition") or any(
                row.get("as_of_after_latest_edition") for row in editions.values()) else {}),
            "selected_source_years": source_years,
            "best_match": matches[0] if matches else None,
            "matches_by_admin_level": by_level,
            "ranking": "highest equal-area intersection-over-union",
            "query_layout": "country_admin_spine_temporal_deep"}
