"""Exact point lookup against a manifest-pinned temporal Admin Detail index.

The index is only an envelope filter. A returned identity must pass the selected
source edition's validity check and an exact WKB covers predicate.
"""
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
from ..paths import DATA_ROOT
from .detail_temporal_release import AsOfBeforeCoverage, read_bbox_shapes, read_shape, select_edition
from .detail_temporal_mcp import selected
from .geometry_catalog import load_geometry_catalog
from .published_artifacts import read_artifact_bytes, relative_data_path
from .admin_spine_query import temporal_point_review
from .bbox_geometry import _AREA_TRANSFORM, MAX_BBOX_CANDIDATES, overlap_percentages, rectangle_bounds


def _catalog_index(country: str) -> tuple[str, str] | None:
    for profile in load_geometry_catalog().get("country_profiles") or []:
        if str(profile.get("country_code") or "").upper() == country:
            spec = profile.get("temporal_point_index") or {}
            if spec:
                return str(spec.get("path") or ""), str(spec.get("sha256") or "")
    return None


def _artifact(path: Path) -> bytes:
    if is_cloud_mode():
        return read_artifact_bytes(relative_data_path(path, data_root=DATA_ROOT), lane="active")
    return path.read_bytes()


@lru_cache(maxsize=4)
def _open_index(relative: str, expected_sha: str, source_sha: str, country: str) -> pd.DataFrame:
    base = DATA_ROOT.resolve(strict=not is_cloud_mode())
    manifest_path = (base / relative).resolve(strict=not is_cloud_mode())
    if not manifest_path.is_relative_to(base) or manifest_path.name != "manifest.json":
        raise ValueError("unsafe temporal point index path")
    payload = _artifact(manifest_path)
    if hashlib.sha256(payload).hexdigest() != expected_sha:
        raise ValueError("selected temporal point index manifest drift")
    manifest = json.loads(payload)
    if (manifest.get("contract") != "temporal_admin_point_index_v1"
            or manifest.get("status") != "PASS"
            or manifest.get("source_temporal_manifest_sha256") != source_sha
            or manifest.get("unit") != country):
        raise ValueError("selected temporal point index source differs")
    spec = manifest.get("index") or {}
    index_path = (manifest_path.parent / str(spec.get("path") or "")).resolve(strict=not is_cloud_mode())
    if not index_path.is_relative_to(manifest_path.parent):
        raise ValueError("temporal point index escapes manifest root")
    data = _artifact(index_path)
    if hashlib.sha256(data).hexdigest() != spec.get("sha256"):
        raise ValueError("selected temporal point index bytes drift")
    frame = pq.read_table(pa.BufferReader(data)).to_pandas()
    if len(frame) != spec.get("rows") or frame[["bbox_min_lon", "bbox_min_lat", "bbox_max_lon", "bbox_max_lat"]].isnull().any().any():
        raise ValueError("temporal point index coverage differs")
    return frame


def _presented_name(shape: dict[str, Any], country: str) -> dict[str, str | None]:
    """Keep an official bilingual source name while offering a stable English label."""
    source_name = shape.get("name")
    if country == "USA" and shape.get("admin_level") == 5 and isinstance(source_name, str):
        if source_name.startswith("Block") and source_name[5:].isdigit():
            return {"name": f"Block {source_name[5:]}", "source_name": source_name}
    if shape.get("admin_level") == 0 and source_name == country:
        profile = next((row for row in load_geometry_catalog().get("country_profiles") or []
                        if str(row.get("country_code") or "").upper() == country), {})
        label = profile.get("label")
        if isinstance(label, str) and label.strip():
            return {"name": label, "source_name": source_name}
    if country == "CAN" and shape.get("admin_level") == 1 and isinstance(source_name, str) and " / " in source_name:
        return {"name": source_name.split(" / ", 1)[0], "source_name": source_name}
    return {"name": source_name}


# Census 2015 name/code changes only. Splits and mergers require geometry.
# https://www.census.gov/programs-surveys/geography/technical-documentation/county-changes/2010.html
_COUNTY_RECODES = {"USA-SD-113": "USA-SD-102", "USA-AK-270": "USA-AK-158"}


def _link_returned_parents(rows, source_years, geometries, parent_field):
    """Bind mixed-edition rows by documented recode or unique whole-shape containment."""
    by_level = {}
    for row in rows:
        by_level.setdefault(row["admin_level"], []).append(row)
    for row in rows:
        level = row["admin_level"]
        source_parent = row.get(parent_field)
        parent_year = source_years.get(str(level - 1))
        if ("parent_link_status" in row or not source_parent or not parent_year
                or parent_year == row.get("source_year")):
            continue
        parents = by_level.get(level - 1, [])
        if any(parent["loc_id"] == source_parent for parent in parents):
            continue
        row["source_parent_loc_id"] = source_parent
        # A pure name/code change preserves identity even when later TIGER
        # boundaries differ slightly. Never infer a successor from overlap.
        successor = _COUNTY_RECODES.get(source_parent) if level == 3 else None
        if (successor and row["source_year"] == 2010 and parent_year >= 2015
                and any(parent["loc_id"] == successor for parent in parents)):
            row[parent_field] = successor
            row["parent_link_status"] = "selected_parent_county_recode"
            continue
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


def resolve_points(country: str, points: list[dict[str, Any]], *, as_of: str) -> list[dict[str, Any]]:
    country = str(country or "").strip().upper()
    if not as_of:
        raise ValueError("as_of is required for temporal point lookup")
    match = selected(country)
    spec = _catalog_index(country)
    if match is None or spec is None:
        raise ValueError(f"selected {country} release has no temporal point index")
    release, declaration = match
    try:
        editions = {level: select_edition(release, level, as_of=as_of) for level in sorted(release["records"]) if level <= 3}
    except AsOfBeforeCoverage as exc:
        return [{"country": country, "point": {"lon": float(item["lon"]), "lat": float(item["lat"])},
                 "as_of": as_of, "error": exc.error} for item in points]
    from .temporal_admin_deep_query import _catalog_deep_index

    deep_levels = []
    if _catalog_deep_index(country):
        for level in (4, 5):
            if release["records"].get(level):
                try:
                    select_edition(release, level, as_of=as_of)
                except AsOfBeforeCoverage:
                    continue
                deep_levels.append(level)
    index = _open_index(spec[0], spec[1], declaration["sha256"], country)
    slices = {level: index.loc[(index.admin_level == level)
                               & (index.source_year == edition["source_year"])]
              for level, edition in editions.items()}
    results = []
    shape_cache: dict[tuple[int, int, str], dict] = {}
    for item in points:
        lon, lat = float(item["lon"]), float(item["lat"])
        point = Point(lon, lat)
        stack = []
        geometries = {}
        review = []
        for level, rows in slices.items():
            candidates = rows.loc[(rows.bbox_min_lon <= lon) & (rows.bbox_max_lon >= lon)
                                  & (rows.bbox_min_lat <= lat) & (rows.bbox_max_lat >= lat)]
            if len(candidates) > 32:
                raise ValueError(f"temporal Admin {level} envelope is insufficiently selective")
            matches = []
            for loc_id in candidates.loc_id:
                key = (level, editions[level]["source_year"], str(loc_id))
                if key not in shape_cache:
                    try:
                        shape_cache[key] = read_shape(release, level, str(loc_id), as_of=as_of,
                                                      include_spatial_metadata=False)
                    except KeyError:
                        continue
                shape = shape_cache.get(key)
                geometry = from_wkb(shape["geometry"]) if shape is not None else None
                if geometry is not None and geometry.covers(point):
                    geometries[shape["loc_id"]] = geometry
                    matches.append(shape)
            if len(matches) > 1:
                review.append({"admin_level": level, "reason": "multiple_exact_matches",
                               "loc_ids": sorted(row["loc_id"] for row in matches)})
            if matches:
                chosen = sorted(matches, key=lambda row: row["loc_id"])[0]
                stack.append({"loc_id": chosen["loc_id"], "admin_level": level,
                              **_presented_name(chosen, country), "parent_id": chosen["parent_loc_id"] or None,
                              "source_year": chosen["source_year"],
                              "source_edition": chosen["source_edition"],
                              "geometry_hash": chosen["geometry_hash"]})
        if not stack:
            results.append({"country": country, "point": {"lon": lon, "lat": lat},
                            "error": {"code": "selected_scope_no_match", "message": "No selected historical Admin polygon covers the point"}})
            continue
        _link_returned_parents(stack, {str(k): v["source_year"] for k, v in editions.items()},
                               geometries, "parent_id")
        review = temporal_point_review(stack, review)
        matched = stack[-1]
        owner = next((row["loc_id"] for row in stack if row["admin_level"] == 1), None)
        results.append({"country": country, "point": {"lon": lon, "lat": lat},
                        "matched": matched, "stack": stack,
                        "deep_scope_loc_id": owner,
                        "deeper_available": bool(owner and deep_levels),
                        "available_deeper_admin_levels": [f"admin_{level}" for level in deep_levels] if owner else [],
                        **({"deep_point_call": {"tool": "resolve_deep_point", "arguments": {
                            "shallow_loc_id": owner, "family": "administrative", "lon": lon, "lat": lat, "as_of": as_of,
                        }}} if owner and deep_levels else {}),
                        "resolution_mode": "selected_source_edition_exact",
                        "as_of": as_of, "query_layout": "country_admin_spine_temporal_shallow",
                        **({"geometry_review": review} if review else {})})
    return results


def resolve_bbox(country: str, corners: list[dict[str, Any]], *, as_of: str,
                 owner: str | None = None, owner_shape: dict | None = None,
                 matched_geometries: dict | None = None) -> dict[str, Any]:
    """Rank selected historical Admin 0-3 Detail polygons against one viewport."""
    country = str(country or "").strip().upper()
    release_match = selected(country)
    spec = _catalog_index(country)
    if release_match is None or spec is None:
        raise ValueError(f"selected {country} release has no temporal point index")
    release, declaration = release_match
    index = _open_index(spec[0], spec[1], declaration["sha256"], country)
    west, south, east, north = rectangle_bounds(corners)
    viewport = transform(_AREA_TRANSFORM, box(west, south, east, north))
    if viewport.area <= 0:
        raise ValueError("viewport has zero projected area")
    editions = {level: select_edition(release, level, as_of=as_of) for level in sorted(release["records"]) if level <= 3}
    matches: list[dict[str, Any]] = []
    geometries = matched_geometries if matched_geometries is not None else {}
    candidate_count = 0
    for level, edition in editions.items():
        rows = index.loc[(index.admin_level == level) & (index.source_year == edition["source_year"])]
        if owner is not None:
            rows = rows.loc[rows.loc_id.eq(owner) | rows.loc_id.str.startswith(owner + "-")]
        candidates = rows.loc[(rows.bbox_min_lon < east) & (rows.bbox_max_lon > west)
                              & (rows.bbox_min_lat < north) & (rows.bbox_max_lat > south)]
        candidate_count += len(candidates)
        if candidate_count > MAX_BBOX_CANDIDATES:
            return {"error": {"code": "bbox_too_broad", "message": "Viewport intersects too many country admin candidates; zoom in"},
                    "candidate_limit": MAX_BBOX_CANDIDATES}
        if level == 1 and owner_shape is not None and owner in set(candidates.loc_id):
            shapes = [owner_shape]
        else:
            shapes = read_bbox_shapes(release, level, list(candidates.loc_id), as_of=as_of)
        for shape in shapes:
            geometry = from_wkb(shape["geometry"])
            percentages = overlap_percentages(geometry, viewport)
            if percentages is None:
                continue
            geometries[shape["loc_id"]] = geometry
            matches.append({"loc_id": shape["loc_id"], **_presented_name(shape, country),
                            "admin_level": level, "parent_loc_id": shape["parent_loc_id"] or None,
                            "source_year": shape["source_year"], "source_edition": shape["source_edition"],
                            "geometry_hash": shape["geometry_hash"], **percentages})
    matches.sort(key=lambda row: (-row["intersection_over_union_pct"],
                                  -row["view_coverage_pct"], row["loc_id"]))
    by_level = {str(level): [row for row in matches if row["admin_level"] == level][:5]
                for level in editions}
    years = {str(level): edition["source_year"] for level, edition in editions.items()}
    _link_returned_parents([row for group in by_level.values() for row in group], years,
                           geometries, "parent_loc_id")
    return {"bbox": {"west": west, "south": south, "east": east, "north": north},
            "scope_id": country, "as_of": as_of,
            **({"as_of_after_latest_edition": True} if any(
                row.get("as_of_after_latest_edition") for row in editions.values()) else {}),
            "selected_source_years": years,
            "best_match": matches[0] if matches else None,
            "matches_by_admin_level": by_level,
            "ranking": "highest equal-area intersection-over-union",
            "query_layout": "country_admin_spine_temporal_shallow"}
