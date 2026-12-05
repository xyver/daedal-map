"""Shared Marine point result construction for single and bulk callers."""

from __future__ import annotations

import json
from typing import Any, Callable

import pandas as pd

from .geography_reference import classify_loc_id_family, is_named_water_loc_id
from .marine_geometry import (
    load_marine_geometry_at_point,
    load_marine_geometry_for_points,
    marine_physical_land_contains_point,
)


def resolve_point_to_marine_stack(
    lon: float,
    lat: float,
    *,
    include_geometry: bool = False,
    geometry_loader: Callable[[list[str]], Any] | None = None,
    marine_df: pd.DataFrame | None = None,
    candidate_loc_ids: set[str] | None = None,
    candidates_are_exact: bool = False,
    geometry_cache: dict[str, Any] | None = None,
    marine_rows_by_loc_id: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any] | None:
    # IHO sea outlines and EEZs can overlap islands. The release-pinned
    # physical-land mask wins when the admin bank lacks that island.
    if marine_physical_land_contains_point(lon, lat):
        return None
    if marine_df is None:
        marine_df = load_marine_geometry_at_point(lon, lat)
    if marine_df is None or marine_df.empty:
        return None

    try:
        from shapely.geometry import Point, shape
    except Exception:
        return None

    point = None if candidates_are_exact else Point(float(lon), float(lat))
    candidate_rows: list[Any] | None = None
    if marine_rows_by_loc_id is not None and candidate_loc_ids is not None:
        candidate_rows = [
            marine_rows_by_loc_id[loc_id]
            for loc_id in candidate_loc_ids
            if loc_id in marine_rows_by_loc_id
        ]
        if not candidate_rows:
            return None
    candidates = marine_df
    if candidate_rows is None and candidate_loc_ids is not None:
        candidates = candidates[candidates["loc_id"].astype(str).isin(candidate_loc_ids)]
        if candidates.empty:
            return None
    bbox_cols = {"bbox_min_lon", "bbox_max_lon", "bbox_min_lat", "bbox_max_lat"}
    if candidate_rows is None and bbox_cols.issubset(set(candidates.columns)):
        candidates = candidates[
            (candidates["bbox_max_lon"] >= lon) &
            (candidates["bbox_min_lon"] <= lon) &
            (candidates["bbox_max_lat"] >= lat) &
            (candidates["bbox_min_lat"] <= lat)
        ]
    if candidate_rows is None and candidates.empty:
        return None

    # A reviewed named IHO water polygon is the location answer. Legacy X*
    # water zones are SST product aggregates, not point-location geography;
    # retain them nowhere in the returned location stack. EEZs are genuine
    # overlapping jurisdictions, but not the physical water-body answer.
    family_order = {"named_water": 0, "marine_jurisdiction": 1, "marine_eez": 1, "water_body": 2}
    matches: list[dict[str, Any]] = []
    rows = candidate_rows if candidate_rows is not None else (
        row for _, row in candidates.iterrows()
    )
    for row in rows:
        loc_id = str(row.get("loc_id") or "").strip()
        if not loc_id:
            continue
        family = classify_loc_id_family(loc_id)
        named_water = is_named_water_loc_id(loc_id)
        wkb_value = row.get("geometry_wkb")
        geom_value = wkb_value if isinstance(wkb_value, (bytes, bytearray, memoryview)) else row.get("geometry")
        if not geom_value and not candidates_are_exact:
            continue
        exact_shape = None
        try:
            area_value = row.get("area_km2")
            geometry_area = float(area_value) if pd.notna(area_value) else None
            if not candidates_are_exact or geometry_area is None:
                exact_shape = geometry_cache.get(loc_id) if geometry_cache is not None else None
            if exact_shape is None and (not candidates_are_exact or geometry_area is None):
                if isinstance(geom_value, (bytes, bytearray, memoryview)):
                    from shapely import wkb

                    exact_shape = wkb.loads(bytes(geom_value))
                else:
                    geometry = json.loads(geom_value) if isinstance(geom_value, str) else geom_value
                    if not geometry or geometry.get("type") == "Point":
                        continue
                    exact_shape = shape(geometry)
                if geometry_cache is not None:
                    geometry_cache[loc_id] = exact_shape
            if not candidates_are_exact and (
                exact_shape.geom_type == "Point" or not exact_shape.covers(point)
            ):
                continue
            if geometry_area is None:
                geometry_area = float(exact_shape.area)
        except Exception:
            continue
        matches.append({
            "loc_id": loc_id,
            "name": row.get("name"),
            "family": family,
            "family_rank": family_order["named_water"] if named_water else family_order.get(family, 99),
            "geometry_area": geometry_area,
            "named_water": named_water,
        })

    if not matches:
        return None

    matches.sort(key=lambda item: (item["family_rank"], item["geometry_area"], str(item.get("loc_id") or "")))
    deepest = matches[0]
    overlap_families = []
    for entry in matches:
        if entry["loc_id"] == deepest["loc_id"]:
            continue
        if entry.get("named_water") and deepest.get("named_water"):
            relationship = "broader_water_body"
        elif entry.get("family") in {"marine_jurisdiction", "marine_eez"}:
            relationship = "marine_jurisdiction"
        else:
            # X* zones are valid SST aggregation geometry, but not a second
            # answer to "what location contains this point?"
            continue
        overlap_families.append({
            "loc_id": entry["loc_id"],
            "name": entry.get("name"),
            "family": entry.get("family"),
            "admin_level": None,
            "relationship": relationship,
        })
    stack = [
        {
            "loc_id": deepest["loc_id"],
            "name": deepest.get("name"),
            "admin_level": None,
            "family": deepest.get("family"),
        }
    ]

    result = {
        "point": {"lon": float(lon), "lat": float(lat)},
        "country": None,
        "matched": {
            "loc_id": deepest["loc_id"],
            "name": deepest.get("name"),
            "admin_level": None,
            "country_name": None,
            "iso3": None,
            "family": deepest.get("family"),
        },
        "stack": stack,
        "matches": {},
        "deepest_resolved_loc_id": deepest["loc_id"],
        "deepest_resolved_admin_level": None,
        "deepest_resolved_family": deepest.get("family"),
        "overlap_families": overlap_families,
        "should_persist_deepest_loc_id": True,
        "legacy_payload": {
            "point": {"lon": float(lon), "lat": float(lat)},
            "matched": {
                "loc_id": deepest["loc_id"],
                "name": deepest.get("name"),
                "family": deepest.get("family"),
            },
            "stack": stack,
            "overlap_families": overlap_families,
            "resolution_family": "marine",
        },
        "resolution_family": "marine",
    }
    if include_geometry:
        if geometry_loader is None:
            raise ValueError("geometry_loader is required when include_geometry=True")
        result["geojson"] = geometry_loader([deepest["loc_id"]])
    return result


def resolve_points_to_marine_stacks(
    points: list[dict[str, Any]],
    *,
    include_geometry: bool = False,
    geometry_loader: Callable[[list[str]], Any] | None = None,
) -> list[dict[str, Any] | None]:
    """Resolve Marine overlaps with one candidate/hydration pass per batch."""
    point_items = list(points or [])
    batch = load_marine_geometry_for_points(point_items)
    if batch is None:
        return [
            resolve_point_to_marine_stack(
                float(point["lon"]), float(point["lat"]),
                include_geometry=include_geometry, geometry_loader=geometry_loader,
            )
            for point in point_items
        ]
    marine_df, candidate_ids = batch
    geometry_cache: dict[str, Any] = {}
    marine_rows_by_loc_id = {
        str(row.get("loc_id") or ""): row for row in marine_df.to_dict("records")
    }
    return [
        resolve_point_to_marine_stack(
            float(point["lon"]), float(point["lat"]),
            include_geometry=include_geometry, geometry_loader=geometry_loader,
            marine_df=marine_df,
            candidate_loc_ids=set(candidate_ids.get(position, [])),
            candidates_are_exact=True,
            geometry_cache=geometry_cache,
            marine_rows_by_loc_id=marine_rows_by_loc_id,
        )
        for position, point in enumerate(point_items)
    ]
