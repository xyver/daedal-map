"""Resolve points against explicitly requested canonical geometry families.

The selected release's family point layout is the bounded physical route.
Published catalog banks supply the current point route until a release selects
its compact point layout. Crosswalks are deliberately not part of this path.
"""

from __future__ import annotations

import threading
import time
from pathlib import Path
from typing import Any, Iterable

from shapely.geometry import Point, shape

from ..duckdb_helpers import parquet_available
from ..paths import DATA_ROOT
from .geometry_catalog import load_geometry_catalog
from .admin_spine_query import layout_available, load_route_rows_by_loc_ids
from .geometry_inventory import country_capability_record, protected_area_coverage
from .geometry_predicate_query import read_bbox_candidates_for_points
from .reference_geometry_bank import load_reference_graph_geometry, load_routed_family_geometry


POINT_INDEX_COLUMNS = (
    "loc_id", "shape_path", "geometry_bank", "geometry_loc_id", "frame_id",
    "name", "family", "subtype", "parent_loc_id", "native_id", "source_id",
    "source_system", "source_vintage", "source_release", "valid_from",
    "valid_to", "validity_status",
)

# Published bank labels can predate canonical public family ids.
MANIFEST_FAMILY_ALIASES = {
    "map_grid": "reference_grid",
    "named_geographical_feature": "named_feature",
}


def normalize_requested_family(value: Any) -> tuple[str, dict[str, str] | None]:
    """Validate one public canonical family without legacy aliasing."""
    family = str(value or "administrative").strip()
    if not family or family.lower() != family or any(
        not (character.islower() or character.isdigit() or character == "_")
        for character in family
    ):
        return "", {
            "code": "invalid_family_id",
            "message": "family must be one lowercase canonical family ID from the geometry catalog.",
        }
    return family, None


def shallow_scope(shallow_loc_id: str) -> tuple[str, str | None, dict[str, str] | None]:
    """Validate a canonical Admin 1-3 loc_id and find its Admin 1 owner."""
    requested = str(shallow_loc_id or "").strip().upper()
    country = requested.split("-", 1)[0]
    if "-" not in requested or len(country) != 3 or not country.isalpha():
        return "", None, {
            "code": "invalid_shallow_loc_id",
            "message": "shallow_loc_id must be a country administrative ID. Repeat resolve_point or resolve_bbox with scope_id set to the published ISO3 country (and family=administrative for points), then pass its deep_scope_loc_id. Global baseline IDs are not country deep-scope IDs.",
        }
    if not layout_available(country):
        return "", None, {
            "code": "shallow_scope_unavailable",
            "message": "The selected country's admitted admin route index is unavailable.",
        }
    rows = load_route_rows_by_loc_ids(country, [requested])
    if len(rows) != 1:
        return "", None, {
            "code": "invalid_shallow_loc_id",
            "message": "shallow_loc_id must be a country administrative ID. Repeat resolve_point or resolve_bbox with scope_id set to the published ISO3 country (and family=administrative for points), then pass its deep_scope_loc_id. Global baseline IDs are not country deep-scope IDs.",
        }
    try:
        level = int(rows.iloc[0]["admin_level"])
    except (TypeError, ValueError):
        level = -1
    if level < 1 or level > 3:
        return "", None, {
            "code": "invalid_shallow_loc_id",
            "message": "shallow_loc_id must identify an Admin 1, 2, or 3 result from resolve_point.",
        }
    owner = str(rows.iloc[0].get("admin_1_loc_id") or "").strip()
    if not owner or not owner.startswith(f"{country}-"):
        return "", None, {
            "code": "shallow_scope_unresolved",
            "message": "The Admin 1 owner of shallow_loc_id could not be resolved.",
        }
    return country, owner, None


def family_artifacts(country: str) -> dict[str, dict[str, Any]]:
    """Return published bank paths grouped by canonical family."""
    grouped: dict[str, dict[str, Any]] = {}
    catalog = load_geometry_catalog()
    for bank in catalog.get("geometry_banks") or []:
        if not isinstance(bank, dict):
            continue
        if str(bank.get("scope") or "").strip().upper() != country:
            continue
        hosted_access = ((bank.get("material_policy") or {}).get("hosted_access") or {})
        if (
            str(bank.get("bank_role") or "") != "graph_ready_sidechain"
            or hosted_access.get("publication_ready") is not True
            or hosted_access.get("paid_allowed") is not True
        ):
            continue
        physical_family = str(bank.get("family") or "").strip()
        family = MANIFEST_FAMILY_ALIASES.get(physical_family, physical_family)
        path = str(bank.get("geometry_path") or "").strip().replace("\\", "/")
        if not family or family.startswith("admin_") or not path.lower().endswith(".parquet"):
            continue
        card = grouped.setdefault(family, {"predicate_paths": [], "exact_paths": [], "shape_count": 0})
        if path not in card["predicate_paths"]:
            card["predicate_paths"].append(path)
        if path not in card["exact_paths"]:
            card["exact_paths"].append(path)
        count = bank.get("row_count")
        if count is None:
            # An omitted catalog count is unknown, not an empty Parquet.
            card["shape_count"] = None
        elif card["shape_count"] is not None:
            try:
                card["shape_count"] += int(count)
            except (TypeError, ValueError):
                card["shape_count"] = None
    return grouped


def shape_backed_family_ids(country: str) -> set[str]:
    return {
        family for family, card in family_artifacts(country).items()
        if card.get("predicate_paths") and card.get("exact_paths")
    }


def _public_match(row: dict[str, Any]) -> dict[str, Any]:
    return {
        key: row.get(key)
        for key in (
            "loc_id", "name", "family", "subtype", "parent_id",
            "source_id", "source_system", "source_vintage",
        )
        if row.get(key) not in (None, "")
    }


def resolve_family_points(
    country: str,
    families: Iterable[str],
    points: Iterable[dict[str, Any]],
    *,
    as_of: str | None = None,
    stop_event: threading.Event | None = None,
) -> list[dict[str, dict[str, Any]]]:
    """Resolve a point batch, returning one explicit outcome per family/point."""
    from mapmover.mcp_execution import mark_mcp_stage, record_mcp_file
    from .selected_family_query import (
        resolve_routed_family_points, resolve_selected_family_points,
        selected_family_paths, selected_family_point_route,
    )

    mark_mcp_stage("family_catalog")
    country = str(country or "").strip().upper()
    requested = list(dict.fromkeys(str(item).strip() for item in families if str(item).strip()))
    point_rows = list(points)
    results: list[dict[str, dict[str, Any]]] = [dict() for _ in point_rows]
    if not requested or not point_rows:
        return results

    catalog = load_geometry_catalog()
    capability = country_capability_record(catalog, country) or {}
    available = set(capability.get("available_family_ids") or [])
    artifacts = family_artifacts(country)
    point_layouts = ((catalog.get("runtime_query_layouts") or {}).get("family_points") or {})
    country_layouts = point_layouts.get(country) or {}
    active_release = next((
        str((item.get("active_release") or {}).get("release_id") or "")
        for item in catalog.get("country_profiles") or []
        if item.get("country_code") == country
    ), "")

    for family in requested:
        if stop_event is not None and stop_event.is_set():
            return results
        if family not in available:
            for result in results:
                result[family] = {
                    "family": family,
                    "status": "family_not_available",
                    "matches": [],
                }
            continue

        coverage = protected_area_coverage(catalog, country) if family == "protected_area" else {}
        routed = selected_family_point_route(country, family)
        selected_paths = None if routed else selected_family_paths(country, family)
        if routed or selected_paths:
            mark_mcp_stage("family_bounds_and_exact_shapes")
            try:
                if routed:
                    record_mcp_file(str(routed.index.relative_to(DATA_ROOT)))
                    outcomes = resolve_routed_family_points(routed, family, point_rows, as_of=as_of)
                else:
                    for path in selected_paths:
                        record_mcp_file(str(path.relative_to(DATA_ROOT)))
                    bounds_route = ((catalog.get("runtime_query_layouts") or {}).get("family_bounds") or {}).get(country, {}).get(family) or {}
                    snapshots = {row["source_release_id"]: row for row in catalog.get("family_edition_index") or []
                                 if row.get("scope_id") == country and row.get("family_id") == family
                                 and row.get("bank_id") == bounds_route.get("bank_id")
                                 and row.get("publication_status") in {"published", "approved_for_publication"}
                                 and row.get("edition_basis") == "source_release_applicability"
                                 and type(row.get("edition_year")) is int and row.get("source_release_id")}
                    outcomes = resolve_selected_family_points(selected_paths, family, point_rows,
                                                               snapshot_editions=snapshots)
            except ValueError as exc:
                outcomes = [{
                    "family": family, "status": "family_lookup_error", "matches": [],
                    "error": {"code": "family_query_failed", "message": str(exc)},
                }] * len(point_rows)
            for result, outcome in zip(results, outcomes):
                result[family] = {**outcome, **coverage}
                if coverage and outcome["status"] == "no_point_overlap":
                    result[family]["warnings"] = [{
                        "code": "limited_protected_area_coverage",
                        "message": "This point falls outside the mapped USFS proclaimed boundaries. "
                                   "Check another source for other protected-area designations.",
                    }]
            continue

        family_files = artifacts.get(family) or {}
        selected_layout = country_layouts.get(family) or {}
        if selected_layout.get("schema_version") == "0.3.0":
            for result in results:
                result[family] = {
                    "family": family,
                    "status": "family_lookup_error",
                    "matches": [],
                    "error": {
                        "code": "temporal_selector_unavailable",
                        "message": "The selected multi-frame point route requires an admitted edition selector and runtime consumer.",
                    },
                }
            continue
        predicate_paths = family_files.get("predicate_paths") or []
        exact_paths = family_files.get("exact_paths") or []
        if not selected_layout and (not predicate_paths or not exact_paths):
            for result in results:
                result[family] = {
                    "family": family,
                    "status": "family_lookup_error",
                    "matches": [],
                    "error": {
                        "code": "family_shape_index_missing",
                        "message": "The published family is missing its predicate or exact-shape artifact.",
                    },
                }
            continue

        started = time.perf_counter()
        candidates_by_point: list[set[str]] = [set() for _ in point_rows]
        try:
            if selected_layout:
                mark_mcp_stage("family_index_candidates")
                index_path = str(selected_layout.get("index_path") or "").strip()
                if (selected_layout.get("country") != country
                        or selected_layout.get("family") != family
                        or selected_layout.get("source_release_id") != active_release
                        or not index_path):
                    raise ValueError("Declared family point route is incomplete or mismatched")
                if not parquet_available(DATA_ROOT / Path(index_path)):
                    raise FileNotFoundError("Declared family point index is unavailable")
                record_mcp_file(index_path)
                candidates = read_bbox_candidates_for_points(
                    DATA_ROOT / Path(index_path), point_rows,
                    columns=POINT_INDEX_COLUMNS,
                )
                candidate_rows = candidates.to_dict("records")
                identity_rows: dict[str, dict[str, Any]] = {}
                for row in candidate_rows:
                    position = int(row.get("point_position"))
                    loc_id = str(row.get("loc_id") or "").strip()
                    if 0 <= position < len(point_rows) and loc_id:
                        candidates_by_point[position].add(loc_id)
                        identity_rows.setdefault(loc_id, row)
                if stop_event is not None and stop_event.is_set():
                    return results
                shape_paths = {
                    str(row.get("shape_path") or "") for row in identity_rows.values()
                }
                if not all(shape_paths) or len(shape_paths) > 3:
                    raise ValueError("family_point_shape_budget_exceeded")
                mark_mcp_stage("family_exact_shapes")
                for shape_path in shape_paths:
                    record_mcp_file(shape_path)
                shape_records = load_routed_family_geometry(list(identity_rows.values())).to_dict("records")
            else:
                # MCP_UPGRADE_REMOVE: published bank + reference-graph point route.
                # Delete after every selected family has a release-owned point
                # index and the frame selector passes local and hosted parity.
                mark_mcp_stage("family_predicate_candidates")
                for relative_path in predicate_paths:
                    if stop_event is not None and stop_event.is_set():
                        return results
                    record_mcp_file(relative_path)
                    candidates = read_bbox_candidates_for_points(
                        DATA_ROOT / Path(relative_path),
                        point_rows,
                        columns=["loc_id"],
                    )
                    for row in candidates.to_dict("records"):
                        position = int(row.get("point_position"))
                        loc_id = str(row.get("loc_id") or "").strip()
                        if 0 <= position < len(point_rows) and loc_id:
                            candidates_by_point[position].add(loc_id)
                candidate_ids = sorted(set().union(*candidates_by_point)) if candidates_by_point else []
                if stop_event is not None and stop_event.is_set():
                    return results
                mark_mcp_stage("family_graph_exact_shapes")
                shape_records = (
                    load_reference_graph_geometry(candidate_ids).to_dict("records")
                    if candidate_ids else []
                )
            mark_mcp_stage("family_shape_decode_and_cover")
            shapes_by_id: dict[str, tuple[dict[str, Any], Any]] = {}
            for row in shape_records:
                loc_id = str(row.get("loc_id") or "").strip()
                if not loc_id or not row.get("geometry"):
                    continue
                shapes_by_id[loc_id] = (row, shape(row["geometry"]))
            candidate_ids = set().union(*candidates_by_point)
            if candidate_ids - shapes_by_id.keys():
                raise ValueError("family_point_exact_shapes_missing")

            elapsed_ms = round((time.perf_counter() - started) * 1000, 3)
            for position, point_row in enumerate(point_rows):
                point = Point(float(point_row["lon"]), float(point_row["lat"]))
                matches = [
                    _public_match(shapes_by_id[loc_id][0])
                    for loc_id in sorted(candidates_by_point[position])
                    if loc_id in shapes_by_id and shapes_by_id[loc_id][1].covers(point)
                ]
                results[position][family] = {
                    "family": family,
                    "status": "matched" if matches else "no_point_overlap",
                    "matches": matches,
                    "candidate_count": len(candidates_by_point[position]),
                    "timing_ms": elapsed_ms,
                }
        except Exception as exc:
            for result in results:
                result[family] = {
                    "family": family,
                    "status": "family_lookup_error",
                    "matches": [],
                    "error": {
                        "code": "family_point_shape_budget_exceeded"
                        if str(exc) == "family_point_shape_budget_exceeded"
                        else "family_point_exact_shapes_missing"
                        if str(exc) == "family_point_exact_shapes_missing"
                        else "family_lookup_failed",
                        "message": str(exc),
                    },
                }
    return results


def resolve_marine_points(
    points: Iterable[dict[str, Any]], family: str, water_kind: str | None = None,
) -> list[dict[str, dict[str, Any]]]:
    """Resolve only the selected Marine family, without land or side-bank reads."""
    from .marine_geometry import resolve_marine_family_points
    point_items = list(points)
    try:
        return [{family: result} for result in resolve_marine_family_points(point_items, family, water_kind)]
    except ValueError as exc:
        return [{family: {"family": family, "status": "family_lookup_error", "error": {
            "code": "selected_scope_unavailable", "message": str(exc),
        }}} for _ in point_items]
