"""Catalog-routed Marine geometry reads.

Marine is a first-version release unit. The canonical geometry catalog selects
its immutable banks and predicate layout; this module deliberately has no
legacy-file fallback or second source of activation truth.
"""
from __future__ import annotations

import json
import re
import threading
from functools import lru_cache
from pathlib import Path
from typing import Any, Iterable, Optional

import pandas as pd

from ..duckdb_helpers import is_cloud_mode, parquet_available
from ..queries.tables import select_columns_from_parquet
from ..paths import DATA_ROOT, GEOMETRY_DIR
from contracts.mcp_surface import MARINE_JURISDICTION_FAMILIES
from .geography_reference import (
    is_marine_jurisdiction_loc_id,
    is_named_water_loc_id,
    is_water_body_loc_id,
)
from .geometry_catalog import load_geometry_catalog
from .geometry_storage_layout import catalog_artifact_path
from ..queries.points import (
    read_all_rows,
    read_marine_point_rows,
    read_bbox_candidates,
    read_bbox_candidates_for_points,
    read_geojson_containment_for_points,
    read_physical_land_wkb,
    read_rows_by_ids,
)

_MARINE_COLUMNS = ["loc_id", "name", "geometry", "centroid_lon", "centroid_lat"]
_MARINE_POINT_COLUMNS = _MARINE_COLUMNS + [
    "geometry_wkb", "area_km2",
    "bbox_min_lon", "bbox_min_lat", "bbox_max_lon", "bbox_max_lat",
]
_ACTIVE_DOMAIN_CACHE_LOCK = threading.Lock()
_ACTIVE_DOMAIN_CACHE_SIGNATURE: tuple[str, str] | None = None
_ACTIVE_DOMAIN_CACHE_VALUE: Optional[dict[str, Any]] = None

_MARINE_REGIONS_SOURCE_KEY = re.compile(
    r"^(?P<scope>[A-Z0-9]+)-(?P<zone_kind>[A-Z]+)-MRGID-(?P<mrgid>\d+)$"
)


def is_marine_loc_id(loc_id: str | None) -> bool:
    """True for either marine overlay family or canonical named water."""
    return is_marine_jurisdiction_loc_id(loc_id) or is_water_body_loc_id(loc_id) or is_named_water_loc_id(loc_id)


def clear_marine_geometry_cache() -> None:
    global _ACTIVE_DOMAIN_CACHE_SIGNATURE, _ACTIVE_DOMAIN_CACHE_VALUE
    with _ACTIVE_DOMAIN_CACHE_LOCK:
        _ACTIVE_DOMAIN_CACHE_SIGNATURE = None
        _ACTIVE_DOMAIN_CACHE_VALUE = None
    _physical_land_tree.cache_clear()


def _active_domain_paths() -> Optional[dict[str, Any]]:
    """Resolve the active Marine banks only from the canonical runtime catalog."""
    global _ACTIVE_DOMAIN_CACHE_SIGNATURE, _ACTIVE_DOMAIN_CACHE_VALUE
    catalog = load_geometry_catalog()
    profile = next((
        item for item in catalog.get("domain_profiles") or []
        if isinstance(item, dict)
        and str(item.get("release_unit_id") or "").strip().upper() == "MARINE"
    ), None)
    active = profile.get("active_release") if isinstance(profile, dict) else None
    if not isinstance(active, dict) or active.get("publication_status") not in {
        "approved_for_publication", "published",
    }:
        return None
    artifacts = active.get("runtime_artifacts")
    if not isinstance(artifacts, dict):
        return None
    signature = (
        str(catalog.get("catalog_fingerprint") or catalog.get("generated_at") or ""),
        str(active.get("release_id") or active.get("release_version") or ""),
    )
    with _ACTIVE_DOMAIN_CACHE_LOCK:
        if signature == _ACTIVE_DOMAIN_CACHE_SIGNATURE:
            return _ACTIVE_DOMAIN_CACHE_VALUE
    paths = {
        key: catalog_artifact_path(GEOMETRY_DIR.parent, artifacts.get(key))
        for key in (
            "jurisdictions", "water_bodies", "named_water_areas", "physical_surface",
            "bbox_index",
        )
    }
    if any(path is None for path in paths.values()):
        return None
    point_banks = artifacts.get("point_banks")
    if point_banks is not None:
        if not isinstance(point_banks, dict) or set(point_banks) != set(MARINE_JURISDICTION_FAMILIES):
            return None
        resolved_point_banks = {
            family: catalog_artifact_path(GEOMETRY_DIR.parent, point_banks[family])
            for family in MARINE_JURISDICTION_FAMILIES
        }
        if any(path is None for path in resolved_point_banks.values()):
            return None
        paths["point_banks"] = resolved_point_banks
    else:
        paths["point_bank"] = catalog_artifact_path(GEOMETRY_DIR.parent, artifacts.get("point_bank"))
        if paths["point_bank"] is None:
            return None
    country_components = {
        str(country).upper(): path
        for country, record in (artifacts.get("country_components") or {}).items()
        if (path := catalog_artifact_path(GEOMETRY_DIR.parent, record)) is not None
    }
    value = {**paths, "country_components": country_components}
    # Marine's compact Reference identities are released beside its geometry
    # banks. Keep the route on the active release instead of sending Marine
    # loc_ids through the country-only reference graph.
    manifest_path = catalog_artifact_path(
        DATA_ROOT, {"path": active.get("version_manifest_path")}
    )
    if manifest_path is not None and manifest_path.name == "manifest.json":
        value["reference_identities"] = manifest_path.parent / "reference" / "identities.parquet"
        value["reference_relationships"] = manifest_path.parent / "reference" / "relationships.parquet"
    contract = active.get("spatial_contract") or {}
    value["canonical_geoparquet"] = (
        contract.get("file_type") == "GeoParquet"
        and contract.get("geometry_column") == "geometry"
        and contract.get("encoding") == "WKB"
        and contract.get("crs") == "OGC:CRS84"
    )
    with _ACTIVE_DOMAIN_CACHE_LOCK:
        _ACTIVE_DOMAIN_CACHE_SIGNATURE = signature
        _ACTIVE_DOMAIN_CACHE_VALUE = value
    return value


def marine_bank_for_loc_id(loc_id: str | None) -> Optional[Path]:
    """Return the marine geometry bank that owns this loc_id, or None."""
    value = str(loc_id or "").strip().upper()
    domain = _active_domain_paths()
    if not domain:
        return None
    if is_marine_jurisdiction_loc_id(loc_id):
        prefix = value.split("-", 1)[0]
        if is_water_body_loc_id(prefix):
            return domain["jurisdictions"]
        return domain["country_components"].get(prefix)
    if is_named_water_loc_id(loc_id):
        return domain["named_water_areas"]
    if is_water_body_loc_id(loc_id):
        return domain["water_bodies"]
    return None


@lru_cache(maxsize=4)
def _physical_land_tree(path: str):
    """Load the release-pinned physical land mask once per immutable path."""
    from shapely import wkb
    from shapely.strtree import STRtree

    frame = read_physical_land_wkb(Path(path))
    geometries = [wkb.loads(bytes(value)) for value in frame["geometry"] if value is not None]
    if not geometries:
        raise ValueError(f"Marine physical-land mask is empty: {path}")
    return STRtree(geometries)


def marine_physical_land_contains_point(lon: float, lat: float) -> bool:
    """Test the active Marine release's physical-land mask before sea fallback."""
    from shapely.geometry import Point

    domain = _active_domain_paths()
    if domain is None:
        return False
    tree = _physical_land_tree(str(domain["physical_surface"]))
    return bool(len(tree.query(Point(float(lon), float(lat)), predicate="covered_by")))


def _read_bank(path: Path, want: Optional[set], columns: Optional[list[str]] = None) -> pd.DataFrame:
    selected_columns = [column for column in (columns or _MARINE_COLUMNS) if column in _MARINE_POINT_COLUMNS]
    if "loc_id" not in selected_columns:
        selected_columns.insert(0, "loc_id")
    if not parquet_available(path):
        return pd.DataFrame(columns=selected_columns)
    raw = bool((_active_domain_paths() or {}).get("canonical_geoparquet")) and "geometry" in selected_columns
    if want:
        return read_rows_by_ids(
            path, want, id_column="loc_id", columns=selected_columns,
            raw_geoparquet=raw,
        )
    if raw:
        return read_all_rows(path, selected_columns, raw_geoparquet=True)
    return select_columns_from_parquet(path, selected_columns)


def load_marine_geometry_at_point(lon: float, lat: float) -> pd.DataFrame:
    """Load bbox-filtered candidates from the approved marine point bank."""
    domain = _active_domain_paths()
    if domain and "point_banks" in domain:
        raise ValueError("Select one Marine family before resolving a point")
    if domain:
        bbox_candidates = read_bbox_candidates(
            domain["bbox_index"], float(lon), float(lat), columns=["loc_id"],
        )
        jurisdiction_ids = (
            set(bbox_candidates["loc_id"].astype(str))
            if bbox_candidates is not None and not bbox_candidates.empty else set()
        )
        geometry_column = "geometry" if domain.get("canonical_geoparquet") else "geometry_wkb"
        jurisdiction_columns = [
            "loc_id", "name", geometry_column, "area_km2",
            "bbox_min_lon", "bbox_min_lat", "bbox_max_lon", "bbox_max_lat",
        ]
        frames = [read_rows_by_ids(
            domain["point_bank"],
            jurisdiction_ids,
            id_column="loc_id",
            columns=jurisdiction_columns,
            raw_geoparquet=domain.get("canonical_geoparquet", False),
        )]
        water_columns = ["loc_id", "name", "geometry", "centroid_lon", "centroid_lat"]
        frames.extend(read_bbox_candidates(path, float(lon), float(lat), columns=water_columns,
                                           raw_geoparquet=domain.get("canonical_geoparquet", False))
                      for path in (domain["water_bodies"], domain["named_water_areas"]))
    else:
        return pd.DataFrame(columns=_MARINE_POINT_COLUMNS)
    frames = [frame for frame in frames if frame is not None and not frame.empty]
    if not frames:
        return pd.DataFrame(columns=_MARINE_POINT_COLUMNS)
    return pd.concat(frames, ignore_index=True).reset_index(drop=True)


def load_marine_geometry_for_points(
    points: Iterable[dict],
) -> tuple[pd.DataFrame, dict[int, list[str]]] | None:
    """Hydrate unique marine candidates once for an entire point batch.

    The returned mapping associates input positions with candidate loc_ids.
    ``None`` means the catalog has not admitted a complete Marine query layout.
    """
    point_items = list(points or [])
    domain = _active_domain_paths()
    if not domain:
        return None
    if "point_banks" in domain:
        raise ValueError("Select one Marine family before resolving points")
    if not point_items:
        return pd.DataFrame(columns=_MARINE_POINT_COLUMNS), {}

    candidate_ids: dict[int, set[str]] = {}
    frames: list[pd.DataFrame] = []

    jurisdiction_pairs = read_bbox_candidates_for_points(
        domain["bbox_index"], point_items, columns=["loc_id"],
    )
    jurisdiction_ids = set(jurisdiction_pairs["loc_id"].astype(str)) if not jurisdiction_pairs.empty else set()
    geometry_column = "geometry" if domain.get("canonical_geoparquet") else "geometry_wkb"
    jurisdiction_frame = pd.DataFrame(columns=_MARINE_POINT_COLUMNS)
    if jurisdiction_ids:
        jurisdiction_frame = read_rows_by_ids(
            domain["point_bank"], jurisdiction_ids,
            id_column="loc_id",
            columns=[
                "name", geometry_column, "area_km2",
                "bbox_min_lon", "bbox_min_lat", "bbox_max_lon", "bbox_max_lat",
            ],
            raw_geoparquet=domain.get("canonical_geoparquet", False),
        )
        frames.append(jurisdiction_frame)
    for position, loc_ids in _exact_jurisdiction_matches(point_items, jurisdiction_frame).items():
        candidate_ids.setdefault(position, set()).update(loc_ids)

    water_columns = ["loc_id", "name", "geometry", "centroid_lon", "centroid_lat"]
    for path in (domain["water_bodies"], domain["named_water_areas"]):
        # These are compact physical-water banks (172 total polygons). DuckDB
        # can do exact containment during each bank's only scan, leaving the
        # larger overlapping jurisdiction family on its separate path.
        if domain.get("canonical_geoparquet"):
            pairs = read_bbox_candidates_for_points(
                path, point_items, columns=water_columns, raw_geoparquet=True,
            )
            exact = _exact_jurisdiction_matches(point_items, pairs)
            allowed = {(position, loc_id) for position, ids in exact.items() for loc_id in ids}
            pairs = pairs[pairs.apply(
                lambda row: (int(row["point_position"]), str(row["loc_id"])) in allowed,
                axis=1,
            )]
        else:
            pairs = read_geojson_containment_for_points(path, point_items, columns=water_columns)
        if not pairs.empty:
            frames.append(
                pairs.drop(columns=["point_position"], errors="ignore")
                .drop_duplicates(subset=["loc_id"], keep="first")
            )
        for row in pairs.to_dict("records"):
            candidate_ids.setdefault(int(row["point_position"]), set()).add(str(row["loc_id"]))

    hydrated = [frame for frame in frames if frame is not None and not frame.empty]
    combined = (
        pd.concat(hydrated, ignore_index=True).drop_duplicates(subset=["loc_id"], keep="first")
        if hydrated else pd.DataFrame(columns=_MARINE_POINT_COLUMNS)
    )
    return combined.reset_index(drop=True), {
        position: sorted(ids) for position, ids in candidate_ids.items()
    }


def _marine_family_point_paths() -> Optional[dict[str, Any]]:
    """Read the catalog-selected family bank layout, including local candidates."""
    catalog = load_geometry_catalog()
    profile = next((row for row in catalog.get("domain_profiles") or []
                    if isinstance(row, dict) and row.get("release_unit_id") == "MARINE"), None)
    active = (profile or {}).get("active_release") or {}
    if active.get("publication_status") not in {
        "unpublished_local_candidate", "approved_for_publication", "published",
    }:
        return None
    if is_cloud_mode() and active.get("publication_status") == "unpublished_local_candidate":
        return None
    artifacts = active.get("runtime_artifacts") or {}
    if not (isinstance(artifacts.get("family_shape_banks"), dict)
            and artifacts["family_shape_banks"]
            and artifacts.get("bbox_index")
            and artifacts.get("reference_graph")):
        return None
    from .reference_graph import marine_reference_graph_root
    root = marine_reference_graph_root()
    if root is None:
        return None
    manifest = root / "manifest.json"
    graph_sha = (artifacts.get("reference_graph") or {}).get("sha256")
    if not is_cloud_mode() and graph_sha:
        import hashlib
        with manifest.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != graph_sha:
                raise ValueError("Selected Marine graph selection hash differs")
    bbox = catalog_artifact_path(DATA_ROOT, artifacts.get("bbox_index"))
    banks = {family: catalog_artifact_path(DATA_ROOT, record)
             for family, record in (artifacts.get("family_shape_banks") or {}).items()}
    if bbox is None or not banks or any(path is None for path in banks.values()):
        return None
    return {"bbox": bbox, "banks": banks}


def _marine_provider_zone_component(row: dict[str, Any]) -> dict[str, str] | None:
    """Project a provider scope from the selected bank's pinned source key."""
    source_manifest = str(row.get("source_manifest_sha256") or "")
    edition = str(row.get("source_edition") or "")
    if not re.fullmatch(r"[0-9a-f]{64}", source_manifest) or not edition:
        return None
    try:
        source_keys = json.loads(str(row["source_keys_json"]))
    except (KeyError, ValueError):
        return None
    if not isinstance(source_keys, list) or len(source_keys) != 1:
        return None
    match = _MARINE_REGIONS_SOURCE_KEY.fullmatch(str(source_keys[0]))
    if match is None:
        return None
    mrgid = match["mrgid"]
    return {
        "provider": "Marine Regions",
        "provider_zone_id": f"MRGID-{mrgid}",
        "zone_kind": match["zone_kind"],
        "source_edition": edition,
        "source_manifest_sha256": source_manifest,
        "group_id": f"{source_manifest}:{match['zone_kind']}:MRGID-{mrgid}:{edition}",
        "scope_id": match["scope"],
        "source_key": str(source_keys[0]),
    }


def _marine_provider_zone_groups(
    matches: list[dict[str, Any]], rows_by_id: dict[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    """Group matching shape components that describe the same provider zone."""
    grouped: dict[str, dict[str, Any]] = {}
    for match in matches:
        component = _marine_provider_zone_component(rows_by_id.get(str(match["loc_id"]), {}))
        if component is None:
            continue
        group = grouped.setdefault(component["group_id"], {
            key: component[key]
            for key in ("group_id", "provider", "provider_zone_id", "zone_kind",
                        "source_edition", "source_manifest_sha256")
        })
        group.setdefault("components", []).append({
            "loc_id": match["loc_id"], "scope_id": component["scope_id"],
            "source_key": component["source_key"],
        })
    return [
        {**group, "components": sorted(group["components"], key=lambda item: item["loc_id"])}
        for _, group in sorted(grouped.items())
        if len(group["components"]) > 1
    ]


def global_point_banks():
    """Admit only selected GLOBAL overlays with both predicate and exact geometry."""
    profile = next((p for p in load_geometry_catalog().get("domain_profiles") or []
                    if p.get("release_unit_id") == "GLOBAL"), {})
    active = profile.get("active_release") or {}
    artifacts = active.get("runtime_artifacts") or {}
    if active.get("publication_status") not in {"approved_for_publication", "published"}:
        return {}
    bbox = artifacts.get("bbox_index") or {}
    if not bbox.get("sha256") or not catalog_artifact_path(DATA_ROOT, bbox):
        return {}
    from .domain_source_credits import selected_routes
    routes = selected_routes(artifacts)
    if routes.get("bbox_sha256") != bbox["sha256"]:
        return {}
    return {key: (catalog_artifact_path(DATA_ROOT, bbox), catalog_artifact_path(DATA_ROOT, bank))
            for key, bank in (artifacts.get("family_shape_banks") or {}).items()
            if key in routes.get("point_families", [])
            and bank.get("sha256") and catalog_artifact_path(DATA_ROOT, bank)}


def resolve_global_points(points, family, water_kind=None):
    """Match a coordinate against the exact published geometry, including its boundary."""
    route = global_point_banks().get(family)
    if not route or water_kind is not None:
        raise ValueError("No selected GLOBAL family point route")
    bbox, bank = route
    items = list(points)
    try:
        results = _resolve_domain_bank_points(items, family, None,
                                              {"bbox": bbox, "banks": {family: bank}}, scope="GLOBAL")
    except ValueError as exc:
        if str(exc) != "family_point_shape_budget_exceeded":
            raise
        return [{family: {"family": family, "status": "family_lookup_error", "error": {
            "code": "family_point_shape_budget_exceeded",
            "message": "The selected shapes exceed the point read budget. Try a smaller batch.",
        }}} for _ in items]
    return [{family: {**result, "scope_id": "GLOBAL", "predicate": "covers"}} for result in results]


def _resolve_domain_bank_points(
    point_items: list[dict[str, Any]], family: str, water_kind: str | None,
    layout: dict[str, Any], *, scope: str = "MARINE",
) -> list[dict[str, Any]]:
    """Use compact bbox rows, then exact selected WKB; preserve dateline wraps."""
    from shapely import Point, wkb
    from ..mcp_execution import mark_mcp_stage, record_mcp_artifact_io, record_mcp_file
    if family not in layout["banks"]:
        raise ValueError(f"Selected Marine layout has no point route for family {family}")
    if family == "water_body" and water_kind is not None:
        raise ValueError("Selected Marine water_body is one spine; omit water_kind")
    if not point_items:
        return []
    bbox, bank = layout["bbox"], layout["banks"][family]
    if not parquet_available(bbox) or not parquet_available(bank):
        raise ValueError(f"Selected {scope} {family} point layout is unavailable")
    record_mcp_file(bbox)
    stage = scope.lower() + "_family_"
    mark_mcp_stage(stage + "bbox_index_read")
    candidates = read_bbox_candidates_for_points(
        bbox, point_items, columns=["loc_id", "family", "name", "query_lon_shift"],
        family=family,
    )
    candidates = candidates[candidates["family"] == family]
    ids = set(candidates["loc_id"].astype(str)) if not candidates.empty else set()
    if len(ids) > 1000:
        raise ValueError("family_point_shape_budget_exceeded")
    record_mcp_artifact_io(stage + "bbox_candidate_ids", len(ids))
    if ids:
        record_mcp_file(bank)
        mark_mcp_stage(stage + "exact_row_read")
        columns = ["name", "geometry"]
        if family == "maritime_zone":
            columns += ["source_keys_json", "source_edition", "source_manifest_sha256"]
        if scope == "GLOBAL":
            from ..queries.points import read_bounded_family_shape_rows
            # Multiple far-apart glacier IDs can otherwise scan the entire 605 MB bank.
            hits = read_bounded_family_shape_rows(bank, sorted(ids), max_decoded_bytes=96 * 1024 * 1024)
            if hits is None:
                raise ValueError("family_point_shape_budget_exceeded")
            labels = dict(zip(candidates["loc_id"], candidates["name"]))
            rows = pd.DataFrame([{"loc_id": key, "geometry": shape, "name": labels[key]}
                                 for key, _, shape in hits])
        elif family in {"maritime_zone", "water_body"}:
            rows = read_marine_point_rows(bank, ids, columns)
        else:
            rows = read_rows_by_ids(
                bank, ids, id_column="loc_id", columns=columns, raw_geoparquet=True,
            )
        if len(rows) != len(ids):
            raise ValueError("family_point_exact_shapes_missing")
        shapes = {str(row["loc_id"]): wkb.loads(bytes(row["geometry"])) for row in rows.to_dict("records")}
        names = {str(row["loc_id"]): str(row["name"]) for row in rows.to_dict("records")}
    else:
        shapes, names = {}, {}
    from .marine_name_presentation import present_marine_name
    found: list[dict[str, dict[str, Any]]] = [dict() for _ in point_items]
    mark_mcp_stage(stage + "shape_test")
    for row in candidates.to_dict("records"):
        position = int(row["point_position"])
        loc_id = str(row["loc_id"])
        point = point_items[position]
        shifted = Point(float(point["lon"]) + float(row["query_lon_shift"]), float(point["lat"]))
        if loc_id in shapes and shapes[loc_id].covers(shifted):
            name, source_name = (present_marine_name(names[loc_id], family) if scope == "MARINE"
                                 else (names[loc_id], None))
            found[position][loc_id] = {
                "loc_id": loc_id, "name": name, "family": family,
                **({"source_name": source_name} if source_name is not None else {}),
            }
    if scope == "MARINE" and family == "water_body":
        from .reference_graph import identities

        matched_ids = sorted({loc_id for matches in found for loc_id in matches})
        spine = {str(row["loc_id"]): row for row in identities(matched_ids, require_route=True)}
        if set(matched_ids) != set(spine):
            raise ValueError("Selected Marine shape lacks a water-body spine identity")
        for matches in found:
            for loc_id, match in matches.items():
                row = spine[loc_id]
                if row.get("family") != "water_body" or not isinstance(row.get("admin_level"), int):
                    raise ValueError("Selected Marine water-body identity lacks a spine level")
                match["admin_level"] = row["admin_level"]
                match["parent_id"] = row.get("parent_loc_id")
    result = []
    rows_by_id = {str(row["loc_id"]): row for row in rows.to_dict("records")} if ids else {}
    for matches in found:
        projected_matches = [matches[key] for key in sorted(matches)]
        item = {"family": family, "status": "matched" if projected_matches else "no_point_overlap",
                "matches": projected_matches}
        if family == "maritime_zone" and projected_matches:
            groups = _marine_provider_zone_groups(projected_matches, rows_by_id)
            if groups:
                grouped_component_ids = set()
                for group in groups:
                    loc_ids = [part["loc_id"] for part in group["components"]]
                    match = matches[loc_ids[0]]
                    match["provider_zone_id"] = group["provider_zone_id"]
                    match["zone_kind"] = group["zone_kind"]
                    match["matched_component_loc_ids"] = loc_ids
                    grouped_component_ids.update(loc_ids[1:])
                item["matches"] = [match for match in projected_matches if match["loc_id"] not in grouped_component_ids]
                item["provider_zone_groups"] = groups
        result.append(item)
    return result


def _resolve_marine_family_bank_points(point_items, family, water_kind, layout):
    """Retain the Marine reader interface used by release verification."""
    return _resolve_domain_bank_points(point_items, family, water_kind, layout, scope="MARINE")


def resolve_marine_family_points(
    points: Iterable[dict[str, Any]], family: str, water_kind: str | None = None,
) -> list[dict[str, Any]]:
    """Contain points in exactly one selected Marine family bank."""
    from ..mcp_execution import mark_mcp_stage, record_mcp_artifact_io, record_mcp_file

    mark_mcp_stage("marine_catalog_route")
    point_items = list(points)
    candidate_layout = _marine_family_point_paths()
    if candidate_layout is not None:
        return _resolve_marine_family_bank_points(point_items, family, water_kind, candidate_layout)
    domain = _active_domain_paths()
    if domain is None:
        raise ValueError("The selected Marine query layout is unavailable")
    bank_key = (
        family if family in MARINE_JURISDICTION_FAMILIES else
        {"zone": "water_bodies", "named": "named_water_areas"}.get(water_kind)
        if family == "water_body" else None
    )
    if bank_key is None:
        raise ValueError(f"Marine has no point route for family {family}")
    if not point_items:
        return []
    path = (domain["point_banks"][bank_key] if "point_banks" in domain else domain["point_bank"]
            ) if bank_key in MARINE_JURISDICTION_FAMILIES else domain[bank_key]
    if not parquet_available(path):
        raise ValueError(f"Selected Marine {family} bank is unavailable")
    if bank_key in MARINE_JURISDICTION_FAMILIES:
        bbox_path = domain["bbox_index"]
        if not parquet_available(bbox_path):
            raise ValueError("Selected Marine jurisdiction bbox index is unavailable")
        record_mcp_file(bbox_path)
        mark_mcp_stage("marine_bbox_index_read")
        bbox = read_bbox_candidates_for_points(
            bbox_path, point_items, columns=["loc_id", "subtype"],
        )
        bbox = bbox[bbox["subtype"] == family]
        candidate_ids = set(bbox["loc_id"].astype(str)) if not bbox.empty else set()
        record_mcp_artifact_io("marine_bbox_candidate_ids", len(candidate_ids))
        geometry_column = "geometry" if domain.get("canonical_geoparquet") else "geometry_wkb"
        if candidate_ids:
            record_mcp_file(path)
            mark_mcp_stage("marine_exact_row_read")
        rows = read_rows_by_ids(
            path, candidate_ids, id_column="loc_id",
            columns=["name", geometry_column, "area_km2",
                     "bbox_min_lon", "bbox_min_lat", "bbox_max_lon", "bbox_max_lat"],
            raw_geoparquet=domain.get("canonical_geoparquet", False),
        ) if candidate_ids else pd.DataFrame(columns=["loc_id", "name", geometry_column])
        record_mcp_artifact_io("marine_exact_rows", len(rows))
        record_mcp_artifact_io(
            "marine_selected_geometry_bytes",
            sum(len(value) for value in rows[geometry_column].dropna())
            if geometry_column in rows else 0,
        )
        mark_mcp_stage("marine_shape_test")
        exact = _exact_jurisdiction_matches(point_items, rows)
        candidates = pd.concat([
            rows[rows["loc_id"].astype(str).isin(loc_ids)].assign(point_position=position)
            for position, loc_ids in exact.items() if loc_ids
        ], ignore_index=True) if exact else pd.DataFrame(columns=["point_position", "loc_id", "name"])
    elif domain.get("canonical_geoparquet"):
        geometry_column = "geometry" if domain.get("canonical_geoparquet") else "geometry_wkb"
        record_mcp_file(path)
        mark_mcp_stage("marine_water_bbox_and_shape_read")
        candidates = read_bbox_candidates_for_points(
            path, point_items,
            columns=["loc_id", "name", geometry_column],
            raw_geoparquet=domain.get("canonical_geoparquet", False),
        )
        mark_mcp_stage("marine_shape_test")
        matches = _exact_jurisdiction_matches(point_items, candidates)
        allowed = {(position, loc_id) for position, ids in matches.items() for loc_id in ids}
        candidates = candidates[candidates.apply(
            lambda row: (int(row["point_position"]), str(row["loc_id"])) in allowed,
            axis=1,
        )] if not candidates.empty else candidates
    else:
        record_mcp_file(path)
        mark_mcp_stage("marine_water_containment_read")
        candidates = read_geojson_containment_for_points(
            path, point_items,
            columns=["loc_id", "name", "geometry"],
        )
    mark_mcp_stage("marine_result_projection")
    return [
        {"family": family,
         "status": "matched" if not rows.empty else "no_point_overlap",
         "matches": [
             {"loc_id": str(row["loc_id"]), "name": row.get("name"), "family": family}
             for row in rows.to_dict("records")
         ]}
        for position in range(len(point_items))
        for rows in [candidates[candidates["point_position"] == position]]
    ]


def _exact_jurisdiction_matches(
    points: list[dict[str, Any]],
    jurisdictions: pd.DataFrame,
) -> dict[int, set[str]]:
    """Bulk-test hydrated jurisdiction shapes once with an in-memory STRtree."""
    if jurisdictions is None or jurisdictions.empty or not points:
        return {}
    from shapely import STRtree, from_wkb, points as make_points

    geometry_column = "geometry" if "geometry" in jurisdictions.columns else "geometry_wkb"
    shapes = jurisdictions.dropna(subset=["loc_id", geometry_column]).drop_duplicates(
        subset=["loc_id"], keep="first",
    )
    if shapes.empty:
        return {}
    shape_values = from_wkb([bytes(value) for value in shapes[geometry_column]])
    point_positions: list[int] = []
    coordinates: list[tuple[float, float]] = []
    for position, point in enumerate(points):
        try:
            coordinates.append((float(point["lon"]), float(point["lat"])))
            point_positions.append(position)
        except (KeyError, TypeError, ValueError):
            continue
    if not coordinates:
        return {}
    pair_indexes = STRtree(shape_values).query(
        make_points(coordinates), predicate="covered_by",
    )

    loc_ids = shapes["loc_id"].astype(str).tolist()
    matches: dict[int, set[str]] = {}
    for point_index, shape_index in zip(pair_indexes[0], pair_indexes[1]):
        position = point_positions[int(point_index)]
        matches.setdefault(position, set()).add(loc_ids[int(shape_index)])
    return matches


def load_marine_geometry(loc_ids: Optional[Iterable[str]] = None, *, columns: Optional[list[str]] = None) -> pd.DataFrame:
    """Load marine geometry rows for the given loc_ids (or all marine geometry).

    Returns columns [loc_id, name, geometry, centroid_lon, centroid_lat]. Only
    the bank(s) actually referenced by the requested loc_ids are read, so an
    EEZ-only query never touches the water-body bank and vice versa. Callers
    that only need availability metadata can omit the heavy geometry column.
    """
    want = {str(x).strip() for x in loc_ids} if loc_ids is not None else None
    need_eez = want is None or any(is_marine_jurisdiction_loc_id(x) for x in want)
    need_wb = want is None or any(is_water_body_loc_id(x) for x in want)
    need_named_water = want is None or any(is_named_water_loc_id(x) for x in want)

    domain = _active_domain_paths()
    if not domain:
        return pd.DataFrame(columns=columns or _MARINE_COLUMNS)
    frames = []
    if need_eez:
        jurisdiction_banks = {marine_bank_for_loc_id(value) for value in want} if want is not None else {
            domain["jurisdictions"]
        }
        frames.extend(_read_bank(path, want, columns=columns) for path in jurisdiction_banks if path is not None)
    if need_wb:
        frames.append(_read_bank(domain["water_bodies"], want, columns=columns))
    if need_named_water:
        frames.append(_read_bank(domain["named_water_areas"], want, columns=columns))
    if not frames:
        return pd.DataFrame(columns=columns or _MARINE_COLUMNS)
    return pd.concat(frames, ignore_index=True).reset_index(drop=True)
