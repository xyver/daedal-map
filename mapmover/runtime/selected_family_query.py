"""Spatial queries against selected family bounds and their exact edition shapes."""

from __future__ import annotations

from pathlib import Path
import re

from shapely import from_wkb
from shapely.geometry import Point

from contracts.material_policy import material_access_facts
from ..duckdb_helpers import is_cloud_mode, parquet_available, path_to_uri, run_df, run_rows
from ..paths import DATA_ROOT
from ..queries.points import read_bounded_family_shape_rows
from .bbox_geometry import MAX_BBOX_CANDIDATES, overlap_percentages, projected_viewport, rectangle_bounds
from .family_artifacts import MANIFEST_FAMILY_ALIASES
from .geometry_catalog import load_geometry_catalog
from .geometry_predicate_query import read_bbox_candidates_for_points
from .geometry_storage_layout import catalog_artifact_path


_SHAPE_EDITION_COLUMNS = {"source_edition", "source_release"}


def selected_family_paths(country: str, family: str) -> tuple[Path, Path] | None:
    """Use only a catalog-selected, publication-cleared exact family route."""
    catalog = load_geometry_catalog()
    route = ((catalog.get("runtime_query_layouts", {}).get("family_bounds") or {}).get(country) or {}).get(family)
    if not isinstance(route, dict):
        return None
    profile = next((row for row in catalog.get("country_profiles", [])
                    if row.get("country_code") == country), {})
    if (profile.get("release_status") not in {"published", "approved_for_publication"}
            or family not in (profile.get("available_family_ids") or [])
            or not profile.get("release_id") or route.get("source_release_id") != profile["release_id"]):
        return None
    bank = next((row for row in catalog.get("geometry_banks", [])
                 if row.get("scope") == country
                 and MANIFEST_FAMILY_ALIASES.get(row.get("family"), row.get("family")) == family
                 and row.get("bank_id") == route.get("bank_id")
                 and row.get("geometry_path") == route.get("shape_path")), None)
    access = material_access_facts(bank)
    if (not access["publication_cleared"] or not access["surface_access"]["hosted_results"]
            or route.get("shape_edition_column", "source_edition") not in _SHAPE_EDITION_COLUMNS
            or any(not re.fullmatch(r"[0-9a-f]{64}", str(route.get(field) or ""))
                   for field in ("index_sha256", "shape_sha256"))):
        return None
    index = catalog_artifact_path(DATA_ROOT, {"path": route.get("index_path")})
    shapes = catalog_artifact_path(DATA_ROOT, {"path": route.get("shape_path")})
    if not index or not shapes or index.suffix != ".parquet" or shapes.suffix != ".parquet":
        return None
    return index, shapes


def selected_country_family_routes() -> dict[str, list[str]]:
    """List the currently admitted country families for direct spatial lookup."""
    layouts = (load_geometry_catalog().get("runtime_query_layouts") or {}).get("family_bounds") or {}
    return {
        country: sorted(family for family in families if selected_family_paths(country, family))
        for country, families in layouts.items()
    }


def _shape_edition_column(shape_path: Path) -> str:
    if not shape_path.is_relative_to(DATA_ROOT):
        return "source_edition"
    shape_key = shape_path.relative_to(DATA_ROOT).as_posix()
    layouts = (load_geometry_catalog().get("runtime_query_layouts") or {}).get("family_bounds") or {}
    columns = {route.get("shape_edition_column", "source_edition") for families in layouts.values()
               for route in families.values() if isinstance(route, dict) and route.get("shape_path") == shape_key}
    if not columns:
        return "source_edition"
    if len(columns) != 1 or not columns.issubset(_SHAPE_EDITION_COLUMNS):
        raise ValueError("Selected family routes disagree about the shape edition column")
    return columns.pop()


def _exact_shapes(shape_path: Path, candidates: list[dict]) -> dict:
    keys = {(row["loc_id"], row["source_edition"]) for row in candidates}
    if len(keys) > MAX_BBOX_CANDIDATES:
        raise ValueError("Too many family candidates. Narrow the viewport or split the point batch.")
    if not keys:
        return {}
    editions_by_id: dict[str, list[str]] = {}
    for loc_id, edition in sorted(keys):
        editions_by_id.setdefault(loc_id, []).append(edition)
    uri = path_to_uri(shape_path)
    edition_column = _shape_edition_column(shape_path)
    # A bounded multi-group read can start its remote ranges together. Larger
    # requests use the predicate reader's single-thread decode and memory cap.
    records = (
        read_bounded_family_shape_rows(shape_path, list(editions_by_id))
        if edition_column == "source_edition" and is_cloud_mode() and 8 < len(editions_by_id) <= 32 else None
    )
    # Family banks are loc_id ordered.  A min/max range can span hundreds of
    # remote row groups when two sparse candidate IDs happen to be far apart
    # (notably USA watershed).  Use the same equality-first route as the
    # selected predicate readers so Parquet statistics can prune each lookup.
    # Keep the edition pairing check below: an ID may legitimately have
    # multiple editions, but only indexed pairs are allowed into the result.
    if len(editions_by_id) <= 8:
        queries, parameters = [], []
        for loc_id, editions in editions_by_id.items():
            editions_sql = ", ".join("?" for _ in editions)
            queries.append(
                f"SELECT loc_id, {edition_column}, geometry FROM read_parquet(?) "
                f"WHERE loc_id = ? AND {edition_column} IN ({editions_sql})"
            )
            parameters.extend((uri, loc_id, *editions))
        sql = " UNION ALL ".join(queries)
    else:
        ids_sql = ", ".join("?" for _ in editions_by_id)
        pairs_sql = ", ".join("(?, ?)" for _ in keys)
        sql = (
            f"SELECT loc_id, {edition_column}, geometry FROM read_parquet(?) "
            f"WHERE loc_id IN ({ids_sql}) AND (loc_id, {edition_column}) IN ({pairs_sql})"
        )
        parameters = [
            uri, *editions_by_id,
            *(value for loc_id, editions in editions_by_id.items() for edition in editions
              for value in (loc_id, edition)),
        ]
    # Large WKB pages can exhaust the memory limit when scan threads decode concurrently.
    if records is None:
        records = run_rows(sql, parameters, raw_geoparquet=True, max_threads=1)
    selected_records = [
        (loc_id, edition, geometry)
        for loc_id, edition, geometry in records
        if (loc_id, edition) in keys
    ]
    exact = {(loc_id, edition): from_wkb(bytes(geometry))
             for loc_id, edition, geometry in selected_records}
    if set(exact) != keys or len(selected_records) != len(keys):
        raise ValueError("Selected family shapes do not match the bounds index")
    return exact


_ATTRIBUTES = ("loc_id", "name", "source_edition")


def resolve_selected_family_points(paths: tuple[Path, Path], family: str, points: list[dict]) -> list[dict]:
    index, shapes = paths
    if not parquet_available(index):
        raise ValueError("Selected family bounds are unavailable")
    candidates = read_bbox_candidates_for_points(index, points, columns=_ATTRIBUTES).to_dict("records")
    exact = _exact_shapes(shapes, candidates)
    points_geo = [Point(float(row["lon"]), float(row["lat"])) for row in points]
    matches: list[list[dict]] = [[] for _ in points]
    for row in candidates:
        position = int(row["point_position"])
        key = row["loc_id"], row["source_edition"]
        if exact[key].covers(points_geo[position]):
            matches[position].append({"family": family, **{key: row[key] for key in _ATTRIBUTES}})
    return [{"family": family, "status": "matched" if found else "no_point_overlap",
             "matches": sorted(found, key=lambda row: (row["loc_id"], row["source_edition"]))}
            for found in matches]


def resolve_selected_family_bbox(paths: tuple[Path, Path], country: str, family: str, corners: list[dict]) -> dict:
    index, shapes = paths
    west, south, east, north = rectangle_bounds(corners)
    viewport = projected_viewport((west, south, east, north))
    candidates = run_df(
        "SELECT loc_id, name, source_edition FROM read_parquet(?) WHERE bbox_min_lon <= ? "
        "AND bbox_max_lon >= ? AND bbox_min_lat <= ? AND bbox_max_lat >= ? LIMIT ?",
        [path_to_uri(index), east, west, north, south, MAX_BBOX_CANDIDATES + 1],
    ).to_dict("records")
    if len(candidates) > MAX_BBOX_CANDIDATES:
        raise ValueError("Too many family candidates. Narrow the viewport.")
    exact = _exact_shapes(shapes, candidates)
    matches = []
    for row in candidates:
        overlap = overlap_percentages(exact[(row["loc_id"], row["source_edition"])], viewport)
        if overlap is not None:
            matches.append({**row, **overlap})
    if family == "weather_zone":
        by_zone: dict[str, list[dict]] = {}
        for match in matches:
            by_zone.setdefault(match["loc_id"], []).append(match)
        matches = []
        for editions in by_zone.values():
            editions.sort(key=lambda row: (
                re.findall(r"\d{4}_\d{2}_\d{2}$", row["source_edition"]),
                row["view_coverage_pct"], row["source_edition"],
            ), reverse=True)
            latest = dict(editions[0])
            if len(editions) > 1:
                latest["overlap_editions"] = [
                    {key: value for key, value in edition.items() if key not in {"loc_id", "name"}}
                    for edition in editions
                ]
            matches.append(latest)
    matches.sort(key=lambda row: (-row["view_coverage_pct"], row["loc_id"], row["source_edition"]))
    return {"scope_id": country, "family": family, "status": "matched" if matches else "no_bbox_overlap",
            "matches": matches}
