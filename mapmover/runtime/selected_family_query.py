"""Spatial queries against selected family bounds and their exact edition shapes."""

from __future__ import annotations

from dataclasses import dataclass, replace
from functools import lru_cache
from pathlib import Path
import re

from shapely import from_wkb
from shapely.geometry import Point

from contracts.material_policy import material_access_facts
from ..duckdb_helpers import is_cloud_mode, parquet_available, path_to_uri, run_df, run_rows
from ..paths import DATA_ROOT
from ..queries.points import read_bounded_family_shape_rows
from .bbox_geometry import MAX_BBOX_CANDIDATES, overlap_percentages, projected_viewport, rectangle_bounds
from .selected_discovery import selected_discovery
from .family_artifacts import MANIFEST_FAMILY_ALIASES
from .geometry_catalog import load_geometry_catalog, selected_family_inventory_bank
from .geometry_predicate_query import read_bbox_candidates_for_points
from .geometry_storage_layout import catalog_artifact_path


_SHAPE_EDITION_COLUMNS = {"source_edition", "source_release"}


@dataclass(frozen=True)
class SelectedFamilyPointRoute:
    index: Path
    shapes: dict[str, tuple[Path, str]]
    supports_as_of: bool
    index_sha256: str
    banks: dict[str, dict]
    editions: dict[tuple[str, str], dict]
    embedded_current_source: str | None = None
    name_column: str = "name"
    stored_release: str | None = None
    additional_routes: tuple[SelectedFamilyPointRoute, ...] = ()


def _selected_family_layout(catalog: dict, country: str, family: str) -> dict | None:
    route = (((catalog.get("runtime_query_layouts") or {}).get("family_bounds") or {})
             .get(country, {}).get(family))
    profile = next((row for row in catalog.get("country_profiles", [])
                    if row.get("country_code") == country), {})
    if (not isinstance(route, dict)
            or profile.get("release_status") not in {"published", "approved_for_publication"}
            or family not in (profile.get("available_family_ids") or [])
            or not profile.get("release_id") or route.get("source_release_id") != profile["release_id"]):
        return None
    return route


def _selected_shape_path(catalog: dict, country: str, family: str, route: dict) -> Path | None:
    bank = next((row for row in catalog.get("geometry_banks", [])
                 if row.get("scope") == country
                 and (MANIFEST_FAMILY_ALIASES.get(row.get("family"), row.get("family")) or row.get("family_id")) == family
                 and row.get("bank_id") == route.get("bank_id")
                 and row.get("geometry_path") == route.get("shape_path")), None)
    if bank is None:
        return None
    access = material_access_facts(bank)
    if (not access["publication_cleared"] or not access["surface_access"]["hosted_results"]
            or route.get("shape_edition_column", "source_edition") not in _SHAPE_EDITION_COLUMNS
            or not re.fullmatch(r"[0-9a-f]{64}", str(route.get("shape_sha256") or ""))):
        return None
    path = catalog_artifact_path(DATA_ROOT, {"path": route.get("shape_path")})
    return path if path and path.suffix == ".parquet" else None


def _selected_bounds_path(route: dict) -> Path | None:
    if not re.fullmatch(r"[0-9a-f]{64}", str(route.get("index_sha256") or "")):
        return None
    path = catalog_artifact_path(DATA_ROOT, {"path": route.get("index_path")})
    return path if path and path.suffix == ".parquet" else None


def selected_family_paths(country: str, family: str) -> tuple[Path, Path] | None:
    """Use only a catalog-selected, publication-cleared exact family route."""
    catalog = load_geometry_catalog()
    route = _selected_family_layout(catalog, country, family)
    if route is None or "shape_routes" in route:
        return None
    index = _selected_bounds_path(route)
    shapes = _selected_shape_path(catalog, country, family, route)
    return (index, shapes) if index and shapes else None


def _inventory_point_route(catalog: dict, country: str, family: str) -> SelectedFamilyPointRoute | None:
    """Selected edition banks carry bbox columns alongside their exact geometry."""
    profile = next((p for p in catalog.get("country_profiles", []) if p.get("country_code") == country), {})
    banks = [b for b in catalog.get("geometry_banks", [])
             if b.get("scope") == country and b.get("family_id") == family]
    bank = selected_family_inventory_bank(profile, family, banks)
    if not bank or not bank.get("bank_id"):
        return None
    key = bank["bank_id"]
    path = _selected_shape_path(catalog, country, family, {
        "bank_id": key, "shape_path": bank["geometry_path"], "shape_sha256": bank["geometry_sha256"],
    })
    sources = (profile.get("sources_by_bank") or {}).get(bank["geometry_path"], {}).get(family, [])
    rows = [e for e in catalog.get("family_edition_index", [])
            if e.get("scope_id") == country and e.get("family_id") == family and e.get("bank_id") == key]
    if (not path or not sources or len(rows) != len(set(sources))
            or set(sources) != set(bank.get("source_release_ids") or [])
            or {e.get("source_release_id") for e in rows} != set(sources)
            or len({e.get("authority") for e in rows}) != 1
            or len({e.get("edition_year") for e in rows}) != len(rows)
            or any(type(e.get("edition_year")) is not int or not e.get("authority")
                   or e.get("publication_status") not in {"published", "approved_for_publication"} for e in rows)):
        return None
    current = max(rows, key=lambda e: e["edition_year"])["source_release_id"]
    return SelectedFamilyPointRoute(path, {key: (path, "source_release")}, False, bank["geometry_sha256"],
                                    {key: bank}, {(key, e["source_release_id"]): e for e in rows}, current)


def _selected_polygon_route(catalog: dict, country: str, family: str) -> SelectedFamilyPointRoute | None:
    """Use only a reviewed current polygon bank, excluding point and edition-index siblings."""
    spec = selected_discovery(catalog, country).get("polygon_routes", {}).get(family)
    if not spec:
        return None
    routes = [_polygon_bank_route(catalog, country, family, item)
              for item in (spec, *spec.get("additional_banks", []))]
    if any(r is None for r in routes):
        return None
    return replace(routes[0], additional_routes=tuple(routes[1:]))


def _polygon_bank_route(catalog, country, family, spec):
    if spec.get("name_column") not in {"name", "source_name"} or not spec.get("source_release"):
        return None
    profile = next(p for p in catalog["country_profiles"] if p.get("country_code") == country)
    key, source = spec["bank_id"], spec["source_release_id"]
    banks = [b for b in catalog.get("geometry_banks", [])
             if b.get("scope") == country and b.get("family_id") == family and b.get("bank_id") == key]
    if len(banks) != 1 or family not in profile.get("available_family_ids", []):
        return None
    bank = banks[0]
    rows = [e for e in catalog.get("family_edition_index", [])
            if e.get("scope_id") == country and e.get("family_id") == family and e.get("bank_id") == key]
    selected = [e for e in rows if e.get("source_release_id") == source]
    if (bank.get("bank_role") != "selected_source_editions_detail"
            or bank.get("geometry_sha256") != spec["geometry_sha256"]
            or len(selected) != 1 or len({e.get("authority") for e in rows}) != 1
            or set(bank.get("source_release_ids") or []) != {e.get("source_release_id") for e in rows}
            or any(not e.get("authority") or type(e.get("edition_year")) is not int
                   or e.get("publication_status") not in {"published", "approved_for_publication"} for e in rows)
            or len({e["edition_year"] for e in rows}) != len(rows)
            or selected[0]["edition_year"] != max(e["edition_year"] for e in rows)):
        return None
    path = _selected_shape_path(catalog, country, family, {
        "bank_id": key, "shape_path": bank["geometry_path"], "shape_sha256": bank["geometry_sha256"],
    })
    if not path:
        return None
    return SelectedFamilyPointRoute(path, {key: (path, "source_release")}, False, bank["geometry_sha256"],
                                    {key: bank}, {(key, source): selected[0]}, source,
                                    spec["name_column"], spec["source_release"])


def selected_family_point_route(country: str, family: str) -> SelectedFamilyPointRoute | None:
    """Admit a multi-bank point route against the selected country and material catalog."""
    catalog = load_geometry_catalog()
    route = _selected_family_layout(catalog, country, family)
    layouts = (catalog.get("runtime_query_layouts") or {}).get("family_bounds") or {}
    if family not in layouts.get(country, {}):
        return _inventory_point_route(catalog, country, family) or _selected_polygon_route(catalog, country, family)
    if route is None or not isinstance(route.get("shape_routes"), dict) or not route["shape_routes"]:
        return None
    index = _selected_bounds_path(route)
    if not index:
        return None
    shapes = {}
    for key, descriptor in route["shape_routes"].items():
        if not isinstance(descriptor, dict) or descriptor.get("bank_id") != key:
            return None
        path = _selected_shape_path(catalog, country, family, descriptor)
        if path is None:
            return None
        shapes[key] = (path, descriptor.get("shape_edition_column", "source_edition"))
    banks = {row["bank_id"]: row for row in catalog.get("geometry_banks", [])
             if row.get("scope") == country and row.get("bank_id") in shapes}
    editions = {(row["bank_id"], row["source_release_id"]): row
                for row in catalog.get("family_edition_index") or []
                if row.get("scope_id") == country and row.get("bank_id") in shapes and row.get("source_release_id")}
    return SelectedFamilyPointRoute(index, shapes, route.get("supports_as_of") is True,
                                    route["index_sha256"], banks, editions)


@lru_cache(maxsize=32)
def _dated_edition_windows(uri: str, _sha256: str) -> tuple:
    rows = run_rows("""
        SELECT DISTINCT shape_route, source_authority, source_edition, valid_from, valid_to
        FROM read_parquet(?) WHERE supports_as_of AND valid_from IS NOT NULL
        ORDER BY source_authority, valid_from, source_edition, shape_route, valid_to LIMIT 129
    """, [uri])
    if len(rows) > 128:
        raise ValueError("Family has more than 128 distinct dated selection windows")
    return tuple(rows)


def _edition_evidence(route: SelectedFamilyPointRoute, bank_id: str, source_edition: str) -> dict:
    edition = route.editions.get((bank_id, source_edition)) or {}
    bank = route.banks.get(bank_id) or {}
    url = edition.get("source_reference_url") or bank.get("source_reference_url")
    product = edition.get("source_product") or bank.get("label")
    return {"bank_id": bank_id,
            **({"source_product": product} if product else {}),
            **({"source_evidence_url": url, "source_evidence_basis": (
                "selected_source_edition" if edition.get("source_reference_url") else "selected_geometry_bank"
            )} if url else {})}


def dated_family_coverage(route: SelectedFamilyPointRoute) -> list[dict]:
    return [{"source_authority": authority, "source_edition": edition,
             "selection_start": start, "selection_end_exclusive": end,
             **_edition_evidence(route, bank, edition)}
            for bank, authority, edition, start, end in _dated_edition_windows(path_to_uri(route.index), route.index_sha256)
            if bank in route.shapes]


def selected_country_family_routes() -> dict[str, list[str]]:
    """List the currently admitted country families for direct spatial lookup."""
    catalog = load_geometry_catalog()
    declared = (catalog.get("runtime_query_layouts") or {}).get("family_bounds") or {}
    layouts = {country: set(routes) for country, routes in declared.items()}
    for bank in catalog.get("geometry_banks", []):
        if bank.get("bank_role") == "selected_source_editions_detail" and bank.get("scope") and bank.get("family_id"):
            layouts.setdefault(bank["scope"], set()).add(bank["family_id"])
    return {
        country: sorted(family for family in families if selected_family_point_available(country, family))
        for country, families in layouts.items()
    }


def selected_family_point_available(country: str, family: str) -> bool:
    return selected_family_paths(country, family) is not None or selected_family_point_route(country, family) is not None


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


def _exact_shapes(shape_path: Path, candidates: list[dict], edition_column: str | None = None) -> dict:
    keys = {(row["loc_id"], row["source_edition"]) for row in candidates}
    if len(keys) > MAX_BBOX_CANDIDATES:
        raise ValueError("Too many family candidates. Narrow the viewport or split the point batch.")
    if not keys:
        return {}
    editions_by_id: dict[str, list[str]] = {}
    for loc_id, edition in sorted(keys):
        editions_by_id.setdefault(loc_id, []).append(edition)
    uri = path_to_uri(shape_path)
    edition_column = edition_column or _shape_edition_column(shape_path)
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
_ROUTED_ATTRIBUTES = (*_ATTRIBUTES, "source_authority", "subtype", "valid_from", "valid_to")


def _latest_held_candidates(index, candidates, years, column="source_edition"):
    """Select per identity before containment, including newer versions outside this bbox."""
    if column not in _SHAPE_EDITION_COLUMNS:
        raise ValueError("Unsupported edition column")
    if len(set(years.values())) > 1 and candidates:
        loc_ids = sorted({row["loc_id"] for row in candidates})
        if len(loc_ids) > MAX_BBOX_CANDIDATES:
            raise ValueError("Too many family candidates. Split the point batch.")
        held = run_rows(f"SELECT DISTINCT loc_id, {column} FROM read_parquet(?) WHERE loc_id IN (SELECT UNNEST(?))",
                        [path_to_uri(index), loc_ids])
        latest = {}
        for loc_id, edition in held:
            if edition in years:
                latest[loc_id] = max(latest.get(loc_id, 0), years[edition])
        candidates = [row for row in candidates if row[column] not in years
                      or years[row[column]] == latest.get(row["loc_id"], years[row[column]])]
    return candidates


def resolve_routed_family_points(
    route: SelectedFamilyPointRoute, family: str, points: list[dict], *, as_of: str | None = None,
) -> list[dict]:
    """Select exact shapes from the active edition of each matching authority."""
    if not parquet_available(route.index):
        raise ValueError("Selected family bounds are unavailable")
    if as_of and not route.supports_as_of:
        raise ValueError("This family route has no dated source editions")
    if route.embedded_current_source:
        bank = next(iter(route.shapes))
        source = route.embedded_current_source
        edition = route.editions[bank, source]
        candidates = read_bbox_candidates_for_points(
            route.index, points, columns=("loc_id", route.name_column, "source_release"),
        ).to_dict("records")
        stored = route.stored_release or source
        # A place bank can contain independent settlement points and locality
        # polygons. Publication year alone cannot supersede an unrelated ID.
        if family == "place_or_municipality" and route.stored_release is None:
            years = {sid: e["edition_year"] for (key, sid), e in route.editions.items() if key == bank}
            candidates = _latest_held_candidates(route.index, candidates, years, "source_release")
            selected = set(years)
        else:
            selected = {stored}
        rows = [dict(row, name=row[route.name_column], shape_route=bank,
                     source_edition=row["source_release"], source_authority=edition["authority"],
                     is_current=True, subtype=None, valid_from=None, valid_to=None)
                for row in candidates if row["source_release"] in selected]
    else:
        rows = read_bbox_candidates_for_points(
            route.index, points,
            columns=(*_ROUTED_ATTRIBUTES, "shape_route", "is_current", "supports_as_of"),
        ).to_dict("records")
    by_bank: dict[str, list[dict]] = {}
    for row in rows:
        if as_of:
            start, end = row["valid_from"], row["valid_to"]
            if not (row["supports_as_of"] and start and start <= as_of and (not end or as_of < end)):
                continue
        elif not row["is_current"]:
            continue
        by_bank.setdefault(row["shape_route"], []).append(row)
    keys = {(bank, row["loc_id"], row["source_edition"])
            for bank, candidates in by_bank.items() for row in candidates}
    if len(keys) > MAX_BBOX_CANDIDATES:
        raise ValueError("Too many family candidates. Split the point batch.")
    point_shapes = [Point(float(row["lon"]), float(row["lat"])) for row in points]
    matches: list[list[dict]] = [[] for _ in points]
    for bank, candidates in by_bank.items():
        if bank not in route.shapes:
            raise ValueError("Family bounds reference a bank outside the selected route")
        path, edition_column = route.shapes[bank]
        exact = _exact_shapes(path, candidates, edition_column)
        for row in candidates:
            position = int(row["point_position"])
            if exact[row["loc_id"], row["source_edition"]].covers(point_shapes[position]):
                if route.embedded_current_source and route.stored_release is not None:
                    row = dict(row, source_edition=route.embedded_current_source)
                matches[position].append({"family": family, **{key: row[key] for key in _ROUTED_ATTRIBUTES
                                                                 if row[key] is not None},
                                          **_edition_evidence(route, bank, row["source_edition"])})
    for sibling in route.additional_routes:
        for found, result in zip(matches, resolve_routed_family_points(sibling, family, points, as_of=as_of)):
            found.extend(result["matches"])
    return [{"family": family, "status": "matched" if found else "no_point_overlap",
             **({"as_of": as_of, "selection_basis": "source_edition_effective_interval"} if as_of
                else {"selection_basis": "selected_current_source_edition"}),
             "matches": sorted(found, key=lambda row: (row["loc_id"], row["source_edition"]))}
            for found in matches]


def resolve_selected_family_points(paths: tuple[Path, Path], family: str, points: list[dict], *,
                                   snapshot_editions: dict[str, dict] | None = None) -> list[dict]:
    index, shapes = paths
    if not parquet_available(index):
        raise ValueError("Selected family bounds are unavailable")
    candidates = read_bbox_candidates_for_points(index, points, columns=_ATTRIBUTES).to_dict("records")
    editions = snapshot_editions or {}
    years = {key: row["edition_year"] for key, row in editions.items()}
    candidates = _latest_held_candidates(index, candidates, years)
    exact = _exact_shapes(shapes, candidates)
    points_geo = [Point(float(row["lon"]), float(row["lat"])) for row in points]
    matches: list[list[dict]] = [[] for _ in points]
    for row in candidates:
        position = int(row["point_position"])
        key = row["loc_id"], row["source_edition"]
        if exact[key].covers(points_geo[position]):
            evidence = editions.get(row["source_edition"])
            matches[position].append({"family": family, **{key: row[key] for key in _ATTRIBUTES},
                                      **({"source_year": evidence["edition_year"],
                                          "selection_basis": "latest_held_source_edition_for_loc_id"}
                                         if evidence else {})})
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
