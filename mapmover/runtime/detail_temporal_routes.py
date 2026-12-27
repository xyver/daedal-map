"""Country-neutral reader for owner-partitioned temporal Detail routes."""
from __future__ import annotations

import hashlib
import json
import re
from datetime import date
from functools import lru_cache
from pathlib import Path, PurePosixPath

import pyarrow as pa
import pyarrow.parquet as pq
from shapely.wkb import loads as load_wkb

from ..duckdb_helpers import is_cloud_mode
from ..paths import DATA_ROOT
from .geometry_delta import BACKEND as DELTA, restore_geometry
from .published_artifacts import read_artifact_bytes, relative_data_path


def safe_path(root: Path, relative: str) -> Path:
    if not isinstance(relative, str) or not relative or chr(92) in relative:
        raise ValueError("unsafe temporal route path")
    path = PurePosixPath(relative)
    if path.is_absolute() or ".." in path.parts:
        raise ValueError("unsafe temporal route path")
    resolved = (root / Path(*path.parts)).resolve(strict=not is_cloud_mode())
    if not resolved.is_relative_to(root.resolve(strict=not is_cloud_mode())):
        raise ValueError("temporal route escaped data root")
    return resolved


def payload(path: Path) -> bytes:
    if is_cloud_mode():
        return read_artifact_bytes(relative_data_path(path, data_root=DATA_ROOT), lane="active")
    return path.read_bytes()


@lru_cache(maxsize=512)
def selected_package(path: Path, expected_sha256: str) -> dict:
    content = payload(path)
    if hashlib.sha256(content).hexdigest() != expected_sha256:
        raise ValueError("selected temporal package manifest drift")
    package = json.loads(content)
    if package.get("status") != "PASS":
        raise ValueError("selected temporal package did not pass")
    return package


def selected_admin_provenance(release: dict, catalog: dict | None = None) -> dict[tuple[int, int], tuple[str, str]]:
    """Project pinned source names/links from the catalog-selected Admin editions."""
    from .geometry_catalog import load_geometry_catalog

    if catalog is None:
        catalog = load_geometry_catalog()
    from .geometry_storage_layout import selected_unit_detail
    unit, release_id = release["unit"], release["release_id"]
    selected = next((row for row in catalog.get("country_profiles") or []
                     if isinstance(row, dict) and row.get("country_code") == unit
                     and (selected_unit_detail(unit, row) or row.get("release_id")) == release_id
                     and row.get("release_status") in {"approved_for_publication", "published"}), None)
    if selected is None:
        return {}
    prefix = f"geometry/units/{unit}/releases/{release_id}/"
    selected_banks = {row.get("bank_id") for row in catalog.get("geometry_banks") or []
                      if isinstance(row, dict) and row.get("scope") == unit
                      and row.get("family_id") == "administrative"
                      and str(row.get("geometry_path") or "").startswith(prefix + "selected/")}
    bound_sources = {(bank["bank_id"], source) for bank in catalog.get("geometry_banks") or []
                     if bank.get("scope") == unit and bank.get("bank_id") in selected_banks
                     for source in bank.get("source_release_ids") or []}
    values: dict[tuple[int, int], set[tuple[str, str]]] = {}
    for row in catalog.get("family_edition_index") or []:
        if (not isinstance(row, dict) or row.get("scope_id") != unit
                or row.get("family_id") != "administrative"
                or row.get("bank_id") not in selected_banks
                or not (str(row.get("source_release_id") or "").startswith(prefix)
                        or (row.get("selected_release_id") == release_id
                            and row.get("publication_status") in {"approved_for_publication", "published"}
                            and (row.get("bank_id"), row.get("source_release_id")) in bound_sources))
                or type(row.get("admin_level")) is not int
                or type(row.get("edition_year")) is not int):
            continue
        key = row["admin_level"], row["edition_year"]
        values.setdefault(key, set()).add((str(row.get("source_product") or ""),
                                           str(row.get("source_reference_url") or "")))
    return {key: next(iter(sources)) for key, sources in values.items()
            if len(sources) == 1 and all(next(iter(sources)))}


RUNS = "geometry_edition_runs_v1"


def validate_delta_base(route: dict, latest: dict | None) -> None:
    base = route.get("delta_base")
    if (not latest or latest.get("storage_backend", "direct") != "direct"
            or latest["source_year"] <= route["source_year"]
            or base != {k: latest[k] for k in ("source_year", "geometry_index", "geometry_index_sha256")}):
        raise ValueError("temporal delta requires the selected direct latest edition")


def load_routes(release: dict) -> dict:
    unit = release.get("unit")
    if (release.get("contract") != "geometry_redo_detail_temporal_release_v1"
            or release.get("profile") not in {"detail_only", "country_temporal_detail"}
            or not isinstance(unit, str) or not re.fullmatch(r"[A-Z]{3}", unit)):
        raise ValueError("selected country Detail release differs")
    routes = release.get("routes")
    if not isinstance(routes, list) or not routes or release.get("route_count") != len(routes):
        raise ValueError("temporal route roster differs")
    root = Path(DATA_ROOT).resolve(strict=not is_cloud_mode())
    by_key, years, owners, series = {}, {}, {}, {}
    reconstruction = {}
    starts = {}
    for route in routes:
        level, year, owner = route.get("admin_level"), route.get("source_year"), route.get("owner") or ""
        backend = route.get("storage_backend", "direct")
        if backend not in ("direct", RUNS, DELTA):
            raise ValueError("unknown temporal storage backend")
        if (type(level) is not int or not 0 <= level <= 5
                or type(year) is not int or not 1800 <= year <= 2200
                or (level <= 3 and owner and (level != 3 or backend != RUNS))
                or ((level >= 4 or owner) and (not isinstance(owner, str) or not owner.startswith(unit + "-")))):
            raise ValueError("temporal route level, year, or owner differs")
        key = level, year, owner
        note = route.get("reconstruction")
        if "reconstruction" in route and not (
                isinstance(note, dict) and note.get("status") == "provisional"
                and note.get("reference_date") == f"{year}-01-01"
                and type(note.get("anchor_year")) is int and 1800 <= note["anchor_year"] <= 2200
                and note["anchor_year"] != year and str(note.get("evidence_url", "")).startswith("https://")
                and isinstance(note.get("method"), str) and note["method"].strip()
                and type(note.get("open_subdivision_reviews")) is int and note["open_subdivision_reviews"] >= 0):
            raise ValueError("invalid temporal reconstruction evidence")
        if reconstruction.setdefault((level, year), note) != note:
            raise ValueError("inconsistent reconstruction evidence across owners")
        start = route.get("source_selection_start", date(year, 1, 1).isoformat())
        if (not isinstance(start, str) or not re.fullmatch(fr"{year}-(0[1-9]|1[0-2])-01", start)
                or (note and note["reference_date"] != start)
                or starts.setdefault((level, year), start) != start):
            raise ValueError("invalid temporal edition start")
        if key in by_key:
            raise ValueError("duplicate temporal owner route")
        for name, pin in (("source_package_manifest", "source_package_manifest_sha256"),
                          ("identity", "identity_sha256"),
                          ("geometry_index", "geometry_index_sha256")):
            if not isinstance(route.get(pin), str) or not re.fullmatch(r"[0-9a-f]{64}", route[pin]):
                raise ValueError("temporal route pin is absent")
            safe_path(root, route.get(name))
        by_key[key] = route
        if backend == RUNS:
            pin = (route["geometry_index"], route["geometry_index_sha256"])
            if series.setdefault((level, owner), pin) != pin:
                raise ValueError("inconsistent temporal run bank")
        years.setdefault(level, set()).add(year)
        owners.setdefault((level, year), set()).add(owner)
    latest = {}
    for level, year, owner in by_key:
        latest[level, owner] = max(year, latest.get((level, owner), year))
    for (level, year, owner), route in by_key.items():
        if route.get("storage_backend") == DELTA:
            validate_delta_base(route, by_key[level, latest[level, owner], owner])
    if sorted(years) != list(range(max(years) + 1)):
        raise ValueError("temporal Admin levels differ")
    declared = {int(level): set(values) for level, values in
                (release.get("years_by_level") or {}).items()}
    if declared != years:
        raise ValueError("temporal source years differ from routes")
    for (level, _year), roster in owners.items():
        if level == 3 and roster != owners[level, min(years[level])]:
            raise ValueError("inconsistent temporal tract owner roster")
        if level == 3 and "" not in roster:
            # Owner geometry routes share a single national identity file for each edition.
            if len({(by_key[level, _year, o]["identity"], by_key[level, _year, o]["identity_sha256"])
                    for o in roster}) != 1:
                raise ValueError("inconsistent temporal owner or identity roster")
            continue
        if level <= 3 and roster != {""}:
            raise ValueError("temporal shallow route must be national")
    provenance = selected_admin_provenance(release)
    records = {}
    for level, editions in years.items():
        ordered = sorted(editions)
        records[level] = [{"admin_level": level, "source_year": year,
                           **({"reconstruction": reconstruction[level, year]}
                              if reconstruction[level, year] is not None else {}),
                           "source_release_id": release["release_id"],
                           "source_product": provenance.get((level, year), (None, None))[0],
                           "source_evidence_url": provenance.get((level, year), (None, None))[1],
                           "selection_start": starts[level, year],
                           "selection_end_exclusive": (
                               starts[level, ordered[index + 1]]
                               if index + 1 < len(ordered) else None),
                           "source_date_precision": "year" if starts[level, year].endswith("-01-01") else "month"}
                          for index, year in enumerate(ordered)]
    return {"route_based": True, "root": root, "release": release,
            "records": records, "routes": by_key}


def route_for(selected: dict, level: int, year: int, loc_id: str) -> dict:
    matches = [route for (route_level, route_year, owner), route in selected["routes"].items()
               if route_level == level and route_year == year
               and (not owner or loc_id == owner or loc_id.startswith(owner + "-"))]
    if len(matches) != 1:
        raise KeyError(f"temporal owner route unavailable: {loc_id}")
    return matches[0]


def members(selected: dict, route: dict) -> tuple[Path, Path, dict]:
    root = selected["root"]
    manifest = safe_path(root, route["source_package_manifest"])
    package = selected_package(manifest, route["source_package_manifest_sha256"])
    pins = package.get("output_hashes") or {}
    if (pins.get(route["identity"]) != route["identity_sha256"]
            or package.get("reconstruction") != route.get("reconstruction")
            or package.get("source_selection_start") != route.get("source_selection_start")
            or package.get("storage_backend", "direct") != route.get("storage_backend", "direct")
            or pins.get(route["geometry_index"]) != route["geometry_index_sha256"]
            or package.get("admin_level") != route["admin_level"]
            or package.get("source_year") != route["source_year"]
            or (package.get("owner") or "") != (route.get("owner") or "")):
        raise ValueError("selected temporal route differs from package")
    if route.get("storage_backend") == DELTA:
        base = route["delta_base"]
        if package.get("delta_base") != base or pins.get(base["geometry_index"]) != base["geometry_index_sha256"]:
            raise ValueError("temporal delta base pin differs")
    return safe_path(root, route["identity"]), safe_path(root, route["geometry_index"]), package


@lru_cache(maxsize=64)
def _national_identity_roster(path: Path, digest: str) -> frozenset[str]:
    content = payload(path)
    if hashlib.sha256(content).hexdigest() != digest:
        raise ValueError("selected temporal identity roster drift")
    table = pq.read_table(pa.BufferReader(content), columns=["loc_id"])
    return frozenset(table.column("loc_id").to_pylist())


def identity_coverage(selected: dict, level: int, loc_id: str) -> dict | None:
    """Read exact coverage from small national Admin identity rosters."""
    editions = selected["records"].get(level) or []
    held = []
    for edition in editions:
        year = edition["source_year"]
        route = selected["routes"].get((level, year, ""))
        if route is None:
            try:
                route = route_for(selected, level, year, loc_id)
            except KeyError:
                continue
        path = safe_path(selected["root"], route["identity"])
        if loc_id in _national_identity_roster(path, route["identity_sha256"]):
            held.append(edition)
    if not held:
        return None
    return {"source_years": [edition["source_year"] for edition in held],
            "earliest_source_year": held[0]["source_year"],
            "latest_source_year": held[-1]["source_year"],
            "latest_selection_start": held[-1]["selection_start"],
            "latest_held_edition": held[-1]["selection_end_exclusive"] is None}


def geometry_bytes(root: Path, route: dict, shape: dict, loc_id: str) -> bytes:
    if route.get("storage_backend") != DELTA:
        return bytes(shape["geometry"])
    from .detail_temporal_release import _parquet_rows
    change = bytes(shape["geometry_delta"])
    raw = None
    if not change.startswith(b"F"):
        path = safe_path(root, route["delta_base"]["geometry_index"])
        rows = _parquet_rows(path, filters={"loc_id": loc_id}, columns=["geometry"])
        if len(rows) != 1:
            raise ValueError("missing or ambiguous temporal delta base")
        raw = bytes(rows[0]["geometry"])
    return restore_geometry(change, raw, shape["geometry_hash"])


def read(selected: dict, level: int, edition: dict, loc_id: str, *,
         geometry: bool = False) -> dict:
    from .detail_temporal_release import _parquet_rows, edition_coverage
    year = edition["source_year"]
    route = route_for(selected, level, year, loc_id)
    identity_path, geometry_path, package = members(selected, route)
    identities = _parquet_rows(identity_path, filters={"loc_id": loc_id})
    if len(identities) != 1:
        raise KeyError(f"identity unavailable: {loc_id}")
    if route.get("storage_backend") == RUNS:
        years = [item["source_year"] for item in selected["records"][level]]
        if package.get("edition_years") != years or year not in years:
            raise ValueError("temporal run edition roster drift")
        runs = _parquet_rows(geometry_path, filters={"loc_id": loc_id}, limit=len(years) + 1)
        previous = 0
        shapes = []
        for row in sorted(runs, key=lambda r: r["first_y"]):
            start, end = row["first_y"], row["last_y"]
            if start not in years or end not in years or not previous < start <= end:
                raise ValueError("invalid or overlapping temporal geometry runs")
            previous = end
            if start <= year <= end:
                shapes.append(row)
    else:
        shapes = _parquet_rows(geometry_path, filters={"loc_id": loc_id})
    if len(shapes) != 1:
        raise KeyError(f"shape unavailable: {loc_id}")
    identity, shape = identities[0], shapes[0]
    if level and not identity.get("parent_loc_id"):
        raise ValueError("selected nonroot identity lacks parent")
    wkb = (geometry_bytes(selected["root"], route, shape, loc_id)
           if route.get("storage_backend") == DELTA else shape["geometry"])
    if isinstance(wkb, (bytearray, memoryview)):
        wkb = bytes(wkb)
    digest = hashlib.sha256(wkb).hexdigest()
    if digest != shape["geometry_hash"]:
        raise ValueError("selected exact geometry hash differs")
    geom = load_wkb(wkb)
    bbox = [shape[name] for name in ("bbox_min_lon", "bbox_min_lat",
                                     "bbox_max_lon", "bbox_max_lat")]
    result = {"loc_id": loc_id, "admin_level": level, "source_year": year,
              "source_id": identity.get("source_id"),
              "source_release": package["release_id"],
              "source_package_manifest": route["source_package_manifest"],
              "source_package_manifest_sha256": route["source_package_manifest_sha256"],
              "source_owner": route.get("owner") or None,
              "source_edition": edition, "source_year_coverage": edition_coverage(selected)[level],
              "parent_loc_id": identity.get("parent_loc_id"), "name": identity.get("name"),
              "identity_valid_from": None, "identity_valid_to": None,
              "geometry_hash": digest, "has_shape": True,
              "bbox": bbox, "centroid_lon": geom.centroid.x,
              "centroid_lat": geom.centroid.y}
    if geometry:
        result["geometry"] = wkb
    return result

def read_identity(selected: dict, level: int, loc_id: str, *, as_of: str) -> dict:
    from .detail_temporal_release import _parquet_rows, select_edition
    year = select_edition(selected, level, as_of=as_of)["source_year"]
    route = route_for(selected, level, year, loc_id)
    identity_path, _, _ = members(selected, route)
    rows = _parquet_rows(identity_path, filters={"loc_id": loc_id})
    if len(rows) != 1:
        raise KeyError(f"identity unavailable: {loc_id}")
    identity = rows[0]
    if level and not identity.get("parent_loc_id"):
        raise ValueError("selected nonroot identity lacks parent")
    return {"source_year": year,
            "source_edition": select_edition(selected, level, as_of=as_of),
            "parent_loc_id": identity.get("parent_loc_id"),
            "name": identity.get("name"), "valid_from": None, "valid_to": None}


def find_name(selected: dict, name: str, *, as_of: str,
              levels: tuple[int, ...]) -> list[dict]:
    from .detail_temporal_release import select_edition
    from ..queries.tables import select_rows
    import pyarrow.parquet as pq
    matches = []
    for level in levels:
        try:
            edition = select_edition(selected, level, as_of=as_of)
        except ValueError as exc:
            if str(exc) == "source edition unavailable":
                continue
            raise
        route = next(r for (l, y, _), r in selected["routes"].items()
                     if l == level and y == edition["source_year"])
        identity_path, _, _ = members(selected, route)
        if is_cloud_mode():
            rows = select_rows(identity_path, columns=["loc_id", "name"],
                               exact_filters={"name": name}, limit=1000).to_dict("records")
        else:
            rows = pq.read_table(identity_path, columns=["loc_id", "name"],
                                 filters=[("name", "=", name)]).to_pylist()
        matches.extend({"loc_id": row["loc_id"], "name": row["name"],
                        "admin_level": level, "source_year": edition["source_year"]}
                       for row in rows)
    return matches
