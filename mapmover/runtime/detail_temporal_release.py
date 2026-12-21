"""Read a selected Detail-only Admin source edition from a portable release.

Dates choose publisher source editions; they do not assert a polygon change day.
This module reads selected bytes and never changes the active geometry catalog.
"""
from __future__ import annotations

import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
from datetime import date
from pathlib import Path

import pyarrow.parquet as pq

from .compact_edition_history import read_compact_edition_history_rows
from ..duckdb_helpers import is_cloud_mode, parquet_columns
from ..paths import DATA_ROOT
from ..queries.tables import select_rows
from .published_artifacts import read_artifact_bytes, relative_data_path


def _bytes(path: Path) -> bytes:
    if is_cloud_mode():
        return read_artifact_bytes(relative_data_path(path, data_root=DATA_ROOT), lane="active")
    return path.read_bytes()


def _sha(path: Path) -> str:
    return hashlib.sha256(_bytes(path)).hexdigest()


def _parquet_rows(path: Path, *, filters: dict, columns: list[str] | None = None,
                  limit: int = 2) -> list[dict]:
    if is_cloud_mode():
        frame = select_rows(path, columns=columns or parquet_columns(path, raw_geoparquet=True),
                            exact_filters=filters, limit=limit, raw_geoparquet=True, require_columns=True)
        return [{key: value.tolist() if hasattr(value, "tolist") else value
                 for key, value in row.items()}
                for row in frame.to_dict("records")]
    table = pq.read_table(path, columns=columns,
                          filters=[(key, "=", value) for key, value in filters.items()] or None)
    return table.to_pylist()


@lru_cache(maxsize=512)
def _local_sha(path: Path, size: int, mtime_ns: int) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _member_pin(selected: dict, path: Path, expected: str) -> bool:
    if not is_cloud_mode():
        stat = path.stat()
        return _local_sha(path, stat.st_size, stat.st_mtime_ns) == expected
    relative = path.relative_to(selected["root"]).as_posix()
    return selected["member_hashes"].get(relative) == expected


def _spatial_row(selected: dict, geometry_hash: str, columns: list[str] | None = None) -> dict:
    root = selected["root"]
    if is_cloud_mode():
        rows = []
        for member in selected["release"]["spatial_metadata"]["files"]:
            path = _selected(root, member["path"])
            if not _member_pin(selected, path, member["sha256"]):
                raise ValueError("Detail spatial metadata member pin differs")
            rows.extend(_parquet_rows(path, filters={"exact_geometry_hash": geometry_hash}, columns=columns))
    else:
        rows = []
        for member in selected["release"]["spatial_metadata"]["files"]:
            path = _selected(root, member["path"])
            if not _member_pin(selected, path, member["sha256"]):
                raise ValueError("Detail spatial metadata member pin differs")
            rows.extend(_parquet_rows(path, filters={"exact_geometry_hash": geometry_hash},
                                      columns=columns))
    if len(rows) != 1:
        raise ValueError("Detail spatial metadata missing or duplicated")
    return rows[0]


def _selected(root: Path, relative: str) -> Path:
    if not isinstance(relative, str) or not relative or Path(relative).is_absolute():
        raise ValueError("unsafe Detail release path")
    path = (root / relative).resolve(strict=not is_cloud_mode())
    if not path.is_relative_to(root.resolve()):
        raise ValueError("Detail release path escapes selected root")
    return path


def _selected_package_routes(release: dict, bundle: dict) -> list[dict]:
    """Use the release's pinned package routes; the source bundle is provenance.

    An additive revision may replace identity manifests without rewriting the
    earlier source bundle. The release manifest must pin every selected route.
    """
    source = {(row["level"], row["year"]) for row in bundle["packages"]}
    selected = release["routes"]
    files = {row["path"]: row["sha256"] for row in release["files"]}
    if len(source) != len(bundle["packages"]) or len(selected) != len(source):
        raise ValueError("selected Detail package route count differs")
    routes = []
    for row in selected:
        key = (row["admin_level"], row["source_year"])
        path, digest = row["source_package_manifest"], row["source_package_manifest_sha256"]
        if key not in source or files.get(path) != digest:
            raise ValueError("selected Detail package route is not pinned")
        routes.append({"level": key[0], "year": key[1], "manifest": path, "sha256": digest})
    if len({(row["level"], row["year"]) for row in routes}) != len(source):
        raise ValueError("selected Detail package routes repeat an edition")
    return routes


def load_release(root: Path, manifest_name: str = "release_manifest.json", *,
                 manifest_bytes: bytes | None = None) -> dict:
    root = root.resolve(strict=not is_cloud_mode())
    if not (manifest_name == "manifest.json"
            or (manifest_name.startswith("release_manifest") and manifest_name.endswith(".json")
                and Path(manifest_name).name == manifest_name)):
        raise ValueError("unsafe Detail release manifest name")
    release = json.loads(_bytes(root / manifest_name) if manifest_bytes is None else manifest_bytes)
    if not release.get("source_bundle_manifest_sha256"):
        from .detail_temporal_routes import load_routes
        return load_routes(release)
    bundle_name = release.get("source_bundle_manifest", "manifest.json")
    if not (bundle_name.startswith("manifest") and bundle_name.endswith(".json")
            and Path(bundle_name).name == bundle_name):
        raise ValueError("unsafe Detail source manifest name")
    bundle = root / bundle_name
    bundle_bytes = _bytes(bundle)
    if (release.get("contract") != "geometry_redo_detail_temporal_release_v1"
            or release.get("profile") != "detail_only" or release.get("unit") != "CAN"
            or hashlib.sha256(bundle_bytes).hexdigest() != release.get("source_bundle_manifest_sha256")):
        raise ValueError("selected Canada Detail release differs")
    index = json.loads(bundle_bytes)
    packages_in_bundle = index.get("packages")
    if (index.get("contract") != "can_temporal_detail_source_bundle_v1"
            or not isinstance(packages_in_bundle, list) or not packages_in_bundle
            or len(packages_in_bundle) != release.get("route_count")
            or len(packages_in_bundle) != len(release.get("routes", []))):
        raise ValueError("Canada Detail source bundle differs")
    if (len({(r["admin_level"], r["source_year"]) for r in release["routes"]}) != len(release["routes"])
            or len({(r["level"], r["year"]) for r in packages_in_bundle}) != len(packages_in_bundle)
            or {(r["admin_level"], r["source_year"]) for r in release["routes"]} != {
                (r["level"], r["year"]) for r in packages_in_bundle}):
        raise ValueError("release routes differ from source bundle")
    index = {**index, "packages": _selected_package_routes(release, index)}
    records = {level: [] for level in range(6)}
    packages = {}

    def load_package(route: dict) -> dict:
        manifest = _selected(root, route["manifest"])
        payload = _bytes(manifest)
        if hashlib.sha256(payload).hexdigest() != route["sha256"]:
            raise ValueError("source package manifest drift")
        return json.loads(payload)

    # Each source manifest has an independent hash. Fetching all 84 over R2
    # serially can exceed the hosted MCP request budget on a cold process.
    if is_cloud_mode():
        with ThreadPoolExecutor(max_workers=8) as executor:
            selected_packages = list(executor.map(load_package, index["packages"]))
    else:
        selected_packages = [load_package(route) for route in index["packages"]]
    for route, package in zip(index["packages"], selected_packages):
        level, year = route["level"], route["year"]
        if package.get("status") != "PASS":
            raise ValueError("selected source package did not pass")
        provenance = package.get("release_provenance") or {}
        start = date.fromisoformat(provenance["valid_from"])
        if start.year != year or start.day != 1 or not str(provenance.get("authority_url", "")).startswith("https://"):
            raise ValueError("source edition evidence differs")
        records[level].append({"admin_level": level, "source_year": year,
                               "source_release_id": package["release_id"],
                               "source_product": provenance["source_product"],
                               "source_evidence_url": provenance["authority_url"],
                               "selection_start": start.isoformat(),
                               "source_date_precision": "month" if start.month != 1 else "year",
                               "published_end": provenance.get("valid_to") or None})
        packages[(level, year)] = package
    for level, rows in records.items():
        rows.sort(key=lambda row: row["source_year"])
        if len({row["source_year"] for row in rows}) != len(rows):
            raise ValueError("duplicate source edition")
        for position, row in enumerate(rows):
            end = rows[position + 1]["selection_start"] if position + 1 < len(rows) else None
            if row.pop("published_end") not in (None, end):
                raise ValueError("source edition end differs")
            row["selection_end_exclusive"] = end
    return {"root": root, "release": release, "index": index,
            "member_hashes": {row["path"]: row["sha256"] for row in release["files"]},
            "records": records, "packages": packages}


class AsOfBeforeCoverage(ValueError):
    def __init__(self, as_of: str, level: int, rows: list[dict]):
        super().__init__("source edition unavailable")
        earliest = rows[0]["selection_start"]
        self.error = {"code": "as_of_before_coverage", "message": f"The earliest available Admin {level} selection starts {earliest}.",
                      "as_of": as_of, "admin_level": level, "earliest_available_date": earliest,
                      "available_source_years": sorted({row["source_year"] for row in rows})}


def select_edition(selected: dict, level: int, *, source_year: int | None = None,
                   as_of: str | None = None) -> dict:
    if source_year is not None and as_of is not None:
        raise ValueError("provide at most one of source_year or as_of")
    if level not in selected["records"]:
        raise ValueError("Admin level must be 0 through 5")
    rows = selected["records"][level]
    if source_year is None and as_of is None:
        result = rows[-1] if rows else None
    elif source_year is not None:
        if type(source_year) is not int:
            raise ValueError("source_year must be an integer")
        result = next((row for row in rows if row["source_year"] == source_year), None)
    else:
        try:
            when = date.fromisoformat(as_of)
        except (TypeError, ValueError) as exc:
            raise ValueError("as_of must be an ISO date YYYY-MM-DD") from exc
        result = next((row for row in reversed(rows)
                       if date.fromisoformat(row["selection_start"]) <= when), None)
        if result is None and rows:
            raise AsOfBeforeCoverage(as_of, level, rows)
    if result is None:
        raise ValueError("source edition unavailable")
    basis = ("exact_source_year" if source_year is not None else
             "as_of_source_edition" if as_of is not None else "latest_held_source_edition")
    start = date.fromisoformat(result["selection_start"])
    end = date.fromisoformat(result["selection_end_exclusive"]) if result["selection_end_exclusive"] else None
    return {**result, "selection_basis": basis, "as_of": as_of,
            "selection_start_precision": "month" if start.month != 1 else "year",
            "selection_end_precision": ("month" if end.month != 1 else "year") if end else None,
            **({"as_of_after_latest_edition": True} if as_of is not None and end is None and when > date.today() else {}),
            "latest_held_edition": result["selection_end_exclusive"] is None}


def edition_coverage(selected: dict) -> dict[int, dict]:
    """Source years held by each Admin level, including sparse deep editions."""
    return {level: {"source_years": [row["source_year"] for row in rows],
                    "earliest_source_year": rows[0]["source_year"] if rows else None,
                    "latest_source_year": rows[-1]["source_year"] if rows else None,
                    "latest_selection_start": rows[-1]["selection_start"] if rows else None,
                    "latest_held_edition": bool(rows and rows[-1]["selection_end_exclusive"] is None)}
            for level, rows in selected["records"].items()}


def _single(root: Path, package: dict, suffix: str, *, loc_id: str,
            columns: list[str] | None = None) -> dict:
    paths = [path for path in package["output_hashes"] if path.endswith(suffix)]
    if len(paths) != 1:
        raise ValueError(f"selected source member differs: {suffix}")
    rows = _parquet_rows(_selected(root, paths[0]), columns=columns,
                         filters={"loc_id": loc_id})
    if len(rows) != 1:
        raise KeyError(f"identity unavailable: {loc_id}")
    return rows[0]


def find_admin_name(selected: dict, name: str, *, as_of: str,
                    levels: tuple[int, ...] = (0, 1, 2, 3)) -> list[dict]:
    """Find exact names only in the selected publisher editions."""
    if selected.get("route_based"):
        from .detail_temporal_routes import find_name
        return find_name(selected, name, as_of=as_of, levels=levels)
    matches = []
    for level in levels:
        try:
            edition = select_edition(selected, level, as_of=as_of)
        except ValueError as exc:
            if str(exc) == "source edition unavailable":
                continue
            raise
        package = selected["packages"][(level, edition["source_year"])]
        paths = [path for path in package["output_hashes"]
                 if path.endswith("/identity_versions.parquet")]
        if len(paths) != 1:
            raise ValueError("selected source identity member differs")
        path = _selected(selected["root"], paths[0])
        rows = _parquet_rows(path, filters={"name": name},
                             columns=["loc_id", "name", "valid_from", "valid_to"])
        when = date.fromisoformat(as_of)
        for row in rows:
            start, end = row.get("valid_from"), row.get("valid_to")
            if (start and when < date.fromisoformat(start)) or (end and when >= date.fromisoformat(end)):
                continue
            matches.append({"loc_id": row["loc_id"], "name": row["name"],
                            "admin_level": level, "source_year": edition["source_year"]})
    return matches


def read_identity_metadata(selected: dict, level: int, loc_id: str, *,
                           as_of: str) -> dict:
    """Read only the selected source edition's identity and parent evidence."""
    if selected.get("route_based"):
        from .detail_temporal_routes import read_identity
        return read_identity(selected, level, loc_id, as_of=as_of)
    edition = select_edition(selected, level, as_of=as_of)
    year, root = edition["source_year"], selected["root"]
    package = selected["packages"][(level, year)]
    identity = _single(root, package, "/identity_versions.parquet", loc_id=loc_id,
                       columns=["loc_id", "name", "parent_loc_id", "valid_from", "valid_to"])
    when = date.fromisoformat(as_of)
    start, end = identity.get("valid_from"), identity.get("valid_to")
    if (start and when < date.fromisoformat(start)) or (end and when >= date.fromisoformat(end)):
        raise KeyError(f"identity inactive at {as_of}: {loc_id}")
    parent = identity.get("parent_loc_id")
    if level == 3 and not parent:
        links = selected["index"].get("detail_parent_links")
        if not links:
            raise ValueError("Admin 3 parent links missing")
        path = _selected(root, links["path"])
        if not _member_pin(selected, path, links["sha256"]):
            raise ValueError("Admin 3 parent links drift")
        rows = _parquet_rows(path, columns=["source_year", "loc_id", "parent_loc_id"],
                             filters={"source_year": year, "loc_id": loc_id})
        if len(rows) != 1:
            raise ValueError("Admin 3 parent link differs")
        parent = rows[0]["parent_loc_id"]
    if level and not parent:
        raise ValueError("selected nonroot identity lacks parent")
    return {"source_year": year, "source_edition": edition,
            "parent_loc_id": parent, "name": identity.get("name"),
            "valid_from": start, "valid_to": end}


def read_shape_metadata(selected: dict, level: int, loc_id: str, *,
                        source_year: int | None = None, as_of: str | None = None) -> dict:
    """Read selected identity and spatial facts without loading geometry WKB."""
    if selected.get("route_based"):
        from .detail_temporal_routes import read
        edition = select_edition(selected, level, source_year=source_year, as_of=as_of)
        return read(selected, level, edition, loc_id)
    edition = select_edition(selected, level, source_year=source_year, as_of=as_of)
    year, root = edition["source_year"], selected["root"]
    package = selected["packages"][(level, year)]
    # A lookup can probe several Admin levels. Reject absent identities from
    # their narrow index before touching a potentially large shape member.
    identity = _single(root, package, "/identity_versions.parquet", loc_id=loc_id,
                       columns=["loc_id", "name", "parent_loc_id", "has_shape", "valid_from", "valid_to"])
    if selected["index"].get("selected_corrections", {}).get(f"admin_{level}:{year}"):
        correction = selected["index"]["selected_corrections"][f"admin_{level}:{year}"]
        path = _selected(root, correction["path"])
        if not _member_pin(selected, path, correction["sha256"]):
            raise ValueError("corrected Detail edition drift")
        rows = _parquet_rows(path, columns=["loc_id", "source_id", "geometry_hash"],
                             filters={"loc_id": loc_id})
        if len(rows) != 1:
            raise KeyError(f"shape unavailable: {loc_id}")
        shape = rows[0]
        geometry_hash, source_id = shape["geometry_hash"], shape["source_id"]
    elif package.get("compact_history_manifest"):
        shape = _single(root, package, "/shapes/edition_index.parquet", loc_id=loc_id,
                        columns=["loc_id", "source_id", "geometry_hash"])
        geometry_hash, source_id = shape["geometry_hash"], shape["source_id"]
    else:
        shape = _single(root, package, f"/shapes/admin_{level}.parquet", loc_id=loc_id,
                        columns=["loc_id", "source_loc_id", "_daedal_geometry_hash"])
        geometry_hash, source_id = shape["_daedal_geometry_hash"], shape["source_loc_id"]
    if identity.get("has_shape") is not True:
        raise ValueError("selected identity lacks shape")
    if as_of is not None:
        when = date.fromisoformat(as_of)
        start, end = identity.get("valid_from"), identity.get("valid_to")
        if (start and when < date.fromisoformat(start)) or (end and when >= date.fromisoformat(end)):
            raise KeyError(f"identity inactive at {as_of}: {loc_id}")
    parent = identity.get("parent_loc_id")
    if level == 3 and not parent:
        links = selected["index"].get("detail_parent_links")
        if not links:
            raise ValueError("Admin 3 parent links missing")
        path = _selected(root, links["path"])
        if not _member_pin(selected, path, links["sha256"]):
            raise ValueError("Admin 3 parent links drift")
        rows = _parquet_rows(path, columns=["source_year", "loc_id", "parent_loc_id"],
                             filters={"source_year": year, "loc_id": loc_id})
        if len(rows) != 1:
            raise ValueError("Admin 3 parent link differs")
        parent = rows[0]["parent_loc_id"]
    if level and not parent:
        raise ValueError("selected nonroot identity lacks parent")
    spatial = _spatial_row(selected, geometry_hash,
                           columns=["exact_geometry_hash", "bbox", "centroid_lon", "centroid_lat"])
    return {"loc_id": loc_id, "admin_level": level, "source_year": year,
            "source_id": source_id, "source_release": package["release_id"],
            "source_edition": edition, "source_year_coverage": edition_coverage(selected)[level],
            "parent_loc_id": parent,
            "name": identity.get("name"), "identity_valid_from": identity.get("valid_from"),
            "identity_valid_to": identity.get("valid_to") or None,
            "geometry_hash": geometry_hash, "has_shape": True,
            "bbox": spatial["bbox"], "centroid_lon": spatial["centroid_lon"],
            "centroid_lat": spatial["centroid_lat"]}


def _compact_shapes(selected: dict, package: dict, loc_ids: list[str]):
    """Read exact WKB from the pinned compact bank, including after name revisions."""
    paths = [path for path in package["output_hashes"] if path.endswith("/shapes/edition_index.parquet")]
    if len(paths) != 1:
        raise ValueError("selected compact shape index differs")
    root = selected["root"]
    index = _selected(root, paths[0])
    if not _member_pin(selected, index, package["output_hashes"][paths[0]]):
        raise ValueError("selected compact shape index drift")
    bank_root = index.parent.parent
    bank_manifest = bank_root / "manifest.json"
    pin = selected["member_hashes"].get(bank_manifest.relative_to(root).as_posix())
    if not pin or not _member_pin(selected, bank_manifest, pin):
        raise ValueError("selected compact shape bank manifest drift")
    return read_compact_edition_history_rows(bank_root, loc_ids, include_geometry_hash=True)


def read_bbox_shapes(selected: dict, level: int, loc_ids: list[str], *, as_of: str) -> list[dict]:
    """Read exact bbox candidates in one query per selected shape/identity bank."""
    if not loc_ids:
        return []
    edition = select_edition(selected, level, as_of=as_of)
    year = edition["source_year"]
    requested = list(dict.fromkeys(str(value) for value in loc_ids))
    correction = selected.get("index", {}).get("selected_corrections", {}).get(f"admin_{level}:{year}")
    if selected.get("route_based") or correction:
        rows = []
        for loc_id in requested:
            try:
                rows.append(read_shape(selected, level, loc_id, as_of=as_of, include_spatial_metadata=False))
            except KeyError:
                continue
        return rows
    root = selected["root"]
    package = selected["packages"][(level, year)]

    def member(suffix: str) -> Path:
        matches = [(path, digest) for path, digest in package["output_hashes"].items()
                   if path.endswith(suffix)]
        if len(matches) != 1:
            raise ValueError(f"selected bbox source member differs: {suffix}")
        path, digest = matches[0]
        local = _selected(root, path)
        if not _member_pin(selected, local, digest):
            raise ValueError(f"selected bbox source member drift: {path}")
        return local
    identity_path = member("/identity_versions.parquet")
    bounds = [("loc_id", ">=", min(requested)), ("loc_id", "<=", max(requested))]
    if package.get("compact_history_manifest"):
        shapes = _compact_shapes(selected, package, requested).to_dict("records")
    else:
        shapes = select_rows(member(f"/shapes/admin_{level}.parquet"),
                             columns=["loc_id", "geometry", "_daedal_geometry_hash"],
                             in_filters={"loc_id": requested}, compare_filters=bounds,
                             limit=len(requested) + 1, raw_geoparquet=True,
                             require_columns=True).rename(
                                 columns={"_daedal_geometry_hash": "geometry_hash"}).to_dict("records")
    identities = select_rows(identity_path, columns=["loc_id", "name", "parent_loc_id", "has_shape",
                                                    "valid_from", "valid_to"],
                             in_filters={"loc_id": requested}, compare_filters=bounds,
                             limit=len(requested) + 1, require_columns=True).to_dict("records")
    by_shape = {row["loc_id"]: row for row in shapes}
    by_identity = {row["loc_id"]: row for row in identities}
    if len(by_shape) != len(shapes) or len(by_identity) != len(identities):
        raise ValueError("duplicate selected bbox identity or shape")
    parent_links = {}
    if level == 3:
        missing = [loc_id for loc_id in by_shape
                   if loc_id in by_identity and not by_identity[loc_id]["parent_loc_id"]]
        if missing:
            links = selected["index"].get("detail_parent_links")
            if not links:
                raise ValueError("Admin 3 parent links missing")
            path = _selected(root, links["path"])
            if not _member_pin(selected, path, links["sha256"]):
                raise ValueError("Admin 3 parent links drift")
            rows = select_rows(path, columns=["loc_id", "parent_loc_id"], exact_filters={"source_year": year},
                               in_filters={"loc_id": missing}, require_columns=True).to_dict("records")
            parent_links = {row["loc_id"]: row["parent_loc_id"] for row in rows}
            if len(rows) != len(missing) or set(parent_links) != set(missing):
                raise ValueError("Admin 3 parent links differ")
    result = []
    when = date.fromisoformat(as_of)
    for loc_id in requested:
        shape, identity = by_shape.get(loc_id), by_identity.get(loc_id)
        if shape is None or identity is None:
            continue
        parent = identity.get("parent_loc_id") or parent_links.get(loc_id)
        if identity.get("has_shape") is not True or (level and not parent):
            raise ValueError("selected bbox identity lacks exact shape or parent")
        start, end = identity.get("valid_from"), identity.get("valid_to")
        if (isinstance(start, str) and start and when < date.fromisoformat(start)) or (
                isinstance(end, str) and end and when >= date.fromisoformat(end)):
            continue
        geometry = shape["geometry"]
        if isinstance(geometry, (bytearray, memoryview)):
            geometry = bytes(geometry)
        digest = shape["geometry_hash"]
        if hashlib.sha256(geometry).hexdigest() != digest:
            raise ValueError("selected exact bbox geometry hash differs")
        result.append({"loc_id": loc_id, "admin_level": level, "source_year": year,
                       "source_edition": edition, "parent_loc_id": parent,
                       "name": identity.get("name"), "geometry_hash": digest, "geometry": geometry})
    return result


def read_shape(selected: dict, level: int, loc_id: str, *,
               source_year: int | None = None, as_of: str | None = None,
               include_spatial_metadata: bool = True) -> dict:
    if selected.get("route_based"):
        from .detail_temporal_routes import read
        edition = select_edition(selected, level, source_year=source_year, as_of=as_of)
        return read(selected, level, edition, loc_id, geometry=True)
    edition = select_edition(selected, level, source_year=source_year, as_of=as_of)
    year, root = edition["source_year"], selected["root"]
    package = selected["packages"][(level, year)]
    if package.get("compact_history_manifest"):
        frame = _compact_shapes(selected, package, [loc_id])
        if len(frame) != 1:
            raise KeyError(f"shape unavailable: {loc_id}")
        shape = frame.iloc[0]
        geometry = shape["geometry"]
        # The compact reader already verified these exact bytes against its edition index.
        expected_hash = shape["geometry_hash"]
        source_id = shape["source_id"]
    else:
        correction = selected["index"].get("selected_corrections", {}).get(f"admin_{level}:{year}")
        if correction:
            path = _selected(root, correction["path"])
            if not _member_pin(selected, path, correction["sha256"]):
                raise ValueError("corrected Detail edition drift")
            rows = _parquet_rows(path, filters={"loc_id": loc_id},
                                 columns=["loc_id", "geometry", "geometry_hash", "source_id"])
            if len(rows) != 1:
                raise KeyError(f"shape unavailable: {loc_id}")
            shape = rows[0]
            geometry, expected_hash, source_id = shape["geometry"], shape["geometry_hash"], shape["source_id"]
        else:
            shape = _single(root, package, f"/shapes/admin_{level}.parquet", loc_id=loc_id,
                            columns=["loc_id", "geometry", "_daedal_geometry_hash", "source_loc_id"])
            geometry, expected_hash, source_id = shape["geometry"], shape["_daedal_geometry_hash"], shape["source_loc_id"]
    if isinstance(geometry, (bytearray, memoryview)):
        geometry = bytes(geometry)
    if hashlib.sha256(geometry).hexdigest() != expected_hash:
        raise ValueError("selected exact geometry hash differs")
    identity = _single(root, package, "/identity_versions.parquet", loc_id=loc_id,
                       columns=["loc_id", "name", "parent_loc_id", "has_shape", "valid_from", "valid_to"])
    if identity.get("has_shape") is not True:
        raise ValueError("selected identity lacks shape")
    if as_of is not None:
        when = date.fromisoformat(as_of)
        start, end = identity.get("valid_from"), identity.get("valid_to")
        if (start and when < date.fromisoformat(start)) or (end and when >= date.fromisoformat(end)):
            raise KeyError(f"identity inactive at {as_of}: {loc_id}")
    parent = identity.get("parent_loc_id")
    if level == 3 and not parent:
        links = selected["index"].get("detail_parent_links")
        if not links:
            raise ValueError("Admin 3 parent links missing")
        path = _selected(root, links["path"])
        if not _member_pin(selected, path, links["sha256"]):
            raise ValueError("Admin 3 parent links drift")
        rows = _parquet_rows(path, filters={"source_year": year, "loc_id": loc_id},
                             columns=["source_year", "loc_id", "parent_loc_id"])
        if len(rows) != 1:
            raise ValueError("Admin 3 parent link differs")
        parent = rows[0]["parent_loc_id"]
    if level and not parent:
        raise ValueError("selected nonroot identity lacks parent")
    result = {"loc_id": loc_id, "admin_level": level, "source_year": year,
            "source_id": source_id, "source_release": package["release_id"],
            "source_edition": edition, "parent_loc_id": parent,
            "name": identity.get("name"), "identity_valid_from": identity.get("valid_from"),
            "identity_valid_to": identity.get("valid_to") or None,
            "geometry_hash": expected_hash, "geometry": geometry}
    if include_spatial_metadata:
        fields = ["bbox", "centroid_lon", "centroid_lat"]
        spatial = _spatial_row(selected, expected_hash, columns=["exact_geometry_hash", *fields])
        result.update({name: spatial[name] for name in fields})
    return result
