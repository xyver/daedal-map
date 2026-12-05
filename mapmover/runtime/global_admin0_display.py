"""Catalog-selected Global Display shapes and their release-owned identities.

App and MCP consumers use the same selection. Geometry remains WKB here;
browser adapters own GeoJSON conversion. There is no filesystem fallback.
"""
from __future__ import annotations

import hashlib
import json
import re
from functools import lru_cache
from io import BytesIO
from pathlib import Path, PurePosixPath

from ..paths import DATA_ROOT
from ..duckdb_helpers import is_cloud_mode
from ..queries.geometry import read_admin0_source
from .geometry_catalog import load_geometry_catalog
from .geometry_storage_layout import catalog_artifact_path
from .published_artifacts import read_artifact_bytes


@lru_cache(maxsize=32)
def _verified_local(path: str, size: int, modified: int, digest: str) -> None:
    with open(path, "rb") as stream:
        actual = hashlib.file_digest(stream, "sha256").hexdigest()
    if actual != digest:
        raise ValueError("Selected Global artifact hash mismatch")


def _source(record):
    path = catalog_artifact_path(DATA_ROOT, record)
    digest = str(record.get("sha256") or "")
    if path is None or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise ValueError("Selected Global artifact requires a safe path and SHA256")
    if not path.resolve().is_relative_to(DATA_ROOT.resolve()):
        raise ValueError("Selected Global artifact escaped DATA_ROOT")
    if not is_cloud_mode():
        stat = path.stat()
        _verified_local(str(path), stat.st_size, stat.st_mtime_ns, digest)
        return path
    payload = read_artifact_bytes(record["path"], lane="active")
    if hashlib.sha256(payload).hexdigest() != digest:
        raise ValueError("Selected Global artifact hash mismatch")
    return BytesIO(payload)


def _manifest(record):
    source = _source({"path": record["manifest_path"], "sha256": record["manifest_sha256"]})
    return json.loads(source.read_bytes() if isinstance(source, Path) else source.getvalue())


def _member(manifest, release, member):
    relative = PurePosixPath(str(member))
    if relative.is_absolute() or not relative.parts or any(p in {".", ".."} for p in relative.parts):
        raise ValueError("Unsafe Global release member")
    matches = [row for row in manifest.get("artifacts", []) if row.get("path") == member]
    if len(matches) != 1:
        raise ValueError("Selected Global release member is missing or ambiguous")
    return {**matches[0], "path": str(PurePosixPath(release["manifest_path"]).parent / relative)}


def selected_global_display():
    layout = (load_geometry_catalog().get("runtime_query_layouts") or {}).get("global_admin0_display")
    if not isinstance(layout, dict) or layout.get("layout_id") != "global_admin0_display_v1":
        raise ValueError("No Global Admin0 Display layout selected")
    full = _manifest(layout["full_release"])
    display = _manifest(layout["display_release"])
    if (full.get("release_unit") != "GLOBAL" or display.get("release_unit") != "GLOBAL"
            or not full.get("version") or full["version"] != display.get("version")
            or display.get("full_manifest_sha256") != layout["full_release"]["manifest_sha256"]):
        raise ValueError("Global Display and identities belong to different releases")
    return {
        "geometry": _member(display, layout["display_release"], layout["display_member"]),
        "identities": _member(full, layout["full_release"], layout["identity_member"]),
        "bounds": _member(full, layout["full_release"], layout["bounds_member"]),
        "version": full["version"],
    }


def _unique(frame, label):
    if frame["loc_id"].isna().any() or frame["loc_id"].duplicated().any():
        raise ValueError(f"Selected Global {label} requires unique loc_id rows")
    return frame


def _identity_rows(record, loc_ids=None):
    rows = read_admin0_source(
        _source(record), only=["loc_id", "name", "parent_id", "admin_level", "has_polygon"], loc_ids=loc_ids,
    )
    rows = _unique(rows[rows["admin_level"] == 0].copy(), "identities")
    if rows["name"].isna().any() or rows["name"].str.strip().eq("").any():
        raise ValueError("Selected Global identities have missing names")
    return rows


def load_global_identity_rows(loc_ids):
    """Read selected names without requiring or decoding Display shapes."""
    return _identity_rows(selected_global_display()["identities"], loc_ids)


def _signature(record):
    if is_cloud_mode():
        return None
    path = catalog_artifact_path(DATA_ROOT, record)
    if path is None:
        raise ValueError("Selected Global artifact has an unsafe path")
    stat = path.stat()
    return stat.st_size, stat.st_mtime_ns


@lru_cache(maxsize=2)
def _release_metadata(selection_json, data_root, identity_signature, bounds_signature, cloud):
    selected = json.loads(selection_json)
    identities = _identity_rows(selected["identities"])
    rows = identities[identities["has_polygon"] == True].copy()
    columns = ["bbox_min_lon", "bbox_min_lat", "bbox_max_lon", "bbox_max_lat"]
    spatial = _unique(read_admin0_source(
        _source(selected["bounds"]), only=["loc_id", *columns], loc_ids=rows["loc_id"],
    ), "bounds")
    rows = rows.merge(spatial, on="loc_id", how="left", validate="one_to_one")
    if rows[columns].isna().any().any():
        raise ValueError("Selected Global Display has missing bounds")
    rows.attrs["shape_source"] = selected["geometry"]["path"]
    rows.attrs["geometry_release"] = selected["version"]
    return rows


@lru_cache(maxsize=2)
def _release_shapes(record_json, data_root, geometry_signature, cloud):
    shapes = _unique(read_admin0_source(
        _source(json.loads(record_json)), only=["loc_id", "geometry_wkb"],
    ), "Display")
    if shapes["geometry_wkb"].isna().any():
        raise ValueError("Selected Global Display has missing shapes")
    return shapes.rename(columns={"geometry_wkb": "geometry"})


def load_global_display_rows(loc_ids=None, *, include_geometry=True):
    """Read shared metadata; load WKB only for an explicit shape request."""
    selected = selected_global_display()
    root, cloud = str(DATA_ROOT.resolve()), is_cloud_mode()
    metadata = _release_metadata(json.dumps(selected, sort_keys=True), root,
                                 _signature(selected["identities"]),
                                 _signature(selected["bounds"]), cloud)
    rows = metadata if loc_ids is None else metadata[metadata["loc_id"].isin(set(loc_ids))]
    rows = rows.copy()
    if not include_geometry:
        return rows
    if rows.empty:
        rows["geometry"] = None
        return rows
    shapes = _release_shapes(json.dumps(selected["geometry"], sort_keys=True), root,
                             _signature(selected["geometry"]), cloud)
    if set(shapes["loc_id"]) - set(metadata["loc_id"]):
        raise ValueError("Selected Global Display has missing identity names")
    joined = rows.merge(shapes, on="loc_id", how="left", validate="one_to_one")
    if joined["geometry"].isna().any():
        raise ValueError("Selected Global Display has missing shapes")
    joined.attrs = rows.attrs.copy()
    return joined
