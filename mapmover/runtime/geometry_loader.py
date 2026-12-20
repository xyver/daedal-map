from __future__ import annotations

import hashlib
import json
import re
from functools import lru_cache
from pathlib import Path
from typing import Any

from ..duckdb_helpers import is_cloud_mode, parquet_columns
from ..foundation_helpers import load_country_crosswalk
from .geometry_catalog import load_geometry_catalog
from ..paths import COUNTRY_GEOMETRY_DIR, GEOMETRY_DIR
from .read_posture import prefer_local_geometry_reads
from .published_artifacts import read_artifact_json, read_artifact_bytes
from .geometry_storage_layout import selected_layout_owner


def parquet_accessible(path: Path | None) -> bool:
    """Return True when a parquet path exists locally or is cloud-readable."""
    if path is None:
        return False
    if path.exists():
        return True
    if prefer_local_geometry_reads():
        return False
    if not is_cloud_mode():
        return False
    try:
        cols = parquet_columns(path)
        return bool(cols)
    except Exception:
        return False


def _read_active_json(relative_path: str) -> dict[str, Any] | None:
    """Read one active-lane JSON control, preferring a coherent local tree."""
    local_path = GEOMETRY_DIR.parent / relative_path
    if local_path.exists():
        try:
            payload = json.loads(local_path.read_text(encoding="utf-8"))
            return payload if isinstance(payload, dict) else None
        except (OSError, json.JSONDecodeError):
            return None
    if not prefer_local_geometry_reads() and is_cloud_mode():
        try:
            payload = read_artifact_json(relative_path, lane="active")
            return payload if isinstance(payload, dict) else None
        except Exception:
            return None
    return None


def resolve_country_display_release(iso3: str) -> dict[str, Any] | None:
    """Key the derivative cache by the catalog selection, including same-version corrections."""
    country = str(iso3 or "").strip().upper()
    if not re.fullmatch(r"[A-Z]{3}", country):
        return None
    profiles = [p for p in load_geometry_catalog().get("country_profiles", [])
                if p.get("country_code") == country]
    if len(profiles) != 1:
        return None
    profile = profiles[0]
    # Pre-selection packs still use their independent legacy visual layer.
    # Never use that layer to fill a missing or corrupt selected release.
    selected = profile.get("release_profile") == "selected_display" or "release_manifest_sha256" in profile
    if selected and any(profile.get(k) is not None and not isinstance(profile[k], str)
                        for k in ("detail_release_id", "query_layout_manifest", "query_layout_manifest_sha256")):
        return None
    try:
        return _resolve_display(country, profile.get("release_version"), profile.get("release_id"),
                                profile.get("release_manifest_path"), profile.get("release_manifest_sha256"),
                                selected, profile.get("detail_release_id") if selected else None,
                                profile.get("query_layout_manifest") if selected else None,
                                profile.get("query_layout_manifest_sha256") if selected else None,
                                (selected_layout_owner(country, profile) if profile.get("inherited_admin")
                                 else profile.get("detail_release_id")) if selected else None)
    except OSError:
        # A transient read failure must not become a cached negative result.
        return None


@lru_cache(maxsize=64)
def _resolve_display(country, version, release_id, manifest_ref, manifest_pin, selected,
                     detail_release_id=None, layout_manifest=None, layout_manifest_pin=None,
                     layout_owner=None):
    if not selected:
        return _legacy_display(country)
    if (not re.fullmatch(r"\d+\.\d+\.\d+", str(version))
            or not re.fullmatch(r"[A-Za-z0-9_-]+", str(release_id))
            or manifest_ref != f"geometry/countries/{country}/releases/{version}/manifest.json"
            or not re.fullmatch("[a-f0-9]{64}", str(manifest_pin))):
        return None
    try:
        local = GEOMETRY_DIR.parent / manifest_ref
        if local.is_file():
            body = local.read_bytes()
        elif not prefer_local_geometry_reads() and is_cloud_mode():
            try:
                body = read_artifact_bytes(manifest_ref, lane="active")
            except Exception as exc:
                raise OSError("Unavailable Display manifest") from exc
        else:
            raise FileNotFoundError(manifest_ref)
        if hashlib.sha256(body).hexdigest() != manifest_pin:
            raise OSError("Display manifest digest mismatch")
        doc = json.loads(body)
        if (doc["release_unit"], doc["version"], doc["release_id"]) != (country, version, release_id):
            return None
        selection = doc["runtime"]["display_selection"]
        if selection["contract"] != "country_display_selection_v1":
            return None
        objects = {}
        for item in doc["objects"]:
            for ref in item["source_paths"]:
                if ref in objects:
                    return None
                objects[ref] = item
        artifacts = []
        owners = set()
        unit_root = None
        if (isinstance(detail_release_id, str) and re.fullmatch(r"[A-Za-z0-9_-]+", detail_release_id)
                and isinstance(layout_owner, str) and re.fullmatch(r"[A-Za-z0-9_-]+", layout_owner)):
            directory = f"geometry/units/{country}/releases/{layout_owner}/selected/serving_layout/"
            if (layout_manifest == directory + "manifest.json" == doc["runtime"].get("spatial_query_layout")
                    and layout_manifest in objects and doc.get("detail_release_id") == detail_release_id
                    and ((layout_owner == detail_release_id and layout_manifest_pin is None)
                         or (isinstance(layout_manifest_pin, str)
                             and re.fullmatch(r"[a-f0-9]{64}", layout_manifest_pin)
                             and objects[layout_manifest]["sha256"] == layout_manifest_pin))):
                unit_root = directory
        for row in selection["admin"]:
            owner = row["owner"]
            if owner != "admin_0_3.parquet" and not re.fullmatch(
                    rf"deep/{country}-[A-Z0-9_]+\.parquet", owner):
                return None
            src, dest = row["source"], row["path"]
            if unit_root:
                valid_source = src == unit_root + owner
            else:
                valid_source = re.fullmatch(
                    rf"geometry/countries/{country}/admin_spine/exact/[a-zA-Z0-9_-]+/{re.escape(owner)}", src)
            if owner in owners or not valid_source or objects[src]["sha256"] != row["source_sha256"]:
                return None
            owners.add(owner)
            levels = row["levels"]
            valid_levels = {"0", "1", "2", "3"} if "/" not in owner else {"4", "5", "6"}
            if (not levels or not levels.keys() <= valid_levels
                    or any(type(n) is not int or n <= 0 for n in levels.values())
                    or not re.fullmatch("[a-f0-9]{64}", row["source_sha256"])):
                return None
            if row["representation"] == "exact":
                if src != dest:
                    return None
            elif (row["representation"] != "display" or dest !=
                  f"geometry/countries/{country}/admin_spine/serving/display/{release_id}/{owner}"
                  or not re.fullmatch("[a-f0-9]{64}", row["sha256"])
                  or objects[dest]["sha256"] != row["sha256"]):
                return None
            artifacts.append(dict(role="display_simplified_geometry", relative_path=dest,
                                  path=GEOMETRY_DIR.parent / dest, sha256=objects[dest]["sha256"],
                                  size_bytes=objects[dest]["size_bytes"],
                                  admin_levels=sorted(int(l) for l in row["levels"]),
                                  physical_owner="national" if "/" not in owner else Path(owner).stem))
        if "admin_0_3.parquet" not in owners or sorted(owners) != selection["expected_owners"]:
            return None
        return dict(country=country, release_id=release_id, manifest=doc, artifacts=artifacts,
                    pointer={"current": {"manifest": {"path": manifest_ref, "sha256": manifest_pin}}})
    except (KeyError, ValueError, TypeError, AttributeError):
        return None


resolve_country_display_release.cache_clear = _resolve_display.cache_clear


def _legacy_display(iso3: str) -> dict[str, Any] | None:
    """Resolve Display banks from the one contained country release."""
    country = str(iso3 or "").strip().upper()
    if not re.fullmatch(r"[A-Z]{3}", country):
        return None
    index_path = f"geometry/countries/{country}/index.json"
    index = _read_active_json(index_path)
    index_unit = (index.get("release_unit") or {}) if isinstance(index, dict) else {}
    if not isinstance(index, dict) or str(index_unit.get("id") or "").upper() != country:
        return None
    current = index.get("current") or {}
    manifest_pin = current.get("manifest") or {}
    manifest_path = str(manifest_pin.get("path") or "").replace("\\", "/")
    if not re.fullmatch(rf"geometry/countries/{country}/releases/\d+\.\d+\.\d+/manifest\.json", manifest_path):
        return None
    manifest = _read_active_json(manifest_path)
    manifest_unit = (manifest.get("release_unit") or {}) if isinstance(manifest, dict) else {}
    if not isinstance(manifest, dict) or str(manifest_unit.get("id") or "").upper() != country:
        return None
    display_prefix = str((manifest.get("runtime") or {}).get("display") or "").replace("\\", "/")
    profile = next((item for item in load_geometry_catalog().get("country_profiles") or []
                    if isinstance(item, dict) and str(item.get("country_code") or "").upper() == country), {})
    canonical = profile.get("canonical_runtime_namespace_required") is True
    expected_prefix = (f"geometry/countries/{country}/admin_spine/serving/display/" if canonical
                       else f"geometry/countries/{country}/admin_spine/display/")
    if not display_prefix.startswith(expected_prefix) or not display_prefix.endswith("/"):
        return None
    release_id = (str(manifest.get("release_id") or "") if canonical
                  else display_prefix.rstrip("/").rsplit("/", 1)[-1])
    if not re.fullmatch(r"[a-z0-9_]+", release_id):
        return None

    artifacts: list[dict[str, Any]] = []
    for object_record in manifest.get("objects") or []:
        for value in object_record.get("source_paths") or []:
            relative = str(value).replace("\\", "/").strip("/")
            if not relative.startswith(display_prefix) or not relative.endswith(".parquet"):
                continue
            suffix = relative[len(display_prefix):]
            if suffix == "admin_0_3.parquet":
                levels, owner = [0, 1, 2, 3], "national"
            elif re.fullmatch(r"deep/[A-Z]{3}-.+\.parquet", suffix):
                levels, owner = [4, 5, 6], Path(suffix).stem
            else:
                continue
            artifacts.append({
                "role": "display_simplified_geometry",
                "sha256": object_record.get("sha256"),
                "size_bytes": object_record.get("size_bytes"),
                "path": GEOMETRY_DIR.parent / relative,
                "relative_path": relative,
                "admin_levels": levels,
                "physical_owner": owner,
            })
    if not artifacts:
        return None
    return {
        "country": country,
        "release_id": release_id,
        "pointer": index,
        "manifest": manifest,
        "artifacts": artifacts,
    }


def resolve_country_admin_spine_source(iso3: str) -> Path | None:
    """Use the catalog-owned exact layout selected by point resolution."""
    country = str(iso3 or "").strip().upper()
    if not re.fullmatch(r"[A-Z]{3}", country):
        return None
    # Keep name lookup on the same release selector already exercised by the
    # hosted point resolver.  Duplicating index/manifest interpretation here
    # allowed the two runtime paths to disagree in cloud mode.
    from .admin_spine_query import layout_root

    return layout_root(country) / "admin_0_3.parquet"


def resolve_country_display_geometry_sources(
    iso3: str,
    *,
    admin_level: int | None = None,
    physical_owner: str | None = None,
) -> list[Path]:
    """Return declared Display parquets relevant to a level/physical owner."""
    release = resolve_country_display_release(iso3)
    if not release:
        return []
    owner = str(physical_owner or "").strip()
    paths: list[Path] = []
    for artifact in release["artifacts"]:
        levels = artifact.get("admin_levels") or []
        if admin_level is not None and int(admin_level) not in levels:
            continue
        artifact_owner = str(artifact.get("physical_owner") or "").strip()
        if owner and artifact_owner not in {"national", owner}:
            continue
        # The admitted manifest is the availability contract. Avoid a separate
        # object-store metadata probe before every visual query; the actual
        # projected read remains the definitive health check.
        paths.append(artifact["path"])
    return paths


def resolve_country_display_geometry_source(iso3: str) -> Path | None:
    """Compatibility helper returning the active Admin0--3 Display bank."""
    paths = resolve_country_display_geometry_sources(iso3, admin_level=2)
    return paths[0] if paths else None


def resolve_country_geometry_source(iso3: str, *, admin_level: int | None = None) -> dict[str, Any]:
    """
    Resolve the canonical geometry-loading source for a country request.

    Returned dict keys:
    - `parquet_file`: selected parquet path or None
    - `crosswalk`: loaded crosswalk dict or None
    - `uses_crosswalk`: whether runtime loc_ids must bridge to geometry ids
    - `source_kind`: `authority_spine`, `country_base`, `crosswalk_base`,
      `global_base`, or `missing`
    """
    iso3 = str(iso3 or "").strip().upper()
    if not iso3:
        return {
            "parquet_file": None,
            "crosswalk": None,
            "uses_crosswalk": False,
            "source_kind": "missing",
        }

    country_root = COUNTRY_GEOMETRY_DIR / iso3
    catalog_spine_file = (
        resolve_country_admin_spine_source(iso3)
        if admin_level is None or 0 <= admin_level <= 3
        else None
    )
    authority_spine_file = (
        catalog_spine_file
        if catalog_spine_file is not None
        else country_root / "admin_spine" / "admin_0_3.parquet"
    )
    country_geom_file = country_root / "geometry.parquet"
    global_geom_file = GEOMETRY_DIR / f"{iso3}.parquet"
    crosswalk = load_country_crosswalk(iso3)

    # The released country admin spine is the authority for Admin0-3.  This
    # convention is shared by AUS, CAN, USA, and future country programs; do
    # not add country-specific county or state banks ahead of it.
    if (admin_level is None or 0 <= admin_level <= 3) and parquet_accessible(authority_spine_file):
        return {
            "parquet_file": authority_spine_file,
            "crosswalk": None,
            "uses_crosswalk": False,
            "source_kind": "authority_spine",
        }

    if parquet_accessible(country_geom_file):
        return {
            "parquet_file": country_geom_file,
            "crosswalk": None,
            "uses_crosswalk": False,
            "source_kind": "country_base",
        }

    if crosswalk and parquet_accessible(global_geom_file):
        return {
            "parquet_file": global_geom_file,
            "crosswalk": crosswalk,
            "uses_crosswalk": True,
            "source_kind": "crosswalk_base",
        }

    if parquet_accessible(global_geom_file):
        return {
            "parquet_file": global_geom_file,
            "crosswalk": None,
            "uses_crosswalk": False,
            "source_kind": "global_base",
        }

    return {
        "parquet_file": None,
        "crosswalk": crosswalk if isinstance(crosswalk, dict) else None,
        "uses_crosswalk": False,
        "source_kind": "missing",
    }
