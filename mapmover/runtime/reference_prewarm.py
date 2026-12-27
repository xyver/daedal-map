"""Bounded startup warm set for high-frequency identity conversion."""
from __future__ import annotations

import logging
import os
import hashlib
import json
import re
from pathlib import PurePosixPath
from typing import Any

from ..foundation_helpers import load_country_crosswalk, load_reference_dict
from .admin_spine_query import prewarm_shallow_identity_index
from .global_admin0_query import load_global_admin0_identities
from .geometry_storage_layout import selected_layout_owner, selected_unit_detail


logger = logging.getLogger(__name__)
_warmed_country_selection: tuple[tuple[str, str, str], ...] = ()


def _release_unit_id(manifest: dict[str, Any]) -> str:
    unit = manifest.get("release_unit")
    if isinstance(unit, dict):
        unit = unit.get("id")
    return str(unit or "").upper() if isinstance(unit, str) else ""


def country_routing_selection(catalog: dict[str, Any]) -> tuple[tuple[str, str, str], ...]:
    selected = [
        (str(p.get("country_code") or ""), str(p.get("release_id") or ""), str(p.get("release_version") or ""))
        for p in catalog.get("country_profiles") or []
        if isinstance(p, dict) and p.get("release_status") in {"published", "approved_for_publication"}
    ]
    global_layout = (catalog.get("runtime_query_layouts") or {}).get("global_admin0_point") or {}
    if global_layout.get("layout_id") == "global_admin0_point_query_v3":
        component = global_layout.get("component_bbox_index") or {}
        selected.append(("GLOBAL_ADMIN0_POINT", "global_admin0_point_query_v3",
                         str(component.get("sha256") or "")))
    return tuple(sorted(selected))


def country_routing_selection_is_warm(catalog: dict[str, Any]) -> bool:
    return bool(_warmed_country_selection) and country_routing_selection(catalog) == _warmed_country_selection


def prewarm_country_routing_indexes(catalog: dict[str, Any] | None = None) -> dict[str, Any]:
    """Hydrate the selected country routing controls and Parquet indexes on disk."""
    from .geometry_catalog import load_geometry_catalog
    from .geometry_storage_layout import (
        country_admin_spine_relative, country_reference_relative,
        country_release_manifest_relative, selected_detail_graph,
    )
    from .published_artifacts import (
        artifact_cache_enabled, artifact_prefix, artifact_ref,
        pin_artifact_paths, read_artifact_bytes, resolve_artifact_path,
    )

    # Candidate/staging lanes are mutable and intentionally bypass Tier 2.
    if artifact_ref("geometry/geometry_catalog.json", lane="active").prefix != artifact_prefix("published"):
        return {"skipped": "active lane is not published"}
    if not artifact_cache_enabled():
        raise RuntimeError("Published artifact cache is disabled; country routing indexes cannot be prewarmed")

    selected_catalog = catalog if catalog is not None else load_geometry_catalog()
    profiles = [p for p in selected_catalog.get("country_profiles") or []
                if isinstance(p, dict) and p.get("release_status") in {"published", "approved_for_publication"}]
    if not profiles:
        raise RuntimeError("No published country profiles to prewarm")
    total_bytes = 0
    countries = []
    warm_paths = ["geometry/geometry_catalog.json"]

    def control(relative: str) -> dict[str, Any]:
        payload = json.loads(read_artifact_bytes(relative, lane="active"))
        if not isinstance(payload, dict):
            raise ValueError(f"Invalid country routing control: {relative}")
        warm_paths.append(relative)
        return payload

    for profile in profiles:
        country = str(profile.get("country_code") or "").upper()
        if not re.fullmatch(r"[A-Z]{3}", country):
            raise ValueError("Invalid published country code")
        base = f"geometry/countries/{country}"
        release_id = str(profile.get("release_id") or "")
        owner = selected_unit_detail(country, profile)
        layout_owner = selected_layout_owner(country, profile)
        if profile.get("inherited_admin") and not layout_owner:
            raise ValueError(f"Unbound inherited country layout: {country}")
        selected_prefix = f"geometry/units/{country}/releases/{owner or release_id}/selected/"
        layout_path = str(profile.get("query_layout_manifest") or "")
        graph_path = str(profile.get("reference_graph_manifest") or "")
        if owner or (layout_path.startswith(selected_prefix) and graph_path.startswith(selected_prefix)):
            # New country releases carry a bounded set of small, release-pinned
            # controls. Their large spatial and identity partitions are read on
            # demand; prewarming them would exceed the resident cache budget.
            manifest_path = country_release_manifest_relative(country, profile)
            manifest_bytes = read_artifact_bytes(manifest_path, lane="active")
            manifest = json.loads(manifest_bytes)
            if owner and (hashlib.sha256(manifest_bytes).hexdigest() != profile["release_manifest_sha256"]
                          or manifest.get("detail_release_id") != owner
                          or graph_path not in {
                              manifest_path.removesuffix("manifest.json") + "reference_graph/manifest.json",
                              selected_detail_graph(country, profile),
                          }):
                raise ValueError(f"Country Display predecessor mismatch: {country}")
            if (_release_unit_id(manifest) != country
                    or manifest.get("release_id") != release_id
                    or manifest.get("version") != str(profile.get("release_version") or "")):
                raise ValueError(f"Country selected release manifest differs: {country}")
            runtime = manifest.get("runtime") or {}
            temporal = profile.get("detail_temporal_release") or {}
            temporal_path = (str(temporal.get("path") or "").rstrip("/") + "/" +
                             str(temporal.get("manifest_name") or "manifest.json")) if temporal.get("path") else ""
            controls = {"spatial_query_layout": layout_path, "reference_graph": graph_path}
            if temporal_path:
                controls["temporal_detail_access"] = temporal_path
            pins = {
                str(path): str(item.get("sha256") or "")
                for item in manifest.get("objects") or []
                for path in item.get("source_paths") or []
            }
            for role, relative in controls.items():
                prefix = graph_path if owner and role == "reference_graph" else selected_prefix
                if role == "spatial_query_layout" and profile.get("inherited_admin"):
                    prefix = f"geometry/units/{country}/releases/{layout_owner}/selected/serving_layout/"
                    if pins.get(relative) != profile["query_layout_manifest_sha256"]:
                        raise ValueError(f"Inherited layout pin differs: {country}")
                valid_name = relative.endswith("/manifest.json")
                if role == "temporal_detail_access" and relative == selected_prefix + "temporal_access/release_manifest.json":
                    valid_name = temporal.get("sha256") == pins.get(relative)
                if (not relative.startswith(prefix) or not valid_name
                        or runtime.get(role) != relative
                        or not re.fullmatch(r"[0-9a-f]{64}", pins.get(relative, ""))):
                    raise ValueError(f"Country selected control lacks a release pin: {country} {role}")
                content = read_artifact_bytes(relative, lane="active")
                if hashlib.sha256(content).hexdigest() != pins[relative]:
                    raise ValueError(f"Country selected control hash mismatch: {country} {role}")
                total_bytes += len(content)
                warm_paths.append(relative)
            total_bytes += len(manifest_bytes)
            warm_paths.append(manifest_path)
            countries.append(country)
            continue
        index = control(f"{base}/index.json")
        current = index.get("current") or {}
        release_id = str(profile.get("release_id") or "")
        version = str(profile.get("release_version") or "")
        manifest_path = country_release_manifest_relative(country, profile)
        pin = current.get("manifest") or {}
        if (str((index.get("release_unit") or {}).get("id") or "").upper() != country
                or current.get("release_id") != release_id
                or current.get("version") != version
                or pin.get("path") != manifest_path):
            # Some retained routing indexes predate a catalog-only country
            # revision. Admit the current catalog's bounded controls directly,
            # without warming the predecessor's identity partitions.
            selected = (
                str(profile.get("query_layout_manifest") or ""),
                str(profile.get("reference_graph_manifest") or ""),
            )
            allowed = (f"geometry/countries/{country}/",
                       f"geometry/units/{country}/releases/{release_id}/selected/")
            if not all(path.startswith(allowed) and path.endswith("/manifest.json")
                       and ".." not in PurePosixPath(path).parts for path in selected):
                raise ValueError(f"Country routing release selection changed: {country}")
            # A display release can retain the predecessor's detail layout.
            # Verify both controls against the catalog-pinned display manifest.
            selected_display_pins: dict[str, str] = {}
            if profile.get("release_profile") == "selected_display":
                selected_manifest_bytes = read_artifact_bytes(manifest_path, lane="active")
                if hashlib.sha256(selected_manifest_bytes).hexdigest() != profile.get("release_manifest_sha256"):
                    raise ValueError(f"Country selected release manifest pin mismatch: {country}")
                selected_manifest = json.loads(selected_manifest_bytes)
                if (selected_manifest.get("release_id") != release_id
                        or str(selected_manifest.get("version") or "") != version):
                    raise ValueError(f"Country selected release manifest differs: {country}")
                selected_display_pins = {
                    str(path): str(item.get("sha256") or "")
                    for item in selected_manifest.get("objects") or []
                    if isinstance(item, dict)
                    for path in item.get("source_paths") or []
                }
                total_bytes += len(selected_manifest_bytes)
                warm_paths.append(manifest_path)
            for relative in selected:
                content = read_artifact_bytes(relative, lane="active")
                control_manifest = json.loads(content)
                control_release_id = control_manifest.get("release_id")
                valid_release_id = control_release_id == release_id
                if profile.get("release_profile") == "selected_display":
                    if relative == layout_path and profile.get("detail_release_id"):
                        valid_release_id = valid_release_id or control_release_id == profile["detail_release_id"]
                    valid_release_id = valid_release_id and selected_display_pins.get(relative) == hashlib.sha256(content).hexdigest()
                if control_manifest.get("status") != "PASS" or not valid_release_id:
                    raise ValueError(f"Country catalog-selected control differs: {country}")
                total_bytes += len(content)
                warm_paths.append(relative)
            countries.append(country)
            continue
        manifest_bytes = read_artifact_bytes(manifest_path, lane="active")
        warm_paths.append(manifest_path)
        if hashlib.sha256(manifest_bytes).hexdigest() != pin.get("sha256"):
            raise ValueError(f"Country routing manifest pin mismatch: {country}")
        manifest = json.loads(manifest_bytes)
        if _release_unit_id(manifest) != country:
            raise ValueError(f"Country routing manifest owner mismatch: {country}")
        exact = str((manifest.get("runtime") or {}).get("exact") or "")
        graph = country_reference_relative(country, profile)
        expected_exact = country_admin_spine_relative(country, profile)
        if exact != expected_exact or (manifest.get("runtime") or {}).get("reference") != f"{base}/reference/":
            raise ValueError(f"Country routing runtime paths mismatch: {country}")
        graph_manifest = control(graph + "manifest.json")
        discovery_manifest = control(f"{base}/reference_discovery/manifest.json")
        graph_release = str(graph_manifest.get("release_id") or "")
        source_graph = (discovery_manifest.get("source_graphs") or {}).get(country) or {}
        if (not graph_release or discovery_manifest.get("status") != "PASS"
                or discovery_manifest.get("artifact") != "identifier_index.parquet"
                or set(discovery_manifest.get("source_graphs") or {}) != {country}
                or source_graph.get("release_id") != graph_release):
            raise ValueError(f"Country discovery index is not pinned to its graph: {country}")

        hashes = {}
        for item in manifest.get("objects") or []:
            for path in item.get("source_paths") or []:
                hashes[str(path)] = str(item.get("sha256") or "")
        selected = (
            (exact + "loc_id_routes.parquet", hashes.get(exact + "loc_id_routes.parquet")),
            (graph + "identity_routes.parquet", hashes.get(graph + "identity_routes.parquet")),
            (f"{base}/reference_discovery/identifier_index.parquet", discovery_manifest.get("sha256")),
        )
        for relative, expected_hash in selected:
            if not re.fullmatch(r"[0-9a-f]{64}", str(expected_hash or "")):
                raise ValueError(f"Country routing index lacks a hash pin: {relative}")
            local = resolve_artifact_path(relative, lane="active", max_bytes=64 * 1024 * 1024)
            if local is None:
                raise RuntimeError(f"Country routing index could not be cached: {relative}")
            digest = hashlib.sha256()
            with local.open("rb") as stream:
                for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(chunk)
            if digest.hexdigest() != expected_hash:
                raise ValueError(f"Country routing index hash mismatch: {relative}")
            total_bytes += local.stat().st_size
            warm_paths.append(relative)
        countries.append(country)
    marine_reference_bytes = 0
    marine_profile = next((
        item for item in selected_catalog.get("domain_profiles") or []
        if isinstance(item, dict)
        and str(item.get("release_unit_id") or "").upper() == "MARINE"
    ), None)
    marine_release = marine_profile.get("active_release") if isinstance(marine_profile, dict) else None
    if isinstance(marine_release, dict) and marine_release.get("publication_status") in {
        "published", "approved_for_publication",
    }:
        graph = (marine_release.get("runtime_artifacts") or {}).get("reference_graph") or {}
        relative = str(graph.get("path") or "")
        expected_hash = str(graph.get("sha256") or "")
        if (not (relative.startswith("geometry/marine/") or relative.startswith("geometry/domains/MARINE/"))
                or not relative.endswith("/manifest.json")
                or ".." in PurePosixPath(relative).parts
                or not re.fullmatch(r"[0-9a-f]{64}", expected_hash)):
            raise ValueError("Selected Marine Reference graph lacks a safe catalog pin")
        content = read_artifact_bytes(relative, lane="active")
        if hashlib.sha256(content).hexdigest() != expected_hash:
            raise ValueError("Selected Marine Reference graph hash mismatch")
        graph_manifest = json.loads(content)
        if (graph_manifest.get("status") != "PASS"
                or graph_manifest.get("release_id") != marine_release.get("release_id")):
            raise ValueError("Selected Marine Reference graph differs from catalog")
        marine_reference_bytes = len(content)
        warm_paths.append(relative)
    global_component_bbox_bytes = 0
    global_layout = (selected_catalog.get("runtime_query_layouts") or {}).get("global_admin0_point") or {}
    if global_layout.get("layout_id") == "global_admin0_point_query_v3":
        component = global_layout.get("component_bbox_index") or {}
        relative = str(component.get("path") or "")
        expected_hash = str(component.get("sha256") or "")
        point_path = str((global_layout.get("point_bank") or {}).get("path") or "")
        point_root = PurePosixPath(point_path).parent
        expected_path = str(point_root / "component_bbox_index.parquet")
        if (point_root.as_posix() == "."
                or not point_root.as_posix().startswith("geometry/runtime/global_admin0_point/releases/")
                or PurePosixPath(point_path).name != "point_bank.parquet"
                or relative != expected_path
                or ".." in point_root.parts
                or not re.fullmatch(r"[0-9a-f]{64}", expected_hash)):
            raise ValueError("Global Admin0 component index lacks its admitted path or hash pin")
        local = resolve_artifact_path(relative, lane="active", max_bytes=2 * 1024 * 1024)
        if local is None:
            raise RuntimeError("Global Admin0 component index could not be cached")
        digest = hashlib.sha256()
        with local.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        if digest.hexdigest() != expected_hash:
            raise ValueError("Global Admin0 component index hash mismatch")
        global_component_bbox_bytes = local.stat().st_size
        warm_paths.append(relative)
    pinned_bytes = pin_artifact_paths(warm_paths)
    result = {"countries": countries, "index_bytes": total_bytes,
              "marine_reference_bytes": marine_reference_bytes,
              "global_component_bbox_bytes": global_component_bbox_bytes,
              "pinned_bytes": pinned_bytes}
    global _warmed_country_selection
    _warmed_country_selection = country_routing_selection(selected_catalog)
    logger.info("Country routing index pre-warmer complete: %s", result)
    return result


def _identity_targets(catalog: dict[str, Any]) -> list[str]:
    """An explicit empty list disables optional warming. Never learn from raw traffic."""
    value = os.getenv("DAEDAL_PREWARM_IDENTITY_COUNTRIES")
    if value is None:
        return ["USA"]
    available = {code for code, _, _ in country_routing_selection(catalog)}
    targets = dict.fromkeys(part.strip().upper() for part in value.split(","))
    return [code for code in targets if re.fullmatch("[A-Z]{3}", code) and code in available][:3]


def prewarm_reference_identities() -> dict[str, Any]:
    """Warm global helpers and at most three shallow country identity slices."""
    iso_codes = load_reference_dict("iso_codes.json") or {}
    country_aliases = load_reference_dict("country_aliases.json") or {}
    codes = list(dict.fromkeys(
        str(value).strip().upper()
        for section in ("common_countries", "commonly_missing")
        for value in ((iso_codes.get(section) or {}).get("codes") or [])
        if str(value).strip()
    ))
    from .geometry_catalog import load_geometry_catalog
    catalog = load_geometry_catalog()
    display = (catalog.get("runtime_query_layouts") or {}).get("global_admin0_display") or {}
    admin0 = (load_global_admin0_identities(codes) or {}) if display.get("layout_id") == "global_admin0_display_v1" else {}
    targets = _identity_targets(catalog)
    counts = {}
    failed = []
    usa_crosswalk = {}
    for code in targets:
        try:
            if code == "USA":
                usa_crosswalk = load_country_crosswalk(code) or {}
            counts[code] = prewarm_shallow_identity_index(code, maximum_level=2)
        except Exception as exc:
            failed.append(code)
            logger.warning("Optional identity warm failed for %s (%s)", code, type(exc).__name__)
    result = {
        "identity_targets": targets,
        "identity_rows": counts,
        "identity_failures": failed,
        "iso_codes": len(codes),
        "country_aliases": len(country_aliases.get("aliases") or {}),
        "global_admin0_identities": len(admin0),
        "usa_crosswalk_sections": len(usa_crosswalk),
        "usa_admin0_2_identities": counts.get("USA", 0),
    }
    logger.info("Reference identity pre-warmer complete: %s", result)
    return result
