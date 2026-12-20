"""Single path contract for the contained Published Geometry namespace."""

from __future__ import annotations

import re
from pathlib import Path, PurePosixPath
from typing import Any


def _country(value: str) -> str:
    country = str(value or "").strip().upper()
    if not re.fullmatch(r"[A-Z]{3}", country):
        raise ValueError(f"Invalid country code: {value!r}")
    return country


def country_release_id(profile: dict[str, Any]) -> str:
    release_id = str(profile.get("release_id") or (profile.get("active_release") or {}).get("release_id") or "").strip()
    if not re.fullmatch(r"[a-z0-9_]+", release_id):
        raise ValueError("Country profile has no safe active release_id")
    return release_id


def catalog_artifact_path(data_root: Path, record: Any) -> Path | None:
    """Resolve one catalog artifact record beneath the shared data root."""
    relative = str(record.get("path") or "").strip() if isinstance(record, dict) else ""
    normalized = PurePosixPath(relative.replace("\\", "/"))
    if (
        not relative
        or normalized.is_absolute()
        or any(part in {"", ".", ".."} for part in normalized.parts)
        or not normalized.parts
        or normalized.parts[0] != "geometry"
    ):
        return None
    return data_root.joinpath(*normalized.parts)


def selected_unit_detail(country: str, profile: dict[str, Any]) -> str | None:
    """Allow a Display successor to retain its explicitly selected unit layout."""
    if profile.get("inherited_admin"):
        return profile.get("detail_release_id") if _inherited_layout_owner(country, profile) else None
    owner = profile.get("detail_release_id")
    if (profile.get("release_profile") == "selected_display"
            and profile.get("country_code", country) == country
            and re.fullmatch(r"[a-f0-9]{64}", str(profile.get("release_manifest_sha256") or ""))
            and isinstance(owner, str) and re.fullmatch(r"[a-z0-9_]+", owner)
            and profile.get("query_layout_manifest") ==
            f"geometry/units/{_country(country)}/releases/{owner}/selected/serving_layout/manifest.json"):
        return owner
    return None


def selected_layout_owner(country: str, profile: dict[str, Any]) -> str | None:
    """An additive release keeps its own graph and a pinned earlier Admin layout."""
    if profile.get("inherited_admin"):
        return _inherited_layout_owner(country, profile)
    return selected_unit_detail(country, profile)


def _inherited_layout_owner(country: str, profile: dict[str, Any]) -> str | None:
    inherited = profile.get("inherited_admin")
    if not isinstance(inherited, dict):
        return None
    owner = inherited.get("predecessor")
    current = profile.get("release_id")
    if (profile.get("release_profile") != "selected_display" or profile.get("country_code") != country
            or not isinstance(owner, str) or not re.fullmatch(r"[a-z0-9_]+", owner)
            or not isinstance(current, str) or not re.fullmatch(r"[a-z0-9_]+", current)
            or owner == current or current != inherited.get("release_id")
            or current != profile.get("detail_release_id")
            or not all(re.fullmatch(r"[a-f0-9]{64}", str(pin or "")) for pin in (
                profile.get("release_manifest_sha256"), profile.get("query_layout_manifest_sha256"),
                inherited.get("baseline_sha256"), inherited.get("gate2_sha256")))
            or profile.get("query_layout_manifest") !=
            f"geometry/units/{_country(country)}/releases/{owner}/selected/serving_layout/manifest.json"):
        return None
    return owner


def country_admin_spine_root(data_root: Path, country: str, profile: dict[str, Any]) -> Path:
    code = _country(country)
    release_id = country_release_id(profile)
    declared = catalog_artifact_path(data_root, {"path": profile.get("query_layout_manifest")})
    release_root = (data_root / "geometry" / "units" / code / "releases"
                    / (selected_layout_owner(code, profile) or release_id) / "selected")
    country_spine = data_root / "geometry" / "countries" / code / "admin_spine"
    if (declared is not None and declared.name == "manifest.json"
            and declared.parent.is_relative_to(release_root)):
        return declared.parent
    if profile.get("canonical_runtime_namespace_required") is True:
        return country_spine / "serving" / "exact"
    legacy_root = country_spine / "exact"
    # A Display-only successor may retain its pinned Detail edition.
    owner = profile.get("detail_release_id")
    if (profile.get("release_profile") == "selected_display"
            and re.fullmatch(r"[a-f0-9]{64}", str(profile.get("release_manifest_sha256") or ""))
            and isinstance(owner, str) and re.fullmatch(r"[a-z0-9_]+", owner)
            and declared == legacy_root / owner / "manifest.json"):
        return declared.parent
    if (declared is not None and declared.name == "manifest.json" and declared.parent.parent == legacy_root
            and re.fullmatch(re.escape(release_id) + r"(?:_v[0-9]+)?", declared.parent.name)):
        return declared.parent
    return legacy_root / release_id


def selected_detail_graph(country: str, profile: dict[str, Any]) -> str | None:
    """The only graph path a Display release may inherit from its selected unit."""
    owner = selected_unit_detail(country, profile)
    if owner:
        return f"geometry/units/{_country(country)}/releases/{owner}/selected/runtime/reference_graph/manifest.json"
    return None


def country_reference_root(data_root: Path, country: str, profile: dict[str, Any]) -> Path:
    code = _country(country)
    declared = catalog_artifact_path(data_root, {"path": profile.get("reference_graph_manifest")})
    if declared is not None and profile.get("reference_graph_manifest") == selected_detail_graph(code, profile):
        return declared.parent
    country_root = data_root / "geometry" / "countries" / code
    release_root = (data_root / "geometry" / "units" / code / "releases"
                    / country_release_id(profile) / "selected")
    if (declared is not None and declared.name == "manifest.json"
            and (declared.parent.is_relative_to(country_root)
                 or declared.parent.is_relative_to(release_root))):
        return declared.parent
    if profile.get("canonical_runtime_namespace_required") is True:
        return data_root / "geometry" / "countries" / code / "reference" / "graph"
    return data_root / "geometry" / "countries" / code / "reference" / country_release_id(profile)


def country_admin_spine_relative(country: str, profile: dict[str, Any]) -> str:
    """Published relative prefix for the selected country admin spine."""
    return country_admin_spine_root(Path(), country, profile).as_posix().rstrip("/") + "/"


def country_reference_relative(country: str, profile: dict[str, Any]) -> str:
    """Published relative prefix for the selected country reference graph."""
    return country_reference_root(Path(), country, profile).as_posix().rstrip("/") + "/"


def country_crosswalk_artifact_path(
    data_root: Path, relative: str, *, cloud_mode: bool,
) -> Path | None:
    """Resolve a release-owned crosswalk with its local authoring-tree fallback."""
    clean = catalog_artifact_path(data_root, {"path": relative})
    if clean is None or cloud_mode or clean.is_file():
        return clean
    parts = PurePosixPath(str(relative).replace("\\", "/")).parts
    if (
        len(parts) >= 7
        and parts[:2] == ("geometry", "countries")
        and re.fullmatch(r"[A-Z]{3}", parts[2])
        and parts[3] == "crosswalks"
        and re.fullmatch(r"[a-z0-9_]+", parts[4])
    ):
        authoring = data_root.joinpath(*parts[:4], *parts[5:])
        if authoring.is_file():
            return authoring
    return clean


def country_catalog_relative(country: str) -> str:
    return f"geometry/countries/{_country(country)}/reference/catalog.json"


def country_release_manifest_relative(country: str, profile: dict[str, Any]) -> str:
    code = _country(country)
    version = str(profile.get("release_version") or "").strip()
    if not re.fullmatch(r"[0-9]+(?:\.[0-9]+){2}", version):
        raise ValueError("Country profile has no safe release_version")
    selected = str(profile.get("release_manifest_path") or "").replace("\\", "/")
    if selected:
        prefix = f"geometry/countries/{code}/releases/{version}/"
        if not selected.startswith(prefix) or not re.fullmatch(
            rf"{re.escape(prefix)}(?:manifest|control_[a-z0-9_]+/contained_manifest)\.json", selected
        ):
            raise ValueError("Country profile has an unsafe release_manifest_path")
        return selected
    return f"geometry/countries/{code}/releases/{version}/manifest.json"


def released_artifact_paths_by_hash(manifest: dict[str, Any]) -> dict[str, tuple[str, ...]]:
    """Return the clean published paths declared by one contained release."""
    paths: dict[str, tuple[str, ...]] = {}
    for item in manifest.get("objects") or []:
        if not isinstance(item, dict):
            continue
        digest = str(item.get("sha256") or "").strip().lower()
        declared = tuple(
            str(path).replace("\\", "/")
            for path in item.get("source_paths") or []
            if str(path).startswith("geometry/")
        )
        if re.fullmatch(r"[0-9a-f]{64}", digest) and declared:
            paths[digest] = declared
    return paths


def released_artifact_path(
    source_path: str,
    sha256: str,
    paths_by_hash: dict[str, tuple[str, ...]],
    *, strict: bool = False,
) -> str:
    """Resolve an embedded source path through the release's hash authority.

    Reference-graph indexes deliberately pin payload hashes.  The contained
    namespace release manifest maps those same hashes to their current object
    paths, so readers do not need hard-coded migration rules or path aliases.
    """
    original = str(source_path or "").replace("\\", "/")
    candidates = paths_by_hash.get(str(sha256 or "").strip().lower()) or ()
    if not candidates:
        raise ValueError(f"Released artifact hash is absent from the active manifest: {sha256}")
    if strict:
        if original not in candidates:
            raise ValueError(f"Graph path is not declared by the active release: {original}")
        if "/relationships/" in original or "/candidates/" in original:
            raise ValueError(f"Graph path names an authoring namespace: {original}")
        return original
    # A release manifest may intentionally retain both its release-owned path
    # and a byte-identical stable runtime projection.  When the graph index
    # already names one of those declared paths, that exact path is the
    # unambiguous authority; basename matching is only a migration fallback.
    if original in candidates:
        return original
    if len(candidates) == 1:
        return candidates[0]
    basename = original.rsplit("/", 1)[-1]
    same_name = [path for path in candidates if path.rsplit("/", 1)[-1] == basename]
    if len(same_name) == 1:
        return same_name[0]
    raise ValueError(f"Released artifact hash has ambiguous active paths: {sha256}")


def global_admin0_exact_relative() -> str:
    return "geometry/global/exact/admin_0.parquet"


def global_admin0_exact_path_from_geometry_root(geometry_root: Path) -> Path:
    return geometry_root / "global/exact/admin_0.parquet"


def global_admin0_point_path(data_root: Path, record: Any, *, cloud_mode: bool) -> Path | None:
    """Resolve only the point bank selected by the active catalog."""
    return catalog_artifact_path(data_root, record)
