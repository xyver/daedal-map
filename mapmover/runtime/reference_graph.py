"""Read the integrated geographic reference graph selected for this runtime.

Hosted deployments use their configured published data tree. Local processes
may point ``GEOGRAPHY_REFERENCE_GRAPH_ROOT`` at one unpublished candidate or
a JSON array of candidate roots for a country batch without uploading data.
"""

from __future__ import annotations

import json
import hashlib
import math
import os
import re
from datetime import date
from functools import lru_cache

import pyarrow.parquet as pq
from pathlib import Path
from typing import Any, Callable

from ..catalog_cache_policy import control_catalog_cache_epoch
from ..duckdb_helpers import is_cloud_mode, lease_query_connection, parquet_columns, path_to_uri, select_rows
from ..paths import DATA_ROOT
from ..runtime_config import get_runtime_config
from .published_artifacts import read_artifact_bytes, read_artifact_json, relative_data_path
from .geometry_catalog import load_geometry_catalog
from .geometry_storage_layout import (
    catalog_artifact_path,
    country_reference_root,
    country_release_manifest_relative,
    released_artifact_path,
    released_artifact_paths_by_hash,
)


ENV_NAME = "GEOGRAPHY_REFERENCE_GRAPH_ROOT"
PUBLIC_ALIAS_TYPE = "preferred_public_loc_id"
PUBLIC_REFERENCE_PREFIX = "public."
LEGACY_PUBLIC_REFERENCE_PREFIX = "daedalmap.public."


class ReferenceRouteUnavailable(RuntimeError):
    """An exact graph lookup cannot use its declared routing index safely."""


def _candidate_admission_required(profile: dict[str, Any]) -> bool:
    if (profile.get("candidate_admission_required") is True
            or profile.get("canonical_runtime_namespace_required") is True):
        return True
    if str(profile.get("country_code") or "").upper() != "USA":
        return False
    version = str(profile.get("release_version") or "")
    if not re.fullmatch(r"\d+\.\d+\.\d+", version):
        return True
    return tuple(map(int, version.split("."))) >= (1, 3, 6)


def _candidate_admission_valid(manifest: dict[str, Any]) -> bool:
    pins = manifest.get("source_manifest_hashes")
    admission = manifest.get("candidate_admission") or {}
    approved = admission.get("approved_source_manifest_hashes") if isinstance(admission, dict) else None
    return (
        manifest.get("status") == "PASS"
        and isinstance(pins, dict) and bool(pins)
        and isinstance(admission, dict)
        and admission.get("status") == "approved_candidate"
        and isinstance(admission.get("approved_package_count"), int)
        and admission["approved_package_count"] > 0
        and isinstance(approved, dict)
        and len(approved) == admission["approved_package_count"]
        and all(pins.get(path) == digest for path, digest in approved.items())
        and admission.get("source_manifest_hashes") == pins
    )


def _require_candidate_admission(root: Path, profile: dict[str, Any]) -> None:
    if _candidate_admission_required(profile) and not _candidate_admission_valid(
        _graph_json(root / "manifest.json") or {}
    ):
        raise ReferenceRouteUnavailable(
            f"{profile.get('country_code')} reference graph lacks approved_candidate admission"
        )

#: Every country publishes its graph in the same place and the same shape.
#: There is one format - a hash-pinned partition index - so this module never
#: branches on generation. A country is discovered by its directory, not by a
#: hardcoded default, which is what lets families and countries be added one at
#: a time without touching the runtime.
COUNTRY_GRAPH_GLOB = "geometry/countries/*/reference_graph"
GLOBAL_GRAPH_RELATIVE = Path("geometry/global/reference_graph")
MARINE_GRAPH_RELATIVE = Path("geometry/marine/reference_graph")
COUNTRY_REQUIRED_FILES = (
    "identity_partitions.parquet", "endpoint_families.parquet", "manifest.json",
)
FULL_GRAPH_FILES = (
    "identity_partitions.parquet", "alias_partitions.parquet",
    "shape_partitions.parquet", "relationship_partitions.parquet",
    "endpoint_families.parquet", "source_manifests.parquet", "manifest.json",
)
IDENTITY_ROUTE_INDEX = "identity_routes.parquet"
ALIAS_SYSTEM_ROUTE_INDEX = "alias_system_routes.parquet"
# v2 adds valid_from/valid_to for dated alias systems; v1 indexes have none.
DISCOVERY_INDEX_SCHEMAS = frozenset({"reference_discovery_index_v1", "reference_discovery_index_v2"})
COUNTRY_DISCOVERY_DIRECTORY = Path("reference_discovery")

#: Identity columns read from partitions. Partitions span countries and
#: families with differing schemas, and some carry a GEOMETRY column DuckDB
#: cannot return through ``SELECT *``. Naming the columns keeps the result
#: stable; ``union_by_name`` fills a missing one with NULL.
IDENTITY_COLUMNS = (
    "loc_id", "family", "geography_family", "native_id", "name", "parent_loc_id", "admin_level",
    "namespace_release", "valid_from", "valid_to", "frame_id", "has_shape", "geometry_bank",
    "geometry_status", "source_system", "source_vintage", "geometry_loc_id",
    "source_loc_id", "source_native_subtype", "subtype", "sibling_level", "sibling_anchor_loc_id",
    "smallest_full_container_loc_id", "crosses_sibling_boundaries_at_or_above_anchor",
    "source_area_sq_km", "assignment_method",
)

#: Index file naming the partitions for each logical table.
PARTITION_INDEXES = {
    "identities": "identity_partitions.parquet",
    "identity_versions": "identity_partitions.parquet",
    "aliases": "alias_partitions.parquet",
    "relationships": "relationship_partitions.parquet",
}

IDENTITY_RECENCY_ORDER = (
    "CASE WHEN valid_to IS NULL OR CAST(valid_to AS VARCHAR) = '' THEN 0 ELSE 1 END ASC, "
    "NULLIF(CAST(valid_from AS VARCHAR), '') DESC NULLS LAST, "
    "NULLIF(CAST(namespace_release AS VARCHAR), '') DESC NULLS LAST, "
    "NULLIF(CAST(source_vintage AS VARCHAR), '') DESC NULLS LAST, "
    "NULLIF(CAST(geography_family AS VARCHAR), '') DESC NULLS LAST, "
    "NULLIF(CAST(family AS VARCHAR), '') DESC NULLS LAST"
)


def _sql_path(path: Path) -> str:
    return path_to_uri(path).replace("'", "''")


def _connection():
    return lease_query_connection()


def _relative_data_path(path: Path) -> str:
    return relative_data_path(path, data_root=DATA_ROOT)


@lru_cache(maxsize=16)
def _load_graph_json(path_text: str, cloud_mode: bool) -> dict[str, Any] | None:
    path = Path(path_text)
    if not cloud_mode:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
            return payload if isinstance(payload, dict) else None
        except (OSError, json.JSONDecodeError):
            return None

    try:
        # Keep JSON sidecars on the same configured immutable lane as the
        # Parquet graph files. Production's active lane is ``published``;
        # isolated operator QA may explicitly select ``staging``.
        payload = read_artifact_json(_relative_data_path(path), lane="active")
        return payload if isinstance(payload, dict) else None
    except Exception:
        return None


def _graph_json(path: Path) -> dict[str, Any] | None:
    return _load_graph_json(str(path.resolve()), is_cloud_mode())


@lru_cache(maxsize=16)
def _missing_graph_files(
    root_text: str,
    cloud_mode: bool,
    required_files: tuple[str, ...] = COUNTRY_REQUIRED_FILES,
) -> tuple[str, ...]:
    root = Path(root_text)
    missing: list[str] = []
    for filename in required_files:
        path = root / filename
        if filename.endswith(".json"):
            available = _load_graph_json(str(path.resolve()), cloud_mode) is not None
        elif cloud_mode:
            try:
                available = bool(parquet_columns(path))
            except Exception:
                available = False
        else:
            available = path.is_file()
        if not available:
            missing.append(filename)
    return tuple(missing)


def _manifest_declares_graph_indexes(root: Path, country: str) -> bool:
    """Use the published graph's verified roster to discover its routing root."""
    manifest = _graph_json(root / "manifest.json") or {}
    hashes = manifest.get("output_hashes") or {}
    return (
        manifest.get("status") == "PASS"
        and manifest.get("country") == country
        and isinstance(hashes, dict)
        and all(
            re.fullmatch(r"[0-9a-f]{64}", str(hashes.get(name) or ""))
            for name in COUNTRY_REQUIRED_FILES if name.endswith(".parquet")
        )
    )


@lru_cache(maxsize=4)
def _discover_roots(data_root_text: str, override: str, cloud_mode: bool,
                    _catalog_epoch: int = 0) -> tuple[tuple[str, str], ...]:
    data_root = Path(data_root_text)
    if override:
        if override.startswith("["):
            if cloud_mode:
                raise ValueError("multi-country graph override is local-only")
            values = json.loads(override)
            if not isinstance(values, list) or not values or any(
                not isinstance(value, str) or not value.strip() for value in values
            ):
                raise ValueError("candidate graph override must be a nonempty path array")
            selected: list[tuple[str, str]] = []
            seen: set[str] = set()
            for value in values:
                path = Path(value)
                resolved = path.resolve() if path.is_absolute() else (data_root / path).resolve()
                if data_root.resolve() not in resolved.parents:
                    raise ValueError("candidate graph root escaped DATA_ROOT")
                if _missing_graph_files(str(resolved), cloud_mode):
                    raise ValueError(f"candidate graph root is incomplete: {resolved}")
                country = _country_for_root(resolved)
                if not country or country in seen:
                    raise ValueError("candidate graph roots have missing or duplicate countries")
                seen.add(country)
                selected.append((country, str(resolved)))
            return tuple(sorted(selected))
        path = Path(override)
        resolved = path.resolve() if path.is_absolute() else (data_root / path).resolve()
        country = _country_for_root(resolved)
        return ((country, str(resolved)),) if country else (("", str(resolved)),)
    found: list[tuple[str, str]] = []
    for profile in load_geometry_catalog().get("country_profiles") or []:
        if not isinstance(profile, dict):
            continue
        country = str(profile.get("country_code") or "").strip().upper()
        status = str(profile.get("release_status") or "")
        if len(country) != 3 or status not in {"approved_for_publication", "published"}:
            continue
        try:
            clean_candidate = country_reference_root(data_root, country, profile).resolve()
        except ValueError:
            continue
        if cloud_mode:
            candidate = clean_candidate
            try:
                _require_candidate_admission(candidate, profile)
            except ReferenceRouteUnavailable:
                continue
            # The published manifest binds these indexes. Probing their Parquet
            # schemas here would let a transient read suppress the entire
            # country for the lifetime of the cached discovery snapshot.
            if _manifest_declares_graph_indexes(candidate, country):
                found.append((country, str(candidate)))
                continue
        else:
            # Local authoring uses the admitted builder output. Published cloud
            # has exactly one supported path: the contained reference root.
            relative = str(profile.get("reference_graph_manifest") or "").replace("\\", "/")
            candidate = (data_root / relative).parent.resolve() if relative.endswith("/manifest.json") else clean_candidate
        if not _missing_graph_files(str(candidate), cloud_mode):
            found.append((country, str(candidate)))
    if cloud_mode:
        return tuple(found)
    admitted = {country for country, _ in found}
    for candidate in sorted(data_root.glob(COUNTRY_GRAPH_GLOB)):
        if _missing_graph_files(str(candidate.resolve()), cloud_mode):
            continue
        manifest = _graph_json(candidate / "manifest.json") or {}
        if manifest.get("graph_scope") not in (None, "", "country"):
            continue
        if str(manifest.get("completeness_status") or "").startswith("partial"):
            continue
        country = _country_for_root(candidate.resolve())
        if country and country not in admitted:
            found.append((country, str(candidate.resolve())))
    return tuple(found)


def _country_for_root(root: Path) -> str:
    manifest = _graph_json(root / "manifest.json") or {}
    country = str(manifest.get("country") or "").strip().upper()
    if country:
        return country
    # Fall back to the owning directory so a graph is still selectable when its
    # manifest predates the country field.
    parts = root.parts
    return parts[parts.index("countries") + 1].upper() if "countries" in parts else ""


def reference_graph_roots() -> dict[str, Path]:
    """Return every discoverable country graph, keyed by ISO3."""
    override = str(os.getenv(ENV_NAME, "")).strip()
    cloud_mode = is_cloud_mode()
    catalog_epoch = control_catalog_cache_epoch() if cloud_mode and not override else 0
    return {
        country: Path(path)
        for country, path in _discover_roots(str(DATA_ROOT), override, cloud_mode, catalog_epoch)
    }


def clear_reference_graph_cache() -> None:
    _load_graph_json.cache_clear()
    _selected_administrative_events.cache_clear()
    _missing_graph_files.cache_clear()
    _discover_roots.cache_clear()
    _country_discovery_index_current.cache_clear()
    _release_paths.cache_clear()
    _partition_source_map.cache_clear()
    _alias_system_index_rows.cache_clear()
    _compact_admin_route_specs.cache_clear()


@lru_cache(maxsize=32)
def _release_paths(unit: str, scope: str = "country", release_id: str = "",
                   _catalog_epoch: int = 0) -> dict[str, tuple[str, ...]]:
    """Load the selected release's hash-to-path authority for any graph scope."""
    domain = scope != "country"
    profile = next(
        (
            item for item in load_geometry_catalog().get("domain_profiles" if domain else "country_profiles") or []
            if isinstance(item, dict)
            and str(item.get("release_unit_id" if domain else "country_code") or "").upper() == unit
            and (domain or str(item.get("release_status") or "") in {"approved_for_publication", "published"})
        ),
        None,
    )
    if profile is None:
        return {}
    if domain:
        # Domain catalogs already select a pinned release manifest, whose objects
        # use the same hash/source_paths contract as country releases. Workflow
        # labels can survive publication; the active catalog is the selector.
        version = str(profile.get("release_version") or "")
        pin = (profile.get("active_release") or {}).get("manifest") or {}
        selected_path = str(pin.get("path") or "").replace("\\", "/")
        release_prefix = f"geometry/{unit.lower()}/releases/{version}/"
        if (not re.fullmatch(r"[A-Z][A-Z0-9_]*", unit)
                or not re.fullmatch(r"\d+\.\d+\.\d+", version)
                or not release_id or release_id != profile.get("release_id")
                or not selected_path.startswith(release_prefix)
                or not selected_path.endswith("/manifest.json")
                or ".." in selected_path.split("/")):
            raise ReferenceRouteUnavailable(f"{unit} graph differs from the selected domain release")
        raw = read_artifact_bytes(pin["path"], lane="active")
        if hashlib.sha256(raw).hexdigest() != pin.get("sha256") or len(raw) != pin.get("bytes"):
            raise ReferenceRouteUnavailable(f"{unit} release manifest differs from its catalog pin")
        manifest = json.loads(raw)
        if (manifest.get("release_unit", {}).get("id") != unit
                or manifest.get("release_id") != release_id or manifest.get("version") != version):
            raise ReferenceRouteUnavailable(f"{unit} release manifest identity differs")
        return released_artifact_paths_by_hash(manifest)
    try:
        relative = country_release_manifest_relative(unit, profile)
        manifest = read_artifact_json(relative, lane="active") if is_cloud_mode() else _graph_json(DATA_ROOT / relative)
    except Exception:
        return {}
    runtime = (manifest or {}).get("runtime") or {}
    expected_reference = f"geometry/countries/{unit}/reference/"
    declared_graph = str(profile.get("reference_graph_manifest") or "")
    contained_graph = str(runtime.get("reference_graph") or "")
    if contained_graph:
        if (contained_graph != declared_graph
                or manifest.get("release_id") != profile.get("release_id")
                or manifest.get("version") != profile.get("release_version")):
            return {}
    elif str(runtime.get("reference") or "") != expected_reference:
        return {}
    return released_artifact_paths_by_hash(manifest or {})


def _strict_country_layout(country: str) -> bool:
    profile = next((
        item for item in load_geometry_catalog().get("country_profiles") or []
        if isinstance(item, dict) and str(item.get("country_code") or "").upper() == country
    ), {})
    return bool(profile.get("canonical_runtime_namespace_required")) or (
        country == "USA" and _candidate_admission_required(profile)
    )


def _published_partition_path(root: Path, source: Any, sha256: Any) -> Path:
    original = str(source or "")
    if not is_cloud_mode():
        return DATA_ROOT / original
    country = _country_for_root(root)
    graph = _graph_json(root / "manifest.json") or {}
    scope = str(graph.get("graph_scope") or "country")
    domain = scope in {"global", "marine", "domain"}
    unit = str(graph.get("scope_id") or "").upper() if domain else country
    # A catalog activation can change the graph and its contained manifest
    # while retaining the same country, release ID and public pack version.
    release_paths = _release_paths(
        unit, scope if domain else "country", str(graph.get("release_id") or "") if domain else "",
        control_catalog_cache_epoch(),
    )
    relative = released_artifact_path(
        original, str(sha256 or ""),
        release_paths,
        strict=domain or _strict_country_layout(country),
    )
    return DATA_ROOT / relative


def published_partition_path(root: Path, source: Any, sha256: Any) -> Path:
    """Resolve a selected graph partition for other runtime readers."""
    return _published_partition_path(root, source, sha256)

def _country_discovery_pin(country: str) -> dict[str, Any]:
    for profile in load_geometry_catalog().get("country_profiles") or []:
        if profile.get("country_code") == country:
            return profile.get("reference_discovery_manifest") or {}
    return {}


def _country_discovery_paths(country: str) -> tuple[Path, Path]:
    # Release-scoped graphs may pin their own discovery derivative. Older
    # published graphs retain the country-level index path.
    root = reference_graph_roots().get(country)
    release_root = (DATA_ROOT / "geometry" / "countries" / country / "releases").resolve()
    pin = _country_discovery_pin(country)
    if pin:
        manifest = catalog_artifact_path(DATA_ROOT, pin)
        if (root is None or manifest is None or manifest.name != "manifest.json"
                or not manifest.resolve().is_relative_to(root.resolve().parent)):
            raise ReferenceRouteUnavailable(f"invalid selected discovery manifest: {country}")
        return manifest.with_name("identifier_index.parquet"), manifest
    if root is not None and root.resolve().is_relative_to(release_root):
        scoped = root / COUNTRY_DISCOVERY_DIRECTORY
        if _graph_json(scoped / "manifest.json"):
            return scoped / "identifier_index.parquet", scoped / "manifest.json"
    base = DATA_ROOT / "geometry" / "countries" / country / COUNTRY_DISCOVERY_DIRECTORY
    return base / "identifier_index.parquet", base / "manifest.json"


@lru_cache(maxsize=64)
def _country_discovery_index_current(country: str, cloud_mode: bool, root_text: str) -> bool:
    """A country's compact index is pinned only to that country's graph."""
    index_path, manifest_path = _country_discovery_paths(country)
    pin = _country_discovery_pin(country)
    try:
        if pin:
            raw = (read_artifact_bytes(_relative_data_path(manifest_path), lane="active")
                   if cloud_mode else manifest_path.read_bytes())
            if hashlib.sha256(raw).hexdigest() != pin.get("sha256"):
                return False
            manifest = json.loads(raw)
        else:
            manifest = _graph_json(manifest_path) or {}
    except (OSError, ValueError):
        return False
    if (str(manifest.get("status") or "").upper() != "PASS"
            or manifest.get("schema_version") not in DISCOVERY_INDEX_SCHEMAS
            or manifest.get("artifact") != "identifier_index.parquet"):
        return False
    source_graphs = manifest.get("source_graphs") or {}
    if set(source_graphs) != {country}:
        return False
    expected = source_graphs.get(country) or {}
    if pin and expected.get("root") != _relative_data_path(Path(root_text)):
        return False
    release_id = str(expected.get("release_id") or "")
    if not release_id or release_id != str(
        (_graph_json(Path(root_text) / "manifest.json") or {}).get("release_id") or ""
    ):
        return False
    try:
        return bool(parquet_columns(index_path)) if cloud_mode else index_path.is_file()
    except Exception:
        return False


def global_reference_graph_root() -> Path | None:
    """Return the complete global graph used after country authority."""
    candidate = str(os.getenv("GEOGRAPHY_GLOBAL_REFERENCE_GRAPH_ROOT", "")).strip()
    if candidate and not is_cloud_mode():
        root = Path(candidate).resolve()
        if not root.is_relative_to(DATA_ROOT.resolve()):
            raise ValueError("candidate Global graph root escaped DATA_ROOT")
    else:
        profile = next((item for item in load_geometry_catalog().get("domain_profiles") or []
                        if isinstance(item, dict) and item.get("release_unit_id") == "GLOBAL"), {})
        version = str(profile.get("release_version") or "")
        selected = str(profile.get("reference_graph_manifest") or "").replace(chr(92), "/")
        prefix = f"geometry/global/releases/{version}/"
        if selected.startswith(prefix) and selected.endswith("/manifest.json"):
            root = (DATA_ROOT / selected).parent.resolve()
        else:
            root = (DATA_ROOT / GLOBAL_GRAPH_RELATIVE).resolve()
    manifest = _graph_json(root / "manifest.json") or {}
    if manifest.get("graph_scope") != "global":
        return None
    if str(manifest.get("completeness_status") or "").startswith("partial"):
        return None
    if _missing_graph_files(str(root), is_cloud_mode(), FULL_GRAPH_FILES):
        return None
    return root


def marine_reference_graph_root() -> Path | None:
    """Return the selected Marine graph, including a local candidate override."""
    candidate = str(os.getenv("GEOGRAPHY_MARINE_REFERENCE_GRAPH_ROOT", "")).strip()
    if candidate and not is_cloud_mode():
        root = Path(candidate).resolve()
        if not root.is_relative_to(DATA_ROOT.resolve()):
            raise ValueError("candidate Marine graph root escaped DATA_ROOT")
    else:
        profile = next((item for item in load_geometry_catalog().get("domain_profiles") or []
                        if isinstance(item, dict) and item.get("release_unit_id") == "MARINE"), {})
        version = str(profile.get("release_version") or "")
        selected = str(profile.get("reference_graph_manifest") or "").replace("\\", "/")
        prefix = f"geometry/marine/releases/{version}/"
        if selected.startswith(prefix) and selected.endswith("/manifest.json"):
            root = (DATA_ROOT / selected).parent.resolve()
        else:
            root = (DATA_ROOT / MARINE_GRAPH_RELATIVE).resolve()
    manifest = _graph_json(root / "manifest.json") or {}
    if manifest.get("graph_scope") != "marine":
        return None
    if str(manifest.get("completeness_status") or "").startswith("partial"):
        return None
    if _missing_graph_files(str(root), is_cloud_mode(), FULL_GRAPH_FILES):
        return None
    return root


def all_reference_graph_roots() -> list[Path]:
    """Enumerate selected country, Global, and Marine graphs once."""
    roots = list(reference_graph_roots().values())
    for root in (global_reference_graph_root(), marine_reference_graph_root()):
        if root is not None and root not in roots:
            roots.append(root)
    return roots


def graph_root_for_loc_id(loc_id: str | None) -> Path | None:
    """Pick the graph owning a loc_id, using its country prefix."""
    roots = graph_roots_for_loc_id(loc_id)
    return roots[0] if roots else None


def _is_global_admin_loc_id(loc_id: str) -> bool:
    """Recognize GeoBoundaries baseline IDs even inside a selected country."""
    return bool(re.fullmatch(
        r"[A-Z]{3}(?:-G[12][A-Za-z0-9]+|-NULL[12]){1,3}",
        str(loc_id or "").strip().upper(),
    ))


def graph_roots_for_loc_id(loc_id: str | None) -> list[Path]:
    """Select the owning country graph, or the global graph for unknown IDs."""
    prefix = str(loc_id or "").split("-", 1)[0].strip().upper()
    if prefix == "MARINE":
        marine_root = marine_reference_graph_root()
        return [marine_root] if marine_root is not None else []
    if _is_global_admin_loc_id(str(loc_id or "")):
        global_root = global_reference_graph_root()
        return [global_root] if global_root is not None else []
    if is_cloud_mode() and len(prefix) == 3 and prefix.isalpha():
        # Published catalog selection is already the country authority. An
        # exact country ID must not scan or depend on discovery of every other
        # graph; one transient failure during that scan could cache an empty
        # root set and silently turn valid shapes into no_point_overlap.
        for profile in load_geometry_catalog().get("country_profiles") or []:
            if (isinstance(profile, dict)
                    and str(profile.get("country_code") or "").upper() == prefix
                    and str(profile.get("release_status") or "") in {
                        "approved_for_publication", "published",
                    }):
                root = country_reference_root(DATA_ROOT, prefix, profile).resolve()
                _require_candidate_admission(root, profile)
                return [root]
        # Global owns baseline Admin and hierarchy-only IDs for countries
        # without an admitted pack. A selected country above remains exclusive.
        global_root = global_reference_graph_root()
        return [global_root] if global_root is not None else []
    country_roots = reference_graph_roots()
    if prefix in country_roots:
        # A country-prefixed identity has one authoritative pack. Do not probe
        # the global graph or unrelated countries after selecting that pack.
        return [country_roots[prefix]]
    # Some country-owned identities use a publisher namespace (for example
    # CGNDB and CANVEC1M) instead of an ISO3 prefix. Their exact identity
    # routes identify the owning country without scanning unrelated identity
    # partitions or guessing from the namespace.
    routed_roots = [
        root for root in country_roots.values()
        if _route_paths(root, IDENTITY_ROUTE_INDEX, "loc_id", [str(loc_id)])
    ]
    if routed_roots:
        return routed_roots
    global_root = global_reference_graph_root()
    return [global_root] if global_root is not None else []


def active_reference_graph_root() -> Path | None:
    """Kept for callers that still expect a single root."""
    roots = reference_graph_roots()
    return next(iter(roots.values()), None) or global_reference_graph_root() or marine_reference_graph_root()


def _partition_records(root: Path, table: str) -> list[dict[str, Any]]:
    index_name = PARTITION_INDEXES.get(table)
    if not index_name:
        return []
    index_path = root / index_name
    try:
        if index_path.is_file():
            rows = pq.read_table(index_path, columns=["path", "sha256"]).to_pylist()
        elif is_cloud_mode():
            frame = select_rows(index_path, columns=["path", "sha256"])
            rows = frame.to_dict(orient="records") if "path" in frame.columns else []
        else:
            return []
    except Exception:
        return []
    return rows


@lru_cache(maxsize=128)
def _partition_source_map(root_text: str, table: str) -> dict[str, Path]:
    root = Path(root_text)
    return {
        str(row.get("path")): _published_partition_path(root, row.get("path"), row.get("sha256"))
        for row in _partition_records(root, table)
        if row.get("path")
    }


def _partition_paths(root: Path, table: str) -> list[Path]:
    """Resolve one logical table to the partition files backing it."""
    rows = _partition_records(root, table)
    return list(dict.fromkeys(
        _published_partition_path(root, row.get("path"), row.get("sha256"))
        for row in rows if row.get("path")
    ))


def table_paths_for_roots(table: str, roots: list[Path]) -> list[Path]:
    """Return readable partitions for a logical table in the selected graphs."""
    cloud_mode = is_cloud_mode()
    return list(dict.fromkeys(
        path for root in roots for path in _partition_paths(root, table)
        if cloud_mode or path.is_file()
    ))


def _route_paths(
    root: Path, index_name: str, key: str, values: list[str], *, strict: bool = False,
) -> list[Path] | None:
    """Resolve optional exact routes without weakening older graph releases."""
    if is_cloud_mode() and _strict_country_layout(_country_for_root(root)):
        strict = True
    index_path = root / index_name
    if not values:
        return []
    try:
        if index_path.is_file():
            if not {key, "path"}.issubset(pq.ParquetFile(index_path).schema_arrow.names):
                raise ValueError("routing index lacks required columns")
            rows = pq.read_table(
                index_path, columns=["path"], filters=[(key, "in", values)],
            ).to_pydict().get("path", [])
        elif is_cloud_mode():
            if not {key, "path"}.issubset(parquet_columns(index_path)):
                raise ValueError("routing index lacks required columns")
            frame = select_rows(index_path, columns=["path"], in_filters={key: values})
            rows = frame["path"].tolist() if "path" in frame.columns else []
        else:
            raise FileNotFoundError(index_path)
    except Exception as exc:
        if strict:
            raise ReferenceRouteUnavailable(f"exact routing index unavailable: {index_name}") from exc
        return None
    if not rows:
        return []
    route_tables = {
        IDENTITY_ROUTE_INDEX: "identities",
        ALIAS_SYSTEM_ROUTE_INDEX: "aliases",
    }
    table = route_tables.get(index_name)
    if table is None:
        raise ValueError(f"unknown routing index: {index_name}")
    try:
        path_map = _partition_source_map(str(root), table)
    except Exception as exc:
        if strict:
            raise ReferenceRouteUnavailable(f"partition index unavailable for {index_name}") from exc
        raise
    if strict and any(str(value) not in path_map for value in rows):
        raise ReferenceRouteUnavailable(f"routing index references an unpinned partition: {index_name}")
    return list(dict.fromkeys(path_map.get(str(value), DATA_ROOT / str(value)) for value in rows if value))


@lru_cache(maxsize=32)
def _compact_admin_route_specs(root_text: str) -> tuple[tuple[str, int, str, str], ...]:
    """Keep compact Admin routing at partition scale, not one row per shape."""
    root = Path(root_text)
    index = root / PARTITION_INDEXES["identities"]
    columns = ["kind", "selector", "path", "sha256"]
    if index.is_file():
        rows = pq.read_table(index, columns=columns,
                             filters=[("kind", "=", "admin_temporal_compact")]).to_pylist()
    elif is_cloud_mode():
        frame = select_rows(index, columns=columns,
                            in_filters={"kind": ["admin_temporal_compact"]})
        rows = frame.to_dict(orient="records")
    else:
        return ()
    result: list[tuple[str, int, str, str]] = []
    for row in rows:
        selector = json.loads(str(row.get("selector") or "{}"))
        state = str(selector.get("state") or "").upper()
        level = int(selector.get("admin_level") or 0)
        relative = str(row.get("path") or "")
        digest = str(row.get("sha256") or "")
        if not state or level < 0 or not relative or not digest:
            raise ReferenceRouteUnavailable("compact Admin partition lacks a route selector")
        result.append((state, level, relative, digest))
    return tuple(result)


def _compact_admin_paths(root: Path, values: list[str]) -> list[Path]:
    selectors = set()
    for value in values:
        canonical = str(value).upper()
        level = canonical.count("-")
        match = re.match(r"^(USA-[A-Z]{2})(?:-|$)", canonical)
        if canonical == "USA":
            selectors.add(("US", 0))
        elif match and level in {1, 2}:
            selectors.add(("US", level))
        elif match and level in {3, 4, 5}:
            selectors.add((match.group(1), level))
    if not selectors:
        return []
    return list(dict.fromkeys(
        _published_partition_path(root, relative, digest)
        for state, level, relative, digest in _compact_admin_route_specs(str(root))
        if (state, level) in selectors
    ))


def _identity_route_paths(
    root: Path, values: list[str], *, strict: bool = False,
    include_compact_when_exact: bool = False,
) -> list[Path] | None:
    exact = _route_paths(root, IDENTITY_ROUTE_INDEX, "loc_id", values, strict=strict)
    if exact is None:
        return None
    if exact and not include_compact_when_exact:
        return exact
    return list(dict.fromkeys([*exact, *_compact_admin_paths(root, values)]))


def _relationship_route_records(
    root: Path, family: str, endpoint_column: str,
    counterpart_families: set[str] | None = None,
) -> list[dict[str, Any]]:
    if endpoint_column not in {"source_family", "target_family"} or not family:
        return []
    index_path = root / PARTITION_INDEXES["relationships"]
    try:
        counterpart = "target_family" if endpoint_column == "source_family" else "source_family"
        columns = ["path", "evidence_class", "strict_parent", "semantic_type"]
        if counterpart_families is not None:
            columns.append(counterpart)
        if index_path.is_file():
            rows = pq.read_table(
                index_path, columns=columns,
                filters=[(endpoint_column, "=", family)],
            ).to_pylist()
        elif is_cloud_mode():
            frame = select_rows(index_path, columns=columns,
                                exact_filters={endpoint_column: family})
            rows = frame.to_dict("records")
        else:
            raise ReferenceRouteUnavailable(f"relationship routing index unavailable: {index_path}")
        if counterpart_families is not None:
            rows = [row for row in rows if str(row.get(counterpart) or "") in counterpart_families]
        path_map = _partition_source_map(str(root), "relationships")
    except ReferenceRouteUnavailable:
        raise
    except Exception as exc:
        raise ReferenceRouteUnavailable(f"relationship routing index could not be read: {index_path}") from exc
    selected = []
    seen: set[str] = set()
    for row in rows:
        if row.get("semantic_type") == "administrative_lifecycle_evidence":
            continue
        value = str(row.get("path") or "")
        if value and value not in seen:
            if value not in path_map:
                raise ReferenceRouteUnavailable(
                    f"relationship routing index references an unpinned partition: {value}"
                )
            seen.add(value)
            selected.append({**row, "resolved_path": path_map[value]})
    return selected


def _relationship_route_paths(root: Path, family: str, endpoint_column: str) -> list[Path]:
    return [row["resolved_path"] for row in _relationship_route_records(root, family, endpoint_column)]


def _table_source(table: str, *, loc_id: str | None = None) -> str:
    """Build the DuckDB read_parquet argument spanning the relevant graphs.

    A loc_id narrows to its owning country; without one every discovered graph
    is searched, so a lookup still works before the country is known.
    """
    roots = (
        graph_roots_for_loc_id(loc_id)
        if loc_id else
        all_reference_graph_roots()
    )
    return _table_source_for_roots(table, roots)


def _table_source_for_roots(
    table: str,
    roots: list[Path],
    *,
    loc_ids: list[str] | None = None,
    reference_system: str | None = None,
    relationship_family: str | None = None,
    relationship_endpoint: str | None = None,
    selected_paths: list[Path] | None = None,
) -> str:
    if selected_paths is not None and len(roots) != 1:
        raise ValueError("selected_paths requires one graph root")
    paths: list[str] = []
    for root in roots:
        routed: list[Path] | None = None
        if selected_paths is not None:
            routed = selected_paths
        elif table in {"identities", "identity_versions"} and loc_ids:
            routed = _identity_route_paths(
                root, loc_ids, include_compact_when_exact=table == "identity_versions",
            )
        elif table == "aliases" and reference_system:
            routed = _route_paths(
                root, ALIAS_SYSTEM_ROUTE_INDEX, "reference_system", [reference_system],
            )
        elif table == "relationships" and relationship_family and relationship_endpoint:
            routed = _relationship_route_paths(
                root, relationship_family, relationship_endpoint,
            )
        selected = routed if routed is not None else _partition_paths(root, table)
        paths.extend(
            _sql_path(path)
            for path in selected
            if is_cloud_mode() or path.is_file()
        )
    if not paths:
        return ""
    joined = ", ".join(f"'{path}'" for path in paths)
    return f"[{joined}]"


def _identity_columns(loc_id: str | None = None) -> str:
    """Select the stable identity surface even when every partition omits a field."""
    roots = graph_roots_for_loc_id(loc_id) if loc_id else all_reference_graph_roots()
    return _identity_columns_for_roots(roots)


def _identity_columns_for_roots(
    roots: list[Path], partition_paths: list[Path] | None = None,
) -> str:
    available: set[str] = set()
    path_groups = [partition_paths] if partition_paths is not None else [
        _partition_paths(root, "identities") for root in roots
    ]
    for paths in path_groups:
        for path in paths:
            try:
                available.update(parquet_columns(path))
            except Exception:
                continue
    expressions: list[str] = []
    for column in IDENTITY_COLUMNS:
        if column == "family" and "admin_level" in available:
            expressions.append(
                "COALESCE(family, 'admin_' || CAST(CAST(admin_level AS BIGINT) AS VARCHAR)) AS family"
                if "family" in available else
                "'admin_' || CAST(CAST(admin_level AS BIGINT) AS VARCHAR) AS family"
            )
        elif column == "parent_loc_id" and "parent_id" in available:
            expressions.append(
                "COALESCE(parent_loc_id, parent_id) AS parent_loc_id"
                if "parent_loc_id" in available else
                "parent_id AS parent_loc_id"
            )
        else:
            expressions.append(column if column in available else f"NULL AS {column}")
    return ", ".join(expressions)


def reference_graph_available() -> bool:
    return bool(reference_graph_roots() or global_reference_graph_root() or marine_reference_graph_root())


def where_is_geography_data(loc_id: str | None = None) -> dict[str, Any]:
    matching_roots = graph_roots_for_loc_id(loc_id) if loc_id else []
    root = matching_roots[0] if matching_roots else active_reference_graph_root()
    configured = str(os.getenv(ENV_NAME, "")).strip()
    available = reference_graph_available()
    result: dict[str, Any] = {
        "ok": available,
        "mode": "explicit_runtime_selection" if configured else "default_runtime_selection",
        "data_root": str(DATA_ROOT),
        "graph_root": str(root) if root else None,
        "country_graph_roots": {country: str(path) for country, path in reference_graph_roots().items()},
        "global_graph_root": str(global_reference_graph_root()) if global_reference_graph_root() else None,
        "marine_graph_root": str(marine_reference_graph_root()) if marine_reference_graph_root() else None,
        "selection_variable": ENV_NAME,
        "local_data_uploaded": False,
        "missing_files": list(_missing_graph_files(str(root), is_cloud_mode())) if root else list(COUNTRY_REQUIRED_FILES),
    }
    if available:
        # Report every discovered graph rather than one. A single release id
        # would have to pick a country arbitrarily now that several are served.
        countries: dict[str, Any] = {}
        for country, country_root in reference_graph_roots().items():
            manifest = _graph_json(country_root / "manifest.json") or {}
            countries[country] = {
                "release_id": manifest.get("release_id"),
                "status": manifest.get("status"),
                "publication_status": manifest.get("publication_status"),
                "families": manifest.get("converted_families") or manifest.get("admitted_families"),
                "totals": manifest.get("metrics"),
            }
        result["countries"] = countries
        global_root = global_reference_graph_root()
        if global_root:
            global_manifest = _graph_json(global_root / "manifest.json") or {}
            result["global"] = {
                "release_id": global_manifest.get("release_id"),
                "status": global_manifest.get("status"),
                "publication_status": global_manifest.get("publication_status"),
                "totals": global_manifest.get("metrics"),
            }
        marine_root = marine_reference_graph_root()
        if marine_root:
            marine_manifest = _graph_json(marine_root / "manifest.json") or {}
            result["marine"] = {
                "release_id": marine_manifest.get("release_id"),
                "status": marine_manifest.get("status"),
                "publication_status": marine_manifest.get("publication_status"),
                "totals": marine_manifest.get("metrics"),
            }
        primary = countries.get(_country_for_root(root), {}) if root else {}
        if not primary and global_root:
            primary = result.get("global", {})
        result.update({
            "release_id": primary.get("release_id"),
            "status": primary.get("status"),
            "scope": ",".join([*sorted(countries), *(["GLOBAL"] if global_root else []), *(["MARINE"] if marine_root else [])]),
            "totals": primary.get("totals"),
        })
    return result


def reference_graph_families() -> list[dict[str, Any]]:
    """List catalog-admitted canonical families, enriched with graph counts.

    ``geometry_catalog.json`` owns discovery. Partition indexes may enrich a
    catalog family with an identity count, but they never independently expose
    a family. This keeps MCP discovery current when one catalog activation adds
    a country or family, including in cloud mode where graph paths are virtual.
    """
    catalog = load_geometry_catalog()
    catalog_families = {
        str(family_id).strip()
        for country in catalog.get("country_family_coverage") or []
        if isinstance(country, dict)
        for family_id in country.get("available_family_ids") or []
        if str(family_id).strip()
    }
    totals = {family: 0 for family in catalog_families}
    scope_by_family = {
        family: {"available": set(), "complete": set(), "partial": set()}
        for family in catalog_families
    }
    for country in catalog.get("country_family_coverage") or []:
        if not isinstance(country, dict):
            continue
        country_code = str(country.get("country_code") or "").strip().upper()
        if not country_code or country_code == "GLOBAL":
            continue
        for family_id in country.get("available_family_ids") or []:
            family_id = str(family_id or "").strip()
            if family_id in scope_by_family:
                scope_by_family[family_id]["available"].add(country_code)
                scope_by_family[family_id]["partial"].add(country_code)
        for family in country.get("families") or []:
            if not isinstance(family, dict) or family.get("available") is not True:
                continue
            family_id = str(family.get("family_id") or "").strip()
            if family_id not in scope_by_family:
                continue
            scope_by_family[family_id]["available"].add(country_code)
            complete = family.get("coverage_complete") is True
            if family_id == "administrative":
                complete = complete and family.get("hierarchy_coverage_complete") is True
            if complete:
                scope_by_family[family_id]["partial"].discard(country_code)
                scope_by_family[family_id]["complete"].add(country_code)
    roots = all_reference_graph_roots()
    for root in roots:
        index_path = root / PARTITION_INDEXES["identities"]
        try:
            if index_path.is_file():
                rows = pq.read_table(index_path, columns=["family", "row_count"]).to_pydict()
            elif is_cloud_mode():
                frame = select_rows(index_path, columns=["family", "row_count"])
                rows = frame.to_dict(orient="list")
            else:
                continue
        except Exception:
            continue
        for family, count in zip(rows.get("family", []), rows.get("row_count", [])):
            name = str(family or "")
            if not name or name not in catalog_families:
                continue
            try:
                rows_count = int(count)
            except (TypeError, ValueError):
                rows_count = 0
            totals[name] += rows_count
    return [
        {
            "family": name,
            "identity_count": identity_count,
            "available_country_codes": sorted(scope_by_family[name]["available"]),
            "complete_country_codes": sorted(scope_by_family[name]["complete"]),
            "partial_country_codes": sorted(scope_by_family[name]["partial"]),
        }
        for name, identity_count in sorted(totals.items())
    ]


def identity(loc_id: str) -> dict[str, Any] | None:
    roots = graph_roots_for_loc_id(loc_id)
    if not roots:
        return None
    connection = None
    try:
        # Query roots one at a time so country authority wins deterministically
        # when its Admin0 loc_id is also present in the global fallback.
        for root in roots:
            routed = _identity_route_paths(root, [str(loc_id)])
            partition_paths = routed if routed is not None else _partition_paths(root, "identities")
            source = _table_source_for_roots("identities", [root], selected_paths=partition_paths)
            if not source:
                continue
            if connection is None:
                connection = _connection()
            cursor = connection.execute(
                f"SELECT * FROM (SELECT {_identity_columns_for_roots([root], partition_paths)} "
                f"FROM read_parquet({source}, union_by_name=True)) AS candidates "
                f"WHERE loc_id = ? ORDER BY {IDENTITY_RECENCY_ORDER} LIMIT 1",
                [str(loc_id)],
            )
            row = cursor.fetchone()
            if row is not None:
                return dict(zip([item[0] for item in cursor.description], row))
        return None
    finally:
        if connection is not None:
            connection.close()


def _identity_row_covers_date(row: dict[str, Any], as_of: date) -> bool:
    def parsed(value: Any) -> date | None:
        if value is None or str(value).strip() == "":
            return None
        try:
            return date.fromisoformat(str(value)[:10])
        except ValueError:
            return None

    start = parsed(row.get("valid_from"))
    end = parsed(row.get("valid_to"))
    return (start is None or start <= as_of) and (end is None or as_of < end)


def parse_as_of(value: Any) -> date | None:
    """Parse a caller date given as YYYY, YYYY-MM, or an ISO date."""
    if value is None or str(value).strip() == "":
        return None
    if isinstance(value, date):
        return value
    text = str(value).strip()
    if re.fullmatch(r"[0-9]{4}", text):
        text += "-01-01"
    elif re.fullmatch(r"[0-9]{4}-[0-9]{2}", text):
        text += "-01"
    try:
        return date.fromisoformat(text[:10])
    except ValueError as exc:
        raise ValueError("as_of must be YYYY, YYYY-MM, or YYYY-MM-DD") from exc


def _is_dated_alias(row: dict[str, Any]) -> bool:
    return str(row.get("valid_from") or "").strip() != ""


def select_dated_aliases(rows: list[dict[str, Any]], as_of: Any = None) -> list[dict[str, Any]]:
    """Choose the alias rows in force for each dated (system, code) group.

    A dated alias system stores one row per held source edition; valid_from
    and valid_to are edition-selection boundaries (half-open), not legal
    validity. Rows without valid_from are undated and pass through. For a
    dated group:

    * with ``as_of``: the rows whose edition is in force on that date
      (``exact`` when the edition year equals the requested year, otherwise
      ``previous_available``); when the code is absent from the in-force
      edition but present later, the earliest later edition
      (``next_available``); when it last appeared earlier, one row per last
      holder marked ``in_force=False`` and ``no_edition``.
    * without ``as_of``: the rows of the newest edition (``current``), or,
      for a code absent from the newest edition, its last edition
      (``previous_available``).

    Selected dated rows carry ``year_selection``, ``double_check``, and the
    requested date. Callers must not match rows marked ``in_force=False``.
    """
    when = parse_as_of(as_of)
    groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
    output: list[dict[str, Any]] = []
    for row in rows:
        if _is_dated_alias(row):
            key = (str(row.get("reference_system") or "").lower(), str(row.get("external_id") or ""))
            groups.setdefault(key, []).append(row)
        else:
            output.append(row)

    def start(row: dict[str, Any]) -> date:
        return date.fromisoformat(str(row["valid_from"])[:10])

    def end(row: dict[str, Any]) -> date | None:
        value = str(row.get("valid_to") or "").strip()
        return date.fromisoformat(value[:10]) if value else None

    def annotate(selected: list[dict[str, Any]], status: str, *, in_force: bool = True) -> None:
        for row in selected:
            item = dict(row)
            item["year_selection"] = status
            item["double_check"] = status not in {"exact", "current"}
            item["in_force"] = in_force
            item["edition_start"] = str(row["valid_from"])[:10]
            if when is not None:
                item["requested_as_of"] = when.isoformat()
            output.append(item)

    for members in groups.values():
        if when is None:
            current = [row for row in members if end(row) is None]
            if current:
                annotate(current, "current")
            else:
                last = max(end(row) for row in members)
                annotate([row for row in members if end(row) == last], "previous_available")
            continue
        covering = [row for row in members
                    if start(row) <= when and (end(row) is None or when < end(row))]
        if covering:
            exact = all(start(row).year == when.year for row in covering)
            annotate(covering, "exact" if exact else "previous_available")
            continue
        later = [row for row in members if start(row) > when]
        if later:
            first = min(start(row) for row in later)
            annotate([row for row in later if start(row) == first], "next_available")
            continue
        last = max(end(row) for row in members)
        annotate([row for row in members if end(row) == last], "no_edition", in_force=False)
    return output


@lru_cache(maxsize=32)
def _source_selection_bindings(root_text: str, cloud_mode: bool) -> dict[str, tuple[str, str | None, str]]:
    """Bind graph namespace rows to hash-pinned Full source-edition windows."""
    root = Path(root_text)
    full_root = root.parent.parent
    package_path = full_root / "full_package_manifest.json"

    def read_bytes(path: Path) -> bytes:
        if cloud_mode:
            return read_artifact_bytes(_relative_data_path(path), lane="active")
        return path.read_bytes()

    try:
        package = json.loads(read_bytes(package_path))
    except FileNotFoundError:
        if full_root.name == "can_geometry_1_3_5" and "CAN" in root.parts:
            raise ValueError("Canada graph temporal binding package is missing")
        return {}
    bindings = package.get("graph_temporal_source_bindings") or {}
    if not bindings:
        return {}
    if package.get("status") != "PASS_LOCAL_FULL" or package.get("release_id") != full_root.name:
        raise ValueError("graph temporal bindings lack a matching Full package")
    metadata_relative = str(package.get("source_release_metadata_path") or "")
    metadata_path = DATA_ROOT / metadata_relative
    if not metadata_relative or not metadata_path.resolve().is_relative_to(DATA_ROOT.resolve()):
        raise ValueError("graph temporal source metadata leaves the data root")
    raw = read_bytes(metadata_path)
    if hashlib.sha256(raw).hexdigest() != package.get("source_release_metadata_sha256"):
        raise ValueError("graph temporal source metadata hash drift")
    metadata = json.loads(raw)
    releases = metadata.get("source_releases") or {}
    selected: dict[str, tuple[str, str | None, str]] = {}
    for namespace, source_id in bindings.items():
        record = releases.get(source_id) or {}
        start = record.get("selection_from")
        end = record.get("selection_to_exclusive")
        if (not isinstance(namespace, str) or not namespace
                or record.get("source_release_id") != source_id
                or record.get("canonical_family") != "health_region"
                or record.get("source_native_subtype") != "statistics_canada_health_region"
                or not isinstance(start, str) or not start
                or (end is not None and date.fromisoformat(end) <= date.fromisoformat(start))):
            raise ValueError(f"invalid graph temporal source binding: {namespace}")
        selected[namespace] = (start, end, source_id)
    return selected


def identity_at(
    loc_id: str, as_of: date | None = None, *, include_scope: bool = False,
) -> dict[str, Any] | None:
    """Return the graph identity state selected for a requested date.

    ``identity_versions`` may contain several releases for a durable loc_id.
    A dated lookup selects the row whose half-open validity window contains
    the date; an undated lookup retains the canonical ``identities`` behavior.
    """
    if as_of is None:
        if include_scope:
            return next(iter(identities([loc_id], include_scope=True)), None)
        return identity(loc_id)
    if not reference_graph_available():
        return None
    connection = None
    try:
        # Country authority wins over the global fallback. Within that graph,
        # an explicit temporal version outranks an undated current-spine row;
        # otherwise the latter would mask every historical frame for an ID
        # shared with the current admin spine.
        for root in graph_roots_for_loc_id(loc_id):
            routed = _identity_route_paths(
                root, [str(loc_id)], include_compact_when_exact=True,
            )
            partition_paths = routed if routed is not None else _partition_paths(root, "identity_versions")
            source = _table_source_for_roots(
                "identity_versions", [root], selected_paths=partition_paths,
            )
            if not source:
                continue
            if connection is None:
                connection = _connection()
            selected = _identity_columns_for_roots([root], partition_paths)
            cursor = connection.execute(
                f"""SELECT * FROM (
                        SELECT {selected}
                        FROM read_parquet({source}, union_by_name=True)
                    ) AS candidates
                    WHERE loc_id = ?
                    ORDER BY
                      CASE WHEN NULLIF(CAST(valid_from AS VARCHAR), '') IS NOT NULL
                                  OR NULLIF(CAST(valid_to AS VARCHAR), '') IS NOT NULL
                           THEN 0 ELSE 1 END,
                      {IDENTITY_RECENCY_ORDER}""",
                [str(loc_id)],
            )
            columns = [item[0] for item in cursor.description]
            selected_admin = None
            for values in cursor.fetchall():
                row = dict(zip(columns, values))
                admin_family = str(row.get("geography_family") or "")
                if admin_family.startswith("admin_") and admin_family[6:].isdigit():
                    if selected_admin is None:
                        from .detail_temporal_mcp import selected as selected_detail
                        from .detail_temporal_release import read_identity_metadata

                        detail = selected_detail(str(loc_id))
                        if detail is not None:
                            try:
                                selected_admin = read_identity_metadata(
                                    detail[0], int(admin_family[6:]), str(loc_id),
                                    as_of=as_of.isoformat(),
                                )
                            except KeyError:
                                # An older open-ended graph row cannot stand in
                                # for an identity absent from the chosen edition.
                                return None
                        else:
                            selected_admin = {}
                    if selected_admin:
                        selected_year = selected_admin["source_year"]
                        if str(row.get("valid_from") or "")[:4] != str(selected_year):
                            continue
                        row["parent_id"] = selected_admin["parent_loc_id"]
                        row["parent_loc_id"] = selected_admin["parent_loc_id"]
                        ends = [value for value in (
                            str(row.get("valid_to") or ""),
                            str(selected_admin["source_edition"].get("selection_end_exclusive") or ""),
                        ) if value]
                        row["valid_to"] = min(ends) if ends else ""
                if row.get("geography_family") == "health_region" and "CAN" in root.parts:
                    selection = _source_selection_bindings(str(root), is_cloud_mode()).get(
                        str(row.get("namespace_release") or ""),
                    )
                    if selection is not None:
                        row["valid_from"], row["valid_to"], row["source_release_id"] = selection
                        row["frame_selection_basis"] = "reviewed_source_release_metadata"
                if _identity_row_covers_date(row, as_of):
                    if include_scope:
                        row["graph_scope"] = (_graph_json(root / "manifest.json") or {}).get("graph_scope")
                    return row
        return None
    finally:
        if connection is not None:
            connection.close()


def _lifecycle_artifact(root: Path, manifest: dict, record: dict) -> Path:
    relative = str(record.get("file") or "")
    digest = record.get("sha256")
    if not relative or not digest or (manifest.get("output_hashes") or {}).get(relative) != digest:
        raise ReferenceRouteUnavailable("lifecycle artifact is not pinned by the selected graph")
    path = (root / relative).resolve()
    if not path.is_relative_to(root.resolve()):
        raise ReferenceRouteUnavailable("lifecycle artifact escapes the selected graph")
    if is_cloud_mode():
        path = _published_partition_path(root, _relative_data_path(path), digest)
    return path


def administrative_events(country: str) -> list[dict]:
    """Read the selected country's small event tables once per batch of query rows."""
    root = graph_root_for_loc_id(country)
    if not root:
        return []
    return _selected_administrative_events(root, is_cloud_mode())


@lru_cache(maxsize=8)
def _selected_administrative_events(root: Path, cloud_mode: bool) -> list[dict]:
    # The immutable release root and storage mode scope this small lookup.
    manifest = _graph_json(root / "manifest.json")
    if not manifest:
        raise ReferenceRouteUnavailable("selected lifecycle manifest unavailable")
    result = []
    for record in manifest.get("lifecycle") or []:
        if record.get("semantic_type") != "administrative_lifecycle_evidence" or "succession" not in record:
            continue
        path = _lifecycle_artifact(root, manifest, record)
        rows = select_rows(path, columns=("source_loc_id", "target_loc_id", "source_name", "target_name",
                           "event_id", "valid_from", "date_kind", "relationship_subtype", "source_release",
                           "relationship_type"))
        result.extend(rows.to_dict("records"))
    history = manifest.get("identity_history")
    ended = {r["source_loc_id"] for r in result
             if r["relationship_type"] in {"superseded_by", "statistical_crosswalk"}}
    if history and ended:
        rows = select_rows(_lifecycle_artifact(root, manifest, history),
                           columns=("loc_id", "last_observed"), in_filters={"loc_id": sorted(ended)})
        # Reused codes can have more than one period. Never join those by code alone.
        last = {r["loc_id"]: int(r["last_observed"]) for r in rows.drop_duplicates(
            subset=["loc_id"], keep=False).to_dict("records")}
        for event in result:
            event["last_observed"] = last.get(event["source_loc_id"])
    return result


def lifecycle_info(loc_id: str, *, limit: int = 100, as_of: date | None = None,
                   report_absence: bool = False) -> dict[str, Any]:
    """Read point-routed administrative observations and direct lifecycle evidence."""
    return _lifecycle_info(loc_id, limit=limit, successors_only=False, as_of=as_of, report_absence=report_absence)


def _lifecycle_info(loc_id: str, *, limit: int, successors_only: bool, as_of: date | None = None,
                    report_absence: bool = False) -> dict[str, Any]:
    canonical = str(loc_id or "").strip().upper()
    if not canonical:
        return {}
    result: dict[str, Any] = {}
    successors: list[dict[str, Any]] = []
    predecessors: list[dict[str, Any]] = []
    transitions: list[dict[str, Any]] = []
    crosswalks: list[dict[str, Any]] = []
    for root in graph_roots_for_loc_id(canonical):
        manifest = _graph_json(root / "manifest.json") or {}
        if not successors_only and canonical.startswith("USA-") and manifest.get("tract_relationships"):
            from .tract_comparisons import TRACT, direct_links
            if TRACT.fullmatch(canonical):
                links = [e for year in (2010, 2020)
                         if (e := direct_links([canonical], year).get(canonical))]
                if links:
                    result["tract_relationships"] = links
        history = manifest.get("identity_history")
        spans = (history or {}).get("observed_periods", {}).get(canonical)
        period = None
        if spans:
            if any(a > b or (i and a <= spans[i-1][1]) for i,(a,b) in enumerate(spans)):
                raise ReferenceRouteUnavailable("invalid lifecycle periods")
            period = spans[-1] if as_of is None else next(
                (span for span in spans if span[0] <= as_of.year <= span[1]), None)
            if period is None:
                return {"observed_period_absent": True} if report_absence else {}
        if history and not successors_only:
            path = _lifecycle_artifact(root, manifest, history)
            fields = ("loc_id", "admin_level", "observed_years", "first_observed", "last_observed",
                      "active_from", "active_to", "geometry_versions", "changed_years", "gaps")
            if period:
                fields += ("period_names",)
            if not set(fields) <= parquet_columns(path):
                raise ReferenceRouteUnavailable("selected lifecycle observation artifact lacks required columns")
            filters = {"loc_id": canonical}
            if period:
                filters["first_observed"] = period[0]
            observed = select_rows(path, columns=fields, exact_filters=filters, limit=2)
            if period and (len(observed) != 1 or observed.iloc[0]["last_observed"] != period[1]):
                raise ReferenceRouteUnavailable("missing or inconsistent lifecycle period")
            if len(observed) > 1:
                raise ReferenceRouteUnavailable("selected graph has duplicate lifecycle observations")
            for row in observed.to_dict("records"):
                result["identity_history"] = {
                    "observation_basis": "selected_source_editions",
                    "observed_years": [int(year) for year in str(row["observed_years"] or "").split(",") if year],
                    "first_observed_year": row["first_observed"],
                    "last_observed_year": row["last_observed"],
                    "geometry_versions": row["geometry_versions"],
                    "geometry_change_basis": "Shape revisions can reflect redigitization. Use documented "
                                             "lifecycle events to identify transfers or changes in territory.",
                    "geometry_changed_years": [int(year) for year in str(row["changed_years"] or "").split(",") if year],
                    "unobserved_years": [int(year) for year in str(row["gaps"] or "").split(",") if year],
                    "code_active_from": row["active_from"] or None,
                    "code_active_to_exclusive": row["active_to"] or None,
                }
                if period:
                    year = as_of.year if as_of else period[1]
                    labels = json.loads(row["period_names"])
                    if not labels.get(str(year)):
                        raise ReferenceRouteUnavailable("missing period identity name")
                    result["identity_history"]["observed_name"] = labels[str(year)]
        for record in manifest.get("lifecycle") or []:
            if record.get("semantic_type") != "administrative_lifecycle_evidence":
                continue
            if successors_only and record.get("succession") is False:
                continue
            path = _lifecycle_artifact(root, manifest, record)
            fields = parquet_columns(path)
            base_fields = ("source_loc_id", "target_loc_id", "relationship_subtype",
                           "valid_from", "authority", "source_release")
            if not set(base_fields[:3]) <= fields:
                raise ReferenceRouteUnavailable("selected lifecycle artifact is unavailable or lacks required columns")
            event_fields = ("relationship_type", "event_id", "succession")
            legacy = "succession" not in fields
            if not legacy and not {*base_fields, *event_fields} <= fields:
                raise ReferenceRouteUnavailable("selected lifecycle event artifact lacks required columns")
            directions = [("source", "target", successors)]
            if not successors_only:
                directions.append(("target", "source", predecessors))
            for endpoint, related, direct in directions:
                filters: dict[str, Any] = {f"{endpoint}_loc_id": canonical}
                if period:
                    field = f"{endpoint}_period_start"
                    if field not in fields:
                        raise ReferenceRouteUnavailable("unscoped lifecycle evidence for returning identity")
                    filters[field] = str(period[0])
                scoped = ("source_period_start", "target_period_start") if "source_period_start" in fields else ()
                if successors_only:
                    if legacy:
                        filters["relationship_subtype"] = "complete_annexation"
                    else:
                        filters.update(succession=True, relationship_type="superseded_by")
                rows = select_rows(
                    path, columns=(*base_fields, "source_name", "target_name", *event_fields,
                                   "date_kind", "source_sha256", *scoped),
                    exact_filters=filters,
                    order_by="event_id" if not legacy else f"{related}_loc_id",
                    limit=limit + 1,
                )
                if len(rows) > limit:
                    result["lifecycle_evidence_truncated"] = True
                for row in rows.head(limit).to_dict("records"):
                    subtype = row["relationship_subtype"]
                    if legacy and subtype != "complete_annexation":
                        continue
                    relation = subtype if legacy else row["relationship_type"]
                    summary = {
                        "loc_id": row[f"{related}_loc_id"],
                        "name": row.get(f"{related}_name"),
                        "relationship_type": relation,
                        "effective_from": row.get("valid_from") or None,
                        "authority": row.get("authority"),
                        "source_release": row.get("source_release"),
                    }
                    if not legacy:
                        if scoped and row.get(f"{related}_period_start"):
                            summary["observed_period_start"] = int(row[f"{related}_period_start"])
                        summary.update(
                            relationship_subtype=subtype,
                            event_id=row["event_id"],
                            date_kind=row.get("date_kind"),
                            source_sha256=row.get("source_sha256"),
                        )
                        if relation == "statistical_crosswalk":
                            summary["source_date"] = summary.pop("effective_from")
                        evidence = {
                            **summary,
                            "source_loc_id": row["source_loc_id"],
                            "target_loc_id": row["target_loc_id"],
                        }
                        if not successors_only:
                            (crosswalks if relation == "statistical_crosswalk" else transitions).append(evidence)
                    if legacy or (relation == "superseded_by" and row["succession"] is True):
                        direct.append(summary)
    for key, rows in (
        ("direct_successors", successors), ("direct_predecessors", predecessors),
        ("lifecycle_transitions", transitions), ("statistical_crosswalks", crosswalks),
    ):
        if rows:
            result[key] = rows
    if canonical.startswith("USA-CT-") and not successors_only and result.get("identity_history"):
        from .tract_comparisons import TRACT, ct_tract_links
        if TRACT.fullmatch(canonical):
            recode = ct_tract_links().get(canonical)
            if recode:
                result["tract_recode"] = dict(recode)
            elif {2021, 2022}.intersection(result["identity_history"].get("observed_years", [])):
                result["tract_recode_status"] = "unverified"
                result["tract_recode_note"] = (
                    "No unique identical footprint verified across Connecticut's 2022 planning region change. "
                    "A redraw or split is possible. Do not join by tract number alone."
                )
    return result


def lifecycle_successors(loc_id: str, *, limit: int = 20, as_of: date | None = None) -> list[dict[str, Any]]:
    """Read admitted direct successors from the selected graph."""
    result = _lifecycle_info(loc_id, limit=limit, successors_only=True, as_of=as_of)
    if result.get("lifecycle_evidence_truncated"):
        raise ReferenceRouteUnavailable("lifecycle successor limit exceeded")
    return result.get("direct_successors", [])


def identities(
    loc_ids: list[str], *, require_route: bool = False, include_scope: bool = False,
) -> list[dict[str, Any]]:
    """Return graph identities in caller order with one predicate-pushed scan."""
    requested = list(dict.fromkeys(str(item).strip() for item in loc_ids if str(item).strip()))
    if not requested:
        return []
    # Query roots in authority order, opening DuckDB only after an exact route
    # selects a physical partition. Do not hydrate every partition up front.
    found: dict[str, dict[str, Any]] = {}
    connection = None
    try:
        routed_ids: dict[Path, list[str]] = {}
        for loc_id in requested:
            for root in graph_roots_for_loc_id(loc_id):
                routed_ids.setdefault(root, []).append(loc_id)
        if not routed_ids:
            if require_route:
                raise ReferenceRouteUnavailable("selected reference graph unavailable")
            return []
        selected_columns = ", ".join(f'"{column}"' for column in IDENTITY_COLUMNS)
        for root, selected_ids in routed_ids.items():
            remaining = [loc_id for loc_id in selected_ids if loc_id not in found]
            if not remaining:
                continue
            routed = _identity_route_paths(
                root, remaining, strict=require_route, include_compact_when_exact=True,
            )
            partition_paths = routed if routed is not None else _partition_paths(root, "identities")
            source = _table_source_for_roots("identities", [root], selected_paths=partition_paths)
            if not source:
                continue
            if connection is None:
                connection = _connection()
            placeholders = ", ".join("?" for _ in remaining)
            cursor = connection.execute(
                f"""WITH candidates AS (
                        SELECT {_identity_columns_for_roots([root], partition_paths)}
                        FROM read_parquet({source}, union_by_name=True)
                        WHERE loc_id IN ({placeholders})
                    ), ranked AS (
                        SELECT *, row_number() OVER (
                            PARTITION BY loc_id ORDER BY {IDENTITY_RECENCY_ORDER}
                        ) AS __identity_rank
                        FROM candidates
                    )
                    SELECT {selected_columns} FROM ranked WHERE __identity_rank = 1""",
                remaining,
            )
            columns = [item[0] for item in cursor.description]
            for row in cursor.fetchall():
                item = dict(zip(columns, row))
                if include_scope:
                    item["graph_scope"] = (_graph_json(root / "manifest.json") or {}).get("graph_scope")
                found[str(item["loc_id"])] = item
        return [found[loc_id] for loc_id in requested if loc_id in found]
    finally:
        if connection is not None:
            connection.close()


def aliases_for_loc_id(
    loc_id: str, *, limit: int = 100, systems: set[str] | None = None,
) -> list[dict[str, Any]]:
    if not reference_graph_available():
        return []
    maximum = max(1, int(limit))
    if not systems:
        # An unfiltered caller requests the complete alias surface.
        connection = _connection()
        try:
            cursor = connection.execute(
                f"""SELECT * FROM read_parquet({_table_source('aliases')}, union_by_name=True)
                    WHERE loc_id = ? ORDER BY reference_system, external_id LIMIT ?""",
                [str(loc_id), maximum],
            )
            columns = [item[0] for item in cursor.description]
            return [dict(zip(columns, row)) for row in cursor.fetchall()]
        finally:
            connection.close()

    # Exact system routes select pinned alias partitions before any payload is
    # hydrated. A public family conversion must not read every unrelated alias
    # system just to discover that its requested system has no alias row.
    selected_systems = sorted(systems)
    rows: list[dict[str, Any]] = []
    connection = None
    try:
        for root in graph_roots_for_loc_id(loc_id):
            paths = _route_paths(root, ALIAS_SYSTEM_ROUTE_INDEX,
                                 "reference_system", selected_systems)
            if paths is None:
                paths = _partition_paths(root, "aliases")
            if not paths:
                continue
            source = _table_source_for_roots("aliases", [root], selected_paths=paths)
            if not source:
                continue
            if connection is None:
                connection = _connection()
            placeholders = ", ".join("?" for _ in selected_systems)
            cursor = connection.execute(
                f"SELECT * FROM read_parquet({source}, union_by_name=True) "
                f"WHERE loc_id = ? AND reference_system IN ({placeholders}) "
                "ORDER BY reference_system, external_id LIMIT ?",
                [str(loc_id), *selected_systems, maximum],
            )
            columns = [item[0] for item in cursor.description]
            rows.extend(dict(zip(columns, values)) for values in cursor.fetchall())
        return sorted(rows, key=lambda row: (
            str(row.get("reference_system") or ""), str(row.get("external_id") or ""),
        ))[:maximum]
    finally:
        if connection is not None:
            connection.close()


def _selected_country_aliases(root: Path, country: str) -> bool:
    manifest = _graph_json(root / "manifest.json") or {}
    release_base = DATA_ROOT / "geometry" / "units" / country / "releases"
    return bool(root.resolve().is_relative_to(release_base.resolve())
                and "selected" in root.parts and manifest.get("status") == "PASS"
                and manifest.get("graph_scope") == "country"
                and str(manifest.get("country") or "").upper() == country
                and manifest.get("release_id"))


def _direct_alias_route(root: Path, country: str) -> bool:
    # A broken explicit pin must fail closed. Only releases without a
    # discovery derivative can use their selected alias-system routes.
    return not _country_discovery_pin(country) and _selected_country_aliases(root, country)


def exact_alias_system_route_available(reference_system: str, iso3: str) -> bool:
    """Admit a source system only when the selected country's pinned alias route exists.

    The discovery index or direct routes must belong to the selected graph. This
    lets conversion use systems that identification actually verified without
    admitting an arbitrary string or scanning every alias partition.
    """
    country = str(iso3 or "").strip().upper()
    root = reference_graph_roots().get(country)
    if root is None or not (_country_discovery_index_current(country, is_cloud_mode(), str(root))
                            or _direct_alias_route(root, country)):
        return False
    routes = _route_paths(
        root, ALIAS_SYSTEM_ROUTE_INDEX, "reference_system", [str(reference_system)],
        strict=_strict_country_layout(country),
    )
    return bool(routes)


def resolve_alias(
    reference_system: str,
    external_id: str,
    *,
    limit: int = 25,
    iso3: str | None = None,
    as_of: Any = None,
) -> list[dict[str, Any]]:
    """Exact alias rows for one code; dated systems return the edition in force."""
    if not reference_graph_available():
        return []
    roots = reference_graph_roots()
    country = str(iso3 or "").strip().upper()
    selected_roots = [roots[country]] if country in roots else ([] if country else list(roots.values()))
    global_root = global_reference_graph_root()
    if global_root and not country:
        selected_roots.append(global_root)
    marine_root = marine_reference_graph_root()
    if marine_root and not country:
        selected_roots.append(marine_root)
    source = _table_source_for_roots(
        "aliases", selected_roots, reference_system=str(reference_system),
    )
    if not source:
        return []
    connection = _connection()
    try:
        cursor = connection.execute(
            f"""SELECT * FROM read_parquet({source}, union_by_name=True)
                WHERE lower(reference_system) = lower(?) AND external_id = ?
                ORDER BY loc_id LIMIT ?""",
            # Dated systems hold one row per edition; read them all before
            # selecting the edition in force.
            [str(reference_system), str(external_id), max(1, int(limit)) * 8],
        )
        columns = [item[0] for item in cursor.description]
        rows = select_dated_aliases([dict(zip(columns, row)) for row in cursor.fetchall()], as_of)
        return sorted(rows, key=lambda row: str(row.get("loc_id") or ""))[:max(1, int(limit))]
    finally:
        connection.close()


def resolve_public_loc_id(loc_id: str) -> dict[str, Any]:
    """Resolve one public loc_id alias to its canonical graph identity.

    Canonical identities always win.  Public aliases are deliberately narrower
    than the graph's general alias surface: only ``preferred_public_loc_id``
    rows in a ``public.*`` reference system may stand in for a
    loc_id.  More than one distinct target fails closed instead of choosing a
    target by partition or row order.
    """
    requested = str(loc_id or "").strip().upper()
    base = {
        "requested_loc_id": requested,
        "loc_id": requested,
        "resolved_from_public_alias": False,
    }
    if not requested or not reference_graph_available():
        return {"ok": True, "status": "unchanged", **base}
    if identity(requested):
        return {"ok": True, "status": "canonical", **base}

    indexed = indexed_public_alias_candidates([requested])
    if indexed is not None:
        # A verified miss needs no scan of unrelated alias partitions.
        rows = indexed.get(requested, [])
        if not rows:
            return {"ok": True, "status": "unchanged", "indexed_identity_miss": True, **base}
    else:
        roots = graph_roots_for_loc_id(requested)
        marine_root = marine_reference_graph_root()
        if marine_root is not None and marine_root not in roots:
            roots.append(marine_root)
        source = _table_source_for_roots("aliases", roots)
        if not source:
            return {"ok": True, "status": "unchanged", **base}
        connection = _connection()
        try:
            cursor = connection.execute(
                f"""SELECT * FROM read_parquet({source}, union_by_name=True)
                    WHERE upper(external_id) = ?
                      AND lower(alias_type) = ?
                      AND (lower(reference_system) LIKE ? OR lower(reference_system) LIKE ?)
                    ORDER BY reference_system, loc_id""",
                [
                    requested,
                    PUBLIC_ALIAS_TYPE,
                    f"{PUBLIC_REFERENCE_PREFIX}%",
                    f"{LEGACY_PUBLIC_REFERENCE_PREFIX}%",
                ],
            )
            columns = [item[0] for item in cursor.description]
            rows = [dict(zip(columns, row)) for row in cursor.fetchall()]
        finally:
            connection.close()
        if not rows:
            # ZCTA public IDs originally used ``USA-Z-12345``. Current releases
            # publish opaque preferred-public IDs, but the exact Census reference
            # remains durable. Resolve the retired namespace through that official
            # identifier rather than fabricating a canonical loc_id from the code.
            legacy_zcta = re.fullmatch(r"USA-Z-(\d{5})", requested)
            if legacy_zcta:
                rows = resolve_alias(
                    "usa.census.2020.zcta5.geoid",
                    legacy_zcta.group(1),
                    iso3="USA",
                    limit=25,
                )
            legacy_tribal = re.fullmatch(r"USA-TRIBAL-(\d{4})", requested)
            if legacy_tribal:
                rows = resolve_alias(
                    "usa.census.2025.aiannhce",
                    legacy_tribal.group(1),
                    iso3="USA",
                    limit=25,
                )
    if not rows:
        return {"ok": True, "status": "unchanged", **base}

    targets = sorted({str(row.get("loc_id") or "").strip() for row in rows if str(row.get("loc_id") or "").strip()})
    systems = sorted({str(row.get("reference_system") or "").strip() for row in rows if str(row.get("reference_system") or "").strip()})
    if len(targets) != 1:
        return {
            "ok": False,
            "status": "ambiguous",
            **base,
            "loc_id": None,
            "candidate_loc_ids": targets,
            "reference_systems": systems,
            "error": {
                "code": "ambiguous_public_loc_id",
                "message": "preferred public loc_id resolves to more than one canonical identity",
            },
        }
    target = targets[0]
    if not identity(target):
        return {
            "ok": False,
            "status": "invalid_target",
            **base,
            "loc_id": None,
            "candidate_loc_ids": targets,
            "reference_systems": systems,
            "error": {
                "code": "invalid_public_loc_id_target",
                "message": "preferred public loc_id points to an identity absent from the active graph",
            },
        }
    return {
        "ok": True,
        "status": "resolved",
        **base,
        "loc_id": target,
        "resolved_from_public_alias": True,
        "public_alias": requested,
        "reference_system": systems[0] if len(systems) == 1 else None,
        "reference_systems": systems,
    }


def resolve_public_loc_ids(loc_ids: list[str]) -> list[dict[str, Any]]:
    """Resolve public loc_id aliases in bulk while preserving caller order."""
    requested = [str(loc_id or "").strip().upper() for loc_id in loc_ids]
    unique = list(dict.fromkeys(value for value in requested if value))
    unchanged = {
        value: {
            "ok": True, "status": "unchanged", "requested_loc_id": value,
            "loc_id": value, "resolved_from_public_alias": False,
        }
        for value in unique
    }
    if not unique or not reference_graph_available():
        return [unchanged.get(value, {
            "ok": True, "status": "unchanged", "requested_loc_id": value,
            "loc_id": value, "resolved_from_public_alias": False,
        }) for value in requested]

    canonical = {str(row.get("loc_id") or "") for row in identities(unique)}
    results = dict(unchanged)
    for value in canonical:
        results[value] = {**unchanged[value], "status": "canonical"}
    remaining = [value for value in unique if value not in canonical]
    aliases_by_id: dict[str, list[dict[str, Any]]] = {value: [] for value in remaining}
    groups: dict[tuple[Path, ...], list[str]] = {}
    for value in remaining:
        roots = graph_roots_for_loc_id(value)
        marine_root = marine_reference_graph_root()
        if marine_root is not None and marine_root not in roots:
            roots.append(marine_root)
        groups.setdefault(tuple(roots), []).append(value)

    connection = _connection()
    try:
        for roots, values in groups.items():
            source = _table_source_for_roots("aliases", list(roots))
            if not source:
                continue
            placeholders = ", ".join("?" for _ in values)
            cursor = connection.execute(
                f"""SELECT * FROM read_parquet({source}, union_by_name=True)
                    WHERE upper(external_id) IN ({placeholders})
                      AND lower(alias_type) = ?
                      AND (lower(reference_system) LIKE ? OR lower(reference_system) LIKE ?)
                    ORDER BY external_id, reference_system, loc_id""",
                [*values, PUBLIC_ALIAS_TYPE, f"{PUBLIC_REFERENCE_PREFIX}%", f"{LEGACY_PUBLIC_REFERENCE_PREFIX}%"],
            )
            columns = [item[0] for item in cursor.description]
            for row in cursor.fetchall():
                item = dict(zip(columns, row))
                aliases_by_id.setdefault(str(item.get("external_id") or "").upper(), []).append(item)
    finally:
        connection.close()

    legacy_zcta = {
        match.group(1): value for value in remaining
        if not aliases_by_id.get(value) and (match := re.fullmatch(r"USA-Z-(\d{5})", value))
    }
    legacy_tribal = {
        match.group(1): value for value in remaining
        if not aliases_by_id.get(value) and (match := re.fullmatch(r"USA-TRIBAL-(\d{4})", value))
    }
    for system, values in (
        ("usa.census.2020.zcta5.geoid", legacy_zcta),
        ("usa.census.2025.aiannhce", legacy_tribal),
    ):
        if not values:
            continue
        for row in identify_aliases(list(values), iso3="USA", reference_system=system, limit=max(25, len(values) * 5)):
            requested_id = values.get(str(row.get("external_id") or ""))
            if requested_id:
                aliases_by_id[requested_id].append(row)

    target_ids = list(dict.fromkeys(
        str(row.get("loc_id") or "").strip()
        for rows in aliases_by_id.values() for row in rows
        if str(row.get("loc_id") or "").strip()
    ))
    valid_targets = {str(row.get("loc_id") or "") for row in identities(target_ids)}
    for value in remaining:
        rows = aliases_by_id.get(value) or []
        if not rows:
            continue
        targets = sorted({str(row.get("loc_id") or "").strip() for row in rows if str(row.get("loc_id") or "").strip()})
        systems = sorted({str(row.get("reference_system") or "").strip() for row in rows if str(row.get("reference_system") or "").strip()})
        if len(targets) != 1:
            results[value] = {
                **unchanged[value], "ok": False, "status": "ambiguous", "loc_id": None,
                "candidate_loc_ids": targets, "reference_systems": systems,
                "error": {"code": "ambiguous_public_loc_id", "message": "preferred public loc_id resolves to more than one canonical identity"},
            }
        elif targets[0] not in valid_targets:
            results[value] = {
                **unchanged[value], "ok": False, "status": "invalid_target", "loc_id": None,
                "candidate_loc_ids": targets, "reference_systems": systems,
                "error": {"code": "invalid_public_loc_id_target", "message": "preferred public loc_id points to an identity absent from the active graph"},
            }
        else:
            results[value] = {
                **unchanged[value], "ok": True, "status": "resolved", "loc_id": targets[0],
                "resolved_from_public_alias": True, "public_alias": value,
                "reference_system": systems[0] if len(systems) == 1 else None,
                "reference_systems": systems,
            }
    return [results.get(value, unchanged.get(value, {
        "ok": True, "status": "unchanged", "requested_loc_id": value,
        "loc_id": value, "resolved_from_public_alias": False,
    })) for value in requested]



@lru_cache(maxsize=64)
def _alias_system_index_rows(root_text: str, cloud_mode: bool) -> tuple[tuple[str, str], ...]:
    """Read the small selected alias route index, without opening payload banks."""
    index = Path(root_text) / ALIAS_SYSTEM_ROUTE_INDEX
    try:
        if index.is_file():
            records = pq.read_table(index, columns=["reference_system", "path"]).to_pylist()
        elif cloud_mode:
            records = select_rows(index, columns=["reference_system", "path"]).to_dict(orient="records")
        else:
            raise FileNotFoundError(index)
    except Exception as exc:
        raise ReferenceRouteUnavailable("selected alias-system route index is unavailable") from exc
    return tuple((str(row.get("reference_system") or "").lower(),
                  str(row.get("path") or "")) for row in records)


def _selected_alias_paths(root: Path, *, systems: tuple[str, ...] = (),
                          prefixes: tuple[str, ...] = ()) -> list[Path]:
    rows = _alias_system_index_rows(str(root), is_cloud_mode())
    source_map = _partition_source_map(str(root), "aliases")
    selected = []
    for system, path in rows:
        if system in systems or any(system.startswith(prefix) for prefix in prefixes):
            if path not in source_map:
                raise ReferenceRouteUnavailable("alias-system route differs from selected partition pins")
            selected.append(source_map[path])
    return list(dict.fromkeys(selected))


def indexed_public_alias_candidates(loc_ids: list[str]) -> dict[str, list[dict[str, Any]]] | None:
    """Find preferred public and supported legacy IDs in country indexes.

    ``None`` means the index cannot safely answer this request. Exact callers
    should return an index error instead of scanning every graph partition.
    This lookup does not open identity partitions or validate target identities.
    """
    requested = list(dict.fromkeys(str(value or "").strip().upper() for value in loc_ids if str(value or "").strip()))
    if not requested:
        return {}
    if not reference_graph_available():
        return None
    roots = reference_graph_roots()
    by_country: dict[str, list[str]] = {}
    for value in requested:
        by_country.setdefault(value.split("-", 1)[0], []).append(value)
    global_values = by_country.pop("GLOBAL", [])
    for country, values in list(by_country.items()):
        explicit_global = [value for value in values if _is_global_admin_loc_id(value)]
        if explicit_global:
            global_values.extend(explicit_global)
            remaining = [value for value in values if value not in explicit_global]
            if remaining:
                by_country[country] = remaining
            else:
                by_country.pop(country)
    marine_values = by_country.pop("MARINE", [])
    marine_root = marine_reference_graph_root()
    if marine_values and marine_root is None:
        return None
    if global_values and global_reference_graph_root() is None:
        return None
    global_root = global_reference_graph_root()
    for country, values in list(by_country.items()):
        if country in roots:
            continue
        # A selected country with missing controls is unavailable, not absent.
        selected_country = any(
            isinstance(profile, dict)
            and str(profile.get("country_code") or "").upper() == country
            and profile.get("release_status") in {"approved_for_publication", "published"}
            for profile in load_geometry_catalog().get("country_profiles") or []
        )
        if selected_country:
            return None
        if global_root is None and marine_root is None:
            raise ReferenceRouteUnavailable(
                f"No selected country route for {country}; Global reference graph is unavailable"
            )
        if global_root is None:
            by_country.pop(country)
            continue
        # Non-country IDs use the existing Global exact route. A healthy index
        # can answer an empty lookup; there is no country alias index to require.
        # Strict mode preserves unavailable/malformed indexes as route failures.
        _route_paths(global_root, IDENTITY_ROUTE_INDEX, "loc_id", values, strict=True)
        by_country.pop(country)
    alias_sources: dict[str, tuple[str, bool]] = {}
    for country in by_country:
        root = roots.get(country)
        if root is None:
            return None
        if _country_discovery_index_current(country, is_cloud_mode(), str(root)):
            index_path, _ = _country_discovery_paths(country)
            alias_sources[country] = ("?", True)
            continue
        # A selected release graph can answer exact public IDs from its pinned
        # alias partitions. The separate compact discovery derivative is optional
        # for this layout; older graph layouts still require their index.
        if not _selected_country_aliases(root, country):
            return None
        paths = _selected_alias_paths(root, prefixes=(PUBLIC_REFERENCE_PREFIX,
                                                     LEGACY_PUBLIC_REFERENCE_PREFIX))
        source = _table_source_for_roots("aliases", [root], selected_paths=paths)
        alias_sources[country] = (source, False)
    rows: dict[str, list[dict[str, Any]]] = {value: [] for value in requested}
    connection = _connection()
    try:
        for country, values in by_country.items():
            source, is_index = alias_sources[country]
            source_parameters = [path_to_uri(_country_discovery_paths(country)[0])] if is_index else []
            country_column = "country_scope" if is_index else "? AS country_scope"
            country_parameters = [] if is_index else [country]
            if source:
                placeholders = ", ".join("?" for _ in values)
                cursor = connection.execute(
                    f"""SELECT external_id, reference_system, loc_id, {country_column}
                        FROM read_parquet({source}, union_by_name=True)
                        WHERE external_id IN ({placeholders})
                          AND lower(alias_type) = ?
                          AND (lower(reference_system) LIKE ? OR lower(reference_system) LIKE ?)""",
                    [*country_parameters, *source_parameters, *values, PUBLIC_ALIAS_TYPE,
                     f"{PUBLIC_REFERENCE_PREFIX}%", f"{LEGACY_PUBLIC_REFERENCE_PREFIX}%"],
                )
                columns = [item[0] for item in cursor.description]
                for record in cursor.fetchall():
                    row = dict(zip(columns, record))
                    external_id = str(row.get("external_id") or "").upper()
                    if external_id in rows and str(row.get("country_scope") or "").upper() == country:
                        rows[external_id].append(row)
            legacy_keys: dict[tuple[str, str], str] = {}
            if country == "USA":
                for value in values:
                    if rows[value]:
                        continue
                    zcta = re.fullmatch(r"USA-Z-(\d{5})", value)
                    tribal = re.fullmatch(r"USA-TRIBAL-(\d{4})", value)
                    if zcta:
                        legacy_keys[(zcta.group(1), "usa.census.2020.zcta5.geoid")] = value
                    elif tribal:
                        legacy_keys[(tribal.group(1), "usa.census.2025.aiannhce")] = value
            if legacy_keys:
                if not is_index:
                    legacy_paths = _selected_alias_paths(roots[country],
                        systems=tuple({system for _, system in legacy_keys}))
                    source = _table_source_for_roots("aliases", [roots[country]],
                                                     selected_paths=legacy_paths)
                if not source:
                    continue
                predicates = " OR ".join("(external_id = ? AND lower(reference_system) = ?)" for _ in legacy_keys)
                parameters = [item for key in legacy_keys for item in key]
                cursor = connection.execute(
                    f"""SELECT external_id, reference_system, loc_id, {country_column}
                        FROM read_parquet({source}, union_by_name=True) WHERE {predicates}""",
                    [*country_parameters, *source_parameters, *parameters],
                )
                columns = [item[0] for item in cursor.description]
                for record in cursor.fetchall():
                    row = dict(zip(columns, record))
                    key = (str(row.get("external_id") or ""), str(row.get("reference_system") or "").lower())
                    requested_id = legacy_keys.get(key)
                    if requested_id and str(row.get("country_scope") or "").upper() == country:
                        rows[requested_id].append(row)
        # Country-owned IDs use their selected country index. An unrelated
        # Marine release must not make those lookups fail.
        marine_lookup_values = [
            value for value in requested if value.split("-", 1)[0] not in by_country and value not in global_values
        ]
        if marine_root is not None and marine_lookup_values:
            source = _table_source_for_roots("aliases", [marine_root])
            if not source:
                raise ReferenceRouteUnavailable("Marine public alias partition is unavailable")
            placeholders = ", ".join("?" for _ in marine_lookup_values)
            cursor = connection.execute(
                f"""SELECT external_id, reference_system, loc_id
                    FROM read_parquet({source}, union_by_name=True)
                    WHERE upper(external_id) IN ({placeholders})
                      AND lower(alias_type) = ?
                      AND lower(reference_system) LIKE ?""",
                [*marine_lookup_values, PUBLIC_ALIAS_TYPE, f"{PUBLIC_REFERENCE_PREFIX}%"],
            )
            columns = [item[0] for item in cursor.description]
            for values in cursor.fetchall():
                item = dict(zip(columns, values))
                external_id = str(item.get("external_id") or "").upper()
                if external_id in rows:
                    rows[external_id].append(item)
        return rows
    finally:
        connection.close()


def public_alias_reference_systems(*, iso3: str | None = None) -> list[dict[str, Any]]:
    """Describe callable preferred-public alias systems in active graphs."""
    roots_by_country = reference_graph_roots()
    country = str(iso3 or "").strip().upper()
    roots = [roots_by_country[country]] if country in roots_by_country else ([] if country else list(roots_by_country.values()))
    source = _table_source_for_roots("aliases", roots)
    if not source:
        return []
    connection = _connection()
    try:
        cursor = connection.execute(
            f"""SELECT reference_system,
                       count(*) AS alias_count,
                       count(DISTINCT external_id) AS public_id_count,
                       count(DISTINCT loc_id) AS identity_count
                FROM read_parquet({source}, union_by_name=True)
                WHERE lower(alias_type) = ?
                  AND (lower(reference_system) LIKE ? OR lower(reference_system) LIKE ?)
                GROUP BY reference_system
                ORDER BY reference_system""",
            [
                PUBLIC_ALIAS_TYPE,
                f"{PUBLIC_REFERENCE_PREFIX}%",
                f"{LEGACY_PUBLIC_REFERENCE_PREFIX}%",
            ],
        )
        return [
            {
                "system": row[0],
                "alias_count": int(row[1]),
                "public_id_count": int(row[2]),
                "identity_count": int(row[3]),
            }
            for row in cursor.fetchall()
        ]
    finally:
        connection.close()


def identify_aliases(
    external_ids: list[str], *, limit: int = 500, iso3: str | None = None,
    reference_system: str | None = None,
    cancelled: Callable[[], bool] | None = None,
    as_of: Any = None,
) -> list[dict[str, Any]]:
    """Return exact aliases from country indexes, one file at a time.

    Dated alias systems (schema v2 indexes) return the edition in force at
    ``as_of``, or the current edition; see ``select_dated_aliases``.
    """
    requested = list(dict.fromkeys(str(item).strip() for item in external_ids if str(item).strip()))
    if not requested or not reference_graph_available():
        return []
    country = str(iso3 or "").strip().upper()
    roots_by_country = reference_graph_roots()
    if country and country not in roots_by_country:
        raise ReferenceRouteUnavailable(f"country reference graph unavailable: {country}")
    selected_countries = [country] if country in roots_by_country else (
        [] if country else sorted(roots_by_country)
    )
    direct = {}
    for selected_country in selected_countries:
        root = roots_by_country[selected_country]
        if _country_discovery_index_current(selected_country, is_cloud_mode(), str(root)):
            continue
        if not _direct_alias_route(root, selected_country):
            raise ReferenceRouteUnavailable(f"exact alias index unavailable or stale: {selected_country}")
        routes = _alias_system_index_rows(str(root), is_cloud_mode())
        if not routes:
            raise ReferenceRouteUnavailable(f"empty alias routes: {selected_country}")
        systems = tuple(system for system, _ in routes if not reference_system or
                        system.replace("-", "_").replace(" ", "_") ==
                        reference_system.lower().replace("-", "_").replace(" ", "_"))
        direct[selected_country] = _selected_alias_paths(root, systems=systems)
    placeholders = ", ".join("?" for _ in requested)
    connection = _connection()
    try:
        # Identification returns canonical names with hyphens/spaces normalized.
        # Apply that same spelling rule when a caller selects an offered system.
        system_filter = (
            " AND replace(replace(lower(reference_system), '-', '_'), ' ', '_') = ?"
            if reference_system else ""
        )
        maximum = max(1, int(limit))
        rows: list[dict[str, Any]] = []
        for selected_country in selected_countries:
            if cancelled:
                cancelled()
            if selected_country in direct:
                paths = direct[selected_country]
                if not paths:
                    continue
                source = "SELECT *, ? AS country_scope FROM read_parquet(?, union_by_name=true)"
                parameters = [selected_country, [path_to_uri(path) for path in paths]]
            else:
                path, _ = _country_discovery_paths(selected_country)
                source = "SELECT * FROM read_parquet(?)"
                parameters = [path_to_uri(path)]
            # German AGS omits the four association digits of the 12-digit
            # regional key (ARS). Match only municipal records, retaining
            # every candidate and the original publisher key.
            ags = [v for v in requested if re.fullmatch(r"[0-9]{8}", v)] if selected_country == "DEU" else []
            if ags and reference_system in (None, "", "admin.native_id"):
                source = f"""WITH aliases AS ({source})
                    SELECT *, NULL AS regional_key FROM aliases
                    UNION ALL
                    SELECT * REPLACE (left(external_id,5) || right(external_id,3) AS external_id),
                           external_id AS regional_key FROM aliases
                    WHERE reference_system = 'admin.native_id' AND loc_id LIKE 'DEU-%'
                      AND regexp_full_match(external_id, '[0-9]{{12}}')"""
            parameters.extend([*requested, selected_country])
            if reference_system:
                parameters.append(str(reference_system).strip().lower().replace("-", "_").replace(" ", "_"))
            parameters.append(maximum * 8)
            try:
                cursor = connection.execute(
                    f"""SELECT * FROM ({source}) AS selected_aliases
                        WHERE external_id IN ({placeholders}) AND country_scope = ?{system_filter}
                        ORDER BY reference_system, external_id, loc_id LIMIT ?""", parameters)
            except Exception as exc:
                raise ReferenceRouteUnavailable(f"cannot read selected alias routes: {selected_country}") from exc
            columns = [item[0] for item in cursor.description]
            rows.extend(dict(zip(columns, row)) for row in cursor.fetchall())
        rows = select_dated_aliases(rows, as_of)
        rows.sort(key=lambda row: (
            str(row.get("reference_system") or ""),
            str(row.get("external_id") or ""),
            str(row.get("loc_id") or ""),
        ))
        return rows[:maximum]
    finally:
        connection.close()


def relationship_identifier(edge: dict[str, Any]) -> dict[str, str | None]:
    """Expose a stable identifier for an individual, edition-labelled legacy measurement."""
    identifier = edge.get("relationship_id")
    if identifier:
        return {"relationship_id": str(identifier)}
    keys = tuple(edge.get(field) for field in ("source_loc_id", "target_loc_id", "relationship_vintage"))
    area = edge.get("intersection_area")
    kind = edge.get("relationship_type") or edge.get("relationship") or "spatial_overlap"
    if (kind not in {"spatial_overlap", "overlap"} or not all(keys)
            or not isinstance(area, (int, float)) or not math.isfinite(area) or area <= 0):
        return {"relationship_id": None}
    measurements = tuple(float(value).hex() if isinstance(value, (int, float)) else None
                         for value in (area, edge.get("source_area_share"), edge.get("target_area_share")))
    qualifiers = tuple(edge.get(field) for field in ("source_family", "target_family", "relationship_subtype",
                                                     "valid_from", "valid_to", "authority", "method"))
    payload = json.dumps(("legacy_overlap_v1", kind, keys, qualifiers, measurements), default=str, separators=(",", ":"))
    return {"relationship_id": "legacy-edge-" + hashlib.sha256(payload.encode()).hexdigest(),
            "relationship_id_basis": "selected_graph_measurement"}


def relationships_for_loc_id(
    loc_id: str, *, direction: str = "both", limit: int = 100, stable_order: bool = False,
    counterpart_families: set[str] | None = None,
    counterpart_prefixes: tuple[str, ...] = (),
    counterpart_edition: str | tuple[str, ...] | None = None,
    rank_overlap: bool = False,
    min_overlap_share: float | None = None,
    strict_parent_only: bool = False,
) -> list[dict[str, Any]]:
    if not reference_graph_available():
        return []
    direction = str(direction).strip().lower()
    roots = graph_roots_for_loc_id(loc_id)
    node = identity(loc_id) or {}
    implementation_family = str(node.get("family") or "")
    family = (
        implementation_family
        if implementation_family.startswith("admin_")
        else str(node.get("geography_family") or implementation_family)
    )
    connection = _connection()
    try:
        requested_limit = max(1, int(limit))
        editions = (counterpart_edition,) if isinstance(counterpart_edition, str) else counterpart_edition
        owner = re.match(r"^(USA-[A-Z]{2})(?:-|$)", loc_id)
        def selected_rows(column: str, *, exclude_self: bool = False) -> list[dict[str, Any]]:
            endpoint = "source_family" if column == "source_loc_id" else "target_family"
            other = "target_loc_id" if column == "source_loc_id" else "source_loc_id"
            share = "source_area_share" if column == "source_loc_id" else "target_area_share"
            rows: list[dict[str, Any]] = []
            for root in roots:
                for route in _relationship_route_records(root, family, endpoint, counterpart_families):
                    if strict_parent_only and route.get("evidence_class") == "exact_measured_polygon_area":
                        continue
                    path = route["resolved_path"]
                    if (owner and route.get("evidence_class") == "admin_spine_parent_column"
                            and path.parent.name == "deep" and re.fullmatch(r"USA-[A-Z]{2}", path.stem)
                            and path.stem != owner[1]):
                        continue
                    columns = set(parquet_columns(path))
                    source = f"['{_sql_path(path)}']"
                    spine_parent = route.get("strict_parent") is True and route.get("evidence_class") == "admin_spine_parent_column"
                    if not spine_parent and {"source_loc_id", "target_loc_id"} <= columns:
                        filters = [f"{column} = ?"]
                        parameters = [str(loc_id)]
                        if strict_parent_only:
                            type_columns = [name for name in ("relationship_type", "relationship") if name in columns]
                            if not type_columns:
                                continue
                            relationship_type = ("coalesce(nullif(relationship_type, ''), relationship)"
                                                 if len(type_columns) == 2 else type_columns[0])
                            filters.append(f"{relationship_type} = 'strict_parent'")
                        if exclude_self:
                            filters.append("source_loc_id IS DISTINCT FROM ?")
                            parameters.append(str(loc_id))
                        if counterpart_prefixes:
                            filters.append("(" + " OR ".join(f"starts_with({other}, ?)" for _ in counterpart_prefixes) + ")")
                            parameters.extend(counterpart_prefixes)
                        if editions:
                            if "relationship_vintage" not in columns:
                                continue
                            edition_position = 2 if column == "source_loc_id" else 1
                            placeholders = ", ".join("?" for _ in editions)
                            filters.append(f"split_part(relationship_vintage, '@', {edition_position}) IN ({placeholders})")
                            parameters.extend(editions)
                        order = ""
                        qualify = ""
                        if rank_overlap:
                            if share not in columns:
                                continue
                            filters.append(f"isfinite({share})")
                            if min_overlap_share is not None:
                                filters.append(f"{share} >= ?")
                                parameters.append(float(min_overlap_share))
                            rank = f"{share} DESC, {other}"
                            for field in ("relationship_vintage", "relationship_id"):
                                if field in columns:
                                    rank += f", {field} DESC NULLS LAST"
                            qualify = f" QUALIFY row_number() OVER (PARTITION BY {other} ORDER BY {rank}) = 1"
                            order = f" ORDER BY {rank}"
                        elif stable_order:
                            keys = [name for name in (
                                "source_loc_id", "target_loc_id", "source_family", "target_family",
                                "relationship_id", "relationship_type", "relationship_vintage",
                                "intersection_area", "source_area_share", "target_area_share",
                            ) if name in columns]
                            order = " ORDER BY " + ", ".join(keys)
                        cursor = connection.execute(
                            f"SELECT * FROM read_parquet({source}) WHERE {' AND '.join(filters)}{qualify}{order} LIMIT ?",
                            [*parameters, requested_limit],
                        )
                        names = [item[0] for item in cursor.description]
                        rows.extend(dict(zip(names, values)) for values in cursor.fetchall())
                    elif spine_parent and {"loc_id", "parent_id", "admin_level", "parent_admin_level"} <= columns:
                        if rank_overlap or counterpart_prefixes or counterpart_edition:
                            continue
                        # The graph's strict Admin parent partition references
                        # the spine bank itself. Its edge is loc_id -> parent_id.
                        predicate = "loc_id" if column == "source_loc_id" else "parent_id"
                        self_filter = " AND loc_id IS DISTINCT FROM ?" if exclude_self else ""
                        selected = [name for name in ("loc_id", "parent_id", "admin_level", "parent_admin_level",
                                                      "source_vintage", "valid_from", "valid_to", "source_system") if name in columns]
                        cursor = connection.execute(
                            f"SELECT {', '.join(selected)} FROM read_parquet({source}) WHERE {predicate} = ?{self_filter}{' ORDER BY loc_id, parent_id' if stable_order else ''} LIMIT ?",
                            [str(loc_id), *([str(loc_id)] if exclude_self else []), requested_limit],
                        )
                        names = [item[0] for item in cursor.description]
                        for values in cursor.fetchall():
                            row = dict(zip(names, values))
                            child = str(row.get("loc_id") or "")
                            parent = str(row.get("parent_id") or "")
                            if not child or not parent:
                                continue
                            rows.append({
                                "relationship_id": f"strict_parent:{child}:{parent}",
                                "source_loc_id": child,
                                "target_loc_id": parent,
                                "source_family": f"admin_{row['admin_level']}",
                                "target_family": f"admin_{row['parent_admin_level']}",
                                "relationship_type": "strict_parent",
                                "relationship_subtype": "admin_spine_parent",
                                "relationship_vintage": row.get("source_vintage"),
                                "valid_from": row.get("valid_from"),
                                "valid_to": row.get("valid_to"),
                                "authority": row.get("source_system"),
                            })
                    else:
                        raise ReferenceRouteUnavailable(f"relationship partition has no supported edge columns: {path}")
                    if not rank_overlap and len(rows) >= requested_limit:
                        return rows[:requested_limit]
            return rows

        if direction == "outgoing":
            rows = selected_rows("source_loc_id")
        elif direction == "incoming":
            rows = selected_rows("target_loc_id")
        else:
            rows = selected_rows("source_loc_id") + selected_rows("target_loc_id", exclude_self=True)
            # A self-loop appears in both directions. Exclude it from the
            # incoming scan; never deduplicate by relationship_id, which may
            # be null on many distinct selected graph edges.

        if rank_overlap:
            def overlap_order(row: dict[str, Any]) -> tuple[float, str]:
                outgoing = row["source_loc_id"] == loc_id
                value = row["target_loc_id" if outgoing else "source_loc_id"]
                share = row["source_area_share" if outgoing else "target_area_share"]
                return -float(share), str(value)

            unique: dict[str, dict[str, Any]] = {}
            for row in sorted(rows, key=overlap_order):
                unique.setdefault(overlap_order(row)[1], row)
            rows = list(unique.values())
        return rows[:requested_limit]
    finally:
        connection.close()


def relationships_between_loc_ids(left_loc_id: str, right_loc_id: str, *, limit: int = 20) -> list[dict[str, Any]]:
    """Read only declared graph partitions for an exact pair, in either direction."""
    left = str(left_loc_id).strip().upper()
    right = str(right_loc_id).strip().upper()
    if not left or not right or not reference_graph_available():
        return []
    nodes = {loc_id: identity(loc_id) or {} for loc_id in (left, right)}
    families = {}
    for loc_id, node in nodes.items():
        implementation = str(node.get("family") or "")
        families[loc_id] = implementation if implementation.startswith("admin_") else str(node.get("geography_family") or implementation)
    if not all(families.values()):
        return []
    right_roots = set(graph_roots_for_loc_id(right))
    roots = [root for root in graph_roots_for_loc_id(left) if root in right_roots]
    if not roots:
        return []
    requested_limit = max(1, min(int(limit), 100))
    scan_limit = requested_limit + 1
    selected: list[dict[str, Any]] = []
    connection = _connection()
    try:
        for source_id, target_id in ((left, right), (right, left)):
            for root in roots:
                index_path = root / PARTITION_INDEXES["relationships"]
                if not index_path.is_file() and not is_cloud_mode():
                    raise ReferenceRouteUnavailable(f"relationship routing index unavailable: {index_path}")
                filters = [("source_family", "=", families[source_id]),
                           ("target_family", "=", families[target_id])]
                if index_path.is_file():
                    routes = pq.read_table(index_path,
                                           columns=["path", "evidence_class", "strict_parent"],
                                           filters=filters).to_pylist()
                else:
                    frame = select_rows(index_path,
                                        columns=["path", "evidence_class", "strict_parent"],
                                        exact_filters=dict((key, value) for key, _operator, value in filters))
                    routes = frame.to_dict("records")
                path_map = _partition_source_map(str(root), "relationships")
                for route in routes:
                    relative = str(route.get("path") or "")
                    if not relative or relative not in path_map:
                        raise ReferenceRouteUnavailable("relationship route references an unpinned partition")
                    path = path_map[relative]
                    columns = set(parquet_columns(path))
                    source = f"['{_sql_path(path)}']"
                    spine_parent = route.get("strict_parent") is True and route.get("evidence_class") == "admin_spine_parent_column"
                    if spine_parent:
                        if not {"loc_id", "parent_id", "admin_level", "parent_admin_level"} <= columns:
                            raise ReferenceRouteUnavailable("admin spine relationship partition lacks parent columns")
                        projected = [name for name in ("loc_id", "parent_id", "source_vintage", "valid_from", "valid_to", "source_system") if name in columns]
                        cursor = connection.execute(
                            f"SELECT {', '.join(projected)} FROM read_parquet({source}) WHERE loc_id = ? AND parent_id = ? LIMIT ?",
                            [source_id, target_id, scan_limit],
                        )
                        names = [item[0] for item in cursor.description]
                        for values in cursor.fetchall():
                            row = dict(zip(names, values))
                            selected.append({
                                "relationship_id": f"strict_parent:{source_id}:{target_id}",
                                "source_loc_id": source_id, "target_loc_id": target_id,
                                "source_family": families[source_id], "target_family": families[target_id],
                                "relationship_type": "strict_parent", "relationship_subtype": "admin_spine_parent",
                                "relationship_vintage": row.get("source_vintage"),
                                "valid_from": row.get("valid_from"), "valid_to": row.get("valid_to"),
                                "authority": row.get("source_system"),
                            })
                    elif {"source_loc_id", "target_loc_id"} <= columns:
                        projected = [name for name in (
                            "source_loc_id", "target_loc_id", "source_family", "target_family",
                            "relationship_id", "relationship_type", "relationship", "relationship_subtype",
                            "relationship_vintage", "valid_from", "valid_to", "authority",
                            "source_area_share", "target_area_share", "intersection_area", "match_share", "method",
                        ) if name in columns]
                        cursor = connection.execute(
                            f"SELECT {', '.join(projected)} FROM read_parquet({source}) WHERE source_loc_id = ? AND target_loc_id = ? LIMIT ?",
                            [source_id, target_id, scan_limit],
                        )
                        names = [item[0] for item in cursor.description]
                        selected.extend(dict(zip(names, values)) for values in cursor.fetchall())
                    else:
                        raise ReferenceRouteUnavailable("relationship partition has no supported edge columns")
                    if len(selected) > requested_limit:
                        raise ReferenceRouteUnavailable("exact pair has more relationship rows than the bounded comparison limit")
        return selected
    finally:
        connection.close()
