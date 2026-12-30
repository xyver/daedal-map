"""Runtime discovery for named, shared geometry families.

Geometry is not a pack and should not be copied into every source catalog.
This module reads the generated geometry catalog once and gives every chat,
API, and MCP path the same name -> canonical ``loc_id`` lookup.
"""

from __future__ import annotations

import json
import os
import re
from fnmatch import fnmatchcase
from functools import lru_cache
from pathlib import Path, PurePosixPath
from typing import Any, Callable

from ..paths import GEOMETRY_DIR
from ..catalog_cache_policy import control_catalog_cache_epoch
from ..runtime_config import get_data_plane_mode, force_remote_data_reads
from .published_artifacts import read_artifact_json
from contracts.geometry_catalog import (
    build_geometry_capability_summary,
    merge_crosswalk_catalog,
    published_geometry_catalog_records,
    public_geometry_catalog_records,
)
from contracts.material_policy import combine_material_access
from .geometry_storage_layout import country_catalog_relative


CATALOG_PATH = GEOMETRY_DIR / "geometry_catalog.json"
CROSSWALK_CATALOG_PATH = GEOMETRY_DIR / "crosswalk_catalog.json"
_geometry_catalog_prefetch: tuple[int, dict[str, Any]] | None = None


def administrative_level_label(scope: str, level: int, declared: str | None = None) -> str:
    if scope == "CAN":
        names = ("Country", "Province or territory", "Census division", "Census subdivision",
                 "Dissemination area", "Dissemination block")
        if 0 <= level < len(names):
            return names[level]
    if not declared or declared == f"Admin {level}":
        names = {
            "AUS": ("Country", "State or territory", "Statistical area 4", "Statistical area 3",
                    "Statistical area 2", "Statistical area 1", "Mesh block"),
            "BRA": ("Country", "State or federal district", "Municipality", "District", "Subdistrict"),
            "DEU": ("Country", "State", "Government region", "District", "Municipal association", "Municipality"),
            "FRA": ("Country", "Region", "Department", "Arrondissement", "Commune"),
            "GBR": ("Country", "Constituent country", "Local authority district", "Ward or equivalent"),
            "ITA": ("Country", "Region", "Province or metropolitan city", "Municipality"),
            "MEX": ("Country", "Federal entity", "Municipality or territorial demarcation"),
            "SGP": ("Country", "Planning region", "Planning area", "Subzone"),
            "USA": ("Country", "State or equivalent", "County or equivalent", "Census tract",
                    "Block group", "Census block"),
        }.get(scope, ())
        if 0 <= level < len(names):
            return names[level]
    return declared or f"Admin {level}"


def _empty_country_catalog(country: str) -> dict[str, Any]:
    return {
        "schema_version": "1.0.0",
        "country_code": country,
        "geometry_banks": [],
        "reference_systems": [],
        "crosswalks": [],
        "supporting_crosswalk_assets": [],
        "orphaned_geometry_correspondences": [],
        "summary": {},
    }


def _merge_crosswalks(payload: dict[str, Any]) -> dict[str, Any]:
    if payload.get("crosswalks"):
        return payload
    crosswalks = None
    if _is_cloud_mode():
        try:
            crosswalks = read_artifact_json("geometry/crosswalk_catalog.json", lane="active")
        except Exception:
            crosswalks = None
    if not isinstance(crosswalks, dict) and not _is_cloud_mode():
        try:
            crosswalks = json.loads(CROSSWALK_CATALOG_PATH.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            crosswalks = None
    return merge_crosswalk_catalog(payload, crosswalks)


def _normalize(value: str | None) -> str:
    return re.sub(r"[^a-z0-9]+", " ", str(value or "").lower()).strip()


def _is_cloud_mode() -> bool:
    return get_data_plane_mode() == "cloud"


def _fetch_geometry_catalog_from_s3() -> dict[str, Any] | None:
    # The runtime-selected immutable lane is normally published. Release smoke
    # deliberately selects staging and must evaluate that catalog as one
    # coherent activation snapshot.
    key = os.environ.get("GEOGRAPHY_STAGING_CATALOG_KEY", "").strip()
    if key:
        normalized = PurePosixPath(key.replace("\\", "/"))
        if (not force_remote_data_reads() or os.environ.get("S3_PREFIX") != "staging"
                or normalized.is_absolute() or ".." in normalized.parts
                or not (key.startswith("geometry/units/") or key.startswith("geometry/countries/"))
                or not key.endswith(".json")):
            raise ValueError("pinned staging catalog key is allowed only in strict staging QA")
    payload = read_artifact_json(key or "geometry/geometry_catalog.json", lane="active")
    return payload if isinstance(payload, dict) else None


def _catalog_cache_epoch() -> int:
    return control_catalog_cache_epoch()


@lru_cache(maxsize=2)
def _load_geometry_catalog_cached(_epoch: int) -> dict[str, Any]:
    """Load the generated schema-1.1 geometry catalog."""
    if _is_cloud_mode():
        try:
            payload = _fetch_geometry_catalog_from_s3()
            if isinstance(payload, dict):
                return _merge_crosswalks(payload)
        except Exception:
            pass

    if not _is_cloud_mode():
        try:
            candidate = str(os.getenv("GEOGRAPHY_GEOMETRY_CATALOG_CANDIDATE", "")).strip()
            path = Path(candidate).resolve() if candidate else CATALOG_PATH
            if candidate and not path.is_relative_to(GEOMETRY_DIR.parent.resolve()):
                raise ValueError("candidate geometry catalog escaped DATA_ROOT")
            payload = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(payload, dict):
                return _merge_crosswalks(payload)
        except (OSError, json.JSONDecodeError):
            pass

    return {
        "schema_version": "1.1.0",
        "geometry_collections": [],
        "geometry_families": [],
        "geometry_banks": [],
        "geometry_products": [],
        "release_packages": [],
        "crosswalk_artifacts": [],
        "resolver_groups": [],
        "named_reference_objects": [],
    }


def load_geometry_catalog() -> dict[str, Any]:
    """Load the sole runtime authority, revalidating its cloud object periodically."""
    epoch = _catalog_cache_epoch()
    prefetched = _geometry_catalog_prefetch
    if prefetched and prefetched[0] == epoch:
        return prefetched[1]
    return _load_geometry_catalog_cached(epoch)


def refresh_geometry_catalog(*, validate: Callable[[dict[str, Any]], None] | None = None) -> dict[str, Any]:
    """Prefetch the next catalog epoch without changing the current geometry view."""
    global _geometry_catalog_prefetch
    if _is_cloud_mode():
        payload = _fetch_geometry_catalog_from_s3()
    else:
        payload = json.loads(CATALOG_PATH.read_text(encoding="utf-8"))
    if not isinstance(payload, dict) or not any(
        payload.get(key) for key in ("geometry_banks", "geometry_products", "country_profiles", "geometry_collections")
    ):
        raise RuntimeError("geometry catalog refresh returned no records")
    catalog = _merge_crosswalks(payload)
    if validate is not None:
        validate(catalog)
    _geometry_catalog_prefetch = (_catalog_cache_epoch() + 1, catalog)
    return catalog


@lru_cache(maxsize=128)
def _load_country_geometry_catalog_cached(country: str, _epoch: int) -> dict[str, Any]:
    """Load the additive detailed catalog for one maintained country."""
    if not re.fullmatch(r"[A-Z]{3}", country):
        return _empty_country_catalog(country)
    relative = country_catalog_relative(country)
    if _is_cloud_mode():
        try:
            payload = read_artifact_json(relative, lane="active")
            if isinstance(payload, dict) and str(payload.get("country_code") or "").upper() == country:
                return payload
        except Exception:
            pass
    if not _is_cloud_mode():
        for path in (
            GEOMETRY_DIR.parent / relative,
            GEOMETRY_DIR / "countries" / country / f"{country}_catalog.json",
        ):
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(payload, dict) and str(payload.get("country_code") or "").upper() == country:
                    return payload
            except (OSError, json.JSONDecodeError):
                continue
    return _empty_country_catalog(country)


def load_country_geometry_catalog(country_scope: str) -> dict[str, Any]:
    country = str(country_scope or "").strip().upper()
    return _load_country_geometry_catalog_cached(country, _catalog_cache_epoch())


def clear_geometry_catalog_cache() -> None:
    global _geometry_catalog_prefetch
    _geometry_catalog_prefetch = None
    _load_geometry_catalog_cached.cache_clear()
    _load_country_geometry_catalog_cached.cache_clear()
    _named_index.cache_clear()
    _named_group_index.cache_clear()
    # Imported late: geometry_inventory reads this module's catalog loader.
    from .geometry_inventory import clear_geometry_inventory_cache

    clear_geometry_inventory_cache()
    from .admin_spine_query import clear_admin_spine_query_cache
    from .global_admin0_query import clear_global_admin0_query_cache
    from .marine_geometry import clear_marine_geometry_cache
    from .reference_graph import clear_reference_graph_cache
    from ..duckdb_helpers import clear_parquet_metadata_cache

    clear_admin_spine_query_cache()
    clear_global_admin0_query_cache()
    clear_marine_geometry_cache()
    clear_reference_graph_cache()
    clear_parquet_metadata_cache()


def geometry_capability_summary(catalog: dict[str, Any] | None = None) -> dict[str, Any]:
    """Keep published metadata and render coverage from the selected roster when available."""
    payload = catalog if isinstance(catalog, dict) else load_geometry_catalog()
    summary = payload.get("capability_summary") if isinstance(payload, dict) else None
    if isinstance(summary, dict) and summary:
        result = dict(summary)
        if payload.get("global_admin_baseline"):
            current = build_geometry_capability_summary(payload)
            if current["global_baseline"]["geographic_entity_count"]:
                result.update(public_claim=current["public_claim"], global_baseline={
                    **(summary.get("global_baseline") or {}), **current["global_baseline"],
                })
        return result
    return build_geometry_capability_summary(payload if isinstance(payload, dict) else {})


@lru_cache(maxsize=2)
def _named_index(_epoch: int) -> dict[str, dict[str, Any]]:
    index: dict[str, dict[str, Any]] = {}
    catalog = load_geometry_catalog()
    for entry in catalog.get("named_reference_objects") or []:
        if not isinstance(entry, dict):
            continue
        loc_id = str(entry.get("loc_id") or "").strip().upper()
        label = str(entry.get("label") or "").strip()
        if not loc_id or not label:
            continue
        normalized_entry = dict(entry)
        normalized_entry["loc_id"] = loc_id
        for alias in [loc_id, label, *(entry.get("aliases") or [])]:
            key = _normalize(str(alias))
            if key:
                index.setdefault(key, normalized_entry)
        # “Mediterranean” is a natural request for “Mediterranean Sea”.
        for suffix in (" sea", " ocean", " waters"):
            key = _normalize(label)
            if key.endswith(suffix):
                index.setdefault(key[: -len(suffix)].strip(), normalized_entry)
    return index


@lru_cache(maxsize=2)
def _named_group_index(_epoch: int) -> dict[str, dict[str, Any]]:
    """Index explicit human-name groups before individual geometry aliases.

    A whole-ocean name can represent multiple IHO polygons (Pacific and
    Arctic). It is not safe to select whichever individual polygon happens to
    be first, nor to substitute a legacy X* SST product zone.
    """
    index: dict[str, dict[str, Any]] = {}
    catalog = load_geometry_catalog()
    for entry in catalog.get("resolver_groups") or []:
        if not isinstance(entry, dict):
            continue
        label = str(entry.get("label") or "").strip()
        loc_ids = [str(value).strip().upper() for value in entry.get("loc_ids") or [] if str(value).strip()]
        if not label:
            continue
        normalized = dict(entry)
        normalized["label"] = label
        normalized["loc_ids"] = loc_ids
        for alias in [label, *(entry.get("aliases") or [])]:
            key = _normalize(str(alias))
            if key:
                index.setdefault(key, normalized)
    return index


def resolve_geometry_name(value: str | None) -> dict[str, Any] | None:
    """Resolve a named shared geometry without falling back to land aliases."""
    key = _normalize(value)
    epoch = _catalog_cache_epoch()
    group = _named_group_index(epoch).get(key)
    if group:
        # Return an explicitly unresolved group as well. Callers can then give
        # a truthful "no approved geometry" result instead of treating a known
        # ocean name as an unknown place or falling back to an X* SST zone.
        return dict(group)
    entry = _named_index(epoch).get(key)
    if not entry or not bool(entry.get("resolvable", True)):
        return None
    return dict(entry)


def expand_geometry_loc_id(value: str | None) -> list[str]:
    """Return a resolvable geometry id plus all catalogued descendants.

    Named-water source rows use the smallest containing polygon. This shared
    expansion makes a parent selection include its detailed child waters.
    """
    root = str(value or "").strip().upper()
    if not root:
        return []
    catalog = load_geometry_catalog()
    entries = [
        entry
        for entry in catalog.get("named_reference_objects") or []
        if isinstance(entry, dict)
    ]
    known = {str(entry.get("loc_id") or "").strip().upper() for entry in entries if bool(entry.get("resolvable", True))}
    if root not in known:
        return []
    children: dict[str, list[str]] = {}
    for entry in entries:
        loc_id = str(entry.get("loc_id") or "").strip().upper()
        parent = str(entry.get("parent_loc_id") or "").strip().upper()
        if loc_id and parent:
            children.setdefault(parent, []).append(loc_id)
    expanded: list[str] = []
    pending = [root]
    while pending:
        loc_id = pending.pop(0)
        if loc_id in expanded:
            continue
        expanded.append(loc_id)
        pending.extend(sorted(children.get(loc_id) or []))
    return expanded


def is_known_geometry_loc_id(value: str | None) -> bool:
    entry = _named_index(_catalog_cache_epoch()).get(_normalize(value))
    return bool(entry and entry.get("loc_id") == str(value or "").strip().upper() and entry.get("resolvable", True))


def free_shape_access_summary(banks: list[dict[str, Any]]) -> dict[str, Any]:
    """Summarize generated free-facade policy for selected banks in one family."""
    from contracts.material_policy import material_access_facts

    facts = [material_access_facts(bank) for bank in banks]
    result: dict[str, Any] = {"bank_count": len(facts), "basis": "selected_geometry_bank_policy"}
    if not facts:
        result["policy_status"] = "no_selected_bank"
    if facts:
        missing = sum(fact["source"] == "missing" for fact in facts)
        if missing:
            result["policy_status"] = "missing" if missing == len(facts) else "partial"
    for mode, surface in (("metadata", "hosted_results"), ("polygon", "client_geometry")):
        cleared = sum(fact["free_hosted_allowed"] and fact["surface_access"][surface] for fact in facts)
        result[mode] = ("none" if not cleared
                        else "all" if cleared == len(facts) else "some")
    return result


def geometry_bank_access_facts(
    *,
    scopes: set[str] | None = None,
    families: set[str] | None = None,
    bank_ids: set[str] | None = None,
    surface: str = "hosted_results",
    free_only: bool = False,
    matched_scopes: set[str] | None = None,
) -> tuple[set[str], bool]:
    """Return commercial-use permissions and hosted publication clearance.

    Every matched bank must carry the generated material-policy contract.
    Missing policy fails closed instead of reconstructing a decision from
    source envelopes at request time.
    """
    catalog = load_geometry_catalog() or {}
    banks = catalog.get("geometry_banks") or {}
    if isinstance(banks, dict):
        banks = list(banks.values())
    if not isinstance(banks, list):
        return set(), False

    normalized_scopes = {str(value).strip().upper() for value in (scopes or set()) if str(value).strip()}
    normalized_families = {str(value).strip().lower() for value in (families or set()) if str(value).strip()}
    normalized_bank_ids = {str(value).strip() for value in (bank_ids or set()) if str(value).strip()}
    valid_surfaces = {"hosted_results", "server_rendered_display", "client_geometry", "download"}
    if surface not in valid_surfaces:
        return set(), False
    matched_banks: list[dict[str, Any]] = []
    partition_permissions: set[str] = set()
    partition_surface_decisions: list[bool] = []
    for bank in banks:
        if not isinstance(bank, dict):
            continue
        bank_scope = str(bank.get("scope") or "").strip().upper()
        bank_family = str(bank.get("family") or "").strip().lower()
        bank_id = str(bank.get("bank_id") or bank.get("id") or "").strip()
        if normalized_bank_ids:
            geometry_path = str(bank.get("geometry_path") or "").replace("\\", "/").strip("/")
            package_manifest = str(bank.get("package_manifest") or "").replace("\\", "/").strip("/")
            package_root = package_manifest.rsplit("/", 1)[0] if "/" in package_manifest else ""
            aliases = {bank_id, geometry_path, package_root}
            aliases.discard("")
            matched = False
            for requested in normalized_bank_ids:
                normalized = requested.replace("\\", "/").strip("/")
                if normalized in aliases or any(
                    normalized and alias.startswith(normalized + "/")
                    for alias in aliases
                ):
                    matched = True
                    break
            if not matched:
                continue
        partition_contract = (
            bank.get("partition_surface_contract")
            if isinstance(bank.get("partition_surface_contract"), dict) else {}
        )
        if normalized_scopes and bank_scope not in normalized_scopes:
            allowlist = set((partition_contract.get("allowed_partitions") or {}).get(surface) or [])
            known = set().union(*(
                set(values or [])
                for values in (partition_contract.get("allowed_partitions") or {}).values()
            )) if partition_contract else set()
            if not normalized_scopes.issubset(known):
                continue
            partition_surface_decisions.append(normalized_scopes.issubset(allowlist))
            if surface == "hosted_results":
                lane_map = partition_contract.get("hosted_permission_partitions") or {}
                for lane in ("free", "paid"):
                    if normalized_scopes.issubset(set(lane_map.get(lane) or [])):
                        partition_permissions.add(lane)
        if normalized_families and bank_family not in normalized_families:
            continue
        matched_banks.append(bank)
        if matched_scopes is not None:
            matched_scopes.add(bank_scope)
    combined = combine_material_access(matched_banks)
    if free_only:
        cleared = (bool(normalized_bank_ids)
                   and normalized_bank_ids <= {bank.get("bank_id") for bank in matched_banks}
                   and bool(combined.get("free_hosted_allowed"))
                   and bool((combined.get("surface_access") or {}).get(surface)))
        return ({"free"}, True) if cleared else (set(), False)
    if partition_surface_decisions:
        permissions = partition_permissions or set(combined.get("permissions") or set())
        return permissions, all(partition_surface_decisions)
    return (
        set(combined.get("permissions") or set()),
        bool((combined.get("surface_access") or {}).get(surface)),
    )


def geometry_bank_id_map_for_metadata(rows: list[dict[str, Any]]) -> dict[str, str]:
    """Resolve exact catalog bank ids by loc_id from geometry-row provenance.

    Query-layout Parquet files intentionally store their immutable bank path,
    while the catalog owns the source-granular bank id.  Resolve the path with
    scope and admin level so a shared multi-level file does not broaden the
    material decision to unrelated source records.
    """
    catalog = load_geometry_catalog() or {}
    banks = catalog.get("geometry_banks") or []
    if isinstance(banks, dict):
        banks = list(banks.values())
    banks = [bank for bank in banks if isinstance(bank, dict)]
    # A selected bank can hold several levels. Its edition rows own the
    # level declarations, while the exact file distinguishes deep shards.
    indexed_levels = {
        (entry.get("scope_id"), entry.get("family_id"), entry.get("bank_id"), entry.get("admin_level"))
        for entry in catalog.get("family_edition_index") or []
        if isinstance(entry, dict) and entry.get("family_id") and entry.get("bank_id")
    }
    known_ids = {
        str(bank.get("bank_id") or bank.get("id") or "").strip()
        for bank in banks
    }
    known_ids.discard("")
    resolved: dict[str, str] = {}
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        loc_id = str(row.get("loc_id") or "").strip().upper()
        if not loc_id:
            continue
        explicit_bank_id = str(row.get("bank_id") or "").strip()
        reference = str(row.get("geometry_bank") or explicit_bank_id).replace("\\", "/").strip("/")
        if explicit_bank_id and "/" not in explicit_bank_id and "\\" not in explicit_bank_id:
            # The material gate will still fail closed if this declared id is
            # absent from the catalog. Preserve it here so tests and older
            # banks with a canonical id do not need path reconstruction.
            resolved[loc_id] = explicit_bank_id
            continue
        if reference in known_ids:
            resolved[loc_id] = reference
            continue
        scope = str(row.get("iso_a3") or (loc_id.split("-", 1)[0] if loc_id else "")).strip().upper()
        try:
            admin_level = int(row.get("admin_level"))
        except (TypeError, ValueError):
            admin_level = None
        candidates: list[str] = []
        for bank in banks:
            bank_id = str(bank.get("bank_id") or bank.get("id") or "").strip()
            bank_scope = str(bank.get("scope") or "").strip().upper()
            if scope and bank_scope != scope:
                continue
            pattern = str(bank.get("geometry_path") or "").replace("\\", "/").strip("/")
            if bank.get("bank_role") == "selected_admin_spine":
                if (not scope or not reference or reference != pattern or admin_level is None
                        or (scope, bank.get("family_id"), bank_id, admin_level) not in indexed_levels):
                    continue
            elif admin_level is not None:
                try:
                    if int(bank.get("admin_level")) != admin_level:
                        continue
                except (TypeError, ValueError):
                    continue
            if reference and pattern and not fnmatchcase(reference, pattern):
                continue
            if bank_id:
                candidates.append(bank_id)
        if len(candidates) == 1:
            resolved[loc_id] = candidates[0]
    return resolved


def geometry_bank_ids_for_metadata(rows: list[dict[str, Any]]) -> set[str]:
    """Return the exact source-granular catalog bank ids for metadata rows."""
    return set(geometry_bank_id_map_for_metadata(rows).values())


def _selected_citation(bank: dict[str, Any], years: set[int | None]) -> dict[str, Any]:
    """Narrow edition-specific credits and retain shared or unversioned notices."""
    from contracts.material_policy import source_citation_inputs

    records = [row for row in bank.get("source_licenses") or [] if isinstance(row, dict)]
    vintages = {str(year) for year in years}
    if not years or None in years or not vintages <= {str(row.get("source_vintage")) for row in records}:
        return bank

    def urls(row: dict) -> set[str]:
        return {row[key] for key in ("citation_url", "source_url") if row.get(key)}

    kept, excluded = [], []
    for row in records:
        vintage = str(row.get("source_vintage") or "")
        (excluded if re.fullmatch(r"\d{4}", vintage) and vintage not in vintages else kept).append(row)
    if not excluded:
        return bank
    excluded_urls = set().union(*(urls(row) for row in excluded)) - set().union(*(urls(row) for row in kept))
    excluded_credits = {row.get("attribution") for row in excluded} - {row.get("attribution") for row in kept}
    attr, citation = source_citation_inputs(bank)
    generated_entries = citation.get("entries") or []
    entries = [entry for entry in generated_entries if isinstance(entry, dict)
               and (entry.get("parts") or {}).get("url") not in excluded_urls]
    return {
        "attribution_lines": [line for line in attr if line not in excluded_credits],
        "citation": {"entries": entries, **({"text": citation.get("text")} if not generated_entries else {})},
        "material_policy": {"licenses": (bank.get("material_policy") or {}).get("licenses")},
    }


def geometry_bank_citations(
    bank_ids: set[str], *, source_years_by_bank: dict[str, set[int | None]] | None = None,
) -> list[dict[str, Any]]:
    """Project credits for exact selected banks, once per bank."""
    from contracts.material_policy import query_result_citation

    if not bank_ids:
        return []
    banks = load_geometry_catalog().get("geometry_banks") or []
    if isinstance(banks, dict):
        banks = banks.values()
    credits = []
    for bank in banks:
        if not isinstance(bank, dict) or bank.get("bank_id") not in bank_ids:
            continue
        years = (source_years_by_bank or {}).get(bank["bank_id"], set())
        citation = query_result_citation(_selected_citation(bank, years))
        if citation:
            credits.append({"bank_id": bank["bank_id"], "citation": citation})
    return credits


def geometry_bank_lineage(bank_reference: str | None) -> dict[str, Any]:
    """Resolve a runtime bank id/path to catalog source/material lineage."""
    requested = str(bank_reference or "").replace("\\", "/").strip("/")
    if not requested:
        return {}
    catalog = load_geometry_catalog() or {}
    banks = catalog.get("geometry_banks") or []
    if isinstance(banks, dict):
        banks = list(banks.values())
    matches: list[dict[str, Any]] = []
    for bank in banks if isinstance(banks, list) else []:
        if not isinstance(bank, dict):
            continue
        geometry_path = str(bank.get("geometry_path") or "").replace("\\", "/").strip("/")
        package_manifest = str(bank.get("package_manifest") or "").replace("\\", "/").strip("/")
        package_root = package_manifest.rsplit("/", 1)[0] if "/" in package_manifest else ""
        aliases = {
            str(bank.get("bank_id") or "").strip(), geometry_path, package_root,
        }
        aliases.discard("")
        if requested in aliases or any(
            alias.startswith(requested + "/") for alias in aliases if requested
        ):
            matches.append(bank)
    if not matches:
        return {}
    source_ids = sorted({
        str(source_id).strip()
        for bank in matches
        for source_id in (
            (bank.get("source_material_identity") or {}).get("source_ids")
            or bank.get("source_ids") or []
        )
        if str(source_id).strip()
    })
    material_ids = sorted({
        str(bank.get("material_id") or bank.get("bank_id") or "").strip()
        for bank in matches
        if str(bank.get("material_id") or bank.get("bank_id") or "").strip()
    })
    release_ids = sorted({
        str(bank.get("release_id") or "").strip()
        for bank in matches if str(bank.get("release_id") or "").strip()
    })
    lineage: dict[str, Any] = {
        "source_ids": source_ids,
        "material_ids": material_ids,
        "bank_ids": sorted({
            str(bank.get("bank_id")) for bank in matches if bank.get("bank_id")
        }),
        "release_ids": release_ids,
    }
    for plural, singular in (
        ("source_ids", "source_id"), ("material_ids", "material_id"),
        ("bank_ids", "bank_id"), ("release_ids", "release_id"),
    ):
        if len(lineage[plural]) == 1:
            lineage[singular] = lineage[plural][0]
    return {key: value for key, value in lineage.items() if value}


def electoral_identity_metadata(identity: dict[str, Any]) -> dict[str, Any]:
    """Project authority and subtype from the exact selected identity bank."""
    subtype = identity.get("source_native_subtype") or identity.get("subtype")
    reference = identity.get("geometry_bank")
    if not subtype or not reference:
        return {}
    bank = next((row for row in load_geometry_catalog().get("geometry_banks") or []
                 if row.get("geometry_path") == reference and row.get("electoral_authority_scope")
                 and subtype in (row.get("native_subtypes") or [])), None)
    if not bank:
        return {}
    publishers = {ref["source_system"] for ref in bank.get("source_licenses") or [] if ref.get("source_system")}
    return {
        "subtype": subtype,
        "bank_id": bank["bank_id"],
        "source_family": subtype,
        "electoral_authority_scope": bank["electoral_authority_scope"],
        **({"source_system": next(iter(publishers))} if len(publishers) == 1 else {}),
    }


def is_deprecated_geometry_loc_id(value: str | None) -> bool:
    entry = _named_index(_catalog_cache_epoch()).get(_normalize(value))
    return bool(entry and entry.get("loc_id") == str(value or "").strip().upper() and not entry.get("resolvable", True))


def selected_family_inventory_bank(profile: dict, family: str, banks: list[dict]) -> dict | None:
    """Return a single selected family bank whose inventory and material pins agree."""
    if (len(banks) != 1 or not profile.get("release_id")
            or profile.get("release_status") not in {"published", "approved_for_publication"}
            or family not in (profile.get("available_family_ids") or [])):
        return None
    item = (profile.get("family_inventory") or {}).get(f"family:{family}") or {}
    bank = banks[0]
    if (item.get("family") != family or bank.get("family_id") != family
            or bank.get("scope") != profile.get("country_code")
            or bank.get("bank_role") != "selected_source_editions_detail"
            or not item.get("path") or bank.get("geometry_path") != item["path"]
            or not item.get("sha256") or bank.get("geometry_sha256") != item["sha256"]
            or type(item.get("row_count")) is not int or item["row_count"] < 0
            or bank.get("row_count") != item["row_count"]):
        return None
    return bank
