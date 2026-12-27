"""
Data loading, catalog management, and metadata functions.

Handles loading the unified catalog.json and source metadata from the parquet-based
data structure.

Data Structure (layered):
    county-map-data/
        catalog.json              # Unified catalog with 'path' field per source

        global/                   # Country-level datasets
            geometry.csv          # Country outlines
            {source_id}/          # e.g., owid_co2/, imf_bop/
                metadata.json
                *.parquet
            un_sdg/               # Nested folder for SDGs
                01/ ... 17/

        countries/                # Sub-national data
            USA/
                geometry.parquet  # States + counties
                index.json        # Country-level metadata
                {source_id}/      # e.g., noaa_storms/, census_agesex/
                    metadata.json
                    *.parquet

        geometry/                 # Bank of all country geometries (fallback)
            {ISO3}.parquet

Path resolution uses catalog.json 'path' field:
    source_id='usgs_earthquakes' -> path='countries/USA/usgs_earthquakes'
"""

import json
import logging
import os
import time
from pathlib import Path, PurePosixPath, PureWindowsPath
from copy import deepcopy
from datetime import datetime, timezone

from .catalog_surface import (
    catalog_product_surface, catalog_surface_scope, classify_catalog_weather_alerts,
    classify_weather_alert_record, get_catalog_surface_override,
)
from .catalog_cache_policy import (
    CONTROL_CATALOG_CACHE_TTL_SECONDS,
    CONTROL_CATALOG_MISS_TTL_SECONDS,
)
from .pack_state import build_active_catalog
from contracts.catalog_products import tool_names, prompt_names, server_profile, product_policy
from contracts.catalog_coverage import reconcile_signed_years, temporal_bound_key
from contracts.catalog_products import routing_hints as catalog_routing_hints, is_paid as catalog_is_paid
from .paths import CATALOG_PATH, DATA_ROOT, WIP_CATALOG_PATH
from .request_risk_gate import block_gate, safe_gate
from .paths import get_data_plane_mode

logger = logging.getLogger("mapmover")

# Global data catalog
data_catalog = {}

# Cache for source metadata
_metadata_cache = {}

# Raw catalog reads have one owner, separate from product admission/projection.
_raw_catalog_cache = {}
_CATALOG_TTL_SECONDS = CONTROL_CATALOG_CACHE_TTL_SECONDS
_CATALOG_MISS_TTL_SECONDS = CONTROL_CATALOG_MISS_TTL_SECONDS

_api_catalog_cache = None
_api_catalog_cache_time = 0.0
_api_catalog_missing_time = 0.0
_api_guide_cache = None
_api_guide_cache_time = 0.0
_api_pack_cache: dict[tuple[str, bool], dict] = {}
_api_pack_cache_time: dict[tuple[str, bool], float] = {}
_api_pack_missing_time: dict[str, float] = {}
# MCP discovery follows the same five-minute publication window as catalog.json.
# The generated Agent Catalog adds descriptions and examples, but it must never
# delay or suppress a newly published data pack.
_API_CATALOG_TTL_SECONDS = _CATALOG_TTL_SECONDS

PACK_LOAD_MAX_SOURCES = 8
PACK_LOAD_MAX_FILE_SIZE_MB = 200.0
PACK_LOAD_MAX_ROW_COUNT = 2_000_000
RETIRED_PACK_SOURCE_IDS = {
    "world_factbook_overlap",
}
PACK_MCP_ROUTING_HINTS: dict[str, dict[str, str]] = {}


def _load_agent_api_catalog() -> dict:
    """Read the published catalog through its explicit API admission gate."""
    with catalog_surface_scope("api"):
        return load_catalog()


def _pack_is_paid(pack_id: str | None, pack: dict | None = None) -> bool:
    row = pack if isinstance(pack, dict) else get_api_catalog_pack(pack_id)
    if not isinstance(row, dict) or row.get("product_policy_unverified"):
        return True
    try:
        return catalog_is_paid(row)
    except (TypeError, ValueError):
        return True


def get_api_catalog_pack(pack_id: str | None, catalog: dict | None = None) -> dict | None:
    normalized = str(pack_id or "").strip().lower()
    if not normalized:
        return None
    payload = catalog if isinstance(catalog, dict) else load_api_catalog()
    for row in (payload or {}).get("packs") or []:
        if isinstance(row, dict) and str(row.get("pack_id") or "").strip().lower() == normalized:
            return row
    return None


def _effective_pack_pricing_sets() -> tuple[list[str], list[str]]:
    from mapmover.mcp_facade_catalog import hosted_pack_access

    rows = discovery_catalog(load_api_catalog() or {}).get("packs") or []
    free, paid = [], []
    for row in rows:
        if not isinstance(row, dict) or row.get("product_policy_unverified") or not row.get("pack_id"):
            continue
        lane = hosted_pack_access(row)["get_data"]
        if lane in ("free", "metered"):
            (paid if lane == "metered" else free).append(str(row["pack_id"]))
    return free, paid


def source_material_record(source_id: str) -> dict:
    """Read the generated catalog contract or fail closed.

    Source ``metadata.json`` owns query shape. The generated catalog owns the
    resolved material policy, so hosted access must not independently rebuild a
    legal decision from the source file during each request.
    """
    from mapmover.catalog_surface import catalog_surface_scope

    with catalog_surface_scope("api"):
        for source in (load_catalog() or {}).get("sources", []):
            if isinstance(source, dict) and str(source.get("source_id") or "").strip() == source_id:
                return source
    return {}


def pack_material_record(pack_id: str) -> dict:
    """Read the generated pack record used by query-result citations."""
    from mapmover.catalog_surface import catalog_surface_scope

    if not pack_id:
        return {}
    with catalog_surface_scope("api"):
        for pack in (load_catalog() or {}).get("packs", []):
            if isinstance(pack, dict) and str(pack.get("pack_id") or "").strip() == pack_id:
                return pack
    return {}


def _merge_published_facts(generated: dict | None, published: dict) -> dict:
    """Discovery prose may survive a refresh. Legal facts belong to the selected release."""
    row = dict(generated) if isinstance(generated, dict) else {}
    for key in ("material_policy", "license", "licenses", "commercial_use", "reuse_obligations",
                "redistribution", "license_scope", "license_url"):
        row.pop(key, None)
    return {**row, **deepcopy(published)}


def _merge_api_catalog_with_published(payload: dict | None) -> dict:
    """Keep Agent Catalog prose, but let catalog.json own pack admission/facts."""
    generated = deepcopy(payload) if isinstance(payload, dict) else {}
    live_catalog = _load_agent_api_catalog()
    published = get_catalog_packs(live_catalog)
    from contracts.mcp_catalog_directory import source_facts

    sources_by_pack = {}
    metric_ids_by_pack: dict[str, set[str]] = {}
    for source in live_catalog.get("sources") or []:
        if not isinstance(source, dict):
            continue
        pack_id = str(source.get("pack_id") or "").strip()
        metrics = source.get("metrics")
        if not pack_id:
            continue
        sources_by_pack.setdefault(pack_id, []).append(source)
        metric_ids = metric_ids_by_pack.setdefault(pack_id, set())
        if isinstance(metrics, dict):
            metric_ids.update(str(key) for key in metrics if str(key))
        if str(source.get("data_type") or "").strip() == "events":
            metric_ids.add("event_count")
    generated_by_id = {
        str(pack.get("pack_id") or "").strip(): pack
        for pack in (generated.get("packs") or [])
        if isinstance(pack, dict) and str(pack.get("pack_id") or "").strip()
    }
    packs = []
    for live_pack in published:
        if not isinstance(live_pack, dict):
            continue
        pack_id = str(live_pack.get("pack_id") or "").strip()
        if not pack_id:
            continue
        # Current catalog fields win. Generated discovery may contribute richer
        # examples/schema but cannot retain a retired pack or stale release fact.
        generated_pack = deepcopy(generated_by_id.get(pack_id) or {})
        merged = _merge_published_facts(generated_pack, live_pack)
        # Product policy and prompt behavior must come from the current published
        # row. Generated Agent Catalog data can supply only a version-matched
        # legacy paid_data_calls bit for rows that predate product_policy.
        if "product_policy" not in live_pack:
            merged.pop("product_policy", None)
            generated_version = generated_pack.get("pack_version") or generated_pack.get("version")
            live_version = live_pack.get("pack_version") or live_pack.get("version")
            legacy_paid = generated_pack.get("paid_data_calls") if (generated_version == live_version and generated_version is not None
                and (not generated_pack.get("build_id") or generated_pack["build_id"] == live_pack.get("build_id"))) else None
            if type(legacy_paid) is bool:
                merged["paid_data_calls"] = legacy_paid
                kinds = merged.get("data_types") or []
                event_profile = "event_data" if "events" in kinds or merged.get("data_type") == "events" else "standard_data"
                merged["product_policy"] = {"pricing": "paid" if legacy_paid else "free",
                                            "query_profile": event_profile}
            else:
                # Without a verifiable legacy classification the row stays
                # discoverable, but hosted retrieval is denied below.
                merged["product_policy"] = {"pricing": "free", "query_profile": "standard_data"}
                merged["product_policy_unverified"] = True
        packs.append({**merged, **source_facts(sources_by_pack.get(pack_id, [])),
                      "metric_ids": sorted(metric_ids_by_pack.get(pack_id, set()))})
    generated["packs"] = packs
    generated["pack_count"] = len(packs)
    generated["source_mode"] = "catalog.json+agent_catalog"
    return generated


def _refresh_product_fields(target: dict, row: dict | None) -> None:
    """Recompute discovery fields even when a cached detail belongs to an old policy."""
    try:
        if not row or row.get("product_policy_unverified"):
            raise ValueError("Unverified product")
        policy = product_policy(row)
    except (TypeError, ValueError):
        for key in ("product_policy", "pricing", "server_profile", "capabilities", "preferred_tool"):
            target.pop(key, None)
        target.update(product_policy_unverified=True, paid_data_calls=None, tool_names=[], prompt_names=[])
        return
    target.pop("product_policy_unverified", None)
    target.update(product_policy=policy, paid_data_calls=policy["pricing"] == "paid",
                  tool_names=sorted(tool_names(row)), prompt_names=sorted(prompt_names(row)))
    if policy["pricing"] == "free":
        target.pop("pricing", None)
    if "server_profile" in target:
        target["server_profile"] = server_profile(row)
    if "capabilities" in target:
        target["capabilities"] = target["tool_names"]
    if "preferred_tool" in target:
        target.update(catalog_routing_hints(row))


def _hydrate_api_catalog_payload(payload: dict | None) -> dict:
    if not isinstance(payload, dict):
        return {"catalog_version": "1.0", "generated_at": None, "source_mode": "agent_catalog", "pack_count": 0, "packs": []}

    hydrated = deepcopy(payload)
    packs = hydrated.get("packs")
    if isinstance(packs, list):
        normalized_packs: list[dict] = []
        for pack in packs:
            if not isinstance(pack, dict):
                normalized_packs.append(pack)
                continue
            refreshed = deepcopy(pack)
            _refresh_product_fields(refreshed, pack)
            normalized_packs.append(refreshed)
        hydrated["packs"] = normalized_packs
        hydrated["pack_count"] = len(normalized_packs)
    return hydrated


def _hydrate_api_guide_payload(payload: dict | None) -> dict:
    if not isinstance(payload, dict):
        return {}

    hydrated = deepcopy(payload)

    from contracts.agent_surface import HOSTED_MCP_CONNECTIONS

    hydrated["client_setup"] = {
        "agents": "https://www.daedalmap.com/agents",
        "local_and_self_hosted": "https://www.daedalmap.com/devs",
        "remote_mcp_transport": "streamable_http",
        "hosted_mcp": [
            {"path": path, "label": label, "purpose": purpose}
            for path, label, purpose in HOSTED_MCP_CONNECTIONS
        ],
    }
    from contracts.mcp_catalog_directory import FILTERS
    hydrated["catalog_discovery"] = {
        "path": "/api/v1/catalog", "filters": list(FILTERS),
        "example": "/api/v1/catalog?country=USA&geographic_level=3&delivery=stored",
        "coverage": "Each candidate matches a source window. Check the selected metric and actual rows.",
    }
    hydrated["http_query"] = {
        "path": "/api/v1/query/dataset",
        "method": "POST",
        "source_selection": "Supply a published source_id or pack_id. Use pack detail for exact metrics, filters, and time formats.",
        "example_requests": "https://www.daedalmap.com/docs/agent-examples",
        "payment_required_status": 402,
        "pricing": "https://www.daedalmap.com/pricing",
    }
    commercial_access = hydrated.get("commercial_access")
    if not isinstance(commercial_access, dict):
        commercial_access = {}
    commercial_access["required_for_data_calls"] = False
    effective_free, effective_paid = _effective_pack_pricing_sets()
    commercial_access["required_for_some_data_calls"] = bool(effective_paid)
    commercial_access["modes"] = ["account_credit"]
    commercial_access["pricing_source"] = "Check hosted_access on the selected catalog row. License permissions are separate."
    commercial_access["free_pack_ids"] = effective_free
    commercial_access["paid_pack_ids"] = effective_paid
    hydrated["commercial_access"] = commercial_access

    current_live_scope = hydrated.get("current_live_scope")
    if not isinstance(current_live_scope, dict):
        current_live_scope = {}
    catalog = discovery_catalog(load_api_catalog() or {})
    pack_ids = [
        str(pack.get("pack_id") or "").strip()
        for pack in (catalog.get("packs") or [])
        if isinstance(pack, dict) and str(pack.get("pack_id") or "").strip()
    ]
    current_live_scope.pop("future_payment_modes", None)
    current_live_scope["agent_ready_packs"] = sorted(pack_ids)
    current_live_scope["free_pack_ids"] = effective_free
    current_live_scope["paid_pack_ids"] = effective_paid
    hydrated["current_live_scope"] = current_live_scope
    return hydrated


def get_catalog_path():
    """Get the catalog.json path (resolved via paths.py)."""
    return CATALOG_PATH


def get_wip_catalog_path():
    """Get the wip_catalog.json path (resolved via paths.py)."""
    return WIP_CATALOG_PATH


def _use_wip_catalog_for_local_runtime() -> bool:
    raw = str(os.environ.get("USE_WIP_CATALOG", "")).strip().lower()
    return raw in {"1", "true", "yes", "on"}


def _requested_catalog_surface() -> str:
    override = get_catalog_surface_override()
    if override in {"published", "wip", "explore", "research", "api", "downloadable"}:
        return override
    return "wip" if _use_wip_catalog_for_local_runtime() else "published"


def _requested_product_surface() -> str | None:
    return catalog_product_surface(_requested_catalog_surface())


def _fetch_json_from_s3(relative_path: str) -> dict:
    """Fetch a JSON file directly from S3 into memory. Cloud mode only."""
    from .runtime.published_artifacts import read_artifact_json

    payload = read_artifact_json(relative_path, lane="active")
    return payload if isinstance(payload, dict) else {}


def _agent_catalog_output_root() -> Path | None:
    configured = str(os.environ.get("COUNTY_MAP_AGENT_CATALOG_OUTPUT_ROOT") or "").strip()
    return Path(configured) if configured else None


def _load_json_from_runtime_or_s3(relative_path: str, *, use_agent_prefix: bool = False, use_api_prefix: bool = False) -> dict | None:
    runtime_mode = get_data_plane_mode()
    if runtime_mode == "cloud":
        use_discovery_prefix = use_agent_prefix or use_api_prefix
        candidate_paths = [f"agent_catalog/{relative_path}"] if use_discovery_prefix else [relative_path]
        last_error = None
        for s3_path in candidate_paths:
            try:
                data = _fetch_json_from_s3(s3_path)
                return data if isinstance(data, dict) else None
            except Exception as e:
                last_error = e
        logger.warning(f"Failed to load {candidate_paths[0]} from S3: {last_error}")
        return None

    output_root = _agent_catalog_output_root()
    if output_root is None:
        return None
    local_path = output_root / relative_path
    try:
        if local_path.exists():
            return json.loads(local_path.read_text(encoding="utf-8"))
    except Exception as e:
        logger.warning(f"Failed to load local Agent Catalog artifact {local_path}: {e}")
    return None


def _load_raw_catalog(surface: str, *, force_refresh: bool = False) -> dict:
    """Read exactly one catalog; never substitute another surface or transport."""
    mode = get_data_plane_mode()
    filename = "wip_catalog.json" if surface == "wip" else "catalog.json"
    path = get_wip_catalog_path() if surface == "wip" else get_catalog_path()
    key = (mode, surface, str(DATA_ROOT.resolve()), str(path))
    now = time.time()
    cached = _raw_catalog_cache.get(key)
    if not force_refresh and cached is not None:
        loaded_at, payload, available = cached
        ttl = _CATALOG_TTL_SECONDS if available else _CATALOG_MISS_TTL_SECONDS
        if now - loaded_at < ttl:
            return payload
    try:
        if mode == "cloud":
            payload = _fetch_json_from_s3(filename)
        else:
            with open(path, encoding="utf-8-sig") as stream:
                payload = json.load(stream)
        if not isinstance(payload, dict) or not isinstance(payload.get("sources"), list):
            raise ValueError(f"{filename} requires a sources list")
        payload = classify_catalog_weather_alerts(payload)
        available = True
    except Exception as error:
        if force_refresh:
            raise RuntimeError(f"{surface} catalog refresh failed") from error
        logger.warning("%s catalog unavailable: %s", surface, error)
        payload = {"sources": [], "packs": [], "total_sources": 0}
        available = False
    # A selector refresh also invalidates source contracts, even for unchanged IDs.
    _metadata_cache.clear()
    _raw_catalog_cache[key] = (now, payload, available)
    return payload


def load_catalog(*, force_refresh: bool = False):
    """Project the caller's product admission from its selected raw catalog."""
    if _requested_catalog_surface() == "wip":
        return load_full_catalog(force_refresh=force_refresh)
    raw = _load_raw_catalog("published", force_refresh=force_refresh)
    surface = _requested_product_surface()
    from mapmover.resource_policy import current_policy
    installed_map = (surface == "explore" and not current_policy().hosted
                     and os.getenv("DAEDALMAP_ACCESS_MODE", "").strip().lower() == "local_wrapper"
                     and get_data_plane_mode() == "local")
    catalog = build_active_catalog(raw, catalog_surface=surface, include_all_installed_sources=installed_map)
    if surface == "api" and (get_data_plane_mode() == "cloud" or os.environ.get("NASA_POWER_CROSSWALK_ROOT")):
        from mapmover.runtime.nasa_power import add_remote_catalog

        catalog = add_remote_catalog(catalog)
    if surface == "api" and (get_data_plane_mode() == "cloud" or os.environ.get("GDEX_INDEX_ROOT")):
        from mapmover.runtime.gdex import add_remote_catalog as add_gdex

        catalog = add_gdex(catalog)
    if surface == "api" and (get_data_plane_mode() == "cloud" or os.environ.get("DAEDALMAP_INDEX_ROOT")):
        from mapmover.runtime.index_catalog import add_remote_catalog as add_indexes

        catalog = add_indexes(catalog)
    return catalog


def discovery_catalog(payload: dict) -> dict:
    """Keep drafts and superseded listings out of public discovery, preserving direct lookup."""
    packs = payload.get("packs") or []
    hidden = {p["pack_id"] for p in packs if isinstance(p, dict) and p.get("pack_id")
              and p.get("release_state") == "draft"}
    if "gdex_era5_monthly" not in hidden and any(
        isinstance(p, dict) and p.get("pack_id") == "gdex_era5_monthly"
        and p.get("access_mode") == "remote" for p in packs
    ):
        hidden.add("era5_land_temperature")
    if not hidden:
        return payload
    visible = [p for p in packs if not isinstance(p, dict) or p.get("pack_id") not in hidden]
    return {**payload, "packs": visible, "pack_count": len(visible)}


def load_download_catalog() -> dict:
    """Export API-admitted packs with full source records, independent of the UI surface."""
    catalog = discovery_catalog(_load_agent_api_catalog())
    packs = catalog.get("packs") or []
    ids = {p["pack_id"] for p in packs if p.get("pack_id")}
    sources = [s for s in catalog.get("sources", []) if s.get("pack_id") in ids]
    result = {**catalog, "total_packs": len(packs), "sources": sources, "total_sources": len(sources)}
    if "runtime_pack_state" in catalog:
        result["runtime_pack_state"] = {**catalog["runtime_pack_state"], "active_pack_ids": sorted(ids)}
    return result


def _apply_download_control(row: dict, control: dict) -> None:
    """Match the website's Full release identity. A metadata URL is not a ZIP."""
    import re
    release = control.get("direct_release") or {}
    pack, build = row.get("pack_id"), row.get("build_id")
    policy = row.get("material_policy") or {}
    eligible = (policy.get("resolution_status") == "resolved"
                and (policy.get("surface_access") or {}).get("download") is True)
    valid = (eligible and build and release.get("build_id") == build
             and release.get("version") == row.get("pack_version") and release.get("files"))
    files = {item.get("archive_path") for item in release.get("files") or []
             if isinstance(item, dict) and isinstance(item.get("archive_path"), str)}
    bundles = [item["id"] for item in release.get("bundles") or []
               if isinstance(item, dict) and re.fullmatch(r"[a-zA-Z0-9_.-]+", item.get("id") or "")
               and item.get("members") and all(isinstance(member, dict)
                   and member.get("archive_path") in files for member in item["members"])] if valid else []
    row["downloadable_available"] = row["download_available"] = bool(bundles)
    info = {"available": bool(bundles), "bundle_count": len(bundles)}
    if bundles:
        info["selection_url"] = f"https://daedalmap.com/packs/{pack}#downloads"
        if len(bundles) == 1:
            info["artifact_url"] = f"https://downloads.daedalmap.com/downloadable/full/{pack}/{build}/bundle/{bundles[0]}.zip"
    else:
        info["reason"] = "no_matching_release" if eligible else "not_permitted"
    row["download"] = info


def _hydrate_full_downloads(packs: list[dict]) -> None:
    """Read controls once per catalog refresh, never from the individual query path."""
    from concurrent.futures import ThreadPoolExecutor
    import re

    def hydrate(row):
        pack = row.get("pack_id", "")
        if row.get("access_mode") == "remote" or not row.get("build_id") or not re.fullmatch(r"[a-z0-9_-]+", pack):
            return
        policy = row.get("material_policy") or {}
        if not policy:
            return
        control = {}
        if (policy.get("surface_access") or {}).get("download") is True:
            control = _load_json_from_runtime_or_s3(f"packs/{pack}/download.json") or {}
        _apply_download_control(row, control)

    if get_data_plane_mode() == "cloud":
        with ThreadPoolExecutor(max_workers=5) as pool:
            list(pool.map(hydrate, packs))


def load_api_catalog(*, force_refresh: bool = False) -> dict:
    global _api_catalog_cache, _api_catalog_cache_time, _api_catalog_missing_time

    now = time.time()
    if not force_refresh and _api_catalog_cache is not None and (now - _api_catalog_cache_time) < _API_CATALOG_TTL_SECONDS:
        return _api_catalog_cache
    if not force_refresh and _api_catalog_cache is None and (now - _api_catalog_missing_time) < _CATALOG_MISS_TTL_SECONDS:
        return {"catalog_version": "1.0", "generated_at": None, "source_mode": "agent_catalog", "pack_count": 0, "packs": []}

    payload = _load_json_from_runtime_or_s3("api_catalog.json", use_agent_prefix=True)
    payload = _merge_api_catalog_with_published(payload)
    if not payload.get("packs"):
        if force_refresh:
            raise RuntimeError("Agent Catalog refresh returned no packs")
        _api_catalog_missing_time = now
        return {"catalog_version": "1.0", "generated_at": None, "source_mode": "agent_catalog", "pack_count": 0, "packs": []}

    payload = _hydrate_api_catalog_payload(payload)
    _hydrate_full_downloads(payload["packs"])
    _api_catalog_cache = payload
    _api_catalog_cache_time = now
    return payload


def _build_default_api_guide() -> dict:
    return {
        "guide_version": "1.0",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "title": "DaedalMap API Guide",
        "principles": [
            "If a request can be answered as one query from one source, it belongs in the easy deterministic lane.",
            "Free discovery should be separate from paid data retrieval.",
            "The first-wave query model is built around source, metric, location, and time.",
        ],
        "free_calls": [
            {"id": "guide", "path": "/api/v1/guide", "purpose": "How the API works"},
            {"id": "catalog", "path": "/api/v1/catalog", "purpose": "What exists overall"},
            {"id": "pack_detail", "path": "/api/v1/packs/{pack_id}", "purpose": "What exists inside one pack"},
        ],
        "query_dimensions": ["source", "metric", "location", "time"],
        "query_shapes": [
            "single_year_multi_location",
            "multi_year_single_location",
            "multi_year_multi_location",
        ],
        "commercial_access": {
            "required_for_data_calls": False,
            "required_for_some_data_calls": True,
            "first_paid_candidate": "/api/v1/query/dataset",
            "modes": ["account_credit"],
            "free_pack_ids": [],
            "paid_pack_ids": [],
        },
        "current_live_scope": {
            "agent_ready_packs": [],
            "free_pack_ids": [],
            "paid_pack_ids": [],
        },
    }


def load_api_guide(*, force_refresh: bool = False) -> dict:
    global _api_guide_cache, _api_guide_cache_time

    now = time.time()
    if not force_refresh and _api_guide_cache is not None and (now - _api_guide_cache_time) < _API_CATALOG_TTL_SECONDS:
        return _hydrate_api_guide_payload(_api_guide_cache)

    payload = _load_json_from_runtime_or_s3("guide.json", use_agent_prefix=True)
    if not payload:
        payload = _build_default_api_guide()

    # Cache the static artifact only. Operator waivers can change independently.
    _api_guide_cache = payload
    _api_guide_cache_time = now
    return _hydrate_api_guide_payload(payload)


def load_api_pack_detail(
    pack_id: str, *, hydrate_source_metadata: bool = True, force_refresh: bool = False,
) -> dict | None:
    pack_id = str(pack_id or "").strip()
    if not pack_id:
        return None

    now = time.time()
    cache_key = (pack_id, hydrate_source_metadata)
    cached = _api_pack_cache.get(cache_key)
    cached_time = _api_pack_cache_time.get(cache_key, 0.0)
    if not force_refresh and cached is not None and (now - cached_time) < _API_CATALOG_TTL_SECONDS:
        return cached
    if not force_refresh and cached is None and (now - _api_pack_missing_time.get(pack_id, 0.0)) < _CATALOG_MISS_TTL_SECONDS:
        return None

    payload = _load_json_from_runtime_or_s3(f"packs/{pack_id}.json", use_agent_prefix=True)
    live_catalog = _load_agent_api_catalog() or {}
    live_pack = get_pack_metadata(pack_id, live_catalog)
    if live_pack is None:
        _api_pack_missing_time[pack_id] = now
        return None
    payload = _merge_published_facts(payload, live_pack)
    source_ids = set(live_pack.get("source_ids") or [])
    generated_sources = {
        str(source.get("source_id") or "").strip(): source
        for source in (payload.get("sources") or [])
        if isinstance(source, dict) and str(source.get("source_id") or "").strip()
    }
    # As with packs, catalog.json owns current source membership and facts.
    # Generated per-source detail can enrich only a source that is still a
    # member of the published pack.
    payload["sources"] = [
        _merge_published_facts(generated_sources.get(str(source.get("source_id") or "").strip()), source)
        for source in (live_catalog.get("sources") or [])
        if isinstance(source, dict) and str(source.get("source_id") or "") in source_ids
    ]

    lite_payload = deepcopy(payload) if hydrate_source_metadata else payload
    if hydrate_source_metadata:
        payload = _hydrate_api_pack_detail_from_source_metadata(payload)
    if isinstance(payload, dict):
        live_row = get_api_catalog_pack(pack_id, load_api_catalog())
        _refresh_product_fields(payload, live_row)
        if live_row and live_row.get("build_id") == payload.get("build_id"):
            for key in ("download", "downloadable_available", "download_available"):
                if key in live_row:
                    payload[key] = lite_payload[key] = deepcopy(live_row[key])
        if isinstance(lite_payload, dict) and lite_payload is not payload:
            _refresh_product_fields(lite_payload, live_row)

    _api_pack_cache[cache_key] = payload
    _api_pack_cache_time[cache_key] = now
    if hydrate_source_metadata:
        _api_pack_cache[(pack_id, False)] = lite_payload
        _api_pack_cache_time[(pack_id, False)] = now
    return payload


def _public_browser_artifact_metadata(raw_value: dict | None) -> dict | None:
    if not isinstance(raw_value, dict) or not raw_value:
        return None
    sanitized = deepcopy(raw_value)
    sanitized.pop("local_artifact_path", None)
    return sanitized


def _hydrate_api_pack_detail_from_source_metadata(payload: dict | None) -> dict | None:
    """
    Refresh pack-detail freshness fields from source metadata.

    The generated pack JSON is useful for broad descriptive metadata, but the
    source metadata is the sharper source of truth for live/canonical freshness.
    By overlaying source metadata here, pack detail stays current as long as the
    live pipeline updates metadata.json correctly.
    """
    if not isinstance(payload, dict):
        return payload

    hydrated = deepcopy(payload)
    source_rows = hydrated.get("sources")
    if not isinstance(source_rows, list) or not source_rows:
        return hydrated

    refreshed_sources: list[dict] = []
    pack_start = None
    pack_end = None
    pack_live_watermark = None
    pack_live_updates_enabled = False
    pack_last_updated = None
    pack_processing_states: list[str] = []
    pack_countries: set[str] = set()
    explicit_country_coverage = False

    for source in source_rows:
        if not isinstance(source, dict):
            refreshed_sources.append(source)
            continue

        refreshed = deepcopy(source)
        source_id = str(refreshed.get("source_id") or "").strip()
        metadata = load_source_metadata(source_id) if source_id else None
        if isinstance(metadata, dict) and metadata:
            geographic = metadata.get("geographic_coverage")
            if isinstance(geographic, dict) and isinstance(geographic.get("countries"), list):
                explicit_country_coverage = True
                pack_countries.update(str(code) for code in geographic["countries"])
                refreshed["geographic_coverage"] = deepcopy(geographic)
            for field_list in ("filterable_fields", "sortable_fields"):
                if isinstance(metadata.get(field_list), list) and metadata[field_list]:
                    refreshed[field_list] = deepcopy(metadata[field_list])
            source_temporal = metadata.get("temporal_coverage")
            if isinstance(source_temporal, dict) and source_temporal:
                refreshed["temporal_coverage"] = deepcopy(source_temporal)
                start_value = source_temporal.get("start")
                end_value = source_temporal.get("end")
                if start_value is not None:
                    start_text = str(start_value)
                    if pack_start is None or start_text < pack_start:
                        pack_start = start_text
                if end_value is not None:
                    end_text = str(end_value)
                    if pack_end is None or end_text > pack_end:
                        pack_end = end_text
                    refreshed.setdefault("canonical_available_through", end_text)

            time_field = metadata.get("time_field")
            if time_field:
                refreshed["time_field"] = time_field

            location_field = metadata.get("location_field")
            if location_field:
                refreshed["location_field"] = location_field

            default_limit = metadata.get("default_limit")
            if default_limit is not None:
                refreshed["default_limit"] = default_limit

            browser_artifact = _public_browser_artifact_metadata(metadata.get("browser_artifact"))
            if browser_artifact:
                refreshed["browser_artifact"] = browser_artifact

            live_watermark = metadata.get("live_watermark_utc")
            if live_watermark:
                refreshed["live_watermark_utc"] = live_watermark
                refreshed["canonical_available_through"] = str(live_watermark)
                live_text = str(live_watermark)
                if pack_live_watermark is None or live_text > pack_live_watermark:
                    pack_live_watermark = live_text

            live_updates_enabled = bool(metadata.get("live_updates_enabled"))
            if live_updates_enabled:
                refreshed["live_updates_enabled"] = True
                pack_live_updates_enabled = True

            processing_state = metadata.get("processing_state")
            if processing_state:
                refreshed["processing_state"] = processing_state
                pack_processing_states.append(str(processing_state))

            last_updated = metadata.get("last_updated")
            if last_updated:
                refreshed["last_updated"] = last_updated
                last_updated_text = str(last_updated)
                if pack_last_updated is None or last_updated_text > pack_last_updated:
                    pack_last_updated = last_updated_text

        refreshed_sources.append(refreshed)

    hydrated["sources"] = refreshed_sources
    if explicit_country_coverage:
        location = deepcopy(hydrated.get("location") or {})
        contract = deepcopy(location.get("coverage_contract") or {})
        contract.update({
            "assertions": ["explicit_countries"],
            "worldwide": False,
            "countries": sorted(pack_countries),
            "unknown_country_coverage": False,
        })
        # Generated discovery can carry a stale common-country exception list.
        # Exact selected source IDs are authoritative for this pack's membership.
        contract["excluded_countries"] = sorted(
            set(contract.get("excluded_countries") or []) - pack_countries
        )
        location["scopes"] = sorted(pack_countries)
        location["coverage_contract"] = contract
        location["coverage_description"] = hydrated.get("coverage_description") or location.get("coverage_description") or ""
        location["geographic_coverage"] = {
            "type": "global",
            "countries": sorted(pack_countries),
            "country_count": len(pack_countries),
        }
        hydrated["location"] = location

    temporal = hydrated.get("temporal_coverage")
    if not isinstance(temporal, dict):
        temporal = {}
    if pack_start is not None:
        temporal["start"] = pack_start
    if pack_end is not None:
        temporal["end"] = pack_end
    if temporal:
        hydrated["temporal_coverage"] = temporal

    if pack_live_watermark is not None:
        hydrated["live_watermark_utc"] = pack_live_watermark
        hydrated["canonical_available_through"] = pack_live_watermark
    elif pack_end is not None:
        hydrated["canonical_available_through"] = pack_end
    if pack_last_updated is not None:
        hydrated["last_updated"] = pack_last_updated
    if pack_live_updates_enabled:
        hydrated["live_updates_enabled"] = True
    if pack_processing_states:
        state_rank = {
            "raw_collected": 1,
            "canonical_ready": 2,
            "event_area_ready": 3,
            "link_ready": 4,
            "aggregate_ready": 5,
        }
        hydrated["processing_state"] = max(
            pack_processing_states,
            key=lambda value: state_rank.get(str(value), 0),
        )

    pack_id = str(hydrated.get("pack_id") or "").strip().lower()
    routing_hints = catalog_routing_hints(hydrated) if pack_id else {}
    for key, value in routing_hints.items():
        hydrated.setdefault(key, value)

    return hydrated


def load_full_catalog(*, force_refresh: bool = False):
    """Read the explicit WIP inventory without active-pack filtering."""
    return deepcopy(_load_raw_catalog("wip", force_refresh=force_refresh))


def _coerce_int(value) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def _coerce_float(value) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


def _describe_pack_size(source_count: int, file_size_mb_total: float, row_count_total: int) -> str:
    if (
        source_count <= 3
        and file_size_mb_total <= 50
        and row_count_total <= 250_000
    ):
        return "small"
    if (
        source_count <= PACK_LOAD_MAX_SOURCES
        and file_size_mb_total <= PACK_LOAD_MAX_FILE_SIZE_MB
        and row_count_total <= PACK_LOAD_MAX_ROW_COUNT
    ):
        return "medium"
    return "large"


def _humanize_pack_id(pack_id: str) -> str:
    acronyms = {"sdg", "un", "fx", "usa", "can", "cia"}
    parts = [part for part in str(pack_id or "").split("_") if part]
    words = [part.upper() if part.lower() in acronyms else part.title() for part in parts]
    return " ".join(words) or str(pack_id or "")


def _build_pack_load_policy(source_count: int, file_size_mb_total: float, row_count_total: int) -> dict:
    reasons = []
    if source_count > PACK_LOAD_MAX_SOURCES:
        reasons.append(f"{source_count} sources exceeds the {PACK_LOAD_MAX_SOURCES}-source load limit")
    if file_size_mb_total > PACK_LOAD_MAX_FILE_SIZE_MB:
        reasons.append(
            f"{file_size_mb_total:.1f} MB exceeds the {PACK_LOAD_MAX_FILE_SIZE_MB:.0f} MB safety limit"
        )
    if row_count_total > PACK_LOAD_MAX_ROW_COUNT:
        reasons.append(
            f"{row_count_total:,} rows exceeds the {PACK_LOAD_MAX_ROW_COUNT:,}-row safety limit"
        )

    allowed = not reasons
    gate = (
        safe_gate(
            lane="human_web_pack_load",
            reason="Safe to load the full pack at once.",
            soft_cap=PACK_LOAD_MAX_ROW_COUNT,
            hard_cap=PACK_LOAD_MAX_ROW_COUNT,
            estimated_count=row_count_total,
            estimated_size_mb=file_size_mb_total,
            measure="pack_load",
            fallback_strategy="load",
            details={"source_count": source_count, "max_sources": PACK_LOAD_MAX_SOURCES},
        )
        if allowed
        else block_gate(
            lane="human_web_pack_load",
            reason="; ".join(reasons),
            soft_cap=PACK_LOAD_MAX_ROW_COUNT,
            hard_cap=PACK_LOAD_MAX_ROW_COUNT,
            estimated_count=row_count_total,
            estimated_size_mb=file_size_mb_total,
            measure="pack_load",
            fallback_strategy="narrow_pack",
            details={"source_count": source_count, "max_sources": PACK_LOAD_MAX_SOURCES},
        )
    )
    return {
        "can_load_all_sources": allowed,
        "size_bucket": _describe_pack_size(source_count, file_size_mb_total, row_count_total),
        "reason": "Safe to load the full pack at once." if allowed else "; ".join(reasons),
        "max_sources": PACK_LOAD_MAX_SOURCES,
        "max_file_size_mb": PACK_LOAD_MAX_FILE_SIZE_MB,
        "max_row_count": PACK_LOAD_MAX_ROW_COUNT,
        "gate": gate,
    }


def _build_catalog_packs_from_sources(catalog: dict) -> list[dict]:
    sources = [
        source
        for source in (catalog.get("sources", []) or [])
        if str(source.get("source_id") or "").strip() not in RETIRED_PACK_SOURCE_IDS
    ]
    grouped: dict[str, list[dict]] = {}
    for source in sources:
        pack_id = str(source.get("pack_id") or "").strip()
        if not pack_id:
            continue
        grouped.setdefault(pack_id, []).append(source)

    packs = []
    for pack_id, pack_sources in grouped.items():
        representative = next((src for src in pack_sources if src.get("scope") == "global"), pack_sources[0])
        scopes = sorted({str(src.get("scope") or "global") for src in pack_sources})
        categories = sorted({str(src.get("category") or "") for src in pack_sources if src.get("category")})
        data_types = sorted({
            value
            for src in pack_sources
            for value in (
                src.get("data_type") if isinstance(src.get("data_type"), list) else [src.get("data_type")]
            )
            if value
        })
        geographic_levels = sorted({
            str(level)
            for src in pack_sources
            for level in (
                src.get("geographic_levels")
                if isinstance(src.get("geographic_levels"), list)
                else ([src.get("geographic_level")] if src.get("geographic_level") else [])
            )
            if level
        })
        row_count_total = sum(_coerce_int(src.get("row_count")) for src in pack_sources)
        file_size_mb_total = round(sum(_coerce_float(src.get("file_size_mb")) for src in pack_sources), 2)
        source_ids = [src.get("source_id") for src in pack_sources if src.get("source_id")]
        temporal_starts = [
            str(src.get("temporal_coverage", {}).get("start"))
            for src in pack_sources
            if src.get("temporal_coverage", {}).get("start") not in (None, "")
        ]
        temporal_ends = [
            str(src.get("temporal_coverage", {}).get("end"))
            for src in pack_sources
            if src.get("temporal_coverage", {}).get("end") not in (None, "")
        ]
        default_pack_name = _humanize_pack_id(pack_id)
        pack_name = representative.get("source_name") if len(source_ids) == 1 else default_pack_name
        pack_name = pack_name or default_pack_name
        load_policy = _build_pack_load_policy(len(source_ids), file_size_mb_total, row_count_total)
        packs.append({
            "pack_id": pack_id,
            "pack_name": pack_name,
            "description": representative.get("llm_summary") or representative.get("coverage_description") or "",
            "source_count": len(source_ids),
            "source_ids": source_ids,
            "scopes": scopes,
            "categories": categories,
            "data_types": data_types,
            "geographic_levels": geographic_levels,
            "row_count_total": row_count_total,
            "file_size_mb_total": file_size_mb_total,
            "temporal_coverage": {
                "start": min(temporal_starts, key=temporal_bound_key) if temporal_starts else None,
                "end": max(temporal_ends, key=temporal_bound_key) if temporal_ends else None,
            },
            "load_policy": load_policy,
        })

    return sorted(packs, key=lambda pack: pack.get("pack_id", ""))


def get_catalog_packs(catalog: dict | None = None) -> list[dict]:
    payload = catalog or load_catalog() or {}
    packs = payload.get("packs")
    from mapmover.resource_policy import current_policy
    result = deepcopy(packs) if isinstance(packs, list) and packs else _build_catalog_packs_from_sources(payload)
    if isinstance(packs, list) and packs:
        grouped = {}
        for source in payload.get("sources") or []:
            grouped.setdefault(source.get("pack_id"), []).append(source)
        for pack in result:
            reconcile_signed_years(pack, grouped.get(pack.get("pack_id"), []))
    if not current_policy().hosted:
        for pack in result:
            policy = pack.get("load_policy")
            if isinstance(policy, dict):
                policy.update(can_load_all_sources=True, reason="Local files use this machine's resources.",
                              max_sources=None, max_file_size_mb=None, max_row_count=None)
                policy.pop("gate", None)
    return result


def get_pack_metadata(pack_id: str, catalog: dict | None = None) -> dict | None:
    pack_id = str(pack_id or "").strip()
    if not pack_id:
        return None
    for pack in get_catalog_packs(catalog):
        if pack.get("pack_id") == pack_id:
            return pack
    if pack_id.startswith("nasa_power_"):
        from mapmover.runtime.nasa_power import legacy_detail
        return legacy_detail(pack_id, catalog if catalog is not None else load_catalog())
    return None


def _selected_source(source_id: str):
    """Resolve a catalog source independently of the adapter's admission gate."""
    surface = "wip" if _requested_catalog_surface() == "wip" else "published"
    catalog = _load_raw_catalog(surface)
    source = next((row for row in catalog.get("sources", [])
                   if isinstance(row, dict) and row.get("source_id") == source_id), None)
    if source is None:
        return None
    relative = str(source.get("path") or "").strip().replace("\\", "/")
    posix, windows = PurePosixPath(relative), PureWindowsPath(relative)
    if (not relative or relative == "." or posix.is_absolute() or windows.drive
            or windows.root or ".." in posix.parts):
        raise ValueError(f"Selected source {source_id} requires a safe catalog path")
    root = DATA_ROOT.resolve()
    path = (root / relative).resolve()
    if not path.is_relative_to(root):
        raise ValueError(f"Selected source {source_id} escapes the data root")
    return source, path, posix.as_posix(), surface


def get_source_path(source_id: str):
    """Return the selected catalog path, or None for an unlisted source."""
    selected = _selected_source(source_id)
    return selected[1] if selected else None


def _load_source_document(source_id: str, filename: str):
    selected = _selected_source(source_id)
    if selected is None:
        return None
    source, folder, relative, surface = selected
    mode = get_data_plane_mode()
    path = folder / filename
    signature = None
    if mode != "cloud" and path.is_file():
        stat = path.stat()
        signature = (stat.st_size, stat.st_mtime_ns)
    key = (mode, surface, str(folder), source_id, filename, signature)
    if filename == "metadata.json" and key in _metadata_cache:
        return deepcopy(_metadata_cache[key])
    try:
        if mode == "cloud":
            payload = _fetch_json_from_s3(f"{relative}/{filename}")
        else:
            with path.open(encoding="utf-8-sig") as stream:
                payload = json.load(stream)
        if not isinstance(payload, dict):
            raise ValueError(f"{filename} must contain an object")
    except Exception as error:
        logger.warning("Selected %s for %s unavailable: %s", filename, source_id, error)
        # The selected published row carries its discovery contract. Never cache
        # this degraded response or consult WIP/local files after a cloud miss.
        return deepcopy(source) if mode == "cloud" and filename == "metadata.json" else None
    if filename == "metadata.json":
        _metadata_cache[key] = payload
    return deepcopy(payload)


def load_source_metadata(source_id: str):
    """Read the selected source's metadata with surface/transport-aware caching."""
    metadata = _load_source_document(source_id, "metadata.json")
    if isinstance(metadata, dict) and metadata.get("pack_id") == "can_census":
        from contracts.census_discovery import statcan_metadata
        return statcan_metadata(metadata)
    if source_id == "nws_alerts_historical" and isinstance(metadata, dict):
        return classify_weather_alert_record({**metadata, "source_id": source_id})
    return metadata


def load_source_reference(source_id: str):
    """Read reference data through the same catalog selector as source queries."""
    return _load_source_document(source_id, "reference.json")


def initialize_catalog():
    """
    Initialize the data catalog by loading catalog.json.
    Called at server startup.
    """
    global data_catalog

    if get_data_plane_mode() == "local":
        from .local_catalog_discovery import ensure_empty_catalog
        ensure_empty_catalog()

    data_catalog = load_catalog()

    if data_catalog.get("total_sources", 0) > 0:
        logger.info(f"Data catalog loaded: {data_catalog['total_sources']} sources")
        for source in data_catalog.get("sources", [])[:5]:
            logger.info(f"  - {source.get('source_id')}: {source.get('geographic_level')}")
        if data_catalog['total_sources'] > 5:
            logger.info(f"  ... and {data_catalog['total_sources'] - 5} more")
    else:
        logger.warning("Data catalog is empty or not found")


def get_data_catalog():
    """Get the current data catalog."""
    return data_catalog


def clear_metadata_cache():
    """Clear the metadata cache."""
    global _metadata_cache
    _metadata_cache = {}
    logger.info("Metadata cache cleared")


def prewarm_api_catalog() -> None:
    """Load Agent Catalog discovery artifacts into cache at startup."""
    catalog = load_api_catalog()
    packs = (catalog or {}).get("packs") or []
    if not packs:
        raise RuntimeError("Agent Catalog prewarm returned no packs")
    if not load_api_guide():
        raise RuntimeError("Agent Catalog prewarm returned no guide")
    for pack in packs:
        pack_id = pack.get("pack_id")
        if pack_id and not load_api_pack_detail(pack_id):
            raise RuntimeError(f"Agent Catalog prewarm could not load pack {pack_id}")
    logger.info("Agent Catalog prewarm complete: %d packs loaded", len(packs))


def clear_api_discovery_cache():
    """Clear the cached Agent Catalog discovery artifacts."""
    global _api_catalog_cache, _api_catalog_cache_time, _api_catalog_missing_time
    global _api_guide_cache, _api_guide_cache_time
    global _api_pack_cache, _api_pack_cache_time, _api_pack_missing_time

    _api_catalog_cache = None
    _api_catalog_cache_time = 0.0
    _api_catalog_missing_time = 0.0
    _api_guide_cache = None
    _api_guide_cache_time = 0.0
    _api_pack_cache = {}
    _api_pack_cache_time = {}
    _api_pack_missing_time = {}
    # Launcher offers join these builds to independently published download controls.
    from mapmover.runtime.install_catalog import current
    current.cache_clear()
    logger.info("Agent Catalog cache cleared")


def clear_catalog_cache():
    """Clear selected catalogs and the source contracts derived from them."""
    _raw_catalog_cache.clear()
    clear_metadata_cache()
    logger.info("Catalog caches cleared")
