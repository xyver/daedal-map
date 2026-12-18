from __future__ import annotations

from contracts.access_policy import resolve_effective_access
from contracts.tool_access import (
    tool_account_item_limit,
    tool_free_item_limit,
    tool_inline_item_limit,
    tool_is_paid_bulk,
    tool_paid_item_limit,
    tool_pricing,
)

from contracts.catalog_products import STANDARD_TOOLS

# Utility endpoints have executable tool contracts independent of data releases.
TOOL_FAMILIES: dict[str, dict] = {
    "geography": {
        "display_name": "Geography Tools",
        "kind": "tool_family",
        "pricing": "mixed",
        "mcp_tool_allowlist": (
            "get_catalog",
            "get_pack",
            "get_geography",
            "identify_dataset_geography",
            "identify_reference_system",
            "convert_reference",
            "compare_geographies",
            "get_shape",
            "resolve_point",
            "resolve_deep_point",
            "get_loc_id_info",
        ),
        "mcp_name": "com.daedalmap/geography",
        "mcp_version": "1.6.3",
        "mcp_title": "DaedalMap Geography Tools (loc_id)",
        "mcp_description": "Geography utilities built on the DaedalMap loc_id spine. Identify dataset geography, recognize and convert external references, resolve shallow or deep coordinate batches, inspect loc_ids, compare places, and retrieve bounded shapes. Future estimate/create/status workflows remain private until durable job delivery is ready.",
        "registry_meta": {
            "categories": ["geospatial", "geocoding", "data"],
            "highlights": [
                "Catalog-backed reference exchange: external geography systems <-> DaedalMap loc_id",
                "Convert ZIP/ZCTA, tribal, NWS public zones, and NWS fire weather zones through the same loc_id spine",
                "Compact reverse geocoding: latitude/longitude to the available administrative chain and coverage status",
                "Boundary and bounding-box lookup for any loc_id",
                "Inspect loc_id identity, lifecycle, hierarchy, references, and geometry coverage",
            ],
        },
        "routing": {
            "preferred_tool": "get_catalog",
        },
        "tool_summaries": (
            {"name": "get_tool_help", "summary": "per-tool contracts plus topic-level workflows and the loc_id mental model"},
            {"name": "get_catalog", "summary": "discover geometry families and the countries where each exists"},
            {"name": "get_pack", "summary": "inspect one selected data pack"},
            {"name": "get_geography", "summary": "inspect one family across scopes or one scope across families and years"},
            {"name": "identify_dataset_geography", "summary": "bounded table-column samples -> ranked geography column, country, level, and reference binding"},
            {"name": "identify_reference_system", "summary": "unknown or declared identifiers -> ranked reference systems and matching geometry banks"},
            {"name": "convert_reference", "summary": "one reference or reference batch -> loc_id by default, or any target system through loc_id"},
            {"name": "compare_geographies", "summary": "two loc_ids -> supported containment/common-ancestry and temporal-validity evidence"},
            {"name": "get_shape", "summary": "exact loc_id or loc_ids -> shape metadata and optional polygons"},
            {"name": "resolve_point", "summary": "one point or point array -> compact Admin 0-3 chains and Admin 1 routing keys"},
            {"name": "resolve_deep_point", "summary": "one point or scoped point array + one Admin 1 loc_id -> compact Admin 4-6 chains"},
            {"name": "get_loc_id_info", "summary": "loc_id or loc_id array -> available data packs and geometry families, with executable next calls"},
        ),
    },
    "reverse-geocoding": {
        "display_name": "Reverse Geocoding",
        "kind": "tool_family_alias",
        "pricing": "mixed",
        "mcp_tool_allowlist": ("get_catalog", "get_geography", "resolve_point", "resolve_deep_point"),
        "mcp_name": "com.daedalmap/reverse-geocoding",
        "mcp_version": "1.4.2",
        "mcp_title": "DaedalMap Reverse Geocoding (coordinates to loc_id)",
        "mcp_description": "Two reverse-geocoding tools accept one point or a bounded point array. resolve_point returns available Admin 0-3 levels; resolve_deep_point uses a returned Admin 1 loc_id for available Admin 4-6 levels.",
        "registry_meta": {
            "categories": ["geospatial", "geocoding", "data"],
            "highlights": [
                "Latitude/longitude to available administrative levels with coverage status",
                "Small point batches in one MCP call for table cleanup",
                "Small chain rows with loc_id, name, level, and available vintage",
                "The first 100 points per call are free; larger hosted batches use paid throughput",
            ],
        },
        "routing": {"preferred_tool": "resolve_point"},
        "tool_summaries": (
            {"name": "resolve_point", "summary": "one point or point array -> compact Admin 0-3 chains"},
            {"name": "resolve_deep_point", "summary": "one point or scoped point array + one Admin 1 loc_id -> compact Admin 4-6 chains"},
        ),
    },
    "boundaries": {
        "display_name": "Boundaries",
        "kind": "tool_family_alias",
        "pricing": "mixed",
        "mcp_tool_allowlist": (
            "get_catalog",
            "get_pack",
            "get_geography",
            "get_shape",
            "compare_geographies",
            "get_loc_id_info",
        ),
        "mcp_name": "com.daedalmap/boundaries",
        "mcp_version": "1.3.2",
        "mcp_title": "DaedalMap Administrative Boundaries (loc_id to polygon)",
        "mcp_description": "Inspect loc_id identity and relationships, then retrieve bounded boundary metadata, bounding boxes, centroids, or polygons for exact loc_ids.",
        "registry_meta": {
            "categories": ["geospatial", "boundaries", "data"],
            "highlights": [
                "Bounding box and centroid for any loc_id",
                "Full boundary polygon on request",
                "Clip or index your own grid/raster data against administrative areas",
            ],
        },
        "routing": {"preferred_tool": "get_shape"},
        "tool_summaries": (
            {"name": "get_shape", "summary": "exact loc_ids -> availability, shape metadata, and optional polygons"},
            {"name": "compare_geographies", "summary": "two loc_ids -> supported containment/common-ancestry and temporal-validity evidence"},
            {"name": "get_loc_id_info", "summary": "loc_id or loc_id array -> available data packs and geometry families, with executable next calls"},
        ),
    },
}


def pack_kind(pack_id: str | None) -> str:
    profile = TOOL_FAMILIES.get(str(pack_id or "").strip()) or {}
    return str(profile.get("kind") or "data_pack")


def tool_family_ids() -> tuple[str, ...]:
    return tuple(pid for pid, p in TOOL_FAMILIES.items() if str(p.get("kind") or "data_pack") == "tool_family")


def tool_family_alias_ids() -> tuple[str, ...]:
    # Registry-discovery-only facades that route to the same geography tools under
    # their own searchable name/endpoint (the disaster-pack pattern). Excluded
    # from tool_family_ids() so the catalog still shows one geography family.
    return tuple(pid for pid, p in TOOL_FAMILIES.items() if str(p.get("kind") or "data_pack") == "tool_family_alias")


def tool_family_catalog_entry(pack_id: str | None) -> dict:
    normalized = str(pack_id or "").strip()
    profile = TOOL_FAMILIES.get(normalized) or {}
    pricing = str(profile.get("pricing") or "free")
    tools = []
    for raw_tool in profile.get("tool_summaries") or ():
        tool = dict(raw_tool)
        name = str(tool.get("name") or "")
        limits = {
            "free_item_limit": tool_free_item_limit(name),
            "account_item_limit": tool_account_item_limit(name),
            "paid_item_limit": tool_paid_item_limit(name),
            "inline_item_limit": tool_inline_item_limit(name),
        }
        tool["access"] = {
            "pricing": tool_pricing(name),
            "limits": {key: value for key, value in limits.items() if value is not None},
        }
        tool["effective_access"] = resolve_effective_access(
            resource_kind="tool",
            resource_id=name,
            authored_pricing=tool_pricing(name),
            # This public discovery projection answers what the operator policy
            # does to an otherwise eligible tool. Exact geometry licence and
            # release clearance are rechecked by the execution route.
            license_permissions={"paid"},
        )
        tools.append(tool)
    paid_tools = [tool["name"] for tool in tools if tool_is_paid_bulk(str(tool.get("name") or ""))]
    return {
        "pack_id": normalized,
        "kind": "tool_family",
        "display_name": str(profile.get("display_name") or normalized.replace("_", " ")),
        "title": profile.get("mcp_title"),
        "description": profile.get("mcp_description"),
        "pricing": pricing,
        "paid_data_calls": pricing != "free",
        "effective_paid_data_calls": any(
            bool((tool.get("effective_access") or {}).get("settlement_required"))
            for tool in tools
        ),
        "tools": tools,
        "access_summary": {
            "model": "mixed" if paid_tools else "free",
            "free_discovery_tool": "get_tool_help",
            "paid_bulk_tools": paid_tools,
            "rule": "Paying raises throughput; it does not unlock different geography data.",
            "trusted_artifact_qa": "Bypasses route/tool call limits, item caps, and payment challenges with a separately labeled analytics lane.",
        },
        "shared_discovery_tools": [
            {"name": "get_tool_help", "pricing": "free", "summary": "usage contract and working example for any tool visible on this facade"}
        ],
    }


def agent_data_workflow() -> tuple[dict, ...]:
    """First-call flow for ordinary catalog products."""
    visible = STANDARD_TOOLS
    steps = (
        ("get_catalog", "Choose one pack_id from its topic, geography, and time coverage."),
        ("get_pack", "Choose exact metrics, dimensions, filters, geography, and time bounds."),
        ("get_data", "Return the requested published data rows."),
    )
    missing = [name for name, _outcome in steps if name not in visible]
    if missing:
        raise ValueError(f"agent data workflow references hidden tools: {missing}")
    return tuple({"tool": name, "outcome": outcome} for name, outcome in steps)


def tool_family_pack_detail(pack_id: str | None) -> dict:
    normalized = str(pack_id or "").strip()
    profile = TOOL_FAMILIES.get(normalized) or {}
    entry = tool_family_catalog_entry(normalized)
    tools = [dict(tool) for tool in entry.get("tools") or ()]
    preferred_tool = str((profile.get("routing") or {}).get("preferred_tool") or "").strip()
    first_arguments: dict[str, object]
    start_here: list[str]
    important_rules: list[str]
    if preferred_tool == "get_catalog":
        first_arguments = {"catalog": "geometry"}
        start_here = [
            "Call get_catalog with catalog='geometry' to list family and scope IDs.",
            "Call get_geography with scope_id for compact Admin and family coverage. Add family_id to focus on one family, or use family_id alone to see its scopes.",
            "Use identify_dataset_geography when the caller has a table sample but has not selected or classified its geography column.",
            "Use identify_reference_system when the caller has identifier values but needs to discover or verify their system, level, vintage, and shape bank. Translate natural language into the strict schema first and preserve identifiers as strings with leading zeros.",
            "Use convert_reference for outside identifiers or names; omit to_system to return loc_id, or provide it for another system.",
        ]
        important_rules = [
            "These are direct utility tools, not a get_data pack; discovery and small calls are free, while hosted resolve_point arrays follow the applicable access policy.",
            "loc_id is the reserve identifier: generic conversions should flow X -> loc_id -> Y.",
            "Use get_catalog for live catalog-backed family discovery instead of assuming a fixed list of countries or admin depths.",
            "Use get_geography for family/scope coverage; use get_loc_id_info for exact known-ID references.",
            "Use identify_dataset_geography for neutral table samples; callers must not hard-code country or reference-system eligibility before that call.",
            "Use identify_reference_system before bulk conversion when geography identifiers are unknown or only informally declared.",
            "Use convert_reference for ZIP/ZCTA, tribal-area, NWS public forecast-zone, NWS fire weather-zone, admin-name, and named-geometry inputs.",
            "Use get_loc_id_info with include_references=true for reverse lookup from an existing loc_id to overlapping or equivalent external references.",
            "Use get_shape only when geometry metadata, bbox, centroid, or polygon is needed.",
            "Use convert_reference for both side-chain-to-admin and admin-to-side-chain conversions.",
        ]
    elif preferred_tool == "resolve_point":
        first_arguments = {"lat": 34.0522, "lon": -118.2437}
        start_here = [
            "Call resolve_point first when you have coordinates; its compact stack is the normal answer.",
            "Take the returned deepest_resolved_loc_id or any level from the stack for filtering.",
            "Only when more detail is requested, pass all stack loc_ids to get_loc_id_info; call get_shape separately for shapes.",
        ]
        important_rules = [
            "These are direct utility tools, not a get_data pack; bulk throughput uses the points input on resolve_point or resolve_deep_point.",
            "Coordinates must be WGS84 decimal degrees.",
            "Use resolve_point for one coordinate or a shallow array. Use resolve_deep_point for one coordinate or an array already split by Admin 1, with one shallow_loc_id per call.",
            "A mixed-vintage point chain is context. get_loc_id_info hierarchy and resolve_loc_id_scope follow strict stored parentage within a coherent release.",
            "get_shape returns bbox and centroid by default; request include_polygon only when you need the full geometry payload.",
            "Use convert_reference for ZIP/ZCTA, tribal-area, NWS public forecast-zone, or NWS fire weather-zone conversions in either direction.",
            "Use get_loc_id_info for chain details and set include_references=true only for attached or overlapping reference systems.",
        ]
    elif preferred_tool == "get_shape":
        first_arguments = {"loc_id": "USA-CA-037"}
        start_here = [
            "Call get_shape when you already have a loc_id and need its extent.",
            "Use bbox and centroid for lightweight indexing and clipping.",
            "Request include_polygon only when you need the exact perimeter.",
        ]
        important_rules = [
            "These are free utility tools, not a get_data pack.",
            "Use canonical loc_ids such as USA, CAN-BC, or USA-CA-037.",
            "BBox/centroid is the default response shape because full polygons can be large.",
            "Use get_shape with include_polygon=false to check larger shape lists without reading polygon coordinates.",
            "Use get_loc_id_info for hierarchy, lifecycle, catalog coverage, provenance, or non-geometry references; get_shape stays shape-focused.",
        ]
    else:
        first_arguments = {"loc_id": "USA-CA-037"}
        start_here = [
            "Call the preferred tool first, then expand to the other geography helpers as needed.",
        ]
        important_rules = [
            "These are free utility tools, not a get_data pack.",
        ]
    entry["mcp"] = {"name": profile.get("mcp_name"), "facade_url": f"/mcp/{normalized}"}
    entry["registry_meta"] = dict(profile.get("registry_meta") or {})
    entry["routing"] = dict(profile.get("routing") or {})
    entry["quick_start"] = {
        "why_it_exists": "Use the geography tool family to map coordinates and loc_ids onto the same shared loc_id spine the DaedalMap packs use.",
        "start_here": start_here,
        "first_query_template": {
            "tool": preferred_tool,
            "arguments": first_arguments,
        },
        "bridge_examples": [
            {
                "question": "What geometry coverage does DaedalMap expose right now?",
                "tool": "get_catalog",
                "arguments": {"catalog": "geometry"},
            },
            {
                "question": "Which countries have postal geography?",
                "tool": "get_geography",
                "arguments": {"family_id": "postal_area"},
            },
            {
                "question": "Do these values match 2020 US Census tract GEOIDs and a shape bank?",
                "tool": "identify_reference_system",
                "arguments": {
                    "identifiers": ["06073000100", "06073000201"],
                    "expected": {"system": "us_census_geoid", "geo_level": "tract", "vintage": "2020"},
                    "country_scope": "USA",
                },
            },
            {
                "question": "What county does ZIP/ZCTA 00601 resolve to?",
                "tool": "convert_reference",
                "arguments": {
                    "from_system": "zip",
                    "value": "00601",
                    "target_admin_level": "county",
                    "limit": 5,
                },
            },
            {
                "question": "Which NWS fire weather zones overlap this county?",
                "tool": "get_loc_id_info",
                "arguments": {
                    "loc_id": "USA-AK-282",
                    "include_references": True,
                    "systems": ["nws_fire"],
                    "target_admin_level": "county",
                    "limit_per_system": 5,
                },
            },
            {
                "question": "Convert ZIP/ZCTA 00601 to overlapping NWS fire weather zones.",
                "tool": "convert_reference",
                "arguments": {
                    "from_system": "zip",
                    "value": "00601",
                    "to_system": "nws_fire",
                    "target_admin_level": "county",
                    "limit": 5,
                },
            },
        ],
        "important_rules": important_rules,
        "starter_tools": [tool.get("name") for tool in tools if tool.get("name")],
    }
    entry["notes"] = (
        "Utility tool family on the DaedalMap loc_id spine. Free, and not a queryable "
        "dataset pack - call the listed tools directly rather than get_data."
    )
    return entry


def pack_mcp_server_profile(pack_id: str | None) -> dict:
    normalized = str(pack_id or "").strip()
    profile = TOOL_FAMILIES.get(normalized) or {}
    return {
        "name": profile.get("mcp_name"),
        "title": profile.get("mcp_title"),
        "description": profile.get("mcp_description"),
        "version": profile.get("mcp_version"),
        "pricing": profile.get("pricing"),
        "registry_meta": dict(profile.get("registry_meta") or {}),
    }


def pack_tool_allowlists() -> dict[str, set[str]]:
    allowlists: dict[str, set[str]] = {}
    for pack_id, profile in TOOL_FAMILIES.items():
        raw = profile.get("mcp_tool_allowlist") or ()
        allowlists[pack_id] = {str(tool) for tool in raw if str(tool).strip()} | {"get_tool_help"}
    return allowlists
