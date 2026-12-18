"""Blind-caller guidance for every public DaedalMap MCP tool.

Schemas and descriptions remain in ``contracts.mcp_surface``. Access limits remain
in ``contracts.tool_access``. This module owns the semantic help fields that cannot
be inferred safely from JSON Schema alone: when to use a tool, refusals,
examples, important outputs, provenance, and the next useful call.
"""
from __future__ import annotations

from copy import deepcopy
from typing import Any

from contracts.mcp_discovery import data_access_workflow
from contracts.access_policy import free_facade_data_row_limit

from contracts.tool_access import (
    tool_account_item_limit,
    tool_effective_rate_limit,
    tool_free_item_limit,
    tool_inline_item_limit,
    tool_is_paid_bulk,
    tool_paid_item_limit,
    tool_pricing,
    tool_public_pricing,
    tool_profile,
)


def _g(use_when, do_not_use_for, example, outputs, next_calls=(), provenance=()):
    return {
        "use_when": list(use_when),
        "do_not_use_for": list(do_not_use_for),
        "examples": list(example) if isinstance(example, list) else [example],
        "important_output_fields": list(outputs),
        "provenance_fields": list(provenance),
        "recommended_next_calls": list(next_calls),
    }


TOOL_GUIDANCE: dict[str, dict[str, Any]] = {
    "get_tool_help": _g(
        ["You found a tool through MCP discovery and need its usage contract or a working example."],
        ["Executing the target tool", "Replacing tools/list discovery"],
        {"tool_name": "resolve_point"},
        ["purpose", "input_schema", "interaction_contract", "examples", "access", "recommended_next_calls", "available_on_facades"],
    ),
    "list_bridges": _g(["Find admitted identity bridges and their releases before lookup."],
        ["Assuming admission proves hosted artifact availability"], {},
        ["bridges", "row_count", "execution_status"], ["get_bridge", "query_bridge"]),
    "get_bridge": _g(["Check which relationships an identity bridge supports and where it is available."],
        ["Converting an identifier"], {"system": "overture_gers"},
        ["source_release", "row_count", "countries", "relationship_types", "execution_status"], ["query_bridge"]),
    "query_bridge": _g(["Read typed relationships for one known external ID or loc_id in one country."],
        ["Treating an overlap as identity", "Batching multiple countries"],
        {"system": "overture_gers", "country_scope": "CAN", "external_id": "d5654a87-5adf-42b3-9ff7-c656797a1776"},
        ["edges", "identity_bindings", "identity_status", "has_more"], ["get_bridge"],
        ["source_release", "internal_release", "relationship_type", "edge_id when published"]),
    "get_catalog": _g(
        ["You need the published data pack IDs or geometry family and scope IDs."],
        ["Querying rows", "Inspecting one selected family or scope"],
        {"catalog": "geometry"}, ["packs", "families", "scopes", "download_url"], ["get_pack", "get_geography"]
    ),
    "get_pack": _g(
        [
            "You selected one data pack and need to see which sources it contains (pack_id only).",
            "You chose a source and need its exact metric ids, units, years, and filterable or sortable fields (add source_id).",
            "You know what you want to measure but not the metric id (add search), or need full definitions for chosen ids (add metrics).",
        ],
        ["Executing a dataset query", "Inspecting geometry families", "Combining source_id, search, and metrics in one call"],
        [
            {"pack_id": "world_bank_wdi"},
            {"pack_id": "world_bank_wdi", "source_id": "wb_social"},
            {"pack_id": "world_bank_wdi", "search": "unemployment"},
            {"pack_id": "world_bank_wdi", "metrics": ["unemployment_total_l_uem_totl_ne_zs"]},
        ],
        ["detail", "sources", "source", "query_contract", "metrics", "match_count", "next_step"],
        ["get_pack", "get_data"], ["source metadata", "release/freshness fields"]
    ),
    "get_geography": _g(
        ["Choose scope_id from get_catalog(catalog='geometry'). Use GLOBAL for worldwide Admin 0-2, MARINE for ocean families, or a listed ISO3 for a detailed country pack. Supply family_id alone to list its scopes or add it to narrow a scope. Add family_id to inspect one family and its dated selection windows. Use detail='full' for the complete scope roster. An optional year selects an edition.",
         "Check point_route_available before direct point lookup. free_shape_access describes get_shape access for selected banks on the free facade. Catalog discovery has separate access rules."],
        ["Fetching shapes", "Treating a vintage label as proven effective coverage"],
        [{"scope_id": "CAN"}, {"scope_id": "CAN", "family_id": "electoral_district"}],
        ["family_id", "scope_id", "coverage", "admin_spine", "edition_years", "selected_year", "double_check"],
        ["get_loc_id_info", "resolve_point", "get_shape"]
    ),
    "resolve_point": _g(
        ["You have one WGS84 coordinate or a bounded point array. Pass scope_id and family explicitly: GLOBAL with administrative reads Global Admin 0-2; a published ISO3 with administrative reads its country layout, which may reach Admin 3. MARINE requires a specific supported Marine family."],
        ["Resolving names or outside codes", "Returning polygons", "Resolving Admin 4-6", "Selecting an Admin level or adding implicit Marine context"],
        {"scope_id": "CAN", "family": "administrative", "lat": 49.2827, "lon": -123.1207},
        ["deepest_resolved_loc_id", "deep_scope_loc_id", "stack", "resolution_mode", "available_deeper_admin_levels"],
        ["resolve_deep_point", "get_loc_id_info", "get_shape"]
    ),
    "resolve_bbox": _g(
        ["You have four rectangle corners and want measured boundary overlap. Pass scope_id=GLOBAL for Global Admin 0-2, or a published ISO3 for country Admin 0-3. For deep refinement, repeat in the country scope first and use its deep_scope_loc_id; Global IDs cannot be passed directly to resolve_deep_bbox."],
        ["Resolving one point", "Inferring a polygon from a screenshot without coordinates", "Crossing the antimeridian", "Deep country subdivisions"],
        {"corners": [{"lat": 0, "lon": 0}, {"lat": 0, "lon": 1},
                     {"lat": 1, "lon": 0}, {"lat": 1, "lon": 1}]},
        ["best_match", "best_match.deep_scope_loc_id", "matches_by_admin_level", "view_coverage_pct", "loc_id_coverage_pct", "intersection_over_union_pct"],
        ["resolve_deep_bbox", "get_loc_id_info", "get_shape"],
        ["published Global Admin 0-2 geometry release", "equal-area intersection method"],
    ),
    "resolve_deep_bbox": _g(
        ["A country-scoped rectangle lookup returned deep_scope_loc_id and you want deeper overlap within that country. Pass that value as shallow_loc_id. Global baseline IDs are not valid deep scopes."],
        ["First-pass country discovery", "Multiple Admin 1 partitions", "Non-rectangular screenshots", "Returning full polygons"],
        {"corners": [{"lat": 0, "lon": 0}, {"lat": 0, "lon": 1},
                     {"lat": 1, "lon": 0}, {"lat": 1, "lon": 1}], "shallow_loc_id": "USA-TX"},
        ["admin_1_scope", "best_match", "matches_by_admin_level", "view_coverage_pct", "loc_id_coverage_pct"],
        ["get_loc_id_info", "get_shape"],
        ["selected country Admin 1 partition", "equal-area intersection method"],
    ),
    "resolve_deep_point": _g(
        ["Pass deep_scope_loc_id (the Admin 1 ID) from resolve_point as shallow_loc_id to query deeper administrative detail or one shape-backed family."],
        ["First-pass country discovery", "A coordinate without shallow_loc_id", "Multiple families", "Returning polygons", "Cross-scope point arrays"],
        {"lat": 34.0522, "lon": -118.2437, "shallow_loc_id": "USA-CA", "family": "postal_area"},
        ["shallow_loc_id", "family", "family_result"],
        ["get_loc_id_info", "get_shape"]
    ),
    "get_loc_id_info": _g(
        [
            "You have known loc_ids and want their directly recorded connections in the selected reference graph. Use one country or reference scope per call.",
            "For international datasets, group identifiers by their owning country or reference scope and submit separate calls of up to 10 loc_ids. Mixed-scope batches can be slow or time out.",
        ],
        ["Country-wide family discovery", "External identifier conversion", "Returning polygons", "Expanding all descendants", "Combining unrelated country or reference scopes into one identity batch"],
        [{"loc_id": "CAN-BC"}, {"loc_ids": ["CAN", "CAN-BC"]}],
        ["loc_id", "family", "connections", "connection_count", "has_more"],
        ["get_geography", "convert_reference", "get_shape"],
        ["relationship type", "relationship vintage", "authority"]
    ),
    "identify_reference_system": _g(
        ["You have unknown geography identifiers or want to verify a declared system, level, vintage, and matching shape bank."],
        ["Passing the user's prose question as arguments", "Converting every dataset row", "Returning polygons", "Claiming full-dataset validation from a sample"],
        {"identifiers": ["06073000100", "06073000201"], "expected": {"system": "us_census_geoid", "geo_level": "tract", "vintage": "2020"}, "country_scope": "USA"},
        ["status", "candidates", "match_rate", "geometry_available_count", "geometry_bank_ids", "recommended_binding"],
        ["convert_reference", "get_shape"],
        ["reference system", "source vintage", "geometry bank ids", "validation scope"],
    ),
    "identify_dataset_geography": _g(
        ["You have bounded samples from several table columns and need to select a recognized geography column or coordinate pair quickly."],
        ["Uploading the complete source file", "Opening identifier indexes", "Inferring the reference system", "Converting every row"],
        {"columns": [{"name": "municipality_code", "values": ["1200013", "1200054"]}], "dataset_context": {"file_name": "population.csv", "row_count": 200}},
        ["status", "candidates", "recommended_candidate_id"],
        ["identify_reference_system", "resolve_point"],
        ["selected input column", "coordinate pair", "country supplied by caller"],
    ),
    "convert_reference": _g(
        [
            "You need an outside reference expressed as loc_id, or one reference system expressed in another through loc_id; declare one iso3 country, GLOBAL, or MARINE for the whole call.",
            "Identification preserves the source identity. An overlay_zcta conversion to loc_id uses the admitted administrative crosswalk and can return a county. Check from.match_type and from.resolved_loc_id before interpreting the result.",
            "Postal-to-weather-zone conversion can use a county intermediate. For these measured administrative-to-family results, match_share is the intersection area divided by the intermediate administrative area's area; it is not a direct postal-to-zone overlap or an end-to-end probability.",
            "You have an admin or city name: use from_system admin_boundary with a country_hint. Send the parent with the name ('Springfield, Illinois') or a subdivision hint (USA-IL); the shallowest matching level wins, and equal matches return candidates.",
        ],
        ["Resolving coordinates", "Discarding one-to-many weights", "Guessing among multiple published crosswalk IDs"],
        [
            {"iso3": "USA", "from_system": "admin_boundary", "value": "Springfield, Illinois", "country_hint": "USA"},
            {"from_system": "admin_boundary", "iso3": "DEU", "items": [{"value": "Koeln", "country_hint": "DEU"}, {"value": "Bonn", "country_hint": "DEU"}]},
            {"iso3": "USA", "from_system": "zip", "value": "00601", "to_system": "nws_fire"},
        ],
        ["from.resolved_loc_id", "from.match_type", "from.candidates", "conversion_path", "results", "results.match_share_denominator", "relationship_type", "weight"],
        ["get_loc_id_info", "get_shape"],
        ["source and target systems", "bridge vintage", "relationship method", "artifact id"]
    ),
    "compare_geographies": _g(
        [
            "You have two known loc_ids and need recorded relationship or temporal-validity evidence. A pair may span countries or reference scopes where supported by the selected graph; missing evidence remains unknown.",
            "For batches, group pairs by the same country or the same pair of reference scopes and submit separate calls. Keep both sides of a cross-country comparison together; do not split an individual pair.",
        ],
        ["Resolving names", "Computing polygon intersections", "Treating a missing graph edge as no_overlap"],
        {"left_loc_id": "CAN-BC", "right_loc_id": "CAN"},
        ["spatial_relation", "temporal_relation", "relationship_basis", "graph_evidence", "common_ancestor_loc_id"],
        ["get_loc_id_info", "get_shape"],
        ["graph relationship type", "relationship vintage", "identity validity", "no_overlap only for an explicit negative edge", "unknown when unpublished"]
    ),
    "get_shape": _g(
        ["You have exact loc_ids and need shape availability, bbox, centroid, or opt-in polygons.",
         "Use source_year or as_of for a published historical administrative edition.",
         "For the free facade, check free_shape_access in get_geography. It describes the selected banks. get_shape checks the exact loc_id and edition for an admitted shape and its bank policy."],
        ["Identifying unknown geography", "Resolving names", "Inferring independent families from admin ancestry", "Bulk export packaging"],
        {"loc_id": "USA-ZCTA-00601", "include_polygon": False},
        ["selection", "requested", "available", "missing", "items", "geometry_bank_citations"],
        ["get_loc_id_info"],
        ["bank_id", "geometry_vintage", "source", "license", "release_id"]
    ),
    "get_event": _g(
        ["You have the pack_id used for get_data, its result's source_id, and one exact event_id from its row."],
        ["Searching broadly for events", "Unbounded graph traversal", "Loading geometry implicitly"],
        {"event_id": "USA-HRCN-2022301N07140", "pack_id": "hurricanes", "source_id": "hurricanes", "include": ["relationships", "observations"]},
        ["event", "available", "relationships", "affected_places", "observations", "geometry"],
        ["get_data"], ["source event id", "relationship source/method", "companion-layer provenance"]
    ),
    "get_data": _g(
        [
            "You selected a published data pack and need its canonical rows or supported aggregate metrics.",
            "For NASA POWER, region_id_bindings maps translated request IDs to the indexed boundaries used. Rows keep the original loc_id. See get_pack remote_access.geographic_binding for alias eligibility and overlap guidance.",
            "Split metrics by source and make one get_data call per source_id. Inspect get_pack with pack_id and source_id first. Use only its filterable_fields for filters.equals and sortable_fields for sort. Specify source_id when sources share event_count.",
            "event_count cannot be combined with other metrics; request it alone for counts, or request source metrics alone for event rows and rankings.",
            "For long event queries, narrow the time window or add region_ids. Bounded top-N queries can use longer time windows when the source itself is small.",
            "Event rows come back in time order unless you send sort, and carry the source's descriptive text fields (listed in label_fields). To rank, send sort with the metric and direction desc.",
            "Region-filtered disaster events can report matched_via as origin, affected_area, eez, or source_country. eez indicates that the offshore origin falls within a published exclusive economic zone. loc_id remains the stored event location.",
        ],
        ["Calling geometry tool families", "Passing a source_id that was not returned by get_pack for the selected pack", "Passing direct filter fields outside filters.equals or filters.compare", "Guessing metrics without get_pack", "Unbounded event scans"],
        {"pack_id": "world_bank_wdi", "metrics": ["gdp_current_usd"], "filters": {"region_ids": ["CAN"], "time": {"start": "2020-01-01", "end": "2020-12-31"}}, "limit": 3},
        ["rows", "row_count", "label_fields", "sort", "sort_defaulted", "warnings", "metric_availability", "region_id_bindings", "source_id", "pack_id", "filters_applied", "provenance"], ["get_event", "get_pack"], ["source metadata", "release/freshness", "license"]
    ),
}


# A tools/list caller must be able to recover when the value in hand belongs
# to a different geography workflow. Keep these redirects beside the richer
# help guidance so the published definition and get_tool_help cannot drift.
GEOMETRY_WRONG_INPUT_FIRST_CALL: dict[str, list[dict[str, str]]] = {
    "resolve_bbox": [
        {"when": "one coordinate", "tool": "resolve_point"},
        {"when": "known loc_id", "tool": "get_loc_id_info"},
    ],
    "resolve_deep_bbox": [
        {"when": "rectangle without a shallow loc_id", "tool": "resolve_bbox"},
        {"when": "one coordinate", "tool": "resolve_point"},
    ],
    "resolve_point": [
        {"when": "outside identifier or place name", "tool": "convert_reference"},
        {"when": "unknown dataset columns", "tool": "identify_dataset_geography"},
    ],
    "resolve_deep_point": [
        {"when": "coordinate without a shallow loc_id", "tool": "resolve_point"},
    ],
    "get_loc_id_info": [
        {"when": "coordinate", "tool": "resolve_point"},
        {"when": "outside identifier or place name", "tool": "convert_reference"},
    ],
    "identify_dataset_geography": [
        {"when": "one already-selected identifier column", "tool": "identify_reference_system"},
    ],
    "identify_reference_system": [
        {"when": "dataset whose geography column is unknown", "tool": "identify_dataset_geography"},
    ],
    "convert_reference": [
        {"when": "coordinate", "tool": "resolve_point"},
        {"when": "dataset whose geography column is unknown", "tool": "identify_dataset_geography"},
        {"when": "unknown country family or reference system", "tool": "get_geography"},
    ],
    "compare_geographies": [
        {"when": "outside identifiers or names", "tool": "convert_reference"},
    ],
    "get_shape": [
        {"when": "coordinate", "tool": "resolve_point"},
        {"when": "outside identifier or place name", "tool": "convert_reference"},
        {"when": "loc_id identity or directly recorded graph connections", "tool": "get_loc_id_info"},
    ],
}


def blind_caller_publication_guidance(tool_name: str) -> dict[str, Any]:
    """Compact semantic routing fields suitable for tools/list metadata."""
    name = str(tool_name or "").strip()
    guidance = TOOL_GUIDANCE.get(name) or {}
    use_when = list(guidance.get("use_when") or ())
    return {
        "question_answered": use_when[0] if use_when else "",
        "does_not_do": list(guidance.get("do_not_use_for") or ()),
        "wrong_input_first_call": deepcopy(GEOMETRY_WRONG_INPUT_FIRST_CALL.get(name) or []),
        "next_tools": list(guidance.get("recommended_next_calls") or ()),
        "full_help": {"tool": "get_tool_help", "arguments": {"tool_name": name}},
    }

def geometry_topic_help_payload(
    question: str | None = None,
    *,
    catalog_capabilities: dict[str, Any] | None = None,
    available_tool_names: list[str] | tuple[str, ...] = (),
) -> dict[str, Any]:
    capabilities = dict(catalog_capabilities or {})
    payload = {
        "ok": True,
        "tool_name": "get_tool_help",
        "help_topic": "geometry",
        "summary": "Start here before using DaedalMap geometry tools. The tools resolve coordinates and identifiers onto loc_id, inspect geography, and return bounded shape results.",
        "core_rule": "Learn the durable geometry model here, then use get_catalog to select a canonical family and get_geography to inspect its scope and family coverage before constructing an execution call.",
        "coverage": capabilities,
        "start_here": [
            {
                "step": 1,
                "tool": "get_catalog",
                "arguments": {"catalog": "geometry"},
                "purpose": "List published family and scope IDs.",
            },
            {
                "step": 2,
                "tool": "get_geography",
                "arguments": {"family_id": "<selected family>"},
                "purpose": "List scopes for one family; use scope_id instead to list one scope's families and Admin spine coverage.",
            },
            {
                "step": 3,
                "tool": "get_tool_help",
                "arguments": {"tool_name": "<tool selected below>"},
                "purpose": "Read the exact input schema before constructing the call.",
            },
            {
                "step": 4,
                "purpose": "Use the country result and one of the workflows below; keep identifiers as strings.",
            },
        ],
        "concepts": {
            "loc_id": "The stable DaedalMap geography identifier shared by geometry and data tools.",
            "administrative_spine": {
                "rule": "Each country selects one complete, nested administrative hierarchy. Countries have different depths and native tier names.",
                "discovery": "Use get_geography(scope_id='<ISO3>') for the active depth and current query guidance.",
            },
            "reference_families": {
                "rule": "Postal areas, places, watersheds, electoral districts, Indigenous regions, weather zones, water bodies, and other families are independent reference systems unless the catalog says they belong to the selected spine.",
                "discovery": "Use get_catalog(catalog='geometry') to choose a family, then get_geography(family_id=...) for its scopes, or get_geography(scope_id=...) for that scope's families and known vintage labels.",
            },
            "catalog_authority": "Coverage is generated from admitted releases. Do not assume that every country has the same depth, families, or physical query layout.",
            "query_cost": "Opening and searching geometry partitions is the main cold-path cost. Item count still matters, but calls aligned with the catalog's query guidance are usually faster than calls spread across unrelated regions or families.",
        },
        "request_rules": [
            {
                "request": "one exploratory point",
                "rule": "Call resolve_point with coordinates, scope_id=GLOBAL and family=administrative explicitly. This returns Global Admin 0-2 without opening country or Marine banks.",
            },
            {
                "request": "multiple administrative points",
                "rule": "Use resolve_point with points=[...], scope_id=GLOBAL and family=administrative for a cross-country batch. Select one published ISO3 scope for country identities.",
            },
            {
                "request": "points at a partitioned deep level",
                "rule": "First call resolve_point with points=[...], one published ISO3 scope_id and family=administrative, group by returned deep_scope_loc_id, then pass that value as shallow_loc_id to resolve_deep_point once per scope and family.",
            },
            {
                "request": "geometry for known loc_ids",
                "rule": "Keep administrative loc_ids aligned with the country's query guidance. Keep independent reference-family loc_ids grouped by country and family; do not infer administrative ownership from overlap.",
            },
            {
                "request": "large or nationwide deep coverage",
                "rule": "Use the country catalog entry to enumerate the declared partition owners and make bounded MCP calls for one owner at a time.",
            },
        ],
        "interaction_contract": {
            "natural_language_owner": "calling_client_llm",
            "execution_input": "strict_json_schema",
            "per_tool_help": {"tool": "get_tool_help", "arguments": {"tool_name": "<exact tool name from tools/list>"}},
            "rules": [
                "The calling LLM interprets ordinary user language; deterministic geometry tools do not parse prose unless their schema explicitly accepts a question field.",
                "Use tools/list, then get_tool_help for the exact tool before an unfamiliar call.",
                "Preserve external identifiers as strings, especially when they have leading zeros.",
                "Inspect error.code, warnings, guidance, and clarification after a failed or ambiguous call.",
                "Ask the person only when clarification.required is true; otherwise repair the call directly.",
            ],
        },
        "workflows": [
            {
                "name": "coordinates_to_geography",
                "steps": ["resolve_point", "get_loc_id_info only when details are requested", "get_shape only when shape availability or shapes are requested"],
            },
            {
                "name": "shallow_administrative_points",
                "example": {
                    "tool": "resolve_point",
                    "arguments": {
                        "scope_id": "USA", "family": "administrative",
                        "points": [{"lat": 45.039641, "lon": -103.313618}],
                    },
                },
                "steps": ["confirm coverage", "send points from one country", "reuse the returned loc_id chain"],
            },
            {
                "name": "partitioned_deep_points_across_multiple_regions",
                "steps": [
                    "read the selected country's catalog entry and query_guidance",
                    "resolve to the declared partition-owner level",
                    "group points by the returned owner loc_id",
                    "call resolve_deep_point separately for each scope and family with deep_scope_loc_id as shallow_loc_id",
                ],
                "important": "resolve_point with a points array is the shallow bulk pass. resolve_deep_point accepts one shallow scope and one family per call; administrative requests derive the Admin 1 partition internally.",
            },
            {
                "name": "known_loc_ids_to_shapes",
                "steps": [
                    "separate administrative loc_ids from independent reference-family loc_ids",
                    "group them according to the country catalog entry and family",
                    "call get_shape once per exact-ID group with include_polygon=false for availability, bbox, and centroid",
                    "repeat with include_polygon=true only when polygon coordinates are needed",
                ],
            },
            {
                "name": "known_or_suspected_dataset_identifiers",
                "steps": ["identify_reference_system on at most 100 representative string keys", "use the unambiguous geography_binding", "call convert_reference with a bounded items batch when the source system is confirmed"],
            },
            {
                "name": "one_external_reference",
                "steps": ["get_catalog when the family is unknown", "get_geography for family/scope coverage", "convert_reference through loc_id"],
            },
            {
                "name": "relationships_and_time",
                "steps": ["get_loc_id_info for direct graph connections", "compare_geographies for supported pairwise containment/common ancestry and temporal validity"],
            },
        ],
        "available_tools": sorted(
            name for name in available_tool_names
            if name in TOOL_GUIDANCE
            and (name == "get_tool_help" or tool_profile(name).get("family") == "geography")
        ),
        "notes": [
            capabilities.get("public_claim") or "Coverage is read from geometry_catalog.json; do not hardcode a country list or depth.",
            "loc_id is the reserve geography identifier used by data packs and geometry tools.",
            "Known identifier crosswalks bypass point and polygon rediscovery.",
            "A mixed-vintage point chain is context, not strict stored parentage.",
            "Use bbox/centroid by default; full polygons are opt-in and more tightly bounded.",
            "Batch limits are safety ceilings, not a promise that unrelated partitions should be mixed in one call.",
            "Paying raises hosted throughput; it does not unlock a different geometry truth set.",
        ],
        "input_question": str(question or "").strip() or None,
    }
    available = set(available_tool_names)
    if available and "resolve_deep_point" not in available:
        payload["request_rules"] = [rule for rule in payload["request_rules"]
                                    if rule["request"] != "points at a partitioned deep level"]
        payload["workflows"] = [workflow for workflow in payload["workflows"]
                                if workflow["name"] != "partitioned_deep_points_across_multiple_regions"]
        payload["notes"].append("This facade exposes the point depths supported by resolve_point. Consult its help for coverage; deeper point resolution is not exposed here.")
    if available and "get_shape" not in available:
        payload["workflows"] = [workflow for workflow in payload["workflows"]
                                if workflow["name"] != "known_loc_ids_to_shapes"]
        for workflow in payload["workflows"]:
            workflow["steps"] = [step for step in workflow["steps"] if not step.startswith("get_shape ")]
    return payload


TOPIC_TOOLS: dict[str, tuple[str, ...]] = {
    "overview": ("get_catalog", "get_pack", "get_geography", "get_data", "convert_reference", "resolve_point", "get_shape"),
    "data": ("get_catalog", "get_pack", "get_data"),
    "disasters": (
        "get_catalog", "get_pack", "get_data", "get_event",
    ),
    "custom_data": (
        "identify_dataset_geography", "identify_reference_system", "convert_reference",
    ),
    "bridges": ("list_bridges", "get_bridge", "query_bridge", "get_tool_help"),
}


TOPIC_SUMMARIES = {
    "overview": "Enter the loc_id universe through a resolution or onboarding tool, then use loc_id-based discovery, data, geometry, and relationship tools.",
    "data": "Use get_catalog to select a data pack, get_pack to learn its fields and routing, then query rows with loc_id-based region filters.",
    "disasters": "Use get_data to find disaster events and follow their published relationships.",
    "custom_data": "Identify geography from bounded samples, confirm the reference system, then convert a bounded identifier batch through loc_id.",
    "bridges": "Discover admitted identity bridges, inspect coverage and release, then query typed edges within one country.",
}


def topic_help_payload(
    topic: str,
    *,
    question: str | None = None,
    available_tool_names: list[str] | tuple[str, ...] = (),
    catalog_capabilities: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Return one bounded workflow overview through the shared help tool."""
    selected = str(topic or "").strip().lower()
    question_text = str(question or "").lower()
    if selected == "overview" and any(term in question_text for term in ("bridge", "gers", "overture")):
        selected = "bridges"
    available = set(available_tool_names)
    if selected == "geometry":
        payload = geometry_topic_help_payload(
            question,
            catalog_capabilities=catalog_capabilities,
            available_tool_names=available_tool_names,
        )
        payload["available_tools"] = [
            name for name in payload.get("available_tools") or []
            if not available or name in available
        ]
        return payload
    if selected not in TOPIC_TOOLS:
        raise ValueError("topic must be overview, data, disasters, custom_data, geometry, or bridges")
    tools = [name for name in TOPIC_TOOLS[selected] if not available or name in available]
    if selected in {"overview", "data", "disasters"}:
        workflow = data_access_workflow()
        start_here = workflow["steps"]
        next_step = start_here[0]
        if selected == "disasters":
            event_step = {
                "stage": "relationships", "tool": "get_event",
                "arguments": {"pack_id": "<pack from get_data>", "source_id": "<source from get_data>",
                              "event_id": "<exact row event_id>", "include": ["relationships"]},
                "purpose": "Read incoming and outgoing links for this event. Follow a returned next_call to open a linked event.",
            }
            if available and "get_event" not in available:
                event_step["mcp_endpoint"] = "https://app.daedalmap.com/mcp/data"
                event_step["purpose"] = (
                    "Switch to the listed endpoint or the selected pack's endpoint before calling get_event. "
                    + event_step["purpose"]
                )
            start_here.append(event_step)
    elif selected == "bridges":
        start_here = [
            {"stage": "connect", "mcp_endpoint": "https://app.daedalmap.com/mcp/bridges"},
            {"stage": "discover", "tool": "list_bridges", "arguments": {}},
            {"stage": "inspect", "tool": "get_bridge", "arguments": {"system": "<system from list_bridges>"}},
            {"stage": "query", "tool": "query_bridge",
             "purpose": "Supply one ISO3 country and exactly one external_id or loc_id. Only equivalent_identity binds identities; a country listing does not guarantee every ID is mapped."},
        ]
        workflow = {"goal": TOPIC_SUMMARIES[selected], "steps": start_here}
        next_step = start_here[0]
    else:
        start_here = [
            {
                "stage": "identify",
                "tool": "identify_dataset_geography",
                "arguments": {"columns": [{"name": "<column name>", "values": ["<bounded string sample>"]}]},
            },
            {"stage": "inspect", "tool": "get_tool_help", "arguments": {"tool_name": "identify_reference_system"}},
            {"stage": "verify", "tool": "identify_reference_system",
             "arguments": {"country_scope": "<one ISO3 country>", "identifiers": ["<selected column sample>"]},
             "purpose": "Verify sampled identifiers; resolve any requested clarification before conversion."},
            {"stage": "convert", "tool": "convert_reference",
             "purpose": "Follow next_call only when supplied by identification. Use bounded batches within the confirmed country and system; preserve per-row failures. Identification-only systems have no executable conversion handoff."},
        ]
        workflow = {"goal": TOPIC_SUMMARIES[selected], "steps": start_here}
        next_step = start_here[0]
    payload = {
        "ok": True,
        "tool_name": "get_tool_help",
        "help_topic": selected,
        "summary": TOPIC_SUMMARIES[selected],
        "available_tools": tools,
        "workflow": workflow,
        "start_here": start_here,
        "next_step": next_step,
        "input_question": str(question or "").strip() or None,
    }
    if selected in {"data", "overview"}:
        payload["remote_packs"] = {
            "summary": "Remote packs read the provider at query time. Catalog discovery uses DaedalMap metadata, and provider fetch latency can vary.",
            "direct_fetch": "DaedalMap can run up to six NASA POWER requests with at most 10,000 upstream values in total. A remote_handoff lists exceeded_limits as request_limit, value_limit, or both. For a country that exceeds the budget even for one metric and one year, follow admin1_tool or admin1_url to find smaller indexed regions.",
            "provider_failure": "api_status=api_down (error.code=remote_api_down) indicates an unavailable provider. Rate limits use api_rate_limited and invalid responses use invalid_api_response. Retry the same call later. A DaedalMap timeout, capacity limit, or crosswalk read error uses remote_query_unavailable and explains the cause in availability_status.",
            "spatial_aggregation": "POWER rows use area-weighted means of grid-cell values. A location inside a single cell gets the cell's value. valid_area_fraction reports the share covered by valid observations.",
            "geographic_binding": "NASA POWER uses a directly indexed loc_id or a published one-to-one identity alias whose counterpart is indexed. Measured overlap helps compare boundaries. region_id_bindings shows which indexed boundaries were used for translated IDs, and the data rows keep the requested IDs. For missing bindings, follow next_step to inspect the geography.",
            "inputs": "Use the exact pack and metric, a loc_id the pack can bind, and a bounded time filter from get_pack.",
        }
    if selected == "disasters":
        payload["relationship_lookup"] = {
            "method": "GET", "url": "https://app.daedalmap.com/api/v1/disaster-links/event/{event_id}",
            "parameters": ["pack_id", "cross_type_only"],
            "purpose": "Read relationships for one exact published event ID over HTTP.",
        }
        payload["relationship_search"] = {
            "method": "GET", "url": "https://app.daedalmap.com/api/v1/disaster-links/search",
            "parameters": ["start_event_type", "via_event_type", "end_event_type", "year_start", "year_end", "limit"],
            "purpose": "Find published cross-disaster chains by directed event type.",
        }
    if selected == "overview":
        payload["available_tools"] = list(available_tool_names) if available_tool_names else tools
        payload["access_overview"] = {
            "free": "Discovery and admitted free-pack queries are available without an account; paid packs require an account and credits.",
            "rate_limits": "The authored free limit is 10 calls per minute per tool. Hosted execution also has a separate bounded worker pool: concurrent slow calls may return mcp_execution_capacity with a retry time before the minute limit is reached. Inspect each tool's help for effective limits.",
            "free_data_row_limit": free_facade_data_row_limit(),
            "account_url": "https://www.daedalmap.com",
            "next_step": "Inspect get_catalog, then get_pack or get_geography for the selected source before querying.",
        }
        payload["loc_id_boundary"] = {
            "rule": "Data, geometry, relationship, and scope tools consume canonical loc_ids; onboarding and resolution tools bring outside geography into that universe.",
            "entry_paths": [
                {"input": "known loc_ids", "next": "get_catalog or the exact loc_id-based tool"},
                {"input": "coordinates", "tool": "resolve_point"},
                {"input": "outside code or place name", "tool": "convert_reference"},
                {"input": "unknown user dataset column", "tool": "identify_dataset_geography"},
            ],
        }
    return payload


def tool_help_payload(
    tool_name: str,
    *,
    tool_definition: dict[str, Any],
    available_on_facades: list[str],
    effective_limits: dict[str, Any] | None = None,
    local_installed: bool = False,
) -> dict[str, Any]:
    name = str(tool_name or "").strip()
    guidance = deepcopy(TOOL_GUIDANCE.get(name) or {})
    profile = tool_profile(name)
    limits = {
        "free_item_limit": tool_free_item_limit(name),
        "inline_item_limit": tool_inline_item_limit(name),
    }
    if tool_is_paid_bulk(name):
        limits.update({
            "account_item_limit": tool_account_item_limit(name),
            "paid_item_limit": tool_paid_item_limit(name),
        })
    limits = {key: value for key, value in limits.items() if value is not None}
    if effective_limits:
        limits.update({key: value for key, value in effective_limits.items() if value is not None})
    pricing = tool_pricing(name)
    rate_limits = {
        lane: {"limit": values[0], "window_seconds": values[1]}
        for lane in ("free", "account", "paid")
        for values in (tool_effective_rate_limit(name, lane=lane),)
    }
    access = {
        "pricing": tool_public_pricing(name),
        "pricing_scope": "authored_policy; active operator policy can waive settlement",
        "free_discovery": name in {"get_tool_help", "get_catalog", "get_pack", "get_geography", "identify_dataset_geography", "identify_reference_system"},
        "limits": limits,
        "above_free_limit": "payment_required" if pricing.startswith("paid") else (
            "bounded_inline_limit_error" if name in {"create_geometry_export", "create_conversion_job"} else "typed_cap_error"
        ),
        "rate_limited_independently": True,
        "rate_limits": rate_limits,
        "trusted_artifact_bypass": [
            "shared_route_call_limit",
            "per_tool_call_limit",
            "item_cap",
            "payment_challenge",
        ],
    }
    if local_installed:
        access.update({
            "access_lane": "local_installed",
            "rate_limited_independently": False,
            "service_item_caps_enforced": False,
            "payment_required": False,
            "resource_boundary": "local machine memory, disk, and process availability",
        })
        if access["limits"]:
            access["hosted_limits"] = access["limits"]
            access["limits"] = {}
        access["hosted_rate_limits"] = access.pop("rate_limits")
        access["above_free_limit"] = "local_machine_resources"
    if name == "resolve_point" and not local_installed:
        access["caller_tiers"] = {
            "anonymous": {"included_items": limits.get("free_item_limit"), "above_limit": "payment_required"},
            "verified_account": {"included_items": limits.get("account_item_limit"), "above_limit": "payment_required"},
            "paid_plan": {"included_items": limits.get("paid_item_limit"), "above_limit": "interactive_limit_exceeded"},
        }
        access["bulk_shape"] = {
            "threshold": limits.get("free_item_limit"),
            "shallow_tool": "resolve_point: pass scope_id=GLOBAL and family=administrative explicitly for Global Admin0-2; a published ISO3 scope selects only that country layout",
            "deep_tool": "resolve_deep_point: one point or point array plus one shallow_loc_id and one family; family defaults to administrative",
        }
    elif name == "resolve_deep_point" and not local_installed:
        shared_limit = limits.get("free_item_limit")
        access["caller_tiers"] = {
            "anonymous": {"included_items": shared_limit, "above_limit": "not_available"},
            "verified_account": {"included_items": shared_limit, "above_limit": "not_available"},
            "paid_plan": {"included_items": shared_limit, "above_limit": "not_available"},
        }
        access["bulk_shape"] = {
            "partition_scope": "exactly one admin_1_loc_id per call",
            "maximum_items": limits.get("free_item_limit"),
            "payment_policy": "free within the per-call ceiling",
        }
    return {
        "ok": True,
        "tool_name": name,
        "title": tool_definition.get("title"),
        "purpose": tool_definition.get("description"),
        "input_schema": deepcopy(tool_definition.get("inputSchema") or {}),
        "interaction_contract": {
            "natural_language_owner": "calling_client_llm",
            "execution_input": "strict_json_schema",
            "rules": [
                "Translate the user's request into this tool's input_schema; do not pass prose unless the schema explicitly defines a natural-language question or query field.",
                "Preserve identifiers as strings when leading zeros or source formatting may matter.",
                "Do not invent pack ids, source ids, metric ids, filter fields, reference systems, loc_ids, or vintages; use discovery tools and returned contracts.",
                "On error, inspect error.code, warnings, guidance, and clarification before retrying.",
                "Ask the user only when clarification.required is true; otherwise correct the tool call without burdening the user.",
            ],
            "clarification_shape": {
                "required": "boolean",
                "reason": "stable_machine_code",
                "questions": [{
                    "id": "stable_answer_id",
                    "prompt": "one concise user-facing question",
                    "answer_schema": "JSON Schema for the answer",
                    "maps_to": "target argument path when directly mappable",
                }],
            },
        },
        **guidance,
        "access": access,
        "capability_id": profile.get("capability_id"),
        "family": profile.get("family"),
        "available_on_facades": sorted(set(available_on_facades)),
    }


def validate_tool_guidance(tool_names: set[str]) -> list[str]:
    errors: list[str] = []
    missing = sorted(tool_names - set(TOOL_GUIDANCE))
    extra = sorted(set(TOOL_GUIDANCE) - tool_names)
    if missing:
        errors.append("missing guidance: " + ", ".join(missing))
    if extra:
        errors.append("guidance for unpublished tools: " + ", ".join(extra))
    for name in sorted(tool_names & set(TOOL_GUIDANCE)):
        guidance = TOOL_GUIDANCE[name]
        for field in ("use_when", "do_not_use_for", "examples", "important_output_fields", "recommended_next_calls", "provenance_fields"):
            if field not in guidance or not isinstance(guidance[field], list):
                errors.append(f"{name}: {field} must be a list")
        if not guidance.get("use_when") or not guidance.get("do_not_use_for") or not guidance.get("examples"):
            errors.append(f"{name}: blind-caller guidance is incomplete")
    return errors


def validate_guidance_examples(tool_definitions: list[dict[str, Any]]) -> list[str]:
    """Catch stale top-level example arguments when a tool schema changes."""
    errors: list[str] = []
    definitions = {str(item.get("name") or ""): item for item in tool_definitions}
    for name, guidance in sorted(TOOL_GUIDANCE.items()):
        definition = definitions.get(name)
        if definition is None:
            continue
        schema = definition.get("inputSchema") or {}
        properties = set((schema.get("properties") or {}).keys())
        required = set(schema.get("required") or ())
        for index, example in enumerate(guidance.get("examples") or (), start=1):
            if not isinstance(example, dict):
                errors.append(f"{name}: example {index} must be an object")
                continue
            unknown = sorted(set(example) - properties)
            missing = sorted(required - set(example))
            if unknown and schema.get("additionalProperties") is False:
                errors.append(f"{name}: example {index} has unknown arguments: {', '.join(unknown)}")
            if missing:
                errors.append(f"{name}: example {index} is missing required arguments: {', '.join(missing)}")
    return errors
