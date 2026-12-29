from __future__ import annotations

from contracts.mcp_catalog_directory import FILTERS
from contracts.mcp_bridge_contract import decorate_bridge_tool_definition
from contracts.mcp_data_contract import decorate_data_tool_definition, decorate_shared_help_definition
from contracts.mcp_discovery import data_access_workflow
from contracts.mcp_geometry_contract import decorate_geometry_tool_definition


MARINE_JURISDICTION_FAMILIES = (
    "exclusive_economic_zone",
    "territorial_seas",
    "contiguous_zones",
    "extended_continental_shelves",
    "internal_waters",
    "archipelagic_waters",
    "high_seas",
)
MARINE_POINT_FAMILIES = (*MARINE_JURISDICTION_FAMILIES, "water_body", "ice_body", "maritime_zone", "named_feature", "physiographic_region")


def public_geometry_family_id(family: str | None, subtype: str | None = None) -> str | None:
    """Map an identity/storage label to the shared public family vocabulary."""
    if family == "marine_jurisdiction":
        return subtype if subtype in MARINE_JURISDICTION_FAMILIES else None
    if isinstance(family, str) and family.startswith("admin_"):
        return "administrative"
    return family

def _pack_id_description() -> str:
    return "Pack identifier from get_catalog. Newly catalog-admitted packs require no MCP schema change."


def _data_filters_schema() -> dict:
    scalar_or_list = {
        "anyOf": [
            {"type": ["string", "number", "integer", "boolean", "null"]},
            {"type": "array", "items": {"type": ["string", "number", "integer", "boolean"]}},
        ]
    }
    return {
        "type": "object",
        "properties": {
            "boundary_year": {
                "type": "integer",
                "description": "Exact boundary edition listed in get_pack for the selected place. Defaults to the latest indexed edition independently of observation time.",
            },
            "region_ids": {
                "type": "array",
                "minItems": 1,
                "uniqueItems": True,
                "items": {"type": "string", "minLength": 1},
                "description": "Canonical country or hierarchical loc_ids from get_pack, such as JPN or USA-TX.",
            },
            "time_mode": {
                "type": "string", "enum": ["active", "issued", "started"],
                "description": "NWS archive only. Match active intervals (default), product issuance, or effective starts.",
            },
            "spatial_mode": {
                "type": "string", "enum": ["any", "targeted", "overlap"],
                "description": "NWS archive only. For a point, any includes native polygons and alerts directly targeting the resolved county or public forecast zone. Use overlap for native polygons only.",
            },
            "point": {
                "type": "object", "required": ["lat", "lon"], "additionalProperties": False,
                "properties": {"lat": {"type": "number", "minimum": -90, "maximum": 90},
                               "lon": {"type": "number", "minimum": -180, "maximum": 180}},
                "description": "NWS archive only. Search a point instead of region_ids. Current county or forecast-zone boundaries can be used for comparison when dated boundaries are unavailable.",
            },
            "bulletin_offset": {
                "type": "integer", "minimum": 0,
                "description": "NWS bulletin_text only. Continue one product at its next_offset character position.",
            },
            "time": {
                "type": "object",
                "properties": {
                    "value": {"anyOf": [{"type": "string", "format": "date-time"}, {"type": "string", "format": "date"},
                                        {"type": "string", "pattern": "^[0-9]{4}-(0[1-9]|1[0-2])$"}, {"type": "integer"}]},
                    "start": {"anyOf": [{"type": "string", "format": "date-time"}, {"type": "string", "format": "date"}, {"type": "integer"}]},
                    "end": {"anyOf": [{"type": "string", "format": "date-time"}, {"type": "string", "format": "date"}, {"type": "integer"}]},
                    "max_age": {"type": "integer", "minimum": 0,
                                "description": "Limit previous matches for one metric and time.value in source periods (years, months or days). Zero requires an exact match. Omit for the usual search window."},
                    "fallback": {"type": "string", "enum": ["previous", "exact"],
                                 "description": "One metric and time.value can return the closest earlier observation per place. Report both dates. Use exact for same-period comparisons. Ranges and events stay exact. POWER checks earlier months in the same year only."},
                    "match": {"type": "string", "enum": ["overlap", "start"],
                              "description": "Disaster intervals default to overlap, including events already underway. Missing ends use start only. Choose start for new events. Local impact timing may differ."},
                    "granularity": {"type": "string", "enum": ["hourly", "daily", "weekly", "monthly", "yearly", "timestamp"],
                                    "description": "ERA5 returns monthly rows. Hourly and daily requests give source instructions."},
                },
                "anyOf": [
                    {"required": ["value"]},
                    {"required": ["start"]},
                    {"required": ["end"]},
                ],
                "additionalProperties": False,
                "description": "Inclusive ISO-8601 date/datetime or integer-year selection. Use YYYY-MM-DD for dates. CMIP6 requires a month in YYYY-MM format.",
            },
            "equals": {
                "type": "object",
                "additionalProperties": scalar_or_list,
                "description": "Match one value or any value in a list. On annual sources with a filterable year column, use filters.equals.year = [1960, 1970, 1980] for selected years. Name fields ignore case. IDs are exact. Use published filterable_fields.",
            },
            "compare": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "field": {"type": "string", "minLength": 1},
                        "op": {"type": "string", "enum": ["=", "!=", ">", ">=", "<", "<="]},
                        "value": {},
                    },
                    "required": ["field", "op", "value"],
                    "additionalProperties": False,
                },
                "description": "Threshold filters using filterable fields or selected metric ids published by get_pack.",
            },
        },
        "additionalProperties": False,
    }


def _data_sort_schema() -> dict:
    item = {
        "type": "object",
        "properties": {
            "field": {"type": "string", "minLength": 1},
            "direction": {"type": "string", "enum": ["asc", "desc"]},
        },
        "required": ["field"],
        "additionalProperties": False,
    }
    return {
        "anyOf": [item, {"type": "array", "items": item}],
        "description": "Sort by a sortable field from get_pack; direction defaults to asc.",
    }


def build_mcp_instructions(*, safety_notice: str | None = None) -> str:
    flow = " -> ".join(step["tool"] for step in data_access_workflow()["steps"])
    base = (
        "DaedalMap Geography & Data. Use get_catalog for Geography and Data Packs. "
        "Use list_bridges for Identity Bridges and Index Bridges. "
        "Resolve places with resolve_point or convert_reference. Use query_bridge for identity relationships. "
        "For broad place questions, clarify ambiguous matches, then call get_catalog with catalog='data', "
        "the resolved loc_id and view='overview'. Summarize the place and its subjects in one answer. "
        "Label related_coverage by area and distinguish dataset candidates from verified observations. "
        f"For stored or remote observations follow {flow}. "
        "get_catalog is the current authority for "
        "available packs and each pack's free or paid access lane. The calling "
        "LLM translates the user's natural-language request into strict tool "
        "JSON; execution tools do not parse prose. Start with get_catalog, then "
        "get_pack before querying a new pack. Use get_tool_help for additional examples or limits. When the only place input is coordinates, call "
        "resolve_point with one explicit scope_id. Family defaults to administrative outside MARINE. Use GLOBAL "
        "administrative to identify the country, then call the chosen ISO3 "
        "administrative scope for a shallow loc_id. Use scope_id='MARINE' with family='water_body' for named waters "
        "or family='maritime_zone' for maritime jurisdictions. Never infer a "
        "Marine fallback from a Global miss. Only resolve_point "
        "and resolve_deep_point accept coordinates; use the latter only with "
        "a returned shallow_loc_id and the original point. Use "
        "convert_reference for scoped names or outside "
        "identifiers. identify_dataset_geography and identify_reference_system "
        "prepare an uncertain dataset binding before conversion. Keep all "
        "relevant returned loc_ids when place identity overlaps. Pass canonical "
        "loc_ids to geography readers and place-filtered data calls. "
        "On a typed error, preserve the user's intent, inspect "
        "error/guidance/clarification, correct the arguments from the schema, "
        "and ask the user only when clarification.required is true."
    )
    if safety_notice:
        return f"{base} Safety: {safety_notice}"
    return base


PAUSED_PUBLIC_TOOL_NAMES = frozenset({
    "get_live_earthquake_events",
    "get_live_volcano_events",
    # Retained for the future custom-data/bulk-export product, but hidden from
    # ordinary public MCP discovery and execution until that workflow has a
    # durable queue/artifact lifecycle.
    "resolve_loc_id_scope",
    "estimate_geometry_package",
    "create_geometry_export",
    "estimate_conversion_job",
    "create_conversion_job",
    "get_job_status",
})


def build_tool_definitions(*, include_paused: bool = False) -> list[dict]:
    definitions = [
        {
            "name": "get_tool_help",
            "title": "Get Tool Help",
            "description": "Call with {} for a task overview, topic for a workflow, or tool_name for the exact contract of a tool on this endpoint.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "tool_name": {"type": "string", "description": "Exact tool name from tools/list. Do not combine with topic."},
                    "topic": {"type": "string", "enum": ["overview", "geometry", "data", "disasters", "custom_data", "bridges", "remote_data"], "description": "Workflow overview. Do not combine with tool_name."},
                    "question": {"type": "string", "description": "Optional question for workflow guidance."},
                },
                "not": {"required": ["tool_name", "topic"]},
                "examples": [{}, {"topic": "remote_data"}, {"tool_name": "get_tool_help"}],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "list_bridges", "title": "List Identity and Index Bridges",
            "description": "Discover Identity Bridges for query_bridge and Index Bridges for get_pack and get_data. Use type remote_data for indexes. Check execution_type for remote_fetch, file_index or cell_index. Omit type to list both.",
            "inputSchema": {"type": "object", "properties": {
                "type": {"type": "string", "enum": ["identity", "remote_data"]},
            }, "additionalProperties": False},
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "get_bridge", "title": "Inspect an Identity Bridge",
            "description": "Inspect one admitted identity bridge's source release, country coverage when catalogued, relationship semantics, provenance, license, and runtime availability.",
            "inputSchema": {"type": "object", "properties": {
                "system": {"type": "string", "minLength": 1, "description": "Exact external system ID from list_bridges, such as overture_gers."},
            }, "required": ["system"], "additionalProperties": False},
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "query_bridge", "title": "Query Identity Bridge Relationships",
            "description": "Look up one external identifier or loc_id in one ISO3 country through an admitted identity bridge. Returns typed edges; only equivalent_identity is an identity binding. Where a published country crosswalk explicitly maps a country loc_id to the bridge's stored global geometry ID, the query uses or reports that alias while retaining the stored ID. For an empty lookup, check coverage_status and lookup_guidance. Country coverage does not imply every Wikidata item or municipality has a binding.",
            "inputSchema": {"type": "object", "properties": {
                "system": {"type": "string", "minLength": 1, "description": "External system ID from list_bridges."},
                "country_scope": {"type": "string", "pattern": "^[A-Za-z]{3}$", "description": "One ISO3 country scope. Split multi-country work into separate calls."},
                "external_id": {"type": "string", "minLength": 1, "description": "External identifier for forward lookup; supply exactly one selector."},
                "loc_id": {"type": "string", "minLength": 1, "description": "DaedalMap loc_id for reverse lookup; supply exactly one selector."},
                "source_release": {"type": "string", "minLength": 1, "description": "Optional exact external release."},
                "internal_release": {"type": "string", "minLength": 1, "description": "Optional exact internal spine release."},
                "limit": {"type": "integer", "minimum": 1, "maximum": 100, "default": 25, "description": "Maximum typed edges returned."},
            }, "required": ["system", "country_scope"],
               "oneOf": [{"required": ["external_id"]}, {"required": ["loc_id"]}],
               "additionalProperties": False},
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "get_catalog",
            "title": "List Published Packs or Geographies",
            "description": "Choose data or geometry. For a place overview use data with loc_id and view='overview' for subjects and up to six examples. Combined connectors can also show related_coverage for up to six measured administrative overlaps at one level. Data supports topic, date and geographic_level filters. Joins indicate possible coverage, not confirmed observations. Geometry returns family IDs and scope IDs (countries, GLOBAL, MARINE) without data filters. Use get_pack for a data pack or get_geography for one family or scope. The complete catalog URL is included in the response.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    **FILTERS,
                    "catalog": {"type": "string", "enum": ["data", "geometry"], "description": "Required directory selector."},
                },
                "required": ["catalog"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "get_pack",
            "title": "Inspect One Data Pack",
            "description": "Supply one exact data pack_id to list its sources. Choose at most one of source_id, search, metrics, or indexed_admin1. NASA POWER indexed_admin1 lists the exact Global Admin 1 IDs accepted by the pack. Geometry families and scopes use get_geography.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "pack_id": {"type": "string", "description": _pack_id_description()},
                    "detail": {"type": "string", "enum": ["summary", "full"],
                               "description": "Roster only. Large rosters default to summary. Omit when selecting a source, search, metrics or indexed_admin1."},
                    "indexed_admin1": {
                        "description": "List this POWER pack's Global Admin 1 IDs. Accepts an ISO3 country string, an object, or the same object encoded as JSON.",
                        "anyOf": [
                            {"type": "string", "minLength": 3, "maxLength": 1024},
                            {"type": "object", "properties": {
                                "country": {"type": "string", "pattern": "^[A-Z]{3}$"},
                                "offset": {"type": "integer", "minimum": 0},
                                "limit": {"type": "integer", "minimum": 1, "maximum": 300},
                            }, "required": ["country"], "additionalProperties": False},
                        ],
                    },
                    "source_id": {
                        "type": "string", "minLength": 1,
                        "description": "Optional. One source_id from this pack's sources list. Returns every metric in that source with name, unit, years, and aggregation, plus the source's filterable fields, sortable fields, and time field.",
                    },
                    "search": {
                        "type": "string", "minLength": 2, "maxLength": 100,
                        "description": "Optional. Search metric IDs, names, keywords, descriptions and indexed profile headings with optional edition year. Direct metric matches rank first. Check matched_fields and next_step. For NASA POWER, admin1:MEX lists indexed Global Admin 1 IDs. To page, pass the search value from next_tool.",
                    },
                    "metrics": {
                        "type": "array", "minItems": 1, "maxItems": 10, "uniqueItems": True,
                        "items": {"type": "string", "minLength": 1},
                        "description": "Optional. Up to 10 exact metric ids from this pack. Returns full stored detail for each, including description, coverage by era, value statistics, and every source that holds it.",
                    },
                },
                "required": ["pack_id"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "get_geography",
            "title": "Inspect One Geography Family or Scope",
            "description": "Choose scope_id from get_catalog(catalog='geometry'). Use GLOBAL for worldwide Admin 0-2, MARINE for ocean families, or a listed ISO3 for a detailed country pack. Supply family_id alone to list its scopes or add it to narrow a scope. Use detail='full' for the complete source roster. Optional year selects the latest admitted edition at or before that year. This reads metadata without fetching shapes.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "family_id": {"type": "string", "minLength": 1},
                    "scope_id": {"type": "string", "minLength": 3, "description": "Published geometry scope only. A country can have GLOBAL coverage without its own ISO3 scope."},
                    "year": {"type": "integer", "minimum": 1, "maximum": 9999},
                    "detail": {"type": "string", "enum": ["summary", "full"]},
                },
                "anyOf": [{"required": ["family_id"]}, {"required": ["scope_id"]}],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "get_event",
            "title": "Get Event",
            "description": "Retrieve one exact disaster event. Pass the same pack_id used for get_data, its result's source_id, and one exact event_id from its row. The default returns event identity and core attributes without heavy shape columns. Request estimates for cited source values when available. Add relationships, affected_places, observations, or geometry only when needed. Invalid routing inputs return an error; the tool queries one declared event source once. Use get_pack to inspect published relationship families. Check event.value_states for explicit unknowns and missing fields. Never substitute zero.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "event_id": {"type": "string", "minLength": 1, "description": "Exact stable event_id returned by a disaster-pack get_data row."},
                    "pack_id": {"type": "string", "minLength": 1, "description": "Required disaster pack_id that returned this event_id from get_data. The tool never searches other packs."},
                    "source_id": {"type": "string", "minLength": 1, "description": "Required source_id from the same get_data result. Must identify one published event source in pack_id."},
                    "include": {
                        "type": "array",
                        "uniqueItems": True,
                        "items": {"type": "string", "enum": ["relationships", "affected_places", "observations", "geometry", "estimates"]},
                        "description": "Optional companion layers. Omit for the lightweight event summary. Geometry is never returned implicitly.",
                    },
                    "relationship_depth": {"type": "integer", "minimum": 1, "maximum": 2, "default": 1, "description": "Bounded cross-hazard traversal depth when relationships is included."},
                    "geometry_mode": {"type": "string", "enum": ["current", "timeline", "footprint_summary", "footprint"], "default": "current", "description": "With include=['geometry'], current returns the representative shape and timeline returns progression frames. Use footprint_summary for available layers and intensity band areas without polygons. Only request footprint for mapping. Full GeoJSON can be large. Tsunamis use runup observations."},
                    "footprint_basis": {"type": "string", "minLength": 1, "description": "For footprint mode, select one exact basis from footprint_summary. Omit for all layers up to limit. Not applicable to tsunami runup points."},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 500, "description": "Per-section row or feature limit. Omit to use the endpoint default. Including geometry lowers the cap (normally 25). A single polygon can still be large."},
                    "affected_places_offset": {"type": "integer", "minimum": 0, "default": 0, "description": "Start of the affected-place page. Pass next_offset from the previous affected_places result until it is null."},
                    "affected_country": {"type": "string", "pattern": "^[A-Za-z]{3}$", "description": "ISO3 filter for the affected_places layer only. Start at offset 0 when changing country. Country counts cover the whole event."},
                    "request_id": {"type": "string", "description": "Optional caller-supplied request id for tracing."},
                },
                "required": ["pack_id", "source_id", "event_id"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "resolve_point",
            "title": "Resolve Point(s) in One Scope",
            "description": "Resolve WGS84 coordinates with scope_id and either lat/lon or points. Example: scope_id='GLOBAL', lat=49.28, lon=-123.12. Family defaults to administrative except for scope_id='MARINE'. Use family='water_body' for named waters or family='maritime_zone' for maritime jurisdictions. For as_of ranges see get_tool_help or get_catalog(catalog='geometry'). Dated Admin results cover levels 0â€“3 and can include a handoff for deeper levels. For overlay dates inspect get_geography with scope_id and family_id. GLOBAL administrative can return a country-scope handoff. Family matches appear in family_result.matches.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "scope_id": {"type": "string", "minLength": 3, "description": "GLOBAL, MARINE, or one published ISO3 country. No automatic fallback into another scope."},
                    "family": {"type": "string", "pattern": "^[a-z][a-z0-9_]*$", "description": "Defaults to administrative for GLOBAL and country scopes. For MARINE select one published family such as water_body or maritime_zone. See get_geography for available families."},
                    "water_kind": {"type": "string", "enum": ["named", "zone"], "description": "Use only when get_tool_help reports a Marine split water-body layout that requires it."},
                    "lat": {"type": "number", "minimum": -90, "maximum": 90, "description": "Latitude in WGS84 decimal degrees."},
                    "lon": {"type": "number", "minimum": -180, "maximum": 180, "description": "Longitude in WGS84 decimal degrees."},
                    "points": {
                        "type": "array",
                        "minItems": 1,
                        "items": {
                            "type": "object",
                            "properties": {
                                "lat": {"type": "number", "minimum": -90, "maximum": 90},
                                "lon": {"type": "number", "minimum": -180, "maximum": 180},
                                "row_index": {"anyOf": [{"type": "integer"}, {"type": "string"}]},
                                "id": {"anyOf": [{"type": "integer"}, {"type": "string"}]},
                            },
                            "required": ["lat", "lon"],
                            "additionalProperties": False,
                        },
                        "description": "Bounded WGS84 point array. Use top-level lat/lon instead for one point.",
                    },
                    "as_of": {"type": "string", "format": "date", "description": "Optional YYYY-MM-DD date within the selected country or family coverage. See get_tool_help for Admin source years and get_geography with scope_id and family_id for overlay windows. Omit for the current layout."},
                    "batch_id": {"type": "string", "description": "Optional caller-supplied batch id echoed for point arrays."},
                    "request_id": {"type": "string", "description": "Optional caller-supplied request id for tracing."},
                },
                "required": ["scope_id"],
                "if": {"properties": {"scope_id": {"pattern": "^[Mm][Aa][Rr][Ii][Nn][Ee]$"}}},
                "then": {"required": ["family"]},
                "oneOf": [
                    {"required": ["lat", "lon"], "not": {"required": ["points"]}},
                    {"required": ["points"], "not": {"anyOf": [{"required": ["lat"]}, {"required": ["lon"]}]}},
                ],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "resolve_bbox",
            "title": "Resolve Map Viewport",
            "description": "Compare one non-wrapping rectangular WGS84 viewport in one scope. Omit scope_id for Global GeoBoundaries Admin 0-2, or choose one country for its Admin 0-3 geometry. Set family to one supported country family such as postal_area for USA ZIPs. Explicit family queries return matches ranked by viewport coverage. Administrative releases with a temporal index accept as_of. Large views may require zooming in. get_tool_help lists country scopes and available families.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "scope_id": {"type": "string", "minLength": 3, "default": "GLOBAL", "description": "GLOBAL (default) or one published ISO3 country. No automatic cross-scope routing."},
                    "family": {"type": "string", "pattern": "^[a-z][a-z0-9_]*$", "default": "administrative", "description": "One family with a selected viewport route in the requested scope."},
                    "as_of": {"type": "string", "format": "date", "description": "Optional YYYY-MM-DD date for a country Admin 0-3 Detail viewport; omit for the latest admitted layout."},
                    "corners": {
                        "type": "array", "minItems": 4, "maxItems": 4,
                        "items": {"type": "object", "properties": {
                            "lat": {"type": "number", "minimum": -85, "maximum": 85},
                            "lon": {"type": "number", "minimum": -180, "maximum": 180}},
                            "required": ["lat", "lon"], "additionalProperties": False},
                        "description": "Four distinct corners of one axis-aligned rectangle; no antimeridian crossing."},
                    "request_id": {"type": "string", "description": "Optional caller-supplied tracing ID."},
                },
                "required": ["corners"], "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "resolve_deep_bbox",
            "title": "Resolve Map Viewport (Deep)",
            "description": "Compare a viewport with one country administrative partition through Admin 6. Supply the deep_scope_loc_id from an administrative resolve_bbox as shallow_loc_id and reuse the four WGS84 corners. For a ZIP, district, weather zone or another non-admin family, call resolve_bbox with the desired family. Optional as_of selects historical Admin Detail where a deep temporal index is published. Broad views may require zooming in.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "corners": {
                        "type": "array", "minItems": 4, "maxItems": 4,
                        "items": {"type": "object", "properties": {
                            "lat": {"type": "number", "minimum": -85, "maximum": 85},
                            "lon": {"type": "number", "minimum": -180, "maximum": 180}},
                            "required": ["lat", "lon"], "additionalProperties": False},
                        "description": "Four distinct corners of one axis-aligned rectangle; no antimeridian crossing."},
                    "shallow_loc_id": {"type": "string", "minLength": 5,
                                       "description": "Use deep_scope_loc_id from the shallow result for a direct country-only read; its Admin 1 owner selects one deep partition."},
                    "as_of": {"type": "string", "format": "date", "description": "Optional YYYY-MM-DD date for selected historical Admin 1-5 Detail geometry; omit for the latest admitted layout."},
                    "request_id": {"type": "string", "description": "Optional caller-supplied tracing ID."},
                },
                "required": ["corners", "shallow_loc_id"], "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "resolve_deep_point",
            "title": "Resolve Point(s) (Deep)",
            "description": "Second-pass containment after resolve_point. Pass its deep_scope_loc_id (the Admin 1 ID) as shallow_loc_id, the original WGS84 point or a bounded point array in that partition, and one family from the geometry catalog. family defaults to administrative. Shape-backed families use direct containment.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "lat": {"type": "number", "minimum": -90, "maximum": 90, "description": "Latitude in WGS84 decimal degrees."},
                    "lon": {"type": "number", "minimum": -180, "maximum": 180, "description": "Longitude in WGS84 decimal degrees."},
                    "points": {
                        "type": "array",
                        "minItems": 1,
                        "items": {
                            "type": "object",
                            "properties": {
                                "lat": {"type": "number", "minimum": -90, "maximum": 90},
                                "lon": {"type": "number", "minimum": -180, "maximum": 180},
                                "row_index": {"anyOf": [{"type": "integer"}, {"type": "string"}]},
                                "id": {"anyOf": [{"type": "integer"}, {"type": "string"}]},
                            },
                            "required": ["lat", "lon"],
                            "additionalProperties": False,
                        },
                        "description": "Points already known to fall within the supplied shallow_loc_id scope.",
                    },
                    "shallow_loc_id": {"type": "string", "minLength": 5, "description": "The Admin 1 deep_scope_loc_id returned by resolve_point, such as USA-MN."},
                    "as_of": {"type": "string", "format": "date", "description": "Optional YYYY-MM-DD date selecting a country administrative temporal point edition; omit for the latest layout."},
                    "target_admin_level": {"anyOf": [{"type": "string"}, {"type": "integer"}], "description": "Optional exact Admin 4-6 level. Omit for the deepest available match."},
                    "family": {"type": "string", "pattern": "^[a-z0-9_]+$", "default": "administrative", "description": "Defaults to administrative. Choose a country family such as postal_area or watershed. For ocean points use resolve_point with scope_id='MARINE' and family='water_body' or 'maritime_zone'."},
                    "batch_id": {"type": "string", "description": "Optional caller-supplied batch id echoed for point arrays."},
                    "request_id": {"type": "string", "description": "Optional caller-supplied request id for tracing."},
                },
                "required": ["shallow_loc_id"],
                "oneOf": [
                    {"required": ["lat", "lon"], "not": {"required": ["points"]}},
                    {"required": ["points"], "not": {"anyOf": [{"required": ["lat"]}, {"required": ["lon"]}]}},
                ],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "get_loc_id_info",
            "title": "Inspect Direct loc_id Connections",
            "description": "Look up one known loc_id or up to 10 loc_ids within the same country or reference scope in the selected reference graph. Group international batches by owning scope. Each result includes identity and up to 50 directly recorded logical connections. Matching measured overlaps across editions share one connection with overlap_editions. For places and postal areas, the ranked all view shows overlays before deep Admin overlaps. A measured full county overlap may appear in contained_in separately from the strict parent_id. Matched standard/daylight variants retain both loc_ids in time_zone_variants; repeated child edition lists may use edition_evidence_ref. Use connection_group to select parent, children, or overlaps, and set connection_family to filter the other endpoint, such as admin_2, postal_area, or weather_zone. Continue with next_connection_offset and keep both filters and min_overlap_share unchanged between pages. This tool reads recorded graph evidence and does not expand descendants or read shapes. No payment required.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "loc_id": {"type": "string", "description": "DaedalMap loc_id, e.g. 'USA-CA'."},
                    "loc_ids": {"type": "array", "minItems": 1, "maxItems": 10, "items": {"type": "string"}, "description": "Up to 10 known loc_ids within the same country or reference scope, including a stack from one scoped resolve_point call. Group international identifiers by country or reference scope and submit separate calls; mixed-scope batches can be slow or time out."},
                    "batch_id": {"type": "string", "description": "Optional caller-supplied batch id for tracing."},
                    "request_id": {"type": "string", "description": "Optional caller-supplied request id for tracing."},
                    "connection_group": {"type": "string", "enum": ["all", "parent", "children", "overlaps"], "default": "all", "description": "Choose one kind of direct connection; all keeps the mixed page. Use the same choice on every page."},
                    "connection_family": {"type": "string", "pattern": "^[a-z][a-z0-9_]{0,79}$", "description": "Filter the other endpoint by its graph family, such as postal_area, weather_zone or admin_2. Use global_country_admin with connection_group=overlaps for published Global-to-country Admin 2 area relationships. Use marine_country with overlaps for named water contacts in either direction. Optional as_of selects an annual country edition against static waters. Omit min_overlap_share. Reuse this filter for every page."},
                    "as_of": {"type": "string", "format": "date", "description": "Use the declared connection windows for this date. Omit to use current electoral relationships. Reuse the date on every page."},
                    "connection_offset": {"anyOf": [{"type": "integer", "minimum": 0, "maximum": 10000}, {"type": "string", "pattern": "^(0|[1-9][0-9]{0,4}|10000)$"}], "default": 0, "description": "Start of the next 50-connection page. Pass next_connection_offset from the previous response as an integer or decimal string; omit for the first page."},
                    "min_overlap_share": {"anyOf": [{"type": "number", "minimum": 0, "maximum": 1}, {"type": "string", "pattern": "^(?:0(?:\\.[0-9]+)?|1(?:\\.0+)?|\\.[0-9]+)$"}], "default": 0, "description": "Optional minimum measured overlap as a fraction of the queried place (for example 0.001 hides overlaps covering less than 0.1% of it). A decimal string is accepted for clients with cached schemas. Strict parent and child links and overlaps lacking a measured share remain visible. Use the same value on every page."},
                },
                "oneOf": [
                    {"required": ["loc_id"]},
                    {"required": ["loc_ids"]},
                ],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "identify_dataset_geography",
            "title": "Choose Geography Columns From a Dataset",
            "description": "Fast structural column selector: pass bounded named columns to find recognized geography headers or latitude/longitude pairs. It does not infer a country, level, or identifier system, open country indexes, or validate values. If more than one column is plausible, select one; then call identify_reference_system with the selected identifier column and one country_scope. No payment required.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "columns": {
                        "type": "array",
                        "minItems": 1,
                        "maxItems": 64,
                        "items": {
                            "type": "object",
                            "properties": {
                                "name": {"type": "string"},
                                "values": {"type": "array", "maxItems": 32, "items": {"type": "string"}},
                                "nonempty_count": {"type": "integer", "minimum": 0},
                            },
                            "required": ["name", "values"],
                            "additionalProperties": False,
                        },
                        "description": "Structurally filtered columns with deterministic representative scalar values. Do not pre-label their geographic system.",
                    },
                    "dataset_context": {
                        "type": "object",
                        "properties": {
                            "file_name": {"type": "string"},
                            "sheet_name": {"type": "string"},
                            "row_count": {"type": "integer", "minimum": 0},
                        },
                        "additionalProperties": False,
                    },
                    "country_scope": {"type": "string", "description": "Optional caller-declared ISO3 country, passed through to the selected column."},
                    "request_id": {"type": "string"},
                },
                "required": ["columns"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "identify_reference_system",
            "title": "Identify One Identifier Column's Reference System",
            "description": "Identify one selected identifier column within one required ISO3 country, GLOBAL, or MARINE scope. Pass bounded strings preserving leading zeros. It checks maintained identifier evidence, not dataset columns or polygons. Ambiguous systems stay unselected until expected.system is supplied. Use identify_dataset_geography first when the column is unknown. No payment required.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "identifier": {"type": "string", "description": "One geography identifier to inspect."},
                    "identifiers": {
                        "type": "array",
                        "minItems": 1,
                        "items": {"type": "string"},
                        "description": "A bounded representative identifier sample. Duplicate values are checked once. Values must be strings so leading zeros are preserved.",
                    },
                    "expected": {
                        "type": "object",
                        "properties": {
                            "system": {"type": "string", "description": "Caller-declared reference system, such as us_census_geoid, loc_id, zcta, or a catalog reference system. Supply it immediately when known, or after choosing an identification result."},
                            "geo_level": {"anyOf": [{"type": "string"}, {"type": "integer"}], "description": "Expected geography level, such as tract or admin_3."},
                            "vintage": {"type": "string", "description": "Expected source/reference vintage, such as 2020."},
                            "country_scope": {"type": "string", "description": "Expected ISO3 country scope."},
                        },
                        "additionalProperties": False,
                    },
                    "country_scope": {"type": "string", "description": "Required single ISO3 country, GLOBAL, or MARINE scope. Missing scope fails before identifier reads."},
                    "dataset_context": {
                        "type": "object",
                        "description": "Bounded, non-row dataset clues used to rank plausible interpretations without replacing exact identifier verification.",
                        "properties": {
                            "file_name": {"type": "string"},
                            "sheet_name": {"type": "string"},
                            "column_name": {"type": "string"},
                            "column_names": {"type": "array", "items": {"type": "string"}, "maxItems": 1000},
                            "row_geography": {"type": "string", "description": "Optional plain-language clue such as county, tract, or ZIP area."},
                            "local_format_match_rate": {"type": "number", "minimum": 0, "maximum": 1},
                        },
                        "additionalProperties": False,
                    },
                    "validation_scope": {"type": "string", "enum": ["sample", "all_distinct_identifiers"], "description": "Describes whether the bounded input is a sample or, only when it fits the identification cap, the complete distinct-key set. This tool validates every supplied identifier; create_conversion_job validates every row in the full dataset."},
                    "request_id": {"type": "string", "description": "Optional caller-supplied request id for tracing."},
                },
                "required": ["country_scope"],
                "anyOf": [
                    {"required": ["identifier"]},
                    {"required": ["identifiers"]},
                ],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "convert_reference",
            "title": "Convert Geographic Reference",
            "description": "Convert within one declared scope per call: iso3 is required and names one ISO3 country, GLOBAL, or MARINE. A batch uses one from_system, to_system, and crosswalk_id, with at most 25000 requested result rows. Convert X -> loc_id -> Y; omit to_system to enter the loc_id universe. For admin or city names use from_system admin_boundary with a country_hint inside the declared country. A published direct crosswalk uses one selected artifact; if the system pair has multiple artifacts, supply crosswalk_id from the typed ambiguity error. An exact miss ends on that artifact. Use get_geography when family or scope coverage is unknown. The tools/list access metadata states authored free, account, and paid item allowances; active operator policy may waive payment.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "from_system": {"type": "string", "description": "Input reference system, such as admin_boundary (admin and city names; admin_text and place_name are accepted aliases), un.m49 (country or area numbers under GLOBAL, e.g. 124 for Canada), zip, overlay_zcta, nws_fire, tribal, or loc_id."},
                    "value": {"type": "string", "description": "One identifier or place name. For countries use GLOBAL with admin_boundary and an English name, ISO3 or uppercase ISO2 code. For multiple names use items, for example [{\"value\":\"Ontario\"},{\"value\":\"Alberta\"}] with iso3 CAN and from_system admin_boundary."},
                    "to_system": {"type": "string", "default": "daedalmap.loc_id", "description": "Optional output reference system. Defaults to DaedalMap loc_id; provide zcta, nws_fire, overlay_nws_public_zone, overlay_tribal, admin_local, or another catalog system for any-to-any conversion."},
                    "items": {
                        "type": "array",
                        "minItems": 1,
                        "items": {
                            "type": "object",
                            "properties": {
                                "from_system": {"type": "string", "description": "Input reference system for this row. Defaults to top-level from_system when omitted."},
                                "value": {"type": "string", "description": "Identifier or name in the input system."},
                                "to_system": {"type": "string", "description": "Output reference system for this row. Defaults to top-level to_system when omitted."},
                                "iso3": {"type": "string", "description": "Optional repeat of the top-level scope; must match it. Split mixed countries or packs into separate calls."},
                                "target_admin_level": {"anyOf": [{"type": "string"}, {"type": "integer"}], "description": "Optional intermediate admin target level for this row."},
                                "relationship_vintage": {"type": "string", "description": "Optional relationship vintage for this row."},
                                "crosswalk_id": {"type": "string", "description": "Exact published crosswalk ID when the source/target system pair has multiple artifacts."},
                                "min_share": {"type": "number", "minimum": 0, "maximum": 1, "description": "Optional minimum overlap share threshold for this row."},
                                "limit": {"type": "integer", "minimum": 1, "maximum": 100, "description": "Maximum ranked output references for this row."},
                                "country_hint": {"type": "string", "description": "Optional country hint for admin/name resolution (USA), or a subdivision to search within (USA-OR). Names may also carry their parent: 'Washington County, Oregon'. Ambiguous names return candidates instead of a match."},
                                "admin_level_hint": {"type": "integer", "minimum": 0, "maximum": 6, "description": "Optional admin-level hint for admin/name resolution."},
                                "as_of": {"type": "string", "description": "ISO date or year used for time-bounded identities. For a code system held across source editions (from_system without a year), selects the edition in force on that date; omit for the current edition. Results report year_selection."},
                                "row_index": {"anyOf": [{"type": "integer"}, {"type": "string"}], "description": "Optional caller row identifier echoed in the result."},
                                "id": {"anyOf": [{"type": "integer"}, {"type": "string"}], "description": "Optional caller identifier echoed in the result."},
                            },
                            "required": ["value"],
                            "additionalProperties": False,
                        },
                        "description": "Reference conversions within one scope and one source/target/crosswalk route. Split mixed routes. Maximum requested item count times per-item limit is 25000.",
                    },
                    "iso3": {"type": "string", "minLength": 3, "description": "Required scope pack for the entire call: one ISO3 country, GLOBAL, or MARINE. Every item must stay within this scope."},
                    "target_admin_level": {"anyOf": [{"type": "string"}, {"type": "integer"}], "description": "Admin level used as the intermediate crosswalk target. Default admin_2."},
                    "relationship_vintage": {"type": "string", "description": "Optional source relationship vintage to require."},
                    "crosswalk_id": {"type": "string", "description": "Exact published crosswalk ID when the source/target system pair has multiple artifacts. A route ambiguity error lists valid IDs."},
                    "min_share": {"type": "number", "minimum": 0, "maximum": 1, "description": "Optional minimum overlap share threshold."},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 100, "description": "Maximum ranked output references to return. Default 10."},
                    "country_hint": {"type": "string", "description": "Optional country hint for admin/name resolution (USA), or a subdivision to search within (USA-OR). Names may also carry their parent: 'Washington County, Oregon'. Ambiguous names return candidates instead of a match."},
                    "admin_level_hint": {"type": "integer", "minimum": 0, "maximum": 6, "description": "Optional admin-level hint for admin/name resolution."},
                    "as_of": {"type": "string", "description": "ISO date or year used for time-bounded identities. For a code system held across source editions (from_system without a year), selects the edition in force on that date; omit for the current edition. Results report year_selection."},
                    "batch_id": {"type": "string", "description": "Optional caller-supplied batch id for tracing."},
                    "request_id": {"type": "string", "description": "Optional caller-supplied request id for tracing."},
                },
                "anyOf": [
                    {"required": ["iso3", "from_system", "value"]},
                    {"required": ["iso3", "items"]},
                ],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "compare_geographies",
            "title": "Compare Geographic Identities",
            "description": "Compare two known loc_ids using selected reference-graph identity and direct relationship evidence. Verified Admin ancestry can prove containment; a typed graph edge can prove only the relation it declares. An explicit negative edge or a verified same-edition county partition can establish no_overlap. Partition results report positive-area intersection; they do not evaluate shared boundary contact. Insufficient evidence returns unknown. This tool never reads polygons or computes shape intersections. Use an external identifier bridge before this call when the input is not a loc_id. No payment required.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "left_loc_id": {"type": "string", "minLength": 1, "description": "First DaedalMap loc_id."},
                    "right_loc_id": {"type": "string", "minLength": 1, "description": "Second DaedalMap loc_id."},
                    "as_of": {"type": "string", "description": "ISO date or year applied to both identities."},
                    "left_as_of": {"type": "string", "description": "Optional ISO date or year for the left identity; overrides as_of."},
                    "right_as_of": {"type": "string", "description": "Optional ISO date or year for the right identity; overrides as_of."},
                    "include_successors": {"type": "boolean", "description": "Include direct successors and present-day descendants for maintained historical identities. Default true."},
                    "items": {
                        "type": "array",
                        "minItems": 1,
                        "items": {
                            "type": "object",
                            "properties": {
                                "left_loc_id": {"type": "string", "minLength": 1},
                                "right_loc_id": {"type": "string", "minLength": 1},
                                "as_of": {"type": "string"},
                                "left_as_of": {"type": "string"},
                                "right_as_of": {"type": "string"},
                                "include_successors": {"type": "boolean"},
                                "row_index": {"anyOf": [{"type": "integer"}, {"type": "string"}]},
                                "id": {"anyOf": [{"type": "integer"}, {"type": "string"}]},
                            },
                            "required": ["left_loc_id", "right_loc_id"],
                            "additionalProperties": False,
                        },
                        "description": "Bounded geography pairs to compare in one call.",
                    },
                    "batch_id": {"type": "string", "description": "Optional caller-supplied batch id for tracing."},
                    "request_id": {"type": "string", "description": "Optional caller-supplied request id for tracing."},
                },
                "oneOf": [
                    {"required": ["left_loc_id", "right_loc_id"]},
                    {"required": ["items"]},
                ],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "get_shape",
            "title": "Retrieve Shapes for Known loc_ids",
            "description": "Shape lookup for exact existing loc_ids only. Disaster event IDs are not geographic IDs. The default returns shape availability, centroid, and bounding box; include_polygon=true adds GeoJSON coordinates. Obtain any descendant IDs before this call. Historical geometry is returned first and successors are never substituted automatically. When the selected release declares temporal Detail, omit time for its latest held source edition or select one with source_year/as_of. Legacy releases retain their existing current-shape behavior.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "loc_id": {"type": "string", "description": "DaedalMap loc_id from a selected geometry release, such as USA-CA-037 or USA-ZCTA-00601. Use the returned loc_id from resolve_point or convert_reference for Marine features."},
                    "loc_ids": {"type": "array", "minItems": 1, "uniqueItems": True, "items": {"type": "string"}, "description": "Exact DaedalMap loc_ids to fetch in one call. Default public cap is deployment-configurable and lower when include_polygon is true."},
                    "source_year": {"type": "integer", "description": "Optional exact publisher source edition year for a selected temporal Detail release."},
                    "as_of": {"type": "string", "description": "Optional ISO date YYYY-MM-DD selecting the latest held publisher source edition at or before that date, not a verified legal change date; cannot be combined with source_year."},
                    "include_polygon": {"type": "boolean", "description": "When true, include the full GeoJSON geometry. Default false."},
                    "batch_id": {"type": "string", "description": "Optional caller-supplied batch id for tracing."},
                    "request_id": {"type": "string", "description": "Optional caller-supplied request id for tracing."},
                },
                "oneOf": [
                    {"required": ["loc_id"]},
                    {"required": ["loc_ids"]},
                ],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "resolve_loc_id_scope",
            "title": "Resolve loc_id Scope",
            "description": "Strict hierarchy traversal. Given one stored parent loc_id and target admin level, returns descendants from that coherent parent chain. This is not the mixed-vintage latest-per-depth point resolver and must not bridge release seams. Use it before shape exports such as every county in a selected parent scope. No natural-language decoding is performed.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "parent_loc_id": {"type": "string", "description": "Parent DaedalMap loc_id, such as USA or CAN-BC."},
                    "admin_level": {"anyOf": [{"type": "string"}, {"type": "integer"}], "description": "Target level, such as admin_2, 2, county, or state."},
                    "scope": {
                        "type": "object",
                        "properties": {
                            "parent_loc_id": {"type": "string"},
                            "admin_level": {"anyOf": [{"type": "string"}, {"type": "integer"}]},
                            "bbox": {"anyOf": [{"type": "array", "items": {"type": "number"}, "minItems": 4, "maxItems": 4}, {"type": "string"}]},
                        },
                        "additionalProperties": False,
                    },
                    "bbox": {"anyOf": [{"type": "array", "items": {"type": "number"}, "minItems": 4, "maxItems": 4}, {"type": "string"}], "description": "Optional minLon,minLat,maxLon,maxLat filter."},
                    "limit": {"type": "integer", "minimum": 0, "maximum": 1000, "description": "Maximum rows to return inline. Counts are returned even when rows are truncated."},
                    "offset": {"type": "integer", "minimum": 0, "description": "Offset for preview paging."},
                    "count_only": {"type": "boolean", "description": "When true, return counts without loc_id rows."},
                    "request_id": {"type": "string", "description": "Optional caller-supplied request id for tracing."},
                },
                "anyOf": [
                    {"required": ["parent_loc_id", "admin_level"]},
                    {"required": ["scope"]},
                ],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "estimate_geometry_package",
            "title": "Estimate Geometry Package",
            "description": "Dry-run estimate for a selected geometry export: exact loc_id count, shape/vintage availability, bytes, delivery mode, citation requirements, and charge units. This estimates an export artifact, not a canonical DaedalMap geometry release bundle.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "loc_id": {"type": "string", "description": "Single loc_id to package."},
                    "loc_ids": {"type": "array", "items": {"type": "string"}, "description": "Explicit loc_ids to package."},
                    "scope": {
                        "type": "object",
                        "properties": {
                            "parent_loc_id": {"type": "string"},
                            "admin_level": {"anyOf": [{"type": "string"}, {"type": "integer"}]},
                            "bbox": {"anyOf": [{"type": "array", "items": {"type": "number"}, "minItems": 4, "maxItems": 4}, {"type": "string"}]},
                        },
                        "additionalProperties": False,
                    },
                    "format": {"type": "string", "enum": ["geojson", "geojson_gzip", "zip"], "description": "Implemented delivery format. Unsupported format names are rejected rather than silently returning another representation."},
                    "output_name": {"type": "string", "maxLength": 80, "description": "Optional safe base filename for the export."},
                    "include_polygon": {"type": "boolean", "description": "Estimate full shapes when true; metadata-only when false."},
                    "request_id": {"type": "string", "description": "Optional caller-supplied request id for tracing."},
                },
                "anyOf": [
                    {"required": ["loc_id"]},
                    {"required": ["loc_ids"]},
                    {"required": ["scope"]},
                ],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "create_geometry_export",
            "title": "Create Geometry Export",
            "description": "Creates a synchronous v0 geometry export from exact loc_ids or one strict scope as real GeoJSON, gzipped GeoJSON, or zipped GeoJSON. Hosted service default: 250 selected loc_ids, sized around a 10-20 second response budget and configurable by deployment. A direct local-runtime loopback caller has no service item cap. Use estimate_geometry_package or get_tool_help for the effective access lane.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "quote_id": {"type": "string", "description": "Quote id returned by estimate_geometry_package, when available."},
                    "loc_id": {"type": "string"},
                    "loc_ids": {"type": "array", "items": {"type": "string"}, "description": "Selected loc_ids. The default synchronous limit is 250; larger calls return a typed operational-limit response."},
                    "scope": {
                        "type": "object",
                        "properties": {
                            "parent_loc_id": {"type": "string"},
                            "admin_level": {"anyOf": [{"type": "string"}, {"type": "integer"}]},
                            "bbox": {"anyOf": [{"type": "array", "items": {"type": "number"}, "minItems": 4, "maxItems": 4}, {"type": "string"}]},
                        },
                        "additionalProperties": False,
                    },
                    "format": {"type": "string", "enum": ["geojson", "geojson_gzip", "zip"]},
                    "output_name": {"type": "string", "maxLength": 80},
                    "include_polygon": {"type": "boolean"},
                    "request_id": {"type": "string", "description": "Optional caller-supplied request id for tracing."},
                },
                "anyOf": [
                    {"required": ["loc_id"]},
                    {"required": ["loc_ids"]},
                    {"required": ["scope"]},
                ],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": False},
        },
        {
            "name": "estimate_conversion_job",
            "title": "Estimate loc_id Conversion Job",
            "description": "Free dry-run quote for uploaded or pasted user data conversion. Checks a fixed representative sample of up to 32 supplied rows through the real conversion resolver, then estimates total resolvable rows, output bytes, errors, and charge units. row_count is the full dataset size and is not replaced by the sample size. Conversion execution validates every submitted row and reports structured failures for unmatched keys. For a coordinate file, set geography_binding.mode to coordinates and send point_count (valid coordinate pairs counted locally), row_count, and request_id instead of items: no point is resolved, the quote is the ceiling for exactly those points, and resolve_point called with the same request_id reuses its quote_id. Quotes are maximums; execution charges only successfully resolved rows or points.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "from_system": {"type": "string", "description": "Input reference system for rows."},
                    "geography_binding": {
                        "type": "object",
                        "properties": {
                            "mode": {"type": "string", "enum": ["reference", "loc_id", "coordinates"]},
                            "system": {"type": "string", "description": "Declared identifier system. Used when from_system is omitted. Not used for mode coordinates."},
                            "geo_level": {"anyOf": [{"type": "string"}, {"type": "integer"}]},
                            "vintage": {"type": "string"},
                            "id_column": {"type": "string", "description": "Identifier-column name for future artifact inputs; inline items continue to use value."},
                            "country_scope": {"type": "string"},
                        },
                        "additionalProperties": False,
                        "description": "Known dataset-geography declaration. Identifier modes require system; the estimate verifies it against distinct identifiers and avoids point containment. Mode coordinates quotes point resolution from point_count.",
                    },
                    "to_system": {"type": "string", "description": "Optional output reference system. Omit to normalize to loc_id."},
                    "items": {"type": "array", "items": {"type": "object", "properties": {
                        "value": {"type": "string", "description": "Identifier value; keep as a string to preserve leading zeros."},
                        "data": {"type": "object", "maxProperties": 200, "additionalProperties": {"anyOf": [{"type": "string"}, {"type": "number"}, {"type": "integer"}, {"type": "boolean"}, {"type": "null"}]}, "description": "Original spreadsheet columns to preserve. Column names beginning daedalmap_ are reserved for generated output fields."},
                        "row_index": {"anyOf": [{"type": "integer"}, {"type": "string"}]},
                        "id": {"anyOf": [{"type": "integer"}, {"type": "string"}]},
                        "from_system": {"type": "string"}, "to_system": {"type": "string"}, "iso3": {"type": "string"},
                        "target_admin_level": {"anyOf": [{"type": "string"}, {"type": "integer"}]},
                        "relationship_vintage": {"type": "string"}, "min_share": {"type": "number", "minimum": 0, "maximum": 1},
                        "limit": {"type": "integer", "minimum": 1, "maximum": 100},
                    }, "required": ["value"], "additionalProperties": False}, "description": "Representative sample or full rows; the estimate resolves at most the first 32. Row-level fields may override top-level defaults."},
                    "row_count": {"type": "integer", "minimum": 0, "description": "Expected total row count when only a sample or artifact pointer is provided."},
                    "point_count": {"type": "integer", "minimum": 0, "description": "Coordinate mode only: rows with a valid latitude/longitude pair. The quote ceiling; blank or invalid rows are excluded and never charged."},
                    "batch_id": {"type": "string", "description": "Coordinate mode only: batch id the resolve_point run will send."},
                    "target_admin_level": {"anyOf": [{"type": "string"}, {"type": "integer"}]},
                    "iso3": {"type": "string"},
                    "relationship_vintage": {"type": "string"},
                    "min_share": {"type": "number", "minimum": 0, "maximum": 1},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 100},
                    "output_format": {"type": "string", "enum": ["json_rows", "csv", "jsonl", "parquet"], "description": "Enriched-row output format. CSV is spreadsheet-friendly; Parquet is compact and typed; JSON Lines is stream-friendly."},
                    "output_name": {"type": "string", "maxLength": 80, "description": "Optional safe base filename."},
                    "request_id": {"type": "string", "description": "Optional caller-supplied request id for tracing."},
                },
                "anyOf": [
                    {"required": ["from_system", "items"]},
                    {"required": ["from_system", "row_count"]},
                    {"required": ["geography_binding", "items"]},
                    {"required": ["geography_binding", "row_count"]},
                    {"required": ["geography_binding", "point_count", "request_id"]},
                ],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "create_conversion_job",
            "title": "Create loc_id Conversion Job",
            "description": "Creates a synchronous v0 user-data conversion job with preserved scalar fields and JSON rows, CSV, JSON Lines, or Parquet output. Hosted service default: 7,500 rows, tuned around a 10-20 second response budget. A direct local-runtime loopback caller has no service item cap; local machine resources are the boundary. Identifier deduplication keeps repeated geography keys efficient.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "quote_id": {"type": "string", "description": "Quote id returned by estimate_conversion_job, when available."},
                    "from_system": {"type": "string"},
                    "geography_binding": {
                        "type": "object",
                        "properties": {
                            "mode": {"type": "string", "enum": ["reference", "loc_id"]},
                            "system": {"type": "string"},
                            "geo_level": {"anyOf": [{"type": "string"}, {"type": "integer"}]},
                            "vintage": {"type": "string"},
                            "id_column": {"type": "string"},
                            "country_scope": {"type": "string"},
                        },
                        "required": ["system"],
                        "additionalProperties": False,
                    },
                    "to_system": {"type": "string", "description": "Optional output reference system. Omit to normalize to loc_id."},
                    "items": {"type": "array", "items": {"type": "object", "properties": {
                        "value": {"type": "string", "description": "Identifier value; keep as a string to preserve leading zeros."},
                        "data": {"type": "object", "maxProperties": 200, "additionalProperties": {"anyOf": [{"type": "string"}, {"type": "number"}, {"type": "integer"}, {"type": "boolean"}, {"type": "null"}]}, "description": "Original spreadsheet columns to preserve. Column names beginning daedalmap_ are reserved for generated output fields."},
                        "row_index": {"anyOf": [{"type": "integer"}, {"type": "string"}]},
                        "id": {"anyOf": [{"type": "integer"}, {"type": "string"}]},
                        "from_system": {"type": "string"}, "to_system": {"type": "string"}, "iso3": {"type": "string"},
                        "target_admin_level": {"anyOf": [{"type": "string"}, {"type": "integer"}]},
                        "relationship_vintage": {"type": "string"}, "min_share": {"type": "number", "minimum": 0, "maximum": 1},
                        "limit": {"type": "integer", "minimum": 1, "maximum": 100},
                    }, "required": ["value"], "additionalProperties": False}, "description": "Rows to convert; row-level fields may override top-level defaults."},
                    "target_admin_level": {"anyOf": [{"type": "string"}, {"type": "integer"}]},
                    "iso3": {"type": "string"},
                    "relationship_vintage": {"type": "string"},
                    "min_share": {"type": "number", "minimum": 0, "maximum": 1},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 100},
                    "output_format": {"type": "string", "enum": ["json_rows", "csv", "jsonl", "parquet"]},
                    "output_name": {"type": "string", "maxLength": 80},
                    "request_id": {"type": "string", "description": "Optional caller-supplied request id for tracing."},
                },
                "required": ["items"],
                "anyOf": [
                    {"required": ["from_system"]},
                    {"required": ["geography_binding"]},
                ],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": False},
        },
        {
            "name": "get_job_status",
            "title": "Get Geometry Job Status",
            "description": "Retrieves a completed bounded v0 geometry export or conversion job by job_id. The current public contract creates completed inline jobs only; durable queued jobs and downloadable artifact links remain a future Custom Data Builder capability.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "job_id": {"type": "string", "description": "Job id returned by create_geometry_export or create_conversion_job."},
                    "request_id": {"type": "string", "description": "Optional caller-supplied request id for tracing."},
                },
                "required": ["job_id"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "get_live_earthquake_events",
            "title": "Get Live Earthquake Events",
            "description": "Free live wrapper. Calls the USGS FDSN API for recent preliminary earthquake events normalized to DaedalMap event fields. Use this only when the caller explicitly wants live/preliminary upstream results or needs a very recent window not yet present in the published canonical earthquake lane. This is not the enriched canonical history lane.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "request_id": {"type": "string", "description": "Optional caller-supplied request id for tracing."},
                    "hours": {"type": "integer", "minimum": 1, "maximum": 168, "description": "Recent lookback window in hours. Ignored when start_time is provided."},
                    "start_time": {"type": "string", "description": "Optional inclusive ISO-8601 start datetime."},
                    "end_time": {"type": "string", "description": "Optional exclusive-ish ISO-8601 end datetime. Defaults to now."},
                    "min_magnitude": {"type": "number", "description": "Minimum earthquake magnitude. Defaults to 2.5."},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 500, "description": "Maximum live rows to return."},
                    "orderby": {"type": "string", "enum": ["time", "time-asc", "magnitude", "magnitude-asc"], "description": "USGS result ordering."},
                    "min_latitude": {"type": "number", "description": "Optional bounding box minimum latitude."},
                    "max_latitude": {"type": "number", "description": "Optional bounding box maximum latitude."},
                    "min_longitude": {"type": "number", "description": "Optional bounding box minimum longitude."},
                    "max_longitude": {"type": "number", "description": "Optional bounding box maximum longitude."},
                },
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "get_live_volcano_events",
            "title": "Get Live Volcano Events",
            "description": "Free live wrapper. Calls the Smithsonian/GVP WFS for recent preliminary volcanic eruption updates normalized to DaedalMap event fields. This is not the enriched canonical history lane.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "request_id": {"type": "string", "description": "Optional caller-supplied request id for tracing."},
                    "days": {"type": "integer", "minimum": 1, "maximum": 730, "description": "Recent lookback window in days. Ignored when start_time is provided."},
                    "start_time": {"type": "string", "description": "Optional inclusive ISO-8601 start datetime or date."},
                    "end_time": {"type": "string", "description": "Optional inclusive ISO-8601 end datetime or date. Defaults to now."},
                    "min_vei": {"type": "number", "description": "Optional minimum Volcanic Explosivity Index."},
                    "ongoing_only": {"type": "boolean", "description": "When true, only return eruptions marked continuing by GVP."},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 500, "description": "Maximum live rows to return."},
                    "orderby": {"type": "string", "enum": ["time", "time-asc", "vei", "vei-asc"], "description": "Result ordering."},
                },
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "get_data",
            "title": "Get Data",
            "description": "The single workhorse for published data-pack rows inside the loc_id universe. After get_pack, pass its pack_id, exact metric ids, structured filters, sort, and row limit. For a multi-source pack, source_id may select one source returned by get_pack; it must belong to the supplied pack_id. filters.region_ids accepts canonical loc_ids; an administrative parent such as USA-TX matches descendant rows at the pack's published geography grain. Disaster event rows report which requested region_ids matched while keeping the original loc_id. Disaster measurements preserve numeric zero. Check value_states for unknown (explicit source marker) or missing (no supplied value). Both can have null values. Source codes keep their original meaning. Where get_pack lists estimate_fields, rank by the primary metric. Filter _max for any reported estimate above a threshold or _min for all reported estimates above it. These are published estimates, not confidence limits. Compare filters may reference other published metrics in the selected source. For disaster event rows, pass the same pack_id, result's source_id, and one row's exact event_id to get_event. Use resolution/onboarding tools before get_data when the input is coordinates, outside codes, names, or an unidentified user column. Geometry tool families use their focused next_step tools instead of this row-query contract.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "request_id": {"type": "string", "description": "Optional caller-supplied request id for tracing and idempotency."},
                    "pack_id": {"type": "string", "minLength": 1, "description": _pack_id_description()},
                    "source_id": {"type": "string", "minLength": 1, "description": "Optional exact source_id returned by get_pack for this pack. Use it to select event versus aggregate rows when they share a metric."},
                    "metrics": {"type": "array", "minItems": 1, "uniqueItems": True, "items": {"type": "string", "minLength": 1}, "description": "Choose numeric or text field IDs from one source per call. Check get_pack for supported operations. Split other sources into separate get_data calls. On event sources request event_count alone for a filtered total before pagination. For an event list request a source measurement. row_count counts returned rows."},
                    "filters": _data_filters_schema(),
                    "sort": _data_sort_schema(),
                    "limit": {"type": "integer", "minimum": 1, "maximum": 500, "description": "Maximum rows or file/cell references per page. This does not reduce upstream climate work or the size of provider files."},
                    "offset": {"type": "integer", "minimum": 0, "maximum": 10000, "description": "Hosted pages are bounded samples. Use only a returned next_offset with the same filters and sort. Stop when it is null. For bulk analysis, use local tools with an eligible installed pack."},
                    "output": {
                        "type": "object",
                        "properties": {
                            "format": {"type": "string", "enum": ["rows"], "default": "rows"},
                            "include_provenance": {"type": "boolean", "default": False},
                        },
                        "additionalProperties": False,
                        "description": "Optional response controls. v1 supports rows only.",
                    },
                },
                "required": ["pack_id", "metrics", "filters"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
    ]
    from contracts.mcp_tool_help import TOOL_GUIDANCE
    from copy import deepcopy

    for definition in definitions:
        examples = TOOL_GUIDANCE.get(definition["name"], {}).get("examples")
        if examples:
            definition["inputSchema"].setdefault(
                "examples", deepcopy(examples if definition["name"] in {"get_event", "get_shape"} else examples[:1])
            )
    return [
        decorate_shared_help_definition(
            decorate_bridge_tool_definition(decorate_geometry_tool_definition(decorate_data_tool_definition(definition)))
        )
        for definition in definitions
        if include_paused or str(definition.get("name") or "") not in PAUSED_PUBLIC_TOOL_NAMES
    ]
