"""Formulaic publication contract for the public data-tool universe.

Geometry tools intentionally remain outside this module because their richer,
tool-specific result shapes are owned by ``contracts.mcp_geometry_contract``.
Both universes share the same access, help, and typed-error conventions.
"""

from __future__ import annotations

from copy import deepcopy
from typing import Any

from contracts.mcp_retry import FAILURE_ADVICE, retry_advice
from contracts.tool_access import (
    tool_account_item_limit,
    tool_capability_id,
    tool_family,
    tool_free_item_limit,
    tool_meter,
    tool_paid_item_limit,
    tool_price_micro_usd,
    tool_pricing,
    tool_pricing_version,
)


DATA_DISCOVERY_TOOL_IDS = frozenset({"get_catalog", "get_pack", "get_geography"})
DATA_QUERY_TOOL_IDS = frozenset({
    "get_data",
})
DATA_LIVE_TOOL_IDS = frozenset({"get_live_earthquake_events", "get_live_volcano_events"})
DATA_RELATIONSHIP_TOOL_IDS = frozenset({
    "get_event",
})
DATA_TOOL_IDS = frozenset().union(
    DATA_DISCOVERY_TOOL_IDS,
    DATA_QUERY_TOOL_IDS,
    DATA_LIVE_TOOL_IDS,
    DATA_RELATIONSHIP_TOOL_IDS,
)

DATA_TOOL_DESCRIPTIONS = {
    "get_catalog": "Use catalog='data' for pack IDs and current hosted_access by operation, or catalog='geometry' for family and scope IDs. Filter data by topic, country, loc_id, geographic_level, start, end or delivery. Example: country=USA, geographic_level=3, topic=population. Coverage describes candidates. The response includes a complete catalog download URL. Use get_pack for data or get_geography for geometry.",
    "get_pack": "Use pack_id from get_catalog to list sources and hosted_access. Large rosters are summarized. Use detail='full' for all fields or choose one selector. Use source_id for field types and operations, search for keywords or profile headings, metrics for up to 10 IDs, or indexed_admin1 for NASA POWER.",
    "get_geography": "Choose scope_id from get_catalog(catalog='geometry'). Use GLOBAL for worldwide Admin 0-2, MARINE for ocean families, or a listed ISO3 for a detailed country pack. Supply family_id alone to list its scopes or add it to narrow a scope. Use detail='full' for the complete source roster. Optional year selects the latest admitted edition no later than that year when an edition index is available.",
    "get_data": "Supply pack_id, metrics and filters for one source per call. Split metrics across sources into separate calls. Check get_pack(pack_id, source_id) for filterable_fields and sortable_fields. Use exact metrics, loc_id-based region filters, time/metric filters, sorting, and a row limit. For query_mode=remote_fetch, read rows. For remote_handoff, no observations were retrieved. Follow next_step at the provider. GlobalBuildingAtlas always returns file links. For climate requests, narrow the selection to reduce provider work. For disasters, request a measurement for event rows. For top or bottom events, use a time range, one numeric metric, sort by that metric and limit up to 10. Check warnings before using parent totals. Pass pack_id, source_id and one event_id to get_event for details or map layers. A parent administrative loc_id selects matching descendant rows at the pack's published grain. Call get_pack first. Geometry families use their focused next-step tools.",
    "get_live_earthquake_events": "Fetch recent preliminary USGS earthquake events in the shared data-result shape. Use get_data with pack_id='earthquakes' for canonical enriched history.",
    "get_live_volcano_events": "Fetch recent preliminary Smithsonian/GVP eruption updates in the shared data-result shape. Use get_data with pack_id='volcanoes' for canonical history.",
    "get_event": "Copy pack_id, source_id and one exact event_id from get_data. Omit include for core facts. Request affected_places, relationships or observations as needed. For maps use include=['geometry'] with geometry_mode=footprint_summary first. Then use footprint with footprint_basis copied from geometry.layers[].basis to fetch GeoJSON. Tsunamis return runup points.",
}

_ERROR_PROPERTY = {
    "type": "object",
    "properties": {
        "code": {"type": "string"},
        "message": {"type": "string"},
        "details": {"type": "object"},
        "retry_hint": {"type": "string"},
    },
    "required": ["code", "message"],
    "additionalProperties": True,
}

_NEXT_STEP_PROPERTY = {
    "type": "object",
    "properties": {
        "action": {"type": "string"},
        "url": {"type": "string"},
        "tool": {"type": "string"},
        "arguments": {"type": "object"},
    },
    "anyOf": [{"required": ["action"]}, {"required": ["tool"]}],
    "additionalProperties": True,
}

_COMMON_PROPERTIES: dict[str, Any] = {
    "request_id": {"type": ["string", "null"]},
    "error": _ERROR_PROPERTY,
    "reason": {"type": "string"},
    "next_step": _NEXT_STEP_PROPERTY,
    "warnings": {"type": "array", "items": {"type": "object"}},
    "guidance": {"type": "object"},
    "clarification": {"type": "object"},
    "provenance": {"type": "object"},
}


def _result_schema(*, success_required: list[str], properties: dict[str, Any]) -> dict[str, Any]:
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {**deepcopy(_COMMON_PROPERTIES), **deepcopy(properties)},
        "anyOf": [
            {"required": list(success_required)},
            {"required": ["error"]},
        ],
        "additionalProperties": True,
    }


def data_tool_output_schema(tool_name: str) -> dict[str, Any] | None:
    name = str(tool_name or "").strip()
    if name in DATA_QUERY_TOOL_IDS | DATA_LIVE_TOOL_IDS:
        return _result_schema(
            success_required=["source_id", "row_count", "rows"],
            properties={
                "capability_id": {"type": "string"},
                "pack_id": {"type": "string"},
                "source_id": {"type": "string"},
                "query_mode": {"type": "string"},
                "execution_type": {"type": "string", "description": "Primary provider operation. Check query_mode for this request."},
                "result_kind": {"type": "string", "description": "Rows, files or cells. File and cell results are in next_step.items."},
                "item_count": {"type": "integer", "minimum": 0},
                "total_items": {"type": "integer", "minimum": 0},
                "access_mode": {"type": "string"},
                "access_label": {"type": "string"},
                "api_status": {"type": "string"},
                "region_id_bindings": {
                    "type": "object", "additionalProperties": {"type": "string"},
                    "description": "Translated request loc_ids mapped to the indexed boundaries used. Rows retain the requested loc_ids.",
                },
                "filters_applied": {"type": "object"},
                "point_areas": {
                    "type": "array", "description": "NWS point search areas used for direct alert targets. "
                    "Current boundaries may differ from those in force during a historical alert.",
                    "items": {"type": "object", "properties": {
                        "kind": {"enum": ["county", "forecast_zone"]},
                        "loc_id": {"type": "string"},
                        "boundary_basis": {"enum": ["dated_edition", "current_boundary_comparison"]},
                    }},
                },
                "sort": {"type": "array"},
                "limit": {"type": "integer"},
                "row_count": {"type": "integer", "minimum": 0},
                "truncated": {"type": "boolean"},
                "rows": {"type": "array", "items": {"type": "object"}},
            },
        )
    if name == "get_catalog":
        return _result_schema(
            success_required=["catalog"],
            properties={
                "catalog": {"type": "string", "enum": ["data", "geometry"]},
                "detail": {"type": "string", "enum": ["lite", "full", "download"]},
                "catalog_version": {"type": "string"},
                "generated_at": {"type": ["string", "null"]},
                "pack_count": {"type": "integer", "minimum": 0},
                "packs": {"type": "array", "items": {"type": "object", "properties": {
                    "pack_id": {"type": "string"},
                    "delivery": {"enum": ["stored", "remote"]},
                    "hosted_access": {"type": "object", "description": "Current operation pricing and free endpoint limits. License terms are separate."},
                    "join": {"type": "object", "properties": {"method": {"enum": [
                        "direct", "verified_alias", "descendants", "crosswalk_required", "unverified"]}}},
                }}},
                "uncertain_pack_ids": {"type": "array", "items": {"type": "string"}},
                "families": {"type": "array", "items": {"type": "object"}},
                "scopes": {"type": "array", "items": {"type": "object"}},
                "uncertain_packs": {"type": "array", "items": {"type": "object"}},
                "uncertain_count": {"type": "integer", "minimum": 0},
                "excluded_count": {"type": "integer", "minimum": 0},
                "result_status": {"type": "string"},
                "resolved_query": {"type": "object"},
                "tool_families": {"type": "array", "items": {"type": "object"}},
                "download_url": {"type": "string"},
            },
        )
    if name == "get_pack":
        return _result_schema(
            success_required=["catalog", "pack_id", "detail"],
            properties={
                "catalog": {"type": "string", "enum": ["data"]},
                "pack_id": {"type": "string"},
                "detail": {"type": "string", "enum": ["lite", "full", "download", "summary", "sources", "source_metrics", "metric_detail", "metric_search", "indexed_admin1"]},
                "field_counts": {"type": "object"},
                "profile_matches": {"type": "array", "items": {"type": "object"}},
                "filter_matches": {"type": "array", "items": {"type": "object"}},
                "filter_match_count": {"type": "integer", "minimum": 0},
                "filter_hint": {"type": "string"},
                "profile_match_count": {"type": "integer", "minimum": 0},
                "profile_fields": {"type": "array", "items": {"type": "object"}},
                "hosted_access": {"type": "object"},
                "access_mode": {"type": "string"},
                "access_label": {"type": "string"},
                "remote_access": {"type": "object"},
                "sources": {"type": "array", "items": {"type": "object"}},
                "material_policy": {"type": "object"},
                "download_url": {"type": "string"},
                "full_call": {"type": "object"},
                "download_call": {"type": "object"},
            },
        )
    if name == "get_geography":
        return _result_schema(
            success_required=["catalog", "coverage"],
            properties={
                "catalog": {"type": "string", "enum": ["geometry"]},
                "family_id": {"type": ["string", "null"]},
                "scope_id": {"type": ["string", "null"]},
                "requested_year": {"type": ["integer", "null"]},
                "coverage": {"type": "array", "items": {"type": "object"}},
                "admin_spine": {"type": "object"},
            },
        )
    if name in DATA_RELATIONSHIP_TOOL_IDS:
        return _result_schema(
            success_required=["event_id", "pack_id", "event"],
            properties={
                "event_id": {"type": "string"},
                "pack_id": {"type": "string"},
                "source_id": {"type": "string"},
                "event_type": {"type": "string"},
                "schema_class": {"type": "string"},
                "event": {"type": "object"},
                "available": {"type": "object"},
                "included": {"type": "array", "items": {"type": "string"}},
                "relationships": {"type": "object"},
                "affected_places": {"type": "object"},
                "observations": {"type": "object"},
                "geometry": {"type": "object", "description": "Check kind and truncated. A footprint_summary lists layers without coordinates. A runup_summary counts returned points. A footprint contains GeoJSON. A kind of none means unavailable for this selection."},
                "next_steps": {"type": "object"},
            },
        )
    return None


def data_tool_publication_meta(tool_name: str) -> dict[str, Any] | None:
    name = str(tool_name or "").strip()
    if name not in DATA_TOOL_IDS:
        return None
    pricing = tool_pricing(name)
    limits = {
        "free": tool_free_item_limit(name),
        "account": tool_account_item_limit(name),
        "paid": tool_paid_item_limit(name),
    }
    access: dict[str, Any] = {
        "contract_version": "1.0.0",
        "capability_id": tool_capability_id(name),
        "family": tool_family(name),
        "pricing": pricing,
        "limits": {key: value for key, value in limits.items() if value is not None},
        "help": {"tool": "get_tool_help", "arguments": {"tool_name": name}},
    }
    if pricing == "by_pack":
        access["pricing_authority"] = {"tool": "get_catalog", "field": "packs[].material_policy"}
    else:
        access["meter"] = tool_meter(name)
        access["pricing_version"] = tool_pricing_version(name)
        access["price_micro_usd"] = tool_price_micro_usd(name)
    if name in DATA_DISCOVERY_TOOL_IDS:
        result_family = "catalog"
        input_family = "catalog_selector" if name == "get_catalog" else "geography_selector" if name == "get_geography" else "pack_selector"
    elif name in DATA_QUERY_TOOL_IDS | DATA_LIVE_TOOL_IDS:
        result_family = "rows"
        input_family = "structured_query" if name in DATA_QUERY_TOOL_IDS else "live_window"
    else:
        result_family = "relationships"
        input_family = "exact_event"
    return {
        "com.daedalmap/access": access,
        "com.daedalmap/data-contract": {
            "contract_version": "1.0.0",
            "input_family": input_family,
            "result_family": result_family,
            "canonical_help_tool": "get_tool_help",
        },
    }


def decorate_data_tool_definition(definition: dict[str, Any]) -> dict[str, Any]:
    """Attach the shared data publication contract without touching geometry."""
    name = str(definition.get("name") or "").strip()
    if name not in DATA_TOOL_IDS:
        return definition
    decorated = deepcopy(definition)
    decorated["description"] = DATA_TOOL_DESCRIPTIONS[name]
    decorated["outputSchema"] = data_tool_output_schema(name)
    decorated["annotations"] = {
        **(decorated.get("annotations") if isinstance(decorated.get("annotations"), dict) else {}),
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": name in DATA_LIVE_TOOL_IDS,
    }
    decorated["_meta"] = {
        **(decorated.get("_meta") if isinstance(decorated.get("_meta"), dict) else {}),
        **(data_tool_publication_meta(name) or {}),
    }
    return decorated


def decorate_shared_help_definition(definition: dict[str, Any]) -> dict[str, Any]:
    """Publish the free help convention that sits above both universes."""
    if str(definition.get("name") or "").strip() != "get_tool_help":
        return definition
    decorated = deepcopy(definition)
    decorated["description"] = (
        "Call with {} for a task overview, topic for a workflow, or tool_name for the exact "
        "contract of a tool on this endpoint."
    )
    decorated["outputSchema"] = _result_schema(
        success_required=["ok", "tool_name"],
        properties={
            "ok": {"type": "boolean"},
            "tool_name": {"type": "string"},
            "title": {"type": ["string", "null"]},
            "purpose": {"type": "string"},
            "input_schema": {"type": "object"},
            "access": {"type": "object"},
            "examples": {"type": "array"},
            "important_output_fields": {"type": "array"},
            "recommended_next_calls": {"type": "array"},
            "help_topic": {"type": "string"},
            "summary": {"type": "string"},
            "workflows": {"type": "array"},
            "next_step": {"type": ["object", "null"]},
        },
    )
    decorated["annotations"] = {
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    }
    decorated["_meta"] = {
        "com.daedalmap/help": {
            "contract_version": "1.0.0",
            "scope": "current_facade",
            "discovery_predecessor": "tools/list",
            "access": "free",
        }
    }
    return decorated


def apply_metric_choices(payload: dict[str, Any], choices: list[dict]) -> bool:
    """Expose the same bounded candidates to clients reading hints or structured details."""
    ids = list(dict.fromkeys(item["metric_id"] for item in choices
                             if isinstance(item, dict) and isinstance(item.get("metric_id"), str)
                             and item["metric_id"]))[:3]
    if not ids:
        return False
    error = payload["error"]
    error["details"] = {**error["details"], "suggestions": choices}
    error["retry_hint"] = "Choose the intended metric and retry with its exact ID: " + ", ".join(ids)
    payload["next_step"] = {"action": "inspect_metric_choices", "tool": "get_pack",
                            "arguments": {"pack_id": payload["pack_id"], "metrics": ids}}
    return True


def normalize_data_tool_error(
    tool_name: str,
    payload: Any,
    *,
    status_code: int | None = None,
) -> dict[str, Any]:
    """Give every data-tool denial one branchable error and next step."""
    normalized = dict(payload) if isinstance(payload, dict) else {}
    raw_error = normalized.get("error")
    if isinstance(raw_error, dict):
        error = dict(raw_error)
    else:
        error = {"message": str(raw_error or payload or "Data tool request failed.")}
    status = int(status_code or 0)
    default_codes = {
        400: "invalid_request",
        401: "authentication_required",
        402: "payment_required",
        403: "permission_required",
        404: "not_found",
        429: "rate_limit_exceeded",
    }
    code = str(error.get("code") or default_codes.get(status) or "data_tool_failed")
    error["code"] = code
    error["message"] = str(error.get("message") or "Data tool request failed.")
    normalized["error"] = error
    normalized["reason"] = code

    pack_id = str(normalized.get("pack_id") or "").strip()

    details = error.get("details")
    remote_binding_missing = (code == "invalid_remote_query" and isinstance(details, dict)
                              and details.get("reason") == "no_indexed_region_binding")
    remote_unavailable = code.startswith("remote_") and (normalized.get("api_status") or normalized.get("availability_status"))
    if isinstance(normalized.get("next_step"), dict) and (remote_unavailable or remote_binding_missing or code == "pack_retired"):
        next_step = normalized["next_step"]
    elif (code == "location_not_supported" and isinstance(details, dict)
          and isinstance(details.get("next_step"), dict) and details["next_step"].get("tool") == "get_loc_id_info"):
        next_step = details["next_step"]
        normalized["guidance"] = {"action": "inspect_boundary_relationships", "message": error.get("retry_hint") or error["message"]}
    elif status == 401:
        next_step = {"action": "sign_in", "url": "https://www.daedalmap.com/login"}
    elif status == 402:
        next_step = {"action": "choose_payment", "url": "https://www.daedalmap.com/account?tab=payments"}
    elif status == 403:
        next_step = {"action": "check_mcp_key_permissions", "url": "https://www.daedalmap.com/account?tab=agents"}
    elif status == 429 or code in {"query_capacity_busy", "remote_provider_busy", "remote_rate_limited"}:
        info = details if isinstance(details, dict) else {}
        busy = code in {"query_capacity_busy", "remote_provider_busy"} or info.get("scope") in {"caller", "global"}
        normalized["limit_scope"] = (f"{info.get('scope', 'worker')}_concurrency" if busy
                                     else normalized.get("limit_scope", "request_window"))
        delay = normalized.get("retry_after") or info.get("retry_after") or info.get("retry_after_seconds")
        next_step = {"action": "wait_for_capacity" if busy else "retry_after_delay"}
        if isinstance(delay, int) and delay > 0:
            normalized["retry_after"] = delay
            next_step["retry_after_seconds"] = delay
        else:
            delay = None
        hint = retry_advice(delay, busy=busy)
        normalized.setdefault("guidance", {"action": "wait_then_retry", "message": hint})
        normalized.setdefault("clarification", {"required": False, "questions": [],
                                               "reason": "server_busy" if busy else "rate_limited"})
    elif code in {"query_timeout", "mcp_execution_timeout"}:
        hint = error.get("retry_hint") or "Try one place and a shorter time range."
        single_lookup = isinstance(details, dict) and details.get("single_lookup") is True
        next_step = {"action": "wait_then_retry" if single_lookup else "reduce_query_scope"}
        normalized.setdefault("guidance", {"action": next_step["action"],
                                           "message": f"{hint} If it times out again, stop and report the request ID."})
        normalized.setdefault("clarification", {"required": False, "questions": [], "reason": "server_timeout"})
    elif status == 413 or code in {"result_too_large", "response_too_large"}:
        hint = error.get("retry_hint") or "Request fewer rows, places or dates. Do not repeat the same request."
        next_step = {"action": "reduce_query_scope"}
        normalized.setdefault("guidance", {"action": next_step["action"], "message": hint})
        normalized.setdefault("clarification", {"required": False, "questions": [], "reason": "request_too_large"})
    elif status >= 500 or code == "data_tool_failed" or code.endswith("_upstream_error"):
        hint = FAILURE_ADVICE
        next_step = {"action": "report_failure"}
        normalized.setdefault("guidance", {"action": next_step["action"], "message": hint})
        normalized.setdefault("clarification", {"required": False, "questions": [], "reason": "service_failure"})
    elif code == "time_range_out_of_bounds" and isinstance(details, dict) and (pack_id or details.get("pack_id")):
        next_step = {"action": "inspect_source_dates", "tool": "get_pack",
                     "arguments": {"pack_id": pack_id or details["pack_id"]}}
        normalized["guidance"] = {"action": "choose_source_range", "message": error["message"]}
    elif code == "metric_not_in_pack" and pack_id and isinstance(details, dict):
        choices = details.get("suggestions")
        if isinstance(choices, list) and apply_metric_choices(normalized, choices):
            return normalized
        error["retry_hint"] = "Search this pack for an exact metric ID or inspect its available fields."
        next_step = {"action": "inspect_pack_query_contract", "tool": "get_pack",
                     "arguments": {"pack_id": pack_id}}
    elif code in {"metric_not_available", "multi_source_not_supported"} and pack_id:
        if code == "multi_source_not_supported":
            error["retry_hint"] = (
                "Call get_pack with detail='full', then retry get_data with a metric subset "
                "that belongs to one published source, or retry with that source_id together with the same pack_id."
            )
        next_step = {
            "action": "inspect_pack_query_contract",
            "tool": "get_pack",
            "arguments": {"pack_id": pack_id, "detail": "full"},
        }
    elif tool_name == "get_geography" and code in {"scope_not_found", "family_not_found", "family_not_available_in_scope"}:
        info = details if isinstance(details, dict) else {}
        next_step = {"action": "inspect_geometry_catalog", "tool": "get_catalog",
                     "arguments": {"catalog": "geometry"}}
        if code == "scope_not_found" and info.get("global_baseline"):
            args = {"scope_id": "GLOBAL", "family_id": "administrative"}
            if info.get("requested_year") is not None:
                args["year"] = info["requested_year"]
            next_step = {"action": "inspect_global_baseline", "tool": "get_geography", "arguments": args}
        elif code == "family_not_available_in_scope" and info.get("requested_scope"):
            next_step = {"action": "inspect_scope", "tool": "get_geography",
                         "arguments": {"scope_id": info["requested_scope"]}}
            if info.get("requested_year") is not None:
                next_step["arguments"]["year"] = info["requested_year"]
    elif code in {"unknown_source", "pack_not_found", "pack_detail_unavailable"}:
        next_step = {
            "action": "refresh_catalog",
            "tool": "get_catalog",
            "arguments": {"catalog": "data"},
        }
    elif code == "event_not_found" and pack_id:
        error["retry_hint"] = (
            "Call get_pack for this pack's exact metrics and filters, then get_data "
            "to obtain a current source_id and event_id before retrying get_event."
        )
        next_step = {
            "action": "inspect_pack_then_find_event",
            "tool": "get_pack",
            "arguments": {"pack_id": pack_id, "detail": "full"},
        }
    else:
        next_step = {
            "action": "review_tool_contract",
            "tool": "get_tool_help",
            "arguments": {"tool_name": str(tool_name or "")},
        }
    normalized["next_step"] = next_step
    return normalized
