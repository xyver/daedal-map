"""Progressive public discovery projections for MCP catalog tools.

The generated catalogs remain the source of truth. Lite views return only the
fields needed to choose a pack and the next tool. Full MCP views add query
metadata; download views hand off the complete raw JSON without embedding it.
"""
from __future__ import annotations

import json
from copy import deepcopy
from typing import Any

from contracts import census_discovery
from contracts.metric_scope import metric_scope
from contracts.disaster_results import scope_note
from contracts.material_policy import pack_license_fields
from contracts.catalog_coverage import (
    normalize_scope,
    normalize_time_range,
    resolve_pack_coverage_match,
)
from contracts.hurricane_impacts import IMPACT_SCOPE_CODEBOOKS
from contracts.metric_availability import (
    DFO_EVENT_IMPACT_SCOPE, DFO_V090_LATEST_EVENT_START, is_dfo_v090, metric_coverage_record,
)


APP_ORIGIN = "https://app.daedalmap.com"
DATA_CATALOG_DOWNLOAD_URL = f"{APP_ORIGIN}/api/v1/catalog/download"
GEOMETRY_CATALOG_DOWNLOAD_URL = (
    f"{APP_ORIGIN}/api/v1/geometry/catalog/download"
)

def _pack_download_links(payload: Any, pack_id: str, catalog: str = "data") -> tuple[str, str, str]:
    """Use the published, build-keyed ZIP when one is available."""
    metadata_url = f"{APP_ORIGIN}/api/v1/packs/{pack_id}/download"
    download = payload.get("download") if isinstance(payload, dict) else None
    artifact_url = download.get("artifact_url") if isinstance(download, dict) else None
    if catalog == "data" and isinstance(artifact_url, str) and artifact_url:
        return artifact_url, metadata_url, "application/zip"
    return metadata_url, metadata_url, "application/json"

CATALOG_DOWNLOADS = {
    "data": {
        "download_url": DATA_CATALOG_DOWNLOAD_URL,
        "summary_endpoint": f"{APP_ORIGIN}/api/v1/historical/catalog",
    },
    "geometry": {
        "download_url": GEOMETRY_CATALOG_DOWNLOAD_URL,
        "summary_endpoint": f"{APP_ORIGIN}/api/v1/geometry/catalog",
    },
}

# One canonical autonomous-agent path shared by instructions and help.
DATA_ACCESS_WORKFLOW = {
    "goal": "Find a published pack, narrow to its source and exact metrics, then retrieve only the requested rows.",
    "steps": [
        {
            "stage": "discover",
            "tool": "get_catalog",
            "arguments": {"catalog": "data"},
            "outcome": "Choose one pack_id from its topic, geography, and time coverage.",
        },
        {
            "stage": "inspect",
            "tool": "get_pack",
            "arguments": {"pack_id": "<selected pack_id>"},
            "outcome": "See which sources the pack contains, with each source's time and geographic coverage.",
        },
        {
            "stage": "narrow",
            "tool": "get_pack",
            "arguments": {"pack_id": "<selected pack_id>", "source_id": "<selected source_id>"},
            "outcome": (
                "List that source's metrics with names, units, and years, plus its filterable and sortable fields. "
                "Alternatives: search='<terms>' to match metrics across the pack, or metrics=[...] for full detail."
            ),
        },
        {
            "stage": "retrieve",
            "tool": "get_data",
            "arguments": {"pack_id": "<selected pack_id>", "metrics": ["<selected metric_id>"], "filters": {}, "limit": 100},
            "outcome": "Return published data rows. For a remote pack, start with the bounded example in get_pack and supply indexed region_ids and time.",
        },
    ],
    "help": {
        "overview": {"tool": "get_tool_help", "arguments": {"topic": "overview"}},
        "exact_tool": {"tool": "get_tool_help", "arguments": {"tool_name": "<tool name>"}},
    },
}


def data_access_workflow() -> dict[str, Any]:
    """Return an isolated copy so responses cannot mutate shared guidance."""
    return deepcopy(DATA_ACCESS_WORKFLOW)


def _copy_present(source: dict[str, Any], keys: tuple[str, ...]) -> dict[str, Any]:
    return {key: source[key] for key in keys if source.get(key) is not None}


def _compact_pack_row(pack: dict[str, Any]) -> dict[str, Any]:
    pack_id = str(pack.get("pack_id") or pack.get("id") or "").strip()
    row = _copy_present(
        pack,
        (
            "pack_id",
            "pack_name",
            "pack_version",
            "build_id",
            "build_published_at",
            "provenance_fingerprint",
            "title",
            "short_description",
            "category",
            "data_types",
            "scopes",
            "geographic_levels",
            "empty_geographic_levels_meaning",
            "temporal_start",
            "temporal_end",
            "canonical_available_through",
            "live_updates_enabled",
            "processing_state",
            "metric_count",
            "field_counts",
            "source_count",
            "free_detail",
            "paid_data_calls",
            "preferred_tool",
            "live_fallback_tool",
        ),
    )
    if pack_id:
        row.setdefault("pack_id", pack_id)
        row["next_call"] = {
            "tool": "get_pack",
            "arguments": {"pack_id": pack_id},
        }
        if pack.get("access_mode") == "remote":
            row.update(_copy_present(pack, ("access_mode", "access_label", "provider", "description")))
        else:
            row["download_url"], row["download_metadata_url"], _ = _pack_download_links(pack, pack_id)
    return row


def compact_catalog_payload(payload: Any) -> Any:
    """Return the small, stable cross-pack discovery view used by get_catalog."""
    if not isinstance(payload, dict):
        return payload
    packs = [
        _compact_pack_row(item)
        for item in payload.get("packs") or []
        if isinstance(item, dict)
    ]
    result = _copy_present(
        payload,
        ("catalog_version", "schema_version", "generated_at", "source_mode"),
    )
    result.update(
        {
            "view": "lite",
            "pack_count": len(packs),
            "packs": packs,
            "usage": {
                "next_step": "Call get_pack for one selected pack before querying it.",
                "full_catalog": "Use the download URL for bulk catalog inspection instead of asking MCP to repeat the complete catalog.",
            },
            "next_step": data_access_workflow()["steps"][1],
            "full_catalog": {
                "download_url": DATA_CATALOG_DOWNLOAD_URL,
                "agent_catalog_url": f"{APP_ORIGIN}/api/v1/agent/catalog",
            },
        }
    )
    uncertain = [
        _compact_pack_row(item)
        for item in payload.get("uncertain_packs") or []
        if isinstance(item, dict)
    ]
    if uncertain or "uncertain_packs" in payload:
        result["uncertain_packs"] = uncertain
        result["uncertain_count"] = len(uncertain)
    result.update(_copy_present(
        payload,
        ("excluded_count", "result_status", "resolved_query"),
    ))
    return result


def filter_data_catalog_payload(
    payload: Any,
    *,
    loc_id: str | None = None,
    time_range: Any = None,
    detail: str | None = None,
) -> Any:
    """Resolve a conservative place/time catalog intersection.

    Confirmed matches stay in ``packs``. Packs whose authored coverage is not
    precise enough to decide are returned separately instead of being silently
    included as matches or discarded as misses.
    """
    if not isinstance(payload, dict):
        return payload
    requested_loc_id = str(loc_id or "").strip().upper() or None
    country = requested_loc_id.split("-", 1)[0] if requested_loc_id else None
    if country and normalize_scope(country) != country:
        raise ValueError("loc_id must begin with an ISO3 country code")
    requested_time = normalize_time_range(time_range)
    if not requested_loc_id and requested_time is None:
        result = dict(payload)
        result["resolved_query"] = {
            "catalog": "data", "loc_id": None, "country_scope": None,
            "time_range": None, "filter_applied": False,
        }
        return result

    matched: list[dict[str, Any]] = []
    uncertain: list[dict[str, Any]] = []
    excluded = 0
    for raw in payload.get("packs") or []:
        if not isinstance(raw, dict):
            continue
        row = dict(raw)
        place_match, time_match = resolve_pack_coverage_match(row, country, requested_time)
        row["catalog_match"] = {
            "place": "match" if place_match is True else "unknown" if place_match is None else "no_match",
            "time": "match" if time_match is True else "unknown" if time_match is None else "no_match",
        }
        if place_match is False or time_match is False:
            excluded += 1
        elif place_match is None or time_match is None:
            uncertain.append(row)
        else:
            matched.append(row)

    result = dict(payload)
    selected_detail = str(detail or payload.get("view") or payload.get("detail") or "lite")
    result.update({
        "packs": matched,
        "pack_count": len(matched),
        "uncertain_packs": uncertain,
        "uncertain_count": len(uncertain),
        "excluded_count": excluded,
        "result_status": "empty" if not matched else "partial" if uncertain else "complete",
        "resolved_query": {
            "catalog": "data",
            "loc_id": requested_loc_id,
            "country_scope": country,
            "time_range": requested_time,
            "filter_applied": True,
            "unknown_coverage_policy": "returned_separately_not_counted_as_match",
            "rerun": {
                "tool": "get_catalog",
                "arguments": {
                    "catalog": "data", "detail": selected_detail,
                    **({"loc_id": requested_loc_id} if requested_loc_id else {}),
                    **({"time_range": requested_time} if requested_time else {}),
                },
            },
        },
    })
    return result


def full_catalog_payload(payload: Any) -> Any:
    """Project metric IDs already indexed in the published catalog."""
    if not isinstance(payload, dict):
        return payload
    def project(items: Any) -> list[dict[str, Any]]:
        projected = []
        for item in items or []:
            if not isinstance(item, dict):
                continue
            row = _compact_pack_row(item)
            row["metrics"] = list(item.get("metric_ids") or [])
            row["query_dimensions"] = {
                "data": "single_or_variable_within_pack",
                "location": "single_or_variable",
                "time": "single_or_variable",
            }
            row.update(_copy_present(item, ("supported_query_shapes",)))
            projected.append(row)
        return projected

    packs = project(payload.get("packs"))
    result = _copy_present(payload, ("catalog_version", "schema_version", "generated_at", "source_mode"))
    result.update({
        "catalog": "data",
        "detail": "full",
        "pack_count": len(packs),
        "packs": packs,
        "next_step": data_access_workflow()["steps"][1],
        "download": catalog_download_payload("data"),
    })
    uncertain = project(payload.get("uncertain_packs"))
    if uncertain or "uncertain_packs" in payload:
        result["uncertain_packs"] = uncertain
        result["uncertain_count"] = len(uncertain)
    result.update(_copy_present(
        payload,
        ("excluded_count", "result_status", "resolved_query"),
    ))
    return result


def catalog_download_payload(catalog: str) -> dict[str, Any]:
    """Return a link-only handoff without loading either catalog into memory."""
    selected = str(catalog or "data").strip().lower()
    if selected not in CATALOG_DOWNLOADS:
        raise ValueError("catalog must be 'data' or 'geometry'")
    next_step = (
        {
            "stage": "inspect",
            "tool": "get_geography",
            "arguments": {"scope_id": "<ISO3, GLOBAL, or MARINE>"},
        }
        if selected == "geometry"
        else data_access_workflow()["steps"][1]
    )
    return {
        "ok": True,
        "catalog": selected,
        "detail": "download",
        **CATALOG_DOWNLOADS[selected],
        "media_type": "application/json",
        "usage": "Download the complete public catalog directly; MCP does not inline the full catalog.",
        "next_step": next_step,
    }


def _data_query_call(payload: dict[str, Any]) -> dict[str, Any]:
    quick_start = payload.get("quick_start") if isinstance(payload.get("quick_start"), dict) else {}
    template = quick_start.get("first_query_template")
    if not isinstance(template, dict):
        template = {"pack_id": str(payload.get("pack_id") or "<selected pack_id>"), "limit": 100}
    if template.get("tool") and isinstance(template.get("arguments"), dict):
        execution_tool = str(template["tool"])
        arguments = deepcopy(template["arguments"])
    else:
        routing = payload.get("routing") if isinstance(payload.get("routing"), dict) else {}
        execution_tool = str(payload.get("preferred_tool") or routing.get("preferred_tool") or "get_data")
        arguments = deepcopy(template)
    legacy_data_tools = {
        "query_dataset",
        "get_earthquake_events",
        "get_volcanic_activity",
        "get_tsunami_events",
        "get_fx_rates",
    }
    if execution_tool in legacy_data_tools:
        execution_tool = "get_data"
    if execution_tool == "get_data":
        if not any(
            isinstance(source, dict) and source.get("source_id") == arguments.get("source_id")
            and "mcp" in (source.get("catalog_surfaces") or [])
            for source in payload.get("sources") or []
        ):
            arguments.pop("source_id", None)
        arguments.setdefault("pack_id", str(payload.get("pack_id") or "<selected pack_id>"))
        if not isinstance(arguments.get("metrics"), list) or not arguments["metrics"]:
            for source in payload.get("sources") or []:
                if not isinstance(source, dict) or "mcp" not in (source.get("catalog_surfaces") or []):
                    continue
                metric_ids = _metric_ids_of(source)
                if metric_ids:
                    preferred = next((metric for metric in metric_ids if metric.endswith("_record_count")), metric_ids[0])
                    arguments["metrics"] = [preferred]
                    break
            else:
                return {"tool": "get_pack", "arguments": {"pack_id": arguments["pack_id"]}}
        arguments.setdefault("filters", {})
        filters = arguments["filters"]
        if isinstance(filters, dict):
            direct = {key: filters.pop(key) for key in list(filters)
                      if key not in {"time", "region_ids", "boundary_year", "equals", "compare"}}
            if direct:
                equals = filters.get("equals")
                if not isinstance(equals, dict):
                    equals = {}
                filters["equals"] = {**direct, **equals}
    return {"tool": execution_tool, "arguments": arguments}


def _compact_quick_start(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, dict):
        return None
    result = _copy_present(
        value,
        (
            "why_it_exists",
            "first_query_template",
            "starter_metrics",
            "starter_sources",
            "starter_tools",
        ),
    )
    start_here = value.get("start_here")
    if isinstance(start_here, list):
        result["start_here"] = start_here[:3]
    important_rules = value.get("important_rules")
    if isinstance(important_rules, list):
        result["important_rules"] = important_rules[:3]
    return result or None


def compact_pack_detail(payload: Any, *, catalog: str = "data") -> Any:
    """Return bounded one-pack routing metadata without source/provenance dumps."""
    if not isinstance(payload, dict):
        return payload
    selected_catalog = str(catalog or "data").strip().lower()
    if selected_catalog not in {"data", "geometry"}:
        raise ValueError("catalog must be 'data' or 'geometry'")
    pack_id = str(payload.get("pack_id") or payload.get("id") or "").strip()
    result = _copy_present(
        payload,
        (
            "pack_id",
            "pack_name",
            "pack_version",
            "build_id",
            "previous_build_id",
            "build_published_at",
            "build_changes",
            "title",
            "description",
            "catalog_short_description",
            "category",
            "data_types",
            "location",
            "topic_tags",
            "temporal_coverage",
            "coverage_description",
            "geographic_coverage",
            "source_coverage",
            "canonical_available_through",
            "live_updates_enabled",
            "processing_state",
            "source_count",
            "source_ids",
            "metric_count",
            "field_counts",
            "supported_query_shapes",
            "preferred_tool",
            "live_fallback_tool",
            "live_fallback_when",
            "pricing",
            "license",
            "routing",
        ),
    )
    if payload.get("paid_data_calls") is False and payload.get("access_mode") != "remote":
        result.pop("pricing", None)
    material = payload.get("material_policy") or {}
    if isinstance(material, dict):
        result.update(pack_license_fields(payload))
        citation = material.get("citation") or {}
        attribution = material.get("attribution") or {}
        if isinstance(citation, dict) and citation.get("text"):
            result["citation"] = citation["text"]
        if isinstance(attribution, dict) and attribution.get("text"):
            result["attribution_text"] = attribution["text"]
    download = payload.get("download")
    if isinstance(download, dict) and download.get("published_at"):
        result["build_published_at"] = download["published_at"]
    quick_start = _compact_quick_start(payload.get("quick_start"))
    if quick_start:
        result["quick_start"] = quick_start
    if selected_catalog == "geometry":
        tools = []
        for item in payload.get("tools") or []:
            if isinstance(item, dict) and item.get("name"):
                tools.append(_copy_present(item, ("name", "summary")))
        result.update({"tool_count": len(tools), "tools": tools})
        if payload.get("display_name") is not None:
            result["display_name"] = payload["display_name"]
    next_step = _data_query_call(payload)
    if quick_start and next_step.get("tool") == "get_data":
        quick_start["first_query_template"] = deepcopy(next_step["arguments"])
        if any(isinstance(source, dict) and "event_count" in _metric_ids_of(source)
               for source in payload.get("sources") or []):
            rule = "Request event_count by itself. Pass source_id with pack_id to choose its event or aggregate source."
            rules = quick_start.setdefault("important_rules", [])
            if rule not in rules:
                rules.insert(0, rule)
    elif quick_start:
        quick_start.pop("first_query_template", None)
    result.update({
        "catalog": selected_catalog,
        "kind": "tool_family" if selected_catalog == "geometry" else "data_pack",
        "detail": "lite",
        "download_url": _pack_download_links(payload, pack_id, selected_catalog)[0] if pack_id else None,
        "download_metadata_url": _pack_download_links(payload, pack_id, selected_catalog)[1] if pack_id else None,
        "full_call": {
            "tool": "get_pack",
            "arguments": {
                "catalog": selected_catalog,
                "pack_id": pack_id,
                "detail": "full",
            },
        },
        "download_call": {
            "tool": "get_pack",
            "arguments": {
                "catalog": selected_catalog,
                "pack_id": pack_id,
                "detail": "download",
            },
        },
        "next_step": next_step,
    })
    return result


def annotate_full_pack_detail(payload: Any, *, catalog: str) -> Any:
    """Give full data and geometry records the same small response envelope."""
    if not isinstance(payload, dict):
        return payload
    selected_catalog = str(catalog or "data").strip().lower()
    if selected_catalog not in {"data", "geometry"}:
        raise ValueError("catalog must be 'data' or 'geometry'")
    result = dict(payload)
    pack_id = str(result.get("pack_id") or result.get("id") or "").strip()
    result.update({
        "catalog": selected_catalog,
        "kind": "tool_family" if selected_catalog == "geometry" else "data_pack",
        "detail": "full",
        "download_url": _pack_download_links(payload, pack_id, selected_catalog)[0] if pack_id else None,
        "download_metadata_url": _pack_download_links(payload, pack_id, selected_catalog)[1] if pack_id else None,
        "next_step": _data_query_call(payload),
    })
    if payload.get("access_mode") == "remote":
        result.pop("download_url", None)
        result.pop("download_metadata_url", None)
        result["downloadable_available"] = False
    return result


PACK_METRIC_DETAIL_LIMIT = 10
PACK_METRIC_SEARCH_LIMIT = 25
PACK_SOURCE_DESCRIPTION_CHARS = 280
PACK_SEARCH_MIN_CHARS = 2
PACK_SEARCH_MAX_CHARS = 100

# Source-native indicator code fields, mapped to one public field name.
_METRIC_SOURCE_CODE_FIELDS = ("wdi_code", "indicator_code", "source_code", "series_code")
# Fields copied into every compact metric line; full detail adds the rest.
_CODEBOOK_FIELDS = ("category_ranges_usd", "category_source_url", "category_unknown")
_COMPACT_METRIC_FIELDS = ("top_code", "name", "unit", "aggregation", "value_type", "role", "supported_operations",
                          "required_context", "subcategory", "estimate_projection", "headline_filter",
                          "applicable_dimensions", *_CODEBOOK_FIELDS)
_QUERY_CONTRACT_FIELDS = (
    "time_field", "time_granularity", "location_field", "geographic_level",
    "filterable_fields", "sortable_fields", "default_limit", "row_key",
)
_LEGACY_DATA_TOOLS = {
    "query_dataset", "get_earthquake_events", "get_volcanic_activity", "get_tsunami_events", "get_fx_rates",
}

SourceMetadataLoader = Any  # Callable[[str], dict | None]; Any keeps this module import-light.


def _metric_ids_of(source: dict[str, Any]) -> list[str]:
    metrics = source.get("metrics")
    if isinstance(metrics, dict):
        return sorted(str(key) for key in metrics if str(key))
    if isinstance(metrics, list):
        return sorted({
            str(value if isinstance(value, str) else value.get("metric_id") or value.get("id") or "")
            for value in metrics if isinstance(value, (str, dict))
        } - {""})
    if isinstance(source.get("metric_ids"), list):
        return sorted({str(value) for value in source["metric_ids"] if str(value)})
    return []


def _source_metadata(source_id: str, loader: SourceMetadataLoader) -> dict[str, Any]:
    if loader is None or not source_id:
        return {}
    try:
        metadata = loader(source_id)
    except Exception:
        return {}
    return metadata if isinstance(metadata, dict) else {}


def selectable_field_counts(metrics: dict[str, Any]) -> dict[str, int]:
    """Count selectable IDs by declared type. Legacy IDs alone give no type evidence."""
    counts = dict(numeric=0, text=0, date=0, other=0)
    types = {"integer": "numeric", "number": "numeric", "string": "text", "date": "date"}
    for record in metrics.values():
        value_type = record.get("value_type") if isinstance(record, dict) else None
        counts[types.get(value_type, "other")] += 1
    return counts if counts["other"] < len(metrics) else {}


def _profile_fields(entry: dict[str, Any]) -> list[dict[str, Any]]:
    fields = entry["metadata"].get("profile_fields") or entry["source"].get("profile_fields") or []
    return [item for item in fields if isinstance(item, dict) and isinstance(item.get("field"), str)
            and isinstance(item.get("editions"), list)]


def factbook_profile_example() -> dict[str, Any]:
    return {"pack_id": "world_factbook", "source_id": "world_factbook_profiles", "metrics": ["value"],
            "filters": {"region_ids": ["CAN"], "equals": {"field": "Currency", "factbook_edition": 2001}},
            "limit": 1}


def source_metric_records(source: dict[str, Any], metadata: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Merge catalog metric facts with the richer source metadata record."""
    from .observation_semantics import estimate_periods, top_code
    records: dict[str, dict[str, Any]] = {}
    catalog_metrics = source.get("metrics") if isinstance(source.get("metrics"), dict) else {}
    metadata_metrics = metadata.get("metrics") if isinstance(metadata.get("metrics"), dict) else {}
    for metric_id in sorted(set(catalog_metrics) | set(metadata_metrics) | set(_metric_ids_of(source))):
        merged: dict[str, Any] = {}
        for layer in (catalog_metrics.get(metric_id), metadata_metrics.get(metric_id)):
            if isinstance(layer, dict):
                merged.update(layer)
            elif isinstance(layer, str) and layer.strip():
                merged.setdefault("description", layer)
        if periods := estimate_periods(metadata, metric_id, merged):
            merged["estimate_projection"] = periods
        if rule := top_code(source.get("source_id"), metric_id, merged):
            merged["top_code"] = rule
        if str(source.get("source_id") or "").startswith("can_census_") and merged.get("unit") == "CAD 2020":
            merged["unit"] = "constant 2020 dollars (CAD)"
        if note := scope_note(source.get("source_id") or metadata.get("source_id"), metric_id, metadata):
            merged["scope_note"] = note
        if (merged.get("value_type") in ("number", "integer", "string", "date")
                and (source.get("access_mode") or metadata.get("access_mode")) != "remote"):
            operations = ["select", "sort"]
            fields = metadata.get("filterable_fields") or source.get("filterable_fields") or []
            if metric_id in fields or merged.get("column") in fields:
                operations.append("equals")
            if merged["value_type"] in ("number", "integer"):
                operations.append("compare")
            merged.setdefault("supported_operations", operations)
        policy = (metadata.get("disaster_results") or {}).get("estimates", {}).get(metric_id)
        if policy:
            from .disaster_estimates import estimate_columns
            merged["estimate_fields"] = {k: v for k, v in estimate_columns(metric_id).items() if k != "estimates_json"}
            merged["estimate_policy"] = policy
        records[str(metric_id)] = metric_coverage_record(str(metric_id), merged, metadata or source)
    return records


def _years_range(value: Any) -> list[Any] | None:
    if isinstance(value, (list, tuple)) and len(value) in (1, 2):
        return list(value)
    return None


def _source_code(record: dict[str, Any]) -> dict[str, Any]:
    for field in _METRIC_SOURCE_CODE_FIELDS:
        value = record.get(field)
        if value not in (None, ""):
            return {"source_code": value, "source_code_system": field}
    return {}


def _compact_metric_line(metric_id: str, record: dict[str, Any], source_id: str,
                         also_in: list[str]) -> dict[str, Any]:
    line: dict[str, Any] = {"metric_id": metric_id, "source_id": source_id}
    line.update(_copy_present(record, _COMPACT_METRIC_FIELDS))
    availability = record.get("observed_availability")
    if isinstance(availability, dict):
        bounds = _copy_present(availability, ("first_non_null_year", "last_non_null_year",
                                              "first_non_null_timestamp", "last_non_null_timestamp"))
        if bounds:
            line["observed_availability"] = bounds
    if note := record.get("scope_note") or metric_scope(source_id, metric_id, record.get("unit")):
        line["scope_note"] = note
    years = _years_range(record.get("years"))
    if years:
        line["years"] = years
    if source_id.startswith("can_census_98") and not source_id.startswith("can_census_98100017_") and years:
        line["observation_years"] = sorted(set(record["years"]))
    if record.get("basins"):
        line["basins"] = record["basins"]
    if record.get("countries") is not None:
        line["country_count"] = record["countries"]
    line.update(_source_code(record))
    if also_in:
        line["also_in_sources"] = also_in
    return line


def _pack_metric_index(payload: dict[str, Any], loader: SourceMetadataLoader) -> list[dict[str, Any]]:
    """One entry per source with merged metric records, in catalog source order."""
    index = []
    for source in payload.get("sources") or []:
        if not isinstance(source, dict):
            continue
        source_id = str(source.get("source_id") or "").strip()
        if not source_id:
            continue
        metadata = _source_metadata(source_id, loader)
        index.append({
            "source": source,
            "metadata": metadata,
            "source_id": source_id,
            "metrics": source_metric_records(source, metadata),
        })
    return index


def _metric_locations(index: list[dict[str, Any]]) -> dict[str, list[str]]:
    locations: dict[str, list[str]] = {}
    for entry in index:
        for metric_id in entry["metrics"]:
            locations.setdefault(metric_id, []).append(entry["source_id"])
    return locations


def _temporal_bounds(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, dict):
        return None
    bounds = _copy_present(value, ("start", "end", "granularity"))
    if bounds.get("granularity") == "yearly":
        for key in ("start", "end"):
            raw = str(bounds.get(key) or "")
            if len(raw) >= 4 and raw[:4].isdigit():
                bounds[key] = raw[:4]
    return bounds or None


def _layer_taxonomy(entry):
    source, metadata = entry["source"], entry["metadata"]
    if metadata.get("layer_discovery", source.get("layer_discovery")) is not True:
        return {}
    return {key: value for key in ("subcategory", "subcategories")
            if (value := metadata.get(key) or source.get(key))}


def _source_summary(entry: dict[str, Any], pack_id: str) -> dict[str, Any]:
    source, metadata = entry["source"], entry["metadata"]
    summary = _copy_present(source, ("source_id", "source_name", "data_type", "time_granularity", "geographic_level"))
    summary.update(_layer_taxonomy(entry))
    if source.get("access_mode") == "remote":
        summary.update(_copy_present(source, ("grid_resolution", "source_coverage", "geographic_coverage")))
    if entry["source_id"] in IMPACT_SCOPE_CODEBOOKS:
        summary["scope_codebook"] = deepcopy(IMPACT_SCOPE_CODEBOOKS[entry["source_id"]])
        for field, vocabulary in (metadata.get("scope_codebook") or {}).items():
            if field in summary["scope_codebook"] and isinstance(vocabulary, dict):
                summary["scope_codebook"][field].update(vocabulary)
        summary["row_identity"] = {
            "event_id": "NHC impact observation ID",
            "ibtracs_event_id": "Event ID in the hurricanes track source",
            "source_event_id": "ATCF storm ID",
            "storm_name": "Storm name",
        }
        summary["impact_scope"] = "Scope codes apply to the reported values and can overlap. The loc_id represents the track anchor."
    description = str(metadata.get("description") or source.get("llm_summary") or "").strip()
    if description:
        if len(description) > PACK_SOURCE_DESCRIPTION_CHARS:
            description = description[:PACK_SOURCE_DESCRIPTION_CHARS].rsplit(" ", 1)[0] + "..."
        summary["description"] = description
    temporal = _temporal_bounds(metadata.get("temporal_coverage") or source.get("temporal_coverage"))
    if is_dfo_v090(metadata or source):
        temporal = {**(temporal or {}), "latest_event_start": DFO_V090_LATEST_EVENT_START}
        summary["impact_scope"] = DFO_EVENT_IMPACT_SCOPE
    if temporal:
        summary["temporal_coverage"] = temporal
    summary["metric_count"] = len(entry["metrics"])
    counts = selectable_field_counts(entry["metrics"]) or source.get("field_counts")
    if counts:
        summary["field_counts"] = counts
    if _profile_fields(entry):
        summary["profile_field_count"] = len(_profile_fields(entry))
        summary["profile_search"] = "Use get_pack search to find exact headings and editions. Search covers headings only."
    if pack_id == census_discovery.PACK_ID:
        summary.update(census_discovery.source_context(entry))
    if pack_id == "can_census":
        facts = census_discovery.statcan_metadata({**source, **metadata, "metrics": entry["metrics"]})
        summary.update(_copy_present(facts, ("source_name", "publisher_title", "geometry_source_year")))
    metric_ids = list(entry["metrics"])
    summary["metric_ids"] = metric_ids[:20]
    if len(metric_ids) > 20:
        summary["metric_ids_truncated"] = True
        summary["metrics_call"] = {"tool": "get_pack", "arguments": {
            "pack_id": pack_id, "source_id": entry["source_id"]}}
    filterable = metadata.get("filterable_fields") or source.get("filterable_fields") or []
    if not filterable:
        filterable = [source.get("location_field") or metadata.get("location_field") or "loc_id"]
        time_field = metadata.get("time_field") or source.get("time_field") or (metadata.get("temporal_coverage") or {}).get("field")
        if time_field:
            filterable.append(time_field)
    if isinstance(filterable, list):
        physical = {str(field) for field in filterable if str(field).strip()}
        if entry["source_id"] == "hurricanes":
            physical.add("basin")
        public_aliases = {metric_id for metric_id, record in entry["metrics"].items()
                          if isinstance(record, dict) and record.get("column") in physical}
        summary["filterable_fields"] = sorted(physical | public_aliases)
    if source.get("access_mode") == "remote":
        summary["sortable_fields"] = []
        return summary
    sortable = metadata.get("sortable_fields") or source.get("sortable_fields") or []
    if not sortable:
        sortable = list(summary.get("filterable_fields") or []) + list(entry["metrics"])
    # API source specs also accept every metric ID/column and the single-metric
    # "value" alias, even when older source metadata lists only spine fields.
    sortable_fields = {str(field) for field in sortable if str(field).strip()}
    sortable_fields.update(entry["metrics"])
    sortable_fields.update(
        str(record["column"]) for record in entry["metrics"].values()
        if isinstance(record, dict) and record.get("column")
    )
    if entry["metrics"]:
        sortable_fields.add("value")
    summary["sortable_fields"] = sorted(sortable_fields)
    return summary


def _query_contract(entry: dict[str, Any]) -> dict[str, Any]:
    contract: dict[str, Any] = {}
    for field in _QUERY_CONTRACT_FIELDS:
        value = entry["metadata"].get(field)
        if value is None:
            value = entry["source"].get(field)
        if value is not None:
            contract[field] = deepcopy(value)
    summary = _source_summary(entry, "")
    if summary.get("temporal_coverage"):
        contract["temporal_coverage"] = summary["temporal_coverage"]
    contract["filterable_fields"] = summary.get("filterable_fields", [])
    contract["sortable_fields"] = summary.get("sortable_fields", [])
    dimensions = entry["metadata"].get("dimensions") or entry["source"].get("dimensions")
    if isinstance(dimensions, dict) and summary.get("field_counts"):
        contract["row_context"] = [key for key, value in dimensions.items()
                                   if isinstance(value, dict) and value.get("return_in_rows") is True]
    if _profile_fields(entry):
        coverage = entry["metadata"].get("geographic_coverage") or entry["source"].get("geographic_coverage") or {}
        if coverage.get("marine"):
            contract["marine"] = deepcopy(coverage["marine"])
        contract["profile_lookup"] = {
            "metric_id": "value",
            "filters": "Use filters.equals with field and factbook_edition. Select a loc_id in filters.region_ids "
                       "or specify source_factbook_code in filters.equals for a native profile.",
            "edition": "The edition identifies the publication. An observation may refer to a different year.",
        }
    return contract


def _pack_base(payload: dict[str, Any], catalog: str, source_metadata: SourceMetadataLoader = None) -> dict[str, Any]:
    result = compact_pack_detail(payload, catalog=catalog)
    # One full roster per identical sequence. Preserve different coverage
    # windows and point each removed duplicate at the exact field it shares.
    location = result.get("location")
    if isinstance(location, dict):
        location = result["location"] = deepcopy(location)
        rosters = {}
        for section, key in (("", "scopes"), ("coverage_contract", "countries"),
                             ("geographic_coverage", "countries")):
            owner = location.get(section) if section else location
            codes = owner.get(key) if isinstance(owner, dict) else None
            if not isinstance(codes, list) or len(codes) < 20 or not all(isinstance(c, str) for c in codes):
                continue
            prior = rosters.setdefault(tuple(codes), ".".join(filter(None, ("location", section, key))))
            if section and prior != f"location.{section}.{key}":
                owner.pop(key)
                owner["countries_ref"] = prior
    if payload.get("access_mode") == "remote":
        result["execution_type"] = payload.get("execution_type", "remote_fetch")
        for key in ("access_mode", "access_label", "provider", "grid_resolution", "remote_access"):
            if key in payload:
                result[key] = deepcopy(payload[key])
        result.pop("download_url", None)
        result.pop("download_metadata_url", None)
        result["downloadable_available"] = False
    sources = [source for source in payload.get("sources") or [] if isinstance(source, dict)]
    if payload.get("pack_id") == "floods":
        dfo = _source_metadata("floods", source_metadata) or next(
            (source for source in sources if source.get("source_id") == "floods"), {}
        )
        if is_dfo_v090(dfo):
            if result.get("canonical_available_through") and any(
                source.get("source_id") == "noaa_storm_events_floods" for source in sources
            ):
                result["supplemental_available_through"] = result["canonical_available_through"]
            result["canonical_available_through"] = DFO_V090_LATEST_EVENT_START
            result["coverage_by_source"] = {
                source["source_id"]: (
                    DFO_V090_LATEST_EVENT_START if source["source_id"] == "floods"
                    else (source.get("temporal_coverage") or {}).get("end")
                )
                for source in sources if source.get("source_id")
                and (source["source_id"] == "floods" or (source.get("temporal_coverage") or {}).get("end") is not None)
            }
            result["coverage_note"] = (
                f"Pack dates combine sources. Dartmouth Flood Observatory (source_id=floods) ends "
                f"{DFO_V090_LATEST_EVENT_START}. Later dates apply to separate regional sources. "
                "Check coverage_by_source before selecting a date range."
            )
    timed_sources = [
        source for source in sources
        if (source.get("temporal_coverage") or source.get("time_granularity"))
        and (source.get("temporal_coverage") or {}).get("kind") != "static"
        and (source.get("temporal_coverage") or {}).get("frequency") != "static"
        and source.get("time_granularity") != "static"
    ]
    from .catalog_coverage import reconcile_signed_years
    reconcile_signed_years(result, timed_sources)
    if timed_sources and all(
        (source.get("temporal_coverage") or {}).get("granularity") == "yearly"
        or source.get("time_granularity") == "yearly"
        for source in timed_sources
    ):
        temporal = result.get("temporal_coverage")
        if isinstance(temporal, dict):
            result["temporal_coverage"] = _temporal_bounds({**temporal, "granularity": "yearly"})
    # The public get_pack schema takes pack_id plus one optional narrowing
    # selector. These older handoffs used removed catalog/detail arguments.
    result.pop("full_call", None)
    result.pop("download_call", None)
    if result.get("preferred_tool") in _LEGACY_DATA_TOOLS:
        result["preferred_tool"] = "get_data"
    census_starter = "usa_census_acs1_county_b01001"
    if payload.get("pack_id") == "wildfires" and any(
        s.get("source_id") == "wildfire_reviewed_annual" and "wildfire_reviewed_annual_count" in _metric_ids_of(s)
        for s in sources
    ):
        args = dict(pack_id="wildfires", source_id="wildfire_reviewed_annual",
                    metrics=["wildfire_reviewed_annual_count"],
                    filters={"region_ids": ["USA"], "time": {"value": 2020}}, limit=10)
        result["next_step"] = {"tool": "get_data", "arguments": args}
        result["quick_start"] = dict(
            first_query_template=deepcopy(args), starter_sources=[args["source_id"]],
            starter_metrics=args["metrics"],
            start_here=["Count reviewed fires by origin. Use the affected-place metric for places touched by fires.",
                        "Choose wildfire_reviewed_10y or wildfire_reviewed_20y for longer windows, or wildfire_reviewed_events for individual fires.",
                        "usgs_postfire_impacts covers post-fire impacts."],
            important_rules=["A fire can affect several places. Do not add affected-place counts to estimate unique fires."])
    if payload.get("pack_id") == "era5_climate_archive":
        result["related_packs"] = list(dict.fromkeys([*(payload.get("related_packs") or []), "gdex_era5_monthly"]))
        result.setdefault("quick_start", {})["start_here"] = [
            "Use filters.time.start and end (YYYY-MM) for a range. Use filters.time.value for one month.",
            "Stored ERA5 summaries use the 0.25 degree grid on fixed GLOBAL Admin 0-2. "
            "For Canadian census subdivisions or US tracts (Admin 3), call get_pack with pack_id "
            "gdex_era5_monthly. Choose an indexed boundary_year separately from the weather date. "
            "Archive water fluxes are monthly totals. The remote service gives daily equivalents.",
            "For all 12 monthly 1991–2020 normals, request 2020-01 through 2020-12 with air_temperature_2m_normal_1991_2020_c. "
            "Page with next_offset when querying multiple places."]
    if payload.get("pack_id") == "gdex_era5_monthly" and (payload.get("remote_access") or {}).get("archive"):
        archive = payload["remote_access"]["archive"]
        if archive.get("pack_id") == "era5_climate_archive":
            result["related_packs"] = list(dict.fromkeys([*(payload.get("related_packs") or []), archive["pack_id"]]))
            result.setdefault("quick_start", {}).setdefault("start_here", []).insert(0, archive["summary"])
    if payload.get("pack_id") == census_discovery.PACK_ID and any(
        source.get("source_id") == census_starter and "B01001_E001_value" in _metric_ids_of(source)
        for source in sources
    ):
        arguments = {
            "pack_id": census_discovery.PACK_ID,
            "source_id": census_starter,
            "metrics": ["B01001_E001_value"],
            "filters": {"region_ids": ["USA-AL-003"], "time": {"value": "2023"}},
            "limit": 1,
        }
        result["next_step"] = {"tool": "get_data", "arguments": arguments}
        if isinstance(result.get("quick_start"), dict):
            result["quick_start"].update(
                first_query_template=deepcopy(arguments),
                starter_sources=[census_starter],
                starter_metrics=arguments["metrics"],
                start_here=["Read the 2023 ACS one-year population estimate for Baldwin County, Alabama."],
            )
    return result


def _pack_error(pack_id: str, code: str, message: str, **details: Any) -> dict[str, Any]:
    return {"pack_id": pack_id, "error": {"code": code, "message": message, "details": details}}


def _layer_topics(sources):
    topics = {}
    for source in sources:
        if topic := source.get("subcategory"):
            group = topics.setdefault(topic, {"layer_count": 0, "subcategories": set()})
            group["layer_count"] += 1
            group["subcategories"].update(source.get("subcategories") or ())
    return [
        {"topic": topic, "search": topic, "layer_count": item["layer_count"],
         "subcategory_count": len(item["subcategories"]), "subcategories": sorted(item["subcategories"])}
        for topic, item in sorted(topics.items())
    ]


def mcp_full_pack_detail(payload: Any, *, catalog: str, source_metadata: SourceMetadataLoader = None) -> Any:
    """Shallow get_pack: what sources are in this pack and how to inspect each."""
    if not isinstance(payload, dict):
        return payload
    result = _pack_base(payload, catalog, source_metadata)
    pack_id = str(result.get("pack_id") or "").strip()
    result["detail"] = "sources"
    index = _pack_metric_index(payload, source_metadata)
    if index:
        result["sources"] = [_source_summary(entry, pack_id) for entry in index]
        if any(source.get("metric_ids_truncated") for source in result["sources"]):
            result["metric_preview"] = "Each source lists up to 20 metric IDs. Pass source_id to get_pack for all metrics."
        if topics := _layer_topics(result["sources"]):
            result["layer_topics"] = topics
        if pack_id == census_discovery.PACK_ID:
            result["census_discovery"] = census_discovery.discovery_guide(index)
        elif pack_id == "can_census":
            result["census_discovery"] = {
                "boundary_field": "geometry_source_year",
                "metric_lookup": "Use get_pack with source_id for all measures, or search for a topic or field.",
                "common_measures": [key for key in (
                    "population", "july_population_estimate", "quarterly_population_estimate",
                    "july_population_estimate_age_65_plus", "share_65_plus", "annual_immigrants",
                    "annual_net_interprovincial_migration", "median_after_tax_household_income",
                ) if any(key in entry["metrics"] for entry in index)],
                "guidance": "For 2021 Census points use as_of=2021-05-11 with resolve_point through Admin 3 "
                            "or resolve_deep_point for dissemination areas. Use 17-10-0005 for provincial July estimates. "
                            "Source metric_ids are previews. Pass source_id for all metrics. Keep overlapping "
                            "estimate editions separate. Null values with metric_symbols are publisher flags.",
                "population_sources": [
                    {"source_id": entry["source_id"], "geographic_level": entry["source"].get("geographic_level")}
                    for entry in index if "population" in entry["metrics"]
                ],
            }
        codebooks = {
            metric: {"source_id": entry["source_id"], **_copy_present(record, _CODEBOOK_FIELDS)}
            for entry in index for metric, record in entry["metrics"].items() if record.get("category_ranges_usd")
        }
        if codebooks:
            result["metric_codebooks"] = codebooks
        coverage = {
            metric: {"source_id": entry["source_id"], "years": record["years"], "basins": record["basins"]}
            for entry in index for metric, record in entry["metrics"].items()
            if record.get("years") and record.get("basins")
        }
        if coverage:
            result["metric_availability"] = coverage
        result["source_count"] = len(index)
        result["metric_count"] = len(_metric_locations(index))
        counts = selectable_field_counts({key: record for entry in index for key, record in entry["metrics"].items()})
        if counts:
            result["field_counts"] = counts
        if result.get("next_step", {}).get("tool") != "get_data":
            for entry in index:
                if "mcp" not in (entry["source"].get("catalog_surfaces") or []):
                    continue
                metric_id = next((metric for metric in entry["metrics"] if metric.endswith("_record_count")), None)
                metric_id = metric_id or next(iter(entry["metrics"]), None)
                if not metric_id:
                    continue
                arguments = {"pack_id": pack_id, "source_id": entry["source_id"],
                             "metrics": [metric_id], "filters": {}, "limit": 100}
                result["next_step"] = {"tool": "get_data", "arguments": arguments}
                if isinstance(result.get("quick_start"), dict):
                    result["quick_start"]["first_query_template"] = deepcopy(arguments)
                break
        if pack_id == "can_census" and any(e["source_id"] == "can_census_98100015_a0"
                                           and "population" in e["metrics"] for e in index):
            arguments = dict(pack_id=pack_id, source_id="can_census_98100015_a0", metrics=["population"],
                             filters={"region_ids": ["CAN"], "time": {"value": 2021}}, limit=1)
            result["next_step"] = {"tool": "get_data", "arguments": arguments}
            if isinstance(result.get("quick_start"), dict):
                result["quick_start"]["first_query_template"] = deepcopy(arguments)
        result["narrowing"] = (
            "Pass the selected source_id with pack_id and its listed metric IDs to get_data. "
            "Query different sources in separate get_data calls."
        )
        if pack_id == census_discovery.PACK_ID:
            result["narrowing"] = (
                "Use a subject's search in get_pack, or pass its recommended source_id to inspect "
                "coverage and measures. Query each selected source separately."
            )
    elif isinstance(payload.get("metrics"), dict):
        result["metric_ids"] = sorted(str(key) for key in payload["metrics"] if str(key))
        result["metric_count"] = len(result["metric_ids"])
    return result


def pack_roster_view(result: dict, detail: str | None = None) -> dict:
    """Preserve small rosters and let callers expand large ones explicitly."""
    grouped_layers = bool(result.get("layer_topics"))
    if detail == "full" or (detail is None and not grouped_layers and len(json.dumps(result, default=str)) <= 16384):
        return result
    omitted = {"metric_ids", "metric_codebooks", "metric_availability", "topic_tags"}
    if result.get("sources"):
        omitted.add("source_ids")
    if len(json.dumps(result.get("location"), default=str)) > 1024:
        omitted.add("location")
    view = {key: value for key, value in result.items() if key not in omitted}
    if result.get("sources"):
        fields = ("source_id", "source_name", "metric_count", "field_counts", "profile_field_count", "metric_ids_truncated")
        if result.get("pack_id") == census_discovery.PACK_ID:
            fields += ("geographies",)
        sources = result["sources"]
        if grouped_layers:
            fields += ("subcategory", "geographic_level")
            first_by_topic = {}
            for source in sources:
                first_by_topic.setdefault(source.get("subcategory"), source)
            selected = {source["source_id"] for source in first_by_topic.values()}
            sources = [*first_by_topic.values(), *(source for source in sources if source["source_id"] not in selected)]
            if len(sources) > 16:
                view["sources_truncated"] = True
                sources = sources[:16]
        view["sources"] = [_copy_present(source, fields) for source in sources]
    view["detail"] = "summary"
    view["full_call"] = {"tool": "get_pack", "arguments": {"pack_id": result["pack_id"], "detail": "full"}}
    if result.get("pack_id") != census_discovery.PACK_ID:
        view["narrowing"] = ("Use get_pack with pack_id and source_id for fields, search for keywords, "
                             "or metrics for exact IDs. Use detail='full' for the complete roster.")
    if grouped_layers:
        view["narrowing"] = ("Search for a listed topic or subcategory to find its layers. "
                             "Pass source_id to inspect a layer, or detail='full' to list every layer.")
    return view


def mcp_pack_source_detail(payload: Any, *, source_id: str, source_metadata: SourceMetadataLoader = None) -> Any:
    """get_pack(source_id): every metric in one source plus its query contract."""
    from contracts.material_policy import query_result_citation

    if not isinstance(payload, dict):
        return payload
    result = _pack_base(payload, "data", source_metadata)
    pack_id = str(result.get("pack_id") or "").strip()
    index = _pack_metric_index(payload, source_metadata)
    entry = next((item for item in index if item["source_id"] == source_id), None)
    if entry is None:
        return _pack_error(
            pack_id, "source_not_in_pack", f"Source '{source_id}' is not in pack '{pack_id}'.",
            available_source_ids=[item["source_id"] for item in index],
        )
    locations = _metric_locations(index)
    result["detail"] = "source_metrics"
    result["source"] = _source_summary(entry, pack_id)
    result["source"].pop("metrics_call", None)
    if result["source"].get("metric_ids_truncated"):
        result["source"]["metric_ids_note"] = "The metrics array below contains every field in this source."
    source_citation = query_result_citation(entry["source"], payload)
    if source_citation:
        result["source"]["citation"] = source_citation
    result["query_contract"] = _query_contract(entry)
    result["metrics"] = [
        _compact_metric_line(metric_id, record, source_id, [s for s in locations[metric_id] if s != source_id])
        for metric_id, record in entry["metrics"].items()
    ]
    if pack_id == census_discovery.PACK_ID:
        for line in result["metrics"]:
            metric_id = line["metric_id"]
            line.update(census_discovery.metric_context(metric_id, entry["metrics"][metric_id], entry))
    result["selected_metric_count"] = len(result["metrics"])
    if _profile_fields(entry):
        result["profile_fields"] = deepcopy(_profile_fields(entry))
    result["metric_count"] = len(_metric_locations(index))
    exclusive = [metric["metric_id"] for metric in result["metrics"]
                 if len(locations[metric["metric_id"]]) == 1]
    exclusive_metric = next((metric for metric in exclusive if metric.endswith("_record_count")), None)
    exclusive_metric = exclusive_metric or next(iter(exclusive), None)
    metric = exclusive_metric or next(iter(entry["metrics"]), None)
    example = factbook_profile_example()
    filters = example["filters"]["equals"]
    if pack_id == example["pack_id"] and source_id == example["source_id"] and "value" in entry["metrics"] and any(
        item["field"] == filters["field"] and filters["factbook_edition"] in item["editions"] for item in _profile_fields(entry)
    ):
        result["next_step"] = {"tool": "get_data", "arguments": example}
    elif metric and "mcp" in (entry["source"].get("catalog_surfaces") or []):
        if result.get("access_mode") == "remote" and result.get("next_step", {}).get("tool") == "get_data":
            result["next_step"]["arguments"].update(source_id=source_id, metrics=[metric])
            return result
        result["next_step"] = {"tool": "get_data", "arguments": {
            "pack_id": pack_id, "source_id": source_id, "metrics": [metric], "filters": {}, "limit": 100,
        }}
    else:
        arguments = {"pack_id": pack_id}
        if result["metrics"]:
            arguments["metrics"] = [result["metrics"][0]["metric_id"]]
        result["next_step"] = {"tool": "get_pack", "arguments": arguments}
    if pack_id == "can_census" and metric:
        years = entry["metrics"][metric].get("years") or entry["metadata"].get("available_years")
        if years:
            result["next_step"] = {"tool": "get_data", "arguments": {
                "pack_id": pack_id, "source_id": source_id, "metrics": [metric],
                "filters": {"time": {"value": max(years)}}, "limit": 10}}
    # A source may demonstrate a single, non-overlapping row using declared fields.
    example = entry["metadata"].get("example_equals") or entry["source"].get("example_equals")
    step = result.get("next_step") or {}
    if (step.get("tool") == "get_data" and isinstance(example, dict) and example
            and set(example) <= set(result["query_contract"]["filterable_fields"])
            and all(type(v) in (str, int, bool) for v in example.values())
            and not step["arguments"].get("filters")):
        step["arguments"].update(filters={"equals": deepcopy(example)}, limit=1)
        time_field = entry["metadata"].get("time_field") or entry["source"].get("time_field")
        if time_field == "year" and type(example.get("year")) is int:
            step["arguments"]["filters"]["time"] = {"value": example["year"]}
        result["query_contract"]["row_context"] = list(example)
        result["query_contract"]["dimension_values"] = {
            k: deepcopy(v["values"]) for k,v in (entry["metadata"].get("dimensions") or {}).items()
            if k in example and isinstance(v, dict) and isinstance(v.get("values"), list) and len(v["values"]) <= 64
        }
    return result


def metric_suggestions(pack: dict, metric: str, *, source_id: str = "") -> list[dict]:
    """Use the existing pack search ranking. Never silently select an observation date."""
    if not isinstance(metric, str) or not 2 <= len(metric.strip()) <= 100:
        return []
    if source_id:
        pack = {**pack, "sources": [row for row in pack.get("sources") or []
                                    if isinstance(row, dict) and row.get("source_id") == source_id]}
    search = mcp_pack_metric_search(pack, query=metric)
    return [_copy_present(item, ("metric_id", "name", "source_id", "unit"))
            for item in search.get("metrics", [])[:3]]


def mcp_pack_metric_detail(payload: Any, *, metric_ids: list[str], source_metadata: SourceMetadataLoader = None) -> Any:
    """get_pack(metrics): full stored detail for a few exact metric ids."""
    if not isinstance(payload, dict):
        return payload
    result = _pack_base(payload, "data", source_metadata)
    pack_id = str(result.get("pack_id") or "").strip()
    index = _pack_metric_index(payload, source_metadata)
    details: list[dict[str, Any]] = []
    unknown: list[str] = []
    for metric_id in metric_ids:
        occurrences = []
        for entry in index:
            record = entry["metrics"].get(metric_id)
            if record is None:
                continue
            occurrence = {"source_id": entry["source_id"]}
            occurrence.update(_copy_present(entry["source"], ("source_name", "time_granularity", "geographic_level")))
            occurrence.update(deepcopy(record))
            if note := record.get("scope_note") or metric_scope(entry["source_id"], metric_id, record.get("unit")):
                occurrence["scope_note"] = note
            for field in _METRIC_SOURCE_CODE_FIELDS:
                occurrence.pop(field, None)
            occurrence.update(_source_code(record))
            if "countries" in occurrence:
                occurrence["country_count"] = occurrence.pop("countries")
            if pack_id == census_discovery.PACK_ID:
                occurrence.update(census_discovery.metric_context(metric_id, record, entry, include_source=True))
            occurrences.append(occurrence)
        if occurrences:
            details.append({"metric_id": metric_id, "occurrences": occurrences})
        else:
            unknown.append(metric_id)
    if not details:
        suggestions = metric_suggestions(payload, unknown[0]) if unknown else []
        return _pack_error(
            pack_id, "metric_not_in_pack", f"None of the requested metrics are in pack '{pack_id}'.",
            unknown_metrics=unknown, **({"suggestions": suggestions} if suggestions else {}),
            retry_hint="Choose the intended metric ID from suggestions." if suggestions else
                       "Call get_pack with pack_id and search to find exact metric IDs.",
        )
    result["detail"] = "metric_detail"
    result["metrics"] = details
    if result.get("access_mode") == "remote" and result.get("next_step", {}).get("tool") == "get_data":
        by_source = {}
        for detail in details:
            for occurrence in detail["occurrences"]:
                by_source.setdefault(occurrence["source_id"], []).append(detail["metric_id"])
        template = result["next_step"]["arguments"]
        calls = [dict(tool="get_data", arguments=dict(template, source_id=source, metrics=metrics))
                 for source, metrics in by_source.items()]
        result["next_step"] = calls[0]
        if len(calls) > 1:
            result["source_queries"] = calls
            result["narrowing"] = "Run each source query separately. Each uses its own grid and coverage."
    if unknown:
        result["unknown_metrics"] = unknown
    if pack_id == census_discovery.PACK_ID:
        result.pop("next_step", None)
    return result


def _search_tokens(text: str) -> list[str]:
    return [token for token in "".join(ch.lower() if ch.isalnum() else " " for ch in text).split() if token]


def _metric_match(tokens, metric_id, record):
    """Prefer whole names and IDs. Preserve partial and descriptive discovery."""
    fields = {"metric_id": metric_id.lower(), "name": str(record.get("name") or "").lower()}
    keywords = record.get("keywords")
    fields["keywords"] = " ".join(map(str, keywords)).lower() if isinstance(keywords, list) else ""
    if "under-five mortality" in fields["name"] or "under-5 mortality" in fields["name"]:
        fields["keywords"] += " child mortality"
    fields["description"] = str(record.get("description") or "").lower()
    if not tokens or not all(any(t in value for value in fields.values()) for t in tokens):
        return None
    for level, names in enumerate((("metric_id", "name"), ("metric_id", "name", "keywords"), tuple(fields))):
        if all(any(t in fields[n] for n in names) for t in tokens):
            matched = [n for n in names if any(t in fields[n] for t in tokens)]
            words = [_search_tokens(fields[n]) for n in matched]
            exact = any(tokens == parts for parts in words)
            whole = all(any(t in parts for parts in words) for t in tokens)
            return (level, not exact, not whole), matched


def _search_next_step(result, best, index):
    """Keep only compatible example parameters when changing the selected metric."""
    pack = result["pack_id"]
    source, metric = best["source_id"], best["metric_id"]
    inspect = {"tool": "get_pack", "arguments": {"pack_id": pack, "metrics": [metric]}}
    step = result.get("next_step") or {}
    selected = next(entry["source"] for entry in index if entry["source_id"] == source)
    if (pack == census_discovery.PACK_ID or step.get("tool") != "get_data"
            or "mcp" not in (selected.get("catalog_surfaces") or [])):
        return inspect
    args = step.get("arguments") or {}
    if args.get("source_id") == source and args.get("metrics") == [metric]:
        return step
    # WDI topic sources share the country/year selectors. Other source changes
    # can switch geography, grain or required dimensions.
    if result.get("access_mode") == "remote" or (
        source != args.get("source_id") and pack != "world_bank_wdi"
    ):
        return inspect
    filters = args.get("filters") or {}
    if set(filters) - {"region_ids", "time"}:
        return inspect
    years = best.get("years") or []
    period = filters.get("time") or {}
    if years and period:
        value = period.get("value") if isinstance(period, dict) else None
        if not str(value).isdigit() or not all(str(y).isdigit() for y in years):
            return inspect
        if not int(years[0]) <= int(value) <= int(years[-1]):
            return inspect
    return {"tool": "get_data", "arguments": {
        "pack_id": pack, "source_id": source, "metrics": [metric],
        "filters": deepcopy(filters), "limit": args.get("limit", 25),
    }}


def mcp_pack_metric_search(payload: Any, *, query: str, source_metadata: SourceMetadataLoader = None) -> Any:
    """get_pack(search): compact metric lines whose id, name, description, or keywords match every term."""
    if not isinstance(payload, dict):
        return payload
    canada = payload.get("pack_id") == "can_census"
    result = (_copy_present(payload, ("pack_id", "pack_name", "pack_version", "build_id", "license"))
              if canada else _pack_base(payload, "data", source_metadata))
    tokens = _search_tokens(query)
    index = _pack_metric_index(payload, source_metadata)
    matching_layers = []
    for entry in index:
        taxonomy = _layer_taxonomy(entry)
        labels = [taxonomy.get("subcategory") or "", *(taxonomy.get("subcategories") or ())]
        if tokens and any(tokens == _search_tokens(label) for label in labels):
            matching_layers.append(entry["source_id"])
    if matching_layers:
        result["matching_layers"] = matching_layers
    locations = _metric_locations(index)
    is_census = result.get("pack_id") == census_discovery.PACK_ID
    ranked: list[tuple[tuple, int, dict[str, Any]]] = []
    order = 0
    for entry in index:
        for metric_id, record in entry["metrics"].items():
            if is_census:
                rank = census_discovery.search_rank(query, metric_id, record, entry)
                if rank is None:
                    continue
            else:
                total_population = canada and sorted(tokens) == ["population", "total"] and metric_id == "population"
                if total_population:
                    matched = ((-1, False, False), ["metric_id"])
                else:
                    matched = _metric_match(tokens, metric_id, record)
                if canada and matched and not total_population:
                    # Prefixes include renter and rental, but never the end of parent.
                    words = _search_tokens(" ".join([metric_id, str(record.get("name") or ""),
                        str(record.get("keywords") or ""), str(record.get("description") or "")]))
                    if not all(any(word.startswith(token) for word in words) for token in tokens):
                        continue
                if matched is None:
                    continue
                rank, fields = matched
            others = [s for s in locations[metric_id] if s != entry["source_id"]]
            line = _compact_metric_line(metric_id, record, entry["source_id"], others)
            if is_census:
                line.update(census_discovery.metric_context(metric_id, record, entry, include_source=True))
            else:
                line["matched_fields"] = fields
            if canada:
                sid = entry["source_id"]
                level = entry["metadata"].get("geographic_level") or entry["source"].get("geographic_level")
                if not level and sid[-3:-1] == "_a" and sid[-1:].isdigit():
                    level = "admin_" + sid[-1]
                if level:
                    line["geographic_level"] = level
                if "65+" in query:
                    rank = (0 if metric_id in {"population_65_plus", "share_65_plus",
                            "july_population_estimate_age_65_plus"} else 1, *rank)
                line.pop("also_in_sources", None)
                line.pop("matched_fields", None)
                line = _copy_present(line, ("metric_id", "source_id", "name", "years", "unit",
                                             "geographic_level", "subcategory", "scope_note", "observation_years", "top_code"))
                years = entry["metadata"].get("available_years") or []
                bounds = line.get("years")
                if (isinstance(bounds, list) and len(bounds) == 2 and all(type(y) is int for y in bounds)
                        and isinstance(years, list) and all(type(y) is int for y in years)):
                    periods = []
                    for year in sorted(set(years)):
                        if not bounds[0] <= year <= bounds[1]:
                            continue
                        if periods and year == periods[-1][1] + 1:
                            periods[-1][1] = year
                        else:
                            periods.append([year, year])
                    if len(periods) > 1:
                        line["source_periods"] = periods
            ranked.append((rank, order, line))
            order += 1
    ranked.sort(key=lambda item: (item[0], item[1]))
    matches = [line for _, _, line in ranked]
    result["detail"] = "metric_search"
    result["search"] = query
    result["match_count"] = len(matches)
    result["truncated"] = len(matches) > PACK_METRIC_SEARCH_LIMIT
    result["metrics"] = matches[:PACK_METRIC_SEARCH_LIMIT]
    if matches:
        result["next_step"] = _search_next_step(result, matches[0], index)
    else:
        result.pop("next_step", None)
    headings = []
    for entry in index:
        if "value" not in entry["metrics"]:
            continue
        for item in _profile_fields(entry):
            field = item["field"]
            editions = item["editions"]
            body = " ".join(_search_tokens(field))
            years = {str(year) for year in editions}
            if tokens and all(token in body or token in years for token in tokens):
                headings.append({"source_id": entry["source_id"], "metric_id": "value",
                                 "field": field, "editions": list(editions)})
    if headings:
        headings.sort(key=lambda item: (item["field"].casefold() != query.strip().casefold(),
                                        item["field"].casefold(), item["source_id"]))
        result["profile_matches"] = headings[:PACK_METRIC_SEARCH_LIMIT]
        result["profile_match_count"] = len(headings)
        result["truncated"] |= len(headings) > PACK_METRIC_SEARCH_LIMIT
        result["next_step"] = {"tool": "get_pack", "arguments": {
            "pack_id": result["pack_id"], "source_id": headings[0]["source_id"]}}
    if result.get("pack_id") == "usa_cbp" and tokens and any(e["source_id"] == "cbp" for e in index):
        sectors = [
            {"source_id": "cbp", "field": "naics", "value": code + "----", "name": name}
            for code, name in census_discovery.CBP_SECTORS.items()
            if all(token in [code, *_search_tokens(name)] for token in tokens)
        ]
        if sectors:
            result["filter_matches"] = sectors
            result["filter_match_count"] = len(sectors)
            result["filter_hint"] = "Use the exact value in filters.equals.naics with emp for employment or est for establishments."
            if not matches:
                result["next_step"] = {"tool": "get_pack", "arguments": {"pack_id": "usa_cbp", "source_id": "cbp"}}
    if not matches and not headings and not result.get("filter_matches"):
        result["retry_hint"] = "No field matched every term. Try fewer or broader terms, or list a source with source_id."
    if canada:
        result["catalog"] = "data"
        result["kind"] = "data_pack"
        result["source_detail_hint"] = "Pass source_id to get_pack for all fields, full scope and citations."
        if any(line["metric_id"].startswith("annual_") and "source_periods" in line
               for line in result["metrics"]):
            result["series_hint"] = ("For Canada and provinces, match the same metric and level across sources. "
                "Use 17-10-0153 for years ending 2002-2025. Check the corresponding extension table "
                "for earlier years and 2026. Years end June 30. Some components ended earlier.")
    if result.get("pack_id") in {"world_bank_wdi", "un_sdg", "un_wpp"}:
        # Build the executable next step before dropping the pack's unrelated
        # starter query, geographic roster and release history from searches.
        result = _copy_present(result, (
            "catalog", "kind", "detail", "pack_id", "pack_name", "pack_version", "build_id",
            "temporal_coverage", "canonical_available_through", "license", "licenses", "license_scope",
            "redistribution_status", "commercial_use", "obligations", "citation", "attribution_text", "provenance",
            "search", "match_count", "truncated", "metrics", "retry_hint", "next_step",
        ))
    return result


def pack_download_payload(pack_id: str, *, catalog: str, payload: Any) -> dict[str, Any]:
    """Return a link-only raw-metadata handoff and the executable next call."""
    selected_catalog = str(catalog or "data").strip().lower()
    if selected_catalog not in {"data", "geometry"}:
        raise ValueError("catalog must be 'data' or 'geometry'")
    normalized = str(pack_id or "").strip()
    return {
        "ok": True,
        "catalog": selected_catalog,
        "kind": "tool_family" if selected_catalog == "geometry" else "data_pack",
        "pack_id": normalized,
        "detail": "download",
        "download_url": _pack_download_links(payload, normalized, selected_catalog)[0],
        "download_metadata_url": _pack_download_links(payload, normalized, selected_catalog)[1],
        "media_type": _pack_download_links(payload, normalized, selected_catalog)[2],
        "next_step": _data_query_call(payload if isinstance(payload, dict) else {"pack_id": normalized}),
    }
