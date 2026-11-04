"""Progressive public discovery projections for MCP catalog tools.

The generated catalogs remain the source of truth. Lite views return only the
fields needed to choose a pack and the next tool. Full MCP views add query
metadata; download views hand off the complete raw JSON without embedding it.
"""
from __future__ import annotations

from copy import deepcopy
from typing import Any


APP_ORIGIN = "https://app.daedalmap.com"
DATA_CATALOG_DOWNLOAD_URL = f"{APP_ORIGIN}/api/v1/catalog/download"
GEOMETRY_CATALOG_DOWNLOAD_URL = (
    f"{APP_ORIGIN}/api/v1/geometry/catalog/download"
)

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
    "goal": "Find a published pack, learn its exact contract, then retrieve only the requested rows.",
    "steps": [
        {
            "stage": "discover",
            "tool": "get_catalog",
            "arguments": {"catalog": "data", "detail": "lite"},
            "outcome": "Choose one pack_id from its topic, geography, and time coverage.",
        },
        {
            "stage": "inspect",
            "tool": "get_pack",
            "arguments": {"catalog": "data", "pack_id": "<selected pack_id>", "detail": "lite"},
            "outcome": "Choose exact metrics, dimensions, filters, geography, and time bounds.",
        },
        {
            "stage": "retrieve",
            "tool": "get_data",
            "arguments": {"pack_id": "<selected pack_id>", "metrics": ["<selected metric_id>"], "filters": {}, "limit": 100},
            "outcome": "Return the requested published data rows.",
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
        arguments.pop("source_id", None)
        arguments.setdefault("pack_id", str(payload.get("pack_id") or "<selected pack_id>"))
        arguments.setdefault("metrics", [])
        arguments.setdefault("filters", {})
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
            "title",
            "description",
            "catalog_short_description",
            "category",
            "data_types",
            "location",
            "topic_tags",
            "temporal_coverage",
            "coverage_description",
            "canonical_available_through",
            "live_updates_enabled",
            "processing_state",
            "source_count",
            "source_ids",
            "metric_count",
            "supported_query_shapes",
            "preferred_tool",
            "live_fallback_tool",
            "live_fallback_when",
            "pricing",
            "routing",
        ),
    )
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
    result.update({
        "catalog": selected_catalog,
        "kind": "tool_family" if selected_catalog == "geometry" else "data_pack",
        "detail": "lite",
        "download_url": f"{APP_ORIGIN}/api/v1/packs/{pack_id}/download" if pack_id else None,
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


def mcp_full_pack_detail(payload: Any, *, catalog: str) -> Any:
    """Return bounded, executable pack metadata without expanding source records."""
    if not isinstance(payload, dict):
        return payload
    result = compact_pack_detail(payload, catalog=catalog)
    # The public get_pack schema has one exact pack_id selector. These older
    # handoffs included removed catalog/detail arguments and invite retry loops.
    result.pop("full_call", None)
    result.pop("download_call", None)
    result["detail"] = "query_metadata"
    if result.get("preferred_tool") in {
        "query_dataset", "get_earthquake_events", "get_volcanic_activity", "get_tsunami_events", "get_fx_rates",
    }:
        result["preferred_tool"] = "get_data"
    source_summaries: list[dict[str, Any]] = []
    all_metric_ids: set[str] = set()
    for source in payload.get("sources") or []:
        if not isinstance(source, dict):
            continue
        metrics = source.get("metrics")
        if isinstance(metrics, dict):
            metric_ids = sorted(str(key) for key in metrics if str(key))
        elif isinstance(metrics, list):
            metric_ids = sorted({
                str(value if isinstance(value, str) else value.get("metric_id") or value.get("id") or "")
                for value in metrics if isinstance(value, (str, dict))
            } - {""})
        elif isinstance(source.get("metric_ids"), list):
            metric_ids = sorted({str(value) for value in source["metric_ids"] if str(value)})
        else:
            metric_ids = []
        all_metric_ids.update(metric_ids)
        source_summaries.append({
            **_copy_present(source, ("source_id", "source_name", "time_granularity", "geographic_level")),
            "metric_count": len(metric_ids),
            "metric_ids": metric_ids,
        })
    if source_summaries:
        result["sources"] = source_summaries
        result["source_count"] = len(source_summaries)
    if all_metric_ids:
        result["metric_count"] = len(all_metric_ids)
    elif isinstance(payload.get("metrics"), dict):
        result["metric_ids"] = sorted(str(key) for key in payload["metrics"] if str(key))
        result["metric_count"] = len(result["metric_ids"])
    return result


