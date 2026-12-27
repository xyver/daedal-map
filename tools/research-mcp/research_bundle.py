from __future__ import annotations

import json
import sys
import traceback
from pathlib import Path
from typing import Any

from fastapi import Request
from fastapi.responses import JSONResponse


BUNDLE_DIR = Path(__file__).resolve().parent
if str(BUNDLE_DIR) not in sys.path:
    sys.path.insert(0, str(BUNDLE_DIR))

import research_mcp_module  # noqa: E402
from contracts.mcp_runtime import jsonrpc_error_envelope, jsonrpc_result_envelope  # noqa: E402


PROVIDER_SLUG = "research"
MCP_PROTOCOL_VERSION = "2025-06-18"
_PROGRAM = BUNDLE_DIR / "program.json"
if not _PROGRAM.is_file():
    _PROGRAM = BUNDLE_DIR.parents[1] / "program.json"
SERVER_INFO = {
    "name": "com.daedalmap/research-local",
    "title": "DaedalMap Local Research MCP",
    "version": json.loads(_PROGRAM.read_bytes())["version"] if _PROGRAM.is_file() else "0.1.0",
}
INSTRUCTIONS = (
    "Explore the selected local library with get_catalog, search_research_sources and get_research_pack. "
    "Use get_data for one installed pack and source. For exact pack and source pairs, use "
    "prepare_research_corpus and repeat allowed_source_ids on each get_data call. For a question, use ask_research_sources "
    "to select the corpus. Pass its full source_ids as allowed_source_ids to each get_data call or "
    "use query_research_source_data with the same source_ids. No selection persists between calls. Use "
    "resolve_research_geography before setting filters.region_ids from a human "
    "place name, regional group, or alias; copy its returned canonical loc_ids "
    "unchanged rather than guessing ids. Call "
    "get_research_pack for the selected packs before constructing queries. For "
    "multi-source packs, call it again with the relevant source_ids when "
    "source_selection_required is true. Use only the exact metrics, "
    "filterable_fields, and sortable_fields it returns (do not invent metric or "
    "filter names). Follow its research_query_contract for filter placement, "
    "time shape, and default/max row limits. If a query returns query_too_broad, "
    "narrow by region_ids, time, or aggregation before retrying; do not bypass "
    "the source boundary. Answer in the calling client model. Do not answer "
    "from the entire catalog when no source boundary is active, do not claim "
    "global/all-basin coverage unless the evidence calls actually covered it, "
    "and label any outside model knowledge as outside the returned data. "
    "For U.S. census tract comparisons across decennial boundary editions, call compare_tracts "
    "directly with a county or tract loc_id when USA geometry is installed."
)
RESOURCE_MODE_URI = "daedalmap://research/mode"
RESOURCE_BOOTSTRAP_URI = "daedalmap://research/bootstrap"
RESOURCE_SETUP_URI = "daedalmap://research/setup"


def _research_tool_definitions() -> list[dict[str, Any]]:
    from copy import deepcopy
    from contracts.research import corpus_tool_definition, source_boundary_schema

    local_files = not research_mcp_module._query_policy().hosted

    tools = [
        {
            "name": "get_tool_help",
            "title": "Get Research Tool Help",
            "description": "Return the strict schema, use/refusal guidance, example, outputs, and next calls for one exact Research MCP tool. Use how_research_mcp_works for the family workflow.",
            "inputSchema": {
                "type": "object",
                "properties": {"tool_name": {"type": "string", "description": "Exact Research MCP tool name from tools/list."}},
                "required": ["tool_name"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "how_research_mcp_works",
            "title": "How Research MCP Works",
            "description": "Explain the source-bound Research MCP workflow, when to search or resolve sources, and how to ask a question.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "question": {"type": "string", "description": "Optional user wording, such as 'how do you work?'."},
                },
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "where_is_research_data",
            "title": "Where Is Research Data",
            "description": "Report the source folder selected when the downloadable server started and its Research packs and sources.",
            "inputSchema": {
                "type": "object",
                "properties": {},
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "get_catalog",
            "title": "Get Research Catalog",
            "description": "List available data packs in this server's active installed catalog. Use get_research_pack for a selected pack's source and query details.",
            "inputSchema": {
                "type": "object",
                "properties": {"catalog": {"type": "string", "enum": ["data"], "description": "The Research data catalog."}},
                "required": ["catalog"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "resolve_research_geography",
            "title": "Resolve Research Geography",
            "description": "Resolve human place names, canonical loc_ids, and named regional groups through DaedalMap's shared geometry/crosswalk resolver. Use before setting query filters.region_ids; unresolved names return an explicit error rather than an empty data result.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "locations": {
                        "anyOf": [{"type": "array", "items": {"type": "string"}, "minItems": 1}, {"type": "string"}],
                        "description": "Human place names, canonical loc_ids, or named regional groups such as 'Mediterranean Sea'.",
                    },
                    "country_hint": {"type": "string", "description": "Optional country context when a place name is ambiguous."},
                },
                "required": ["locations"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "compare_tracts",
            "title": "Compare U.S. Census Tracts Across Decades",
            "description": (
                "Find comparable groups of U.S. census tracts linked by positive land overlap "
                "between two decennial boundary editions. Supply a county or tract loc_id. "
                "Requires installed USA geometry with the tract relationship tables. "
                "Use the groups to compare whole tracts. Land overlap measures only link significance."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "loc_id": {
                        "type": "string", "pattern": "^USA-[A-Z]{2}-[0-9]{3}(-[0-9]{6})?$",
                        "description": "Canonical U.S. county or census tract loc_id.",
                    },
                    "from_year": {"type": "integer", "enum": [2000, 2010, 2020],
                                  "description": "Starting boundary edition."},
                    "to_year": {"type": "integer", "enum": [2000, 2010, 2020],
                                "description": "A different boundary edition. Nonadjacent editions are supported."},
                    "min_share": {
                        "type": "number", "minimum": 0, "maximum": 1, "default": 0,
                        "description": "Exploratory fraction for filtering small land overlaps. "
                                       "A link must meet this share on at least one side. Zero retains every positive-land link.",
                    },
                    "offset": {"type": "integer", "minimum": 0, "default": 0,
                               "description": "Offset for the page of comparable groups. Use next_offset to continue."},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 100, "default": 100,
                              "description": "Maximum groups to return on this page."},
                },
                "required": ["loc_id", "from_year", "to_year"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "search_research_sources",
            "title": "Search Research Sources",
            "description": "Free discovery over DaedalMap pack/source metadata before creating a source-bound Research corpus.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Natural-language source need or topic."},
                    "geography": {"type": "string", "description": "Optional geographic scope hint."},
                    "time_window": {"type": "string", "description": "Optional time-window hint."},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 50},
                },
                "required": ["query"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "resolve_research_corpus_intent",
            "title": "Resolve Research Corpus Intent",
            "description": "Map a natural-language source request to candidate DaedalMap pack/source ids.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Source-selection request, not the final analysis question."},
                    "allow_packs": {"type": "boolean", "description": "Allow pack-level matches. Default true."},
                    "include_sources": {"type": "boolean", "description": "Expand matched packs to source ids. Default true."},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 50},
                },
                "required": ["query"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "get_research_pack",
            "title": "Get Research Pack",
            "description": "Return the existing DaedalMap Agent/API pack-detail contract plus a source-specific Research query contract for exact metrics, filter placement, sorts, time shape, coverage, and row limits.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "pack_id": {
                        "type": "string",
                        "description": "One pack id selected for the Research corpus.",
                    },
                    "search": {
                        "type": "string", "minLength": 1,
                        "description": "Search selectable fields and profile headings with editions. Optionally restrict by source_ids.",
                    },
                    "source_ids": {
                        "anyOf": [{"type": "array", "items": {"type": "string"}}, {"type": "string"}],
                        "description": "Optional source ids from this pack. Use this to load full exact metric definitions after the compact pack overview.",
                    },
                },
                "required": ["pack_id"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
        {
            "name": "ask_research_sources",
            "title": "Ask Research Sources",
            "description": "Bind a Research question to an explicit active corpus of DaedalMap source ids. Call this after search/resolve and before query_research_source_data. This tool never runs a hidden server-side LLM; the calling client model should reason from deterministic source/data results.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "pack_ids": {
                        "anyOf": [{"type": "array", "items": {"type": "string"}}, {"type": "string"}],
                        "description": "Pack ids such as earthquakes, wildfires, and currency.",
                    },
                    "source_ids": {
                        "anyOf": [{"type": "array", "items": {"type": "string"}}, {"type": "string"}],
                        "description": "Concrete source ids when source-level control is needed.",
                    },
                    "question": {"type": "string"},
                },
                "required": ["question"],
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": False},
        },
        {
            "name": "query_research_source_data",
            "title": "Query Research Source Data",
            "description": "Read evidence rows from one source. Supply either source_ids for an exact selection or pack_ids for whole packs. Choose one query.source_id within that selection.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "source_ids": {
                        "anyOf": [{"type": "array", "items": {"type": "string"}}, {"type": "string"}],
                        "description": "Full allowed source boundary returned by ask_research_sources. Copy it unchanged into each evidence query, even though query.source_id selects one source inside it.",
                    },
                    "pack_ids": {
                        "anyOf": [{"type": "array", "items": {"type": "string"}}, {"type": "string"}],
                        "description": "Use pack_ids alone only when the whole pack is selected. Never combine with source_ids on a query.",
                    },
                    "query": {
                        "type": "object",
                        "description": "Canonical query_dataset payload for one source inside the supplied Research corpus.",
                        "properties": {
                            "request_id": {
                                "type": "string",
                                "description": "Optional caller-generated trace id.",
                            },
                            "source_id": {
                                "type": "string",
                                "description": "One exact source_id from the supplied source_ids boundary.",
                            },
                            "metrics": {
                                "type": "array",
                                "items": {"type": "string"},
                                "minItems": 1,
                                "description": "Exact selectable ids from get_research_pack, including numeric measures, text and codes.",
                            },
                            "filters": {
                                "type": "object",
                                "properties": {
                                    "region_ids": {
                                        "type": "array",
                                        "items": {"type": "string"},
                                        "description": "Geographic loc_ids.",
                                    },
                                    "time": {
                                        "type": "object",
                                        "properties": {
                                            "value": {},
                                            "start": {},
                                            "end": {},
                                            "granularity": {"type": "string"},
                                        },
                                        "additionalProperties": False,
                                    },
                                    "equals": {
                                        "type": "object",
                                        "description": "Exact matches for published filterable_fields other than geography and time.",
                                    },
                                    "compare": {
                                        "type": "array",
                                        "items": {
                                            "type": "object",
                                            "properties": {
                                                "field": {"type": "string"},
                                                "op": {
                                                    "type": "string",
                                                    "enum": ["=", "!=", ">", ">=", "<", "<="],
                                                },
                                                "value": {},
                                            },
                                            "required": ["field", "op", "value"],
                                            "additionalProperties": False,
                                        },
                                    },
                                },
                                "additionalProperties": False,
                            },
                            "sort": {
                                "anyOf": [
                                    {
                                        "type": "object",
                                        "properties": {
                                            "field": {"type": "string"},
                                            "direction": {
                                                "type": "string",
                                                "enum": ["asc", "desc"],
                                            },
                                        },
                                        "required": ["field"],
                                        "additionalProperties": False,
                                    },
                                    {
                                        "type": "array",
                                        "items": {
                                            "type": "object",
                                            "properties": {
                                                "field": {"type": "string"},
                                                "direction": {
                                                    "type": "string",
                                                    "enum": ["asc", "desc"],
                                                },
                                            },
                                            "required": ["field"],
                                            "additionalProperties": False,
                                        },
                                    },
                                ],
                            },
                            "aggregation": {
                                "type": "object",
                                "description": "Optional source-approved event-count grouping. Read analysis_dimensions from get_research_pack first.",
                                "properties": {
                                    "dimensions": {
                                        "type": "array",
                                        "items": {"type": "string"},
                                        "minItems": 1,
                                        "maxItems": 2,
                                    },
                                    "include_labels": {
                                        "type": "array",
                                        "items": {"type": "string"},
                                    },
                                },
                                "required": ["dimensions"],
                                "additionalProperties": False,
                            },
                            "offset": {
                                "type": "integer", "minimum": 0,
                                "description": "Row offset. Use next_offset from the previous page with unchanged query and sort.",
                            },
                            "limit": {
                                "type": "integer",
                                "minimum": 1,
                                "description": "Positive page size. A null max_limit in get_research_pack means no hosted row ceiling.",
                            },
                        },
                        "required": ["source_id", "metrics"],
                        "additionalProperties": False,
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "Optional limit applied when query.limit is absent.",
                    },
                },
                "required": ["query"],
                # Some clients hide tools with top-level oneOf. Dispatch checks the boundary.
                "additionalProperties": False,
            },
            "annotations": {"readOnlyHint": True},
        },
    ]
    if local_files:
        for tool in tools:
            tool["inputSchema"]["properties"].get("limit", {}).pop("maximum", None)
    tools.append(corpus_tool_definition(installed=local_files))
    query = next(t for t in tools if t["name"] == "query_research_source_data")
    schema = deepcopy(query["inputSchema"]["properties"]["query"])
    schema["description"] = "Read one source in an installed pack, optionally within a selected corpus."
    schema["properties"]["pack_id"] = {"type": "string", "minLength": 1}
    schema["properties"]["source_id"]["description"] = "Exact source ID in this pack."
    schema["properties"]["allowed_source_ids"] = source_boundary_schema(installed=local_files)
    schema["required"].append("pack_id")
    tools.append({"name": "get_data", "title": "Read installed observations",
                  "description": schema["description"], "inputSchema": schema, "annotations": {"readOnlyHint": True}})
    return tools


def _research_resource_definitions() -> list[dict[str, Any]]:
    return [
        {
            "uri": RESOURCE_SETUP_URI,
            "name": "Research MCP Setup",
            "title": "Research MCP Setup",
            "description": "Local Research MCP data and client setup.",
            "mimeType": "text/markdown",
        },
        {
            "uri": RESOURCE_BOOTSTRAP_URI,
            "name": "Research MCP Bootstrap",
            "title": "Research MCP Bootstrap",
            "description": "Short startup guidance for source-bound Research MCP use.",
            "mimeType": "text/markdown",
        },
        {
            "uri": RESOURCE_MODE_URI,
            "name": "Research MCP Mode",
            "title": "Research MCP Mode",
            "description": "Research MCP source-bound workflow and limits.",
            "mimeType": "text/markdown",
        },
    ]


def _research_prompt_definitions() -> list[dict[str, Any]]:
    return [
        {
            "name": "daedalmap_research_assistant",
            "title": "DaedalMap Research Assistant",
            "description": "Explore installed sources or prepare a restricted study.",
            "arguments": [],
            "messages": [
                {
                    "role": "user",
                    "content": {
                        "type": "text",
                        "text": (
                            "Use get_research_pack and get_data for direct exploration. "
                            "For a bounded study, validate exact pairs with prepare_research_corpus "
                            "and send allowed_source_ids with every get_data call. "
                            "For question-based selection, follow the source discovery workflow. "
                            "If the user asks how this MCP works, call "
                            "how_research_mcp_works. "
                            "If the user names packs or topics, first call "
                            "resolve_research_corpus_intent. If the user needs "
                            "source discovery, call search_research_sources. "
                            "Then call ask_research_sources with explicit "
                            "pack_ids or source_ids. Call get_research_pack for "
                            "each selected pack before constructing data calls. "
                            "Use query_research_source_data "
                            "for deterministic rows inside that boundary, and keep "
                            "the source boundary visible in the response."
                        ),
                    },
                }
            ],
        }
    ]


def _jsonrpc_response(result: dict[str, Any], request_id: Any) -> JSONResponse:
    response = JSONResponse(jsonrpc_result_envelope(result, request_id))
    response.headers["MCP-Protocol-Version"] = MCP_PROTOCOL_VERSION
    response.headers["Cache-Control"] = "no-store"
    return response


def _jsonrpc_error(
    request_id: Any,
    code: int,
    message: str,
    *,
    data: dict[str, Any] | None = None,
    status_code: int = 200,
) -> JSONResponse:
    response = JSONResponse(
        jsonrpc_error_envelope(request_id, code, message, data=data),
        status_code=status_code,
    )
    response.headers["MCP-Protocol-Version"] = MCP_PROTOCOL_VERSION
    response.headers["Cache-Control"] = "no-store"
    return response


def _tool_result(payload: Any, *, is_error: bool = False) -> dict[str, Any]:
    from contracts.research import research_result_text

    text = research_result_text(payload)
    result: dict[str, Any] = {
        "content": [{"type": "text", "text": text}],
        "structuredContent": payload if isinstance(payload, (dict, list)) else {"value": payload},
    }
    if is_error:
        result["isError"] = True
    return result


def _resource_text_result(uri: str, text: str, *, mime_type: str = "text/markdown") -> dict[str, Any]:
    return {"contents": [{"uri": uri, "mimeType": mime_type, "text": text}]}


def _read_resource(uri: str) -> dict[str, Any] | None:
    if uri == RESOURCE_SETUP_URI:
        return _resource_text_result(uri, _read_bundle_text("docs/research_mcp_setup.md"))
    if uri == RESOURCE_BOOTSTRAP_URI:
        return _resource_text_result(uri, _read_bundle_text("docs/research_mcp_bootstrap.md"))
    if uri == RESOURCE_MODE_URI:
        return _resource_text_result(uri, _read_bundle_text("docs/research_mcp_mode.md"))
    return None


def _read_bundle_text(relative_path: str) -> str:
    return (BUNDLE_DIR / relative_path).read_text(encoding="utf-8")


def _render_prompt(name: str) -> dict[str, Any] | None:
    prompt = next((item for item in _research_prompt_definitions() if str(item.get("name") or "") == name), None)
    if not prompt:
        return None
    return {
        "description": prompt.get("description"),
        "messages": prompt.get("messages") or [],
    }


async def handle_get_info(request: Request) -> JSONResponse:
    response = JSONResponse(info_payload())
    response.headers["MCP-Protocol-Version"] = MCP_PROTOCOL_VERSION
    response.headers["Cache-Control"] = "no-store"
    return response


def info_payload() -> dict[str, Any]:
    return {
        "serverInfo": SERVER_INFO,
        "protocolVersion": MCP_PROTOCOL_VERSION,
        "transport": "streamable-http",
        "auth": "none (loopback local runtime)",
        "summary": "Explore installed data directly or restrict queries to selected sources.",
        "howToStart": [
            "Call how_research_mcp_works for startup instructions.",
            "Call resolve_research_corpus_intent or search_research_sources.",
            "Use get_research_pack and get_data for one installed source.",
            "Optionally validate exact pairs with prepare_research_corpus and repeat allowed_source_ids on each get_data call.",
            "For a question-bound study, call ask_research_sources with explicit pack_ids or source_ids.",
            "Call get_research_pack for selected packs and follow their published query rules.",
            "Inspect source_ids and source_versions before making claims.",
            "Use query_research_source_data for deterministic rows and let the calling client LLM do the reasoning.",
        ],
        "tools": [tool["name"] for tool in _research_tool_definitions()],
        "prompts": [prompt["name"] for prompt in _research_prompt_definitions()],
        "resources": [resource["uri"] for resource in _research_resource_definitions()],
        "private": False,
    }


async def handle_post_request(request: Request) -> JSONResponse:
    try:
        body = await request.json()
    except Exception:
        return _jsonrpc_error(None, -32700, "Parse error", status_code=400)

    if not isinstance(body, dict):
        return _jsonrpc_error(None, -32600, "Invalid Request", status_code=400)

    return await handle_jsonrpc_dict(body)


async def handle_jsonrpc_dict(body: dict[str, Any]) -> JSONResponse:
    request_id = body.get("id")
    method = str(body.get("method") or "").strip()
    params = body.get("params") or {}
    if params and not isinstance(params, dict):
        return _jsonrpc_error(request_id, -32602, "Invalid params")

    if method == "initialize":
        return _jsonrpc_response(
            {
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {
                    "tools": {"listChanged": False},
                    "resources": {"listChanged": False},
                    "prompts": {"listChanged": False},
                },
                "serverInfo": SERVER_INFO,
                "instructions": INSTRUCTIONS,
            },
            request_id,
        )

    if method in {"notifications/initialized", "notifications/cancelled"}:
        response = JSONResponse({}, status_code=202)
        response.headers["MCP-Protocol-Version"] = MCP_PROTOCOL_VERSION
        response.headers["Cache-Control"] = "no-store"
        return response

    if method == "ping":
        return _jsonrpc_response({}, request_id)

    if method == "tools/list":
        return _jsonrpc_response({"tools": _research_tool_definitions()}, request_id)

    if method == "resources/list":
        return _jsonrpc_response({"resources": _research_resource_definitions()}, request_id)

    if method == "resources/read":
        uri = str(params.get("uri") or "").strip()
        if not uri:
            return _jsonrpc_error(request_id, -32602, "Resource uri is required")
        payload = _read_resource(uri)
        if not payload:
            return _jsonrpc_error(request_id, -32602, f"Resource '{uri}' not found")
        return _jsonrpc_response(payload, request_id)

    if method == "prompts/list":
        return _jsonrpc_response({"prompts": _research_prompt_definitions()}, request_id)

    if method == "prompts/get":
        prompt_name = str(params.get("name") or "").strip()
        if not prompt_name:
            return _jsonrpc_error(request_id, -32602, "Prompt name is required")
        payload = _render_prompt(prompt_name)
        if not payload:
            return _jsonrpc_error(request_id, -32602, f"Prompt '{prompt_name}' not found")
        return _jsonrpc_response(payload, request_id)

    if method != "tools/call":
        return _jsonrpc_error(request_id, -32601, f"Method '{method}' not found")

    tool_name = str(params.get("name") or "").strip()
    arguments = params.get("arguments") or {}
    if not tool_name:
        return _jsonrpc_error(request_id, -32602, "Tool name is required")
    if arguments and not isinstance(arguments, dict):
        return _jsonrpc_error(request_id, -32602, "Tool arguments must be an object")
    if tool_name not in {tool["name"] for tool in _research_tool_definitions()}:
        return _jsonrpc_error(request_id, -32601, f"Tool '{tool_name}' not found")
    if tool_name == "get_catalog" and (set(arguments) != {"catalog"} or arguments.get("catalog") != "data"):
        return _jsonrpc_error(request_id, -32602, "get_catalog requires only catalog='data'")

    try:
        if tool_name == "get_tool_help":
            target_name = str(arguments.get("tool_name") or "").strip()
            target_definition = next((tool for tool in _research_tool_definitions() if tool["name"] == target_name), None)
            if target_definition is None:
                result = research_mcp_module._error_result(
                    "get_tool_help", "unknown_tool", f"Unknown Research MCP tool '{target_name}'."
                )
            else:
                result = research_mcp_module.research_tool_help_payload(target_name, target_definition)
        else:
            result = await research_mcp_module.call_tool_async(tool_name, arguments)
    except Exception as exc:
        print(
            f"[research_mcp_bundle] tool error tool={tool_name} exc={type(exc).__name__}: {exc}\n"
            f"{traceback.format_exc()}"
        )
        return _jsonrpc_error(
            request_id,
            -32603,
            "Internal Research MCP tool error",
            data={"tool_name": tool_name, "exception_type": type(exc).__name__},
            status_code=500,
        )

    is_error = result.get("outcome") == research_mcp_module.OUTCOME_ERROR or result.get("ok") is False
    return _jsonrpc_response(_tool_result(result, is_error=is_error), request_id)
