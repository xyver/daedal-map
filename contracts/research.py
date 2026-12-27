"""Research workflow shared by the hosted and installed adapters."""

from __future__ import annotations

from copy import deepcopy
import re
from typing import Any

RESEARCH_FACADES = frozenset({"research", "free/research"})
RESEARCH_WORKFLOW = (
    "Resolve a name with convert_reference (from_system='admin_text', iso3='GLOBAL' for countries or the country code for local names) or coordinates with resolve_point. "
    "Use get_catalog(catalog='data', loc_id=...) for coverage and get_pack for sources and metrics. "
    "Clarify ambiguous matches. Catalog candidates do not prove observations exist. "
    "Report overlapping counties separately from city data. For a study limited to selected sources, "
    "validate chosen pack and source pairs with prepare_research_corpus. "
    "Supply its allowed_source_ids and one exact source_id on each get_data call. "
    "This restriction applies only to that query. It does not carry over to other calls or event links. "
    "Keep the source, edition, geography and units with each result."
)
MAX_BOUNDARY = 100


def _boundary_size_schema(installed):
    return {"minItems": 1, "uniqueItems": True, **({} if installed else {"maxItems": MAX_BOUNDARY})}


def _valid_size(items, installed):
    return isinstance(items, list) and bool(items) and (installed or len(items) <= MAX_BOUNDARY)


def source_boundary_schema(*, installed=False):
    return {"type": "array", **_boundary_size_schema(installed),
            "items": {"type": "string", "minLength": 1, "pattern": r"^\S+$"},
            "description": "Optional list of exact source IDs for this query. Requires an explicit source_id in this list. No extra permissions."}


def source_in_boundary(source_id, allowed):
    return isinstance(source_id, str) and bool(source_id) and source_id in allowed


def boundary_error(source_id, allowed, *, installed=False):
    if (not _valid_size(allowed, installed)
            or any(not isinstance(item, str) or not re.fullmatch(r"\S+", item) for item in allowed)
            or len(set(allowed)) != len(allowed)):
        return {"code": "invalid_source_boundary",
                "message": "Provide distinct source IDs from get_research_pack." if installed else
                           f"Provide 1 to {MAX_BOUNDARY} distinct source IDs from get_pack."}
    if not isinstance(source_id, str) or not source_id.strip():
        return {"code": "missing_query_source", "message": "Choose one explicit source_id from allowed_source_ids."}
    if not source_in_boundary(source_id, allowed):
        return {"code": "source_outside_boundary",
                "message": "Selected source is outside this query's allowed_source_ids. Choose an approved source."}
    return None


def _terms(text):
    return {word for word in re.findall(r"[^\W_]+", text.casefold()) if len(word) > 2}


def _catalog_source_ids(row):
    ids, sources = row.get("source_ids"), row.get("sources")
    values = list(ids) if isinstance(ids, list) else []
    if isinstance(sources, list):
        values.extend(item.get("source_id") for item in sources if isinstance(item, dict))
    return list(dict.fromkeys(item for item in values if isinstance(item, str) and item))


def rank_catalog_packs(query_text, index, alias_ids):
    """Rank compact catalog records without loading or binding source detail."""
    tokens = _terms(query_text)
    matches = []
    for pack_id, pack in index.items():
        title = pack.get("title") or pack.get("pack_name") or pack_id
        summary = pack.get("short_description") or pack.get("catalog_short_description") or pack.get("description") or ""
        source_ids = _catalog_source_ids(pack)
        identity = _terms(f"{pack_id} {title}")
        fields = [summary, pack.get("category"), *(pack.get("data_types") or []), *source_ids]
        for upstream in pack.get("upstream_sources") or []:
            if isinstance(upstream, dict):
                fields.extend(upstream.get(k) for k in ("source_id", "agency", "agency_short", "notes"))
        matched = sorted(tokens & (identity | _terms(" ".join(str(v) for v in fields if v))))
        score = (0.7 if pack_id in alias_ids else 0.0) + (0.5 if pack_id in query_text else 0.0)
        score += 0.4 if title.casefold() in query_text else 0.0
        score += min(0.4, len(matched) * 0.04) + min(0.6, len(identity & tokens) * 0.2)
        if score:
            matches.append({"kind": "pack", "pack_id": pack_id, "title": title, "score": round(score, 3),
                            "matched_terms": matched[:12], "source_ids": source_ids,
                            "summary": summary, "category": pack.get("category"),
                            "data_types": pack.get("data_types") or [], "temporal_start": pack.get("temporal_start"),
                            "temporal_end": pack.get("temporal_end")})
    return sorted(matches, key=lambda item: (-item["score"], item["pack_id"]))


def prepare_source_data_query(
    *,
    normalize_ids, sources_for_pack, error_result,
    source_ids: list[str] | str | None,
    pack_ids: list[str] | str | None,
    query: dict[str, Any] | None,
    limit: int | None,
) -> dict[str, Any]:
    boundary_pack_ids = normalize_ids(pack_ids)
    boundary_source_ids = normalize_ids(source_ids)
    # A named pack must never silently widen an explicit source selection.
    if source_ids is not None and boundary_pack_ids:
        return error_result(
            "query_research_source_data", "mixed_source_boundary",
            "Pass only the full source_ids returned by ask_research_sources. Remove pack_ids from this query.",
        )
    for pack_id in boundary_pack_ids:
        for pack_source_id in sources_for_pack(pack_id):
            if pack_source_id not in boundary_source_ids:
                boundary_source_ids.append(pack_source_id)
    if not boundary_source_ids:
        return error_result(
            "query_research_source_data",
            "missing_source_boundary",
            "Provide source_ids or pack_ids from ask_research_sources before querying data.",
        )
    if not isinstance(query, dict):
        return error_result(
            "query_research_source_data",
            "invalid_query",
            "query must be a query_dataset-style object.",
        )

    payload = deepcopy(query)
    query_source_id = payload.get("source_id")
    if not isinstance(query_source_id, str) or not re.fullmatch(r"\S+", query_source_id):
        return error_result(
            "query_research_source_data",
            "missing_query_source",
            "query.source_id is required. Use one of the allowed source_ids.",
            {"allowed_source_ids": boundary_source_ids},
        )
    if not source_in_boundary(query_source_id, boundary_source_ids):
        return error_result(
            "query_research_source_data",
            "source_outside_boundary",
            f"Source '{query_source_id}' is not inside the active Research source boundary.",
            {"allowed_source_ids": boundary_source_ids, "requested_source_id": query_source_id},
        )
    if payload.get("pack_id"):
        return error_result(
            "query_research_source_data",
            "pack_query_not_supported",
            "Use a concrete query.source_id inside the Research boundary, not query.pack_id.",
        )
    if limit is not None and "limit" not in payload:
        payload["limit"] = limit
    return {
        "outcome": "ok",
        "payload": payload,
        "boundary_source_ids": boundary_source_ids,
    }


def search_pack_fields(detail, pack_id, source_ids, search, error_result):
    from contracts.mcp_discovery import mcp_pack_metric_search

    if not isinstance(search, str) or not search.strip():
        return error_result("get_research_pack", "invalid_search", "Pass a nonempty search term.")
    selected = {source["source_id"]: source for source in detail.get("sources") or []
                if isinstance(source, dict) and source.get("source_id")
                and (not source_ids or source["source_id"] in source_ids)}
    result = mcp_pack_metric_search(
        {**detail, "sources": list(selected.values())},
        query=search.strip(), source_metadata=selected.get,
    )
    return {
        "tool_name": "get_research_pack", "outcome": "ok",
        "pack_id": pack_id, "selected_source_ids": list(selected),
        **{key: result[key] for key in ("search", "match_count", "metrics", "profile_matches",
                                        "profile_match_count", "truncated") if key in result},
        "next_tool_step": "Use get_research_pack with matching source_ids for the query contract. "
                          "Use exact profile headings in filters.equals.field.",
    }


def research_result_text(payload):
    """Avoid doubling large pack contracts in text while retaining structured output."""
    import json

    if not isinstance(payload, (dict, list)):
        return str(payload)
    text = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    if (len(text) <= 16000 or not isinstance(payload, dict) or payload.get("outcome") != "ok"
            or payload.get("tool_name") != "get_research_pack" or "research_query_contract" not in payload):
        return text
    summary = {key: payload[key] for key in ("tool_name", "outcome", "pack_id", "next_tool_step",
               "source_selection_required", "selected_source_ids") if key in payload}
    available = payload.get("available_source_ids") or []
    summary.update(source_count=len(available), sample_source_ids=available[:12],
                   text_summary=True,
                   detail="Full contract in structuredContent. Use get_research_pack with search to narrow fields.")
    return json.dumps(summary, ensure_ascii=False)


def selected_source_details(index, source_ids, selected_packs, load_detail):
    """Read the requested source records once. Older catalogs may omit the source index."""
    remaining = set(source_ids)
    found = {}
    for pack_id, row in index.items():
        if not remaining:
            break
        declared = set(_catalog_source_ids(row))
        if pack_id not in selected_packs and declared.isdisjoint(remaining) and declared:
            continue
        detail = load_detail(pack_id) or {}
        for source in detail.get("sources") or []:
            if isinstance(source, dict) and source.get("source_id") in remaining:
                sid = source["source_id"]
                found[sid] = source
                remaining.remove(sid)
    return found


CORPUS_TOOL = "prepare_research_corpus"


def corpus_tool_definition(*, installed=False):
    title = "Prepare a research corpus"
    return {
        "name": CORPUS_TOOL, "title": title,
        "description": "Validate selected pack and source pairs against this catalog. Returns source IDs "
                       "for get_data queries limited to those sources. No data rows are read or session state saved.",
        "annotations": {"title": title, "readOnlyHint": True, "destructiveHint": False, "idempotentHint": True},
        "inputSchema": {
            "type": "object", "additionalProperties": False, "required": ["sources"],
            "properties": {"sources": {
                "type": "array", **_boundary_size_schema(installed),
                "items": {"type": "object", "additionalProperties": False, "required": ["pack_id", "source_id"],
                          "properties": {key: {"type": "string", "minLength": 1, "pattern": r"^\S+$"}
                                         for key in ("pack_id", "source_id")}},
            }},
            "examples": [{"sources": [{"pack_id": "world_bank_wdi", "source_id": "wb_economy"}]}],
        },
    }


def prepare_corpus(arguments, catalog, access_for_pack=None, *, free_only=True, installed=False, local_files=False):
    """Check explicit pairs against one catalog snapshot. No source expansion or substitution."""
    sources = arguments.get("sources")
    if (set(arguments) != {"sources"} or not _valid_size(sources, installed and local_files)
            or any(not isinstance(pair, dict) or set(pair) != {"pack_id", "source_id"}
                   or any(not isinstance(v, str) or not re.fullmatch(r"\S+", v) for v in pair.values())
                   for pair in sources)):
        return {"error": {"code": "invalid_corpus", "message":
                "Select one or more exact pack_id and source_id pairs from get_research_pack."
                if installed and local_files else f"Select 1 to {MAX_BOUNDARY} exact pack_id and source_id pairs."}}
    ids = [pair["source_id"] for pair in sources]
    if len(set(ids)) != len(ids):
        return {"error": {"code": "duplicate_source", "message": "Include each source ID only once."}}
    packs = {row["pack_id"]: row for row in catalog.get("packs") or [] if row.get("pack_id")}
    checked = {}
    entries = []
    for index, pair in enumerate(sources):
        pid, sid = pair["pack_id"], pair["source_id"]
        row = packs.get(pid)
        if row and pid not in checked:
            lane = "installed" if installed else access_for_pack(row).get("get_data")
            known = set(_catalog_source_ids(row))
            checked[pid] = (lane, known)
        lane, known = checked.get(pid, (None, set()))
        if installed and lane != "installed":
            return {"error": {"code": "unknown_pack", "index": index,
                              "message": "Choose a pack from the active library with get_catalog."}}
        if not installed and (lane not in {"free", "metered"} or (free_only and lane != "free")):
            return {"error": {"code": "pack_unavailable", "index": index,
                              "message": "Choose a published pack available on this endpoint from get_catalog."}}
        if sid not in known:
            return {"error": {"code": "source_not_verified", "index": index,
                              "message": "Cannot verify this source in the selected pack. Check "
                                         + ("get_research_pack" if installed else "get_pack") + " for exact IDs."}}
        entries.append(dict(pair) if installed else {**pair, "hosted_access": lane})
    return {"ok": True, "sources": entries, "source_count": len(ids), "allowed_source_ids": ids,
            "catalog_generated_at": catalog.get("generated_at"),
            "usage": "Pass allowed_source_ids and one listed pack_id and source_id on each get_data call limited to these sources. "
                     "No session is saved. Retrieval checks current access and license terms separately."}
