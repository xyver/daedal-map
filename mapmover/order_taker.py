"""
Order Taker - interprets user requests into structured orders.
Single LLM call using catalog.json and conversions.json for data awareness.
"""

from __future__ import annotations

import re

import re

from dotenv import load_dotenv

from .data_loading import load_catalog, load_source_metadata
from .llm_tools import TOOLS, execute_tool, format_tool_result_for_llm
from .progress_bus import ProgressEvent
from .runtime.preprocessor_context_runtime import build_tier3_context, build_tier4_context
from .runtime.llm_policy import resolve_lane_llm_selection
from .runtime.local_ai_extension import run_explore_chat
from .runtime.geography_reference import load_conversions
from .explore_prompt import build_explore_system_prompt
from .runtime.order_taker_response import parse_llm_response

# Messages of chat history the LLM sees; the frontend sends the same number.
CHAT_HISTORY_LLM_LIMIT = 8


EXPLORER_TOOL_PROGRESS_MESSAGES = {
    "get_source_details": "Looking up source details...",
    "get_source_reference": "Reading source documentation...",
    "list_source_metrics": "Listing available metrics...",
    "list_multiple_sources_metrics": "Comparing source metrics...",
    "list_packs": "Listing available packs...",
    "get_pack_details": "Looking up pack details...",
}

load_dotenv()

MAX_HISTORY_CONTEXT_CHARS = 6000
MAX_HISTORY_MESSAGE_CHARS = 1500


def _bounded_chat_history(chat_history: list | None) -> list[dict]:
    """Keep recent conversational references without replaying unbounded text."""
    remaining = MAX_HISTORY_CONTEXT_CHARS
    selected = []
    for message in reversed((chat_history or [])[-CHAT_HISTORY_LLM_LIMIT:]):
        if not isinstance(message, dict):
            continue
        role = message.get("role")
        content = message.get("content")
        if role not in {"user", "assistant"} or not isinstance(content, str) or not content.strip():
            continue
        limit = min(MAX_HISTORY_MESSAGE_CHARS, remaining)
        if limit <= 0:
            break
        selected.append({"role": role, "content": content[-limit:]})
        remaining -= min(len(content), limit)
    return list(reversed(selected))


def _conversation_anchor(user_query: str, chat_history: list | None, hints: dict | None) -> dict:
    """Carry an explicitly named source and broad region into a short follow-up."""
    from .explore.preprocessor_runtime import detect_source_candidates, resolve_regions

    def explicit_source(text: str) -> dict | None:
        candidates = detect_source_candidates(text).get("candidates") or []
        if not candidates:
            return None
        # A provider name can match every source in its pack. If the same
        # request also names a topic, keep the source that matches that topic.
        for candidate in candidates:
            matched = str(candidate.get("matched_text") or "").strip().lower()
            if not matched or len(matched.split()) != 1:
                continue
            if any(
                other.get("pack_id") == candidate.get("pack_id")
                and len(str(other.get("matched_text") or "").split()) > 1
                and matched not in str(other.get("matched_text") or "").lower()
                for other in candidates
            ):
                return candidate
        best = candidates[0]
        matched = str(best.get("matched_text") or "").strip()
        if best.get("match_type") in {"source_id", "sdg_alias"} or (len(matched.split()) >= 2 and len(matched) >= 8):
            return best
        return None

    anchor = {}
    current_source = explicit_source(user_query)
    if current_source:
        anchor["source"] = current_source
    else:
        for message in reversed(chat_history or []):
            if isinstance(message, dict) and message.get("role") == "user":
                source = explicit_source(str(message.get("content") or ""))
                if source:
                    anchor["source"] = source
                    break
    current_regions = resolve_regions(user_query)
    current_broad = next((region for region in current_regions if int(region.get("count") or 0) > 1), None)
    if current_broad:
        anchor["region"] = current_broad["match"]
    elif not (hints or {}).get("regions"):
        for message in reversed(chat_history or []):
            if isinstance(message, dict) and message.get("role") == "user":
                regions = resolve_regions(str(message.get("content") or ""))
                broad = next((region for region in regions if int(region.get("count") or 0) > 1), None)
                if broad:
                    anchor["region"] = broad["match"]
                    break
    return anchor


def _ground_followup_order(result: dict, anchor: dict) -> dict:
    if result.get("type") != "order" or not anchor:
        return result
    items = (result.get("order") or {}).get("items") or []
    source = anchor.get("source")
    if source and any(
        item.get("source_id") != source["source_id"]
        for item in items if isinstance(item, dict) and item.get("source_id")
    ):
        return {"type": "clarify", "message": f"I found your earlier request for {source['source_name']}, but could not match this follow-up to one of its metrics. Which metric should I use?"}
    if anchor.get("region"):
        for item in items:
            if isinstance(item, dict) and not item.get("region"):
                item["region"] = anchor["region"]
    return result


def _expand_explicit_metric_subset(result: dict, user_query: str) -> dict:
    """Honor an explicit 'all <named topics> metrics' request using source metadata."""
    if result.get("type") != "order":
        return result
    match = re.search(r"\ball\s+(.{3,120}?)\s+(?:metrics|indicators)\b", user_query.lower())
    if not match:
        return result
    order = result.get("order") or {}
    items = order.get("items") or []
    source_ids = {item.get("source_id") for item in items if isinstance(item, dict)}
    if len(source_ids) != 1 or not items:
        return result
    source_id = next(iter(source_ids))
    metadata = load_source_metadata(source_id) or {}
    metrics = metadata.get("metrics") or {}
    if not isinstance(metrics, dict) or not metrics:
        return result

    segments = re.split(r"\s+and\s+|\s*,\s*|\s*/\s*", match.group(1))
    ignore = {"the", "of", "for", "in", "data", "available", "related", "specific", "education", "economic"}
    selected = []
    for segment in segments:
        words = {word for word in re.findall(r"[a-z0-9]+", segment) if word not in ignore}
        if not words:
            return result
        matches = []
        for metric_id, info in metrics.items():
            name = info.get("name", "") if isinstance(info, dict) else str(info)
            metric_words = set(re.findall(r"[a-z0-9]+", f"{metric_id} {name}".lower()))
            if words.issubset(metric_words):
                matches.append(metric_id)
        if not matches:
            return result
        selected.extend(metric_id for metric_id in matches if metric_id not in selected)
    if len(selected) <= len(items):
        return result

    base_item = items[0]
    order["items"] = [{**base_item, "metric": metric_id} for metric_id in selected]
    order["summary"] = f"{len(selected)} selected metrics from {metadata.get('source_name') or source_id}"
    result["summary"] = order["summary"]
    return result


def interpret_request(
    user_query: str,
    chat_history: list = None,
    hints: dict = None,
    progress=None,
    usage_recorder=None,
    system_prompt_builder=build_explore_system_prompt,
    llm_selection=None,
) -> dict:
    """
    Interpret user request and return structured order or response.
    """
    catalog = load_catalog()
    conversions = load_conversions()
    system_prompt = system_prompt_builder(catalog, conversions)
    anchor = _conversation_anchor(user_query, chat_history, hints)

    messages = [{"role": "system", "content": system_prompt}]
    if anchor:
        context = []
        if anchor.get("source"):
            source = anchor["source"]
            context.append(f"The user's latest explicitly named source is {source['source_name']} (source_id: {source['source_id']}). Keep this source for the current follow-up; verify the requested metric exists in it.")
        if anchor.get("region"):
            context.append(f"The latest broad region is {anchor['region']}. Preserve it unless the user changes place.")
        messages.append({"role": "system", "content": "[CONVERSATION ANCHOR]\n" + "\n".join(context)})
    if hints:
        context_parts = []
        tier3_context = build_tier3_context(hints)
        if tier3_context:
            context_parts.append(tier3_context)
        tier4_context = build_tier4_context(hints)
        if tier4_context:
            context_parts.append(tier4_context)
        if context_parts:
            messages.append({
                "role": "system",
                "content": "[CURRENT CONTEXT - USE THIS FOR THE CURRENT QUERY]\n" + "\n".join(context_parts),
            })

    messages.extend(_bounded_chat_history(chat_history))

    messages.append({"role": "user", "content": user_query})

    llm_selection = llm_selection or resolve_lane_llm_selection("explore_fast_haiku_default")
    system_content = ""
    chat_messages = []
    for msg in messages:
        if msg["role"] == "system":
            system_content += msg["content"] + "\n\n"
        else:
            chat_messages.append(msg)

    from .llm_usage import ensure_recorder

    usage_recorder, owns_recorder = ensure_recorder(
        usage_recorder, surface="explorer", call_kind="order_taker",
    )
    try:
        def on_tool_call(tool_name: str, tool_input: dict, iteration: int) -> str:
            if progress is not None:
                progress(ProgressEvent(
                    stage="tool",
                    message=EXPLORER_TOOL_PROGRESS_MESSAGES.get(tool_name, f"Running {tool_name}..."),
                    extra={"tool": tool_name, "iteration": iteration},
                ))
            return format_tool_result_for_llm(execute_tool(tool_name, tool_input))

        content = run_explore_chat(
            selection=llm_selection,
            system_prompt=system_content.strip(),
            messages=chat_messages,
            tool_definitions=TOOLS,
            on_tool_call=on_tool_call,
            on_response=usage_recorder.record if usage_recorder is not None else None,
        )
        grounded = _ground_followup_order(
            parse_llm_response(content.strip(), hints=hints, user_query=user_query),
            anchor,
        )
        return _expand_explicit_metric_subset(grounded, user_query)
    finally:
        if owns_recorder:
            usage_recorder.flush(skip_if_empty=True)
