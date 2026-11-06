"""Ops chat."""

from __future__ import annotations

import json
from mapmover.runtime.llm_policy import sampling_kwargs
from mapmover.ops.answers import _try_direct_ops_answer, _try_wildfire_snapshot_filter_result
from mapmover.ops.focus_results import _try_exact_event_result, _try_focus_result
from mapmover.ops.history import build_targeted_history_context
from mapmover.ops.llm import _extract_text, _history_messages
from mapmover.ops.nws_answers import _try_nws_severity_increase_answer
from mapmover.ops.query_intent import _query_requests_broad_recent_changes
from mapmover.ops.report import _build_prompt_safe_ops_report, build_ops_report
from mapmover.ops.selected_popup import _try_selected_history_answer


def run_ops_chat(
    *,
    query: str,
    chat_history: list | None,
    watch: dict,
    effective_feeds: list[str],
    ops_orchestrator,
    usage_recorder,
    cache,
    selected_popup: dict | None = None,
) -> dict:
    if not effective_feeds:
        return {
            "type": "chat",
            "message": "Ops has no active feeds in this watch yet.",
            "watch_id": watch.get("watch_id"),
            "watch_context": watch,
            "effective_feeds": [],
        }

    preloaded = ops_orchestrator.preprocess(
        query=query,
        watch_context={
            "label": watch.get("label"),
            "sources": effective_feeds,
            "available_sources": watch.get("available_feeds") or [],
            "inactive_sources": watch.get("inactive_feeds") or [],
            "geography": watch.get("geography"),
        },
    )
    hints = preloaded.get("hints") if isinstance(preloaded, dict) else {}
    watch_context = preloaded.get("watch_context") if isinstance(preloaded, dict) else {}
    report_history_feeds = effective_feeds if _query_requests_broad_recent_changes(query) else []

    report = build_ops_report(
        watch=watch,
        effective_feeds=effective_feeds,
        history_feeds=report_history_feeds,
    )
    if isinstance(getattr(cache, "map_state", None), dict):
        cache.map_state["ops_report"] = report

    nws_severity_answer = _try_nws_severity_increase_answer(
        query=query,
        effective_feeds=effective_feeds,
        chat_history=chat_history,
        report=report,
        cache=cache,
        hints=hints,
    )
    if nws_severity_answer:
        result = {
            "type": "chat",
            "message": nws_severity_answer,
            "summary": f"Ops watch: {watch.get('label') or 'Watch'} | feeds: {', '.join(effective_feeds)}",
            "watch_id": watch.get("watch_id"),
            "watch_context": watch,
            "effective_feeds": effective_feeds,
            "ops_report": report,
        }
        if report.get("display_payloads"):
            result["display_payloads"] = report.get("display_payloads")
        if report.get("geojson"):
            result["geojson"] = report["geojson"]
        return result

    wildfire_filter_result = _try_wildfire_snapshot_filter_result(
        query=query,
        report=report,
        effective_feeds=effective_feeds,
        chat_history=chat_history,
        cache=cache,
    )
    if wildfire_filter_result:
        result = {
            "type": "chat",
            "message": wildfire_filter_result["message"],
            "summary": f"Ops watch: {watch.get('label') or 'Watch'} | feeds: {', '.join(effective_feeds)}",
            "watch_id": watch.get("watch_id"),
            "watch_context": watch,
            "effective_feeds": effective_feeds,
            "ops_report": report,
            "display_payloads": wildfire_filter_result["display_payloads"],
        }
        if report.get("geojson"):
            result["geojson"] = report["geojson"]
        return result

    exact_event_result = _try_exact_event_result(
        query=query,
        report=report,
        watch=watch,
        effective_feeds=effective_feeds,
        chat_history=chat_history,
        cache=cache,
    )
    if exact_event_result:
        exact_event_result.setdefault("watch_id", watch.get("watch_id"))
        exact_event_result.setdefault("watch_context", watch)
        exact_event_result.setdefault("effective_feeds", effective_feeds)
        exact_event_result["ops_report"] = report
        if report.get("display_payloads") and "display_payloads" not in exact_event_result:
            exact_event_result["display_payloads"] = report.get("display_payloads")
        if report.get("geojson") and "geojson" not in exact_event_result:
            exact_event_result["geojson"] = report["geojson"]
        return exact_event_result

    focus_result = _try_focus_result(
        query=query,
        report=report,
        watch=watch,
        effective_feeds=effective_feeds,
        chat_history=chat_history,
        cache=cache,
        hints=hints,
    )
    if focus_result:
        focus_result.setdefault("watch_id", watch.get("watch_id"))
        focus_result.setdefault("watch_context", watch)
        focus_result.setdefault("effective_feeds", effective_feeds)
        focus_result["ops_report"] = report
        if report.get("display_payloads") and "display_payloads" not in focus_result:
            focus_result["display_payloads"] = report.get("display_payloads")
        if report.get("geojson") and "geojson" not in focus_result:
            focus_result["geojson"] = report["geojson"]
        if focus_result.get("type") == "chat":
            focus_result.setdefault(
                "summary",
                f"Ops watch: {watch.get('label') or 'Watch'} | feeds: {', '.join(effective_feeds)}",
            )
        return focus_result

    direct_answer = _try_direct_ops_answer(
        query=query,
        report=report,
        watch=watch,
        effective_feeds=effective_feeds,
        chat_history=chat_history,
        hints=hints,
        cache=cache,
        selected_popup=selected_popup,
    )
    selected_history_answer = _try_selected_history_answer(
        query=query,
        selected_popup=selected_popup,
        effective_feeds=effective_feeds,
    )
    if selected_history_answer:
        result = {
            "type": "chat",
            "message": selected_history_answer,
            "summary": f"Ops watch: {watch.get('label') or 'Watch'} | feeds: {', '.join(effective_feeds)}",
            "watch_id": watch.get("watch_id"),
            "watch_context": watch,
            "effective_feeds": effective_feeds,
            "ops_report": report,
        }
        if report.get("display_payloads"):
            result["display_payloads"] = report.get("display_payloads")
        if report.get("geojson"):
            result["geojson"] = report["geojson"]
        return result
    if direct_answer:
        result = {
            "type": "chat",
            "message": direct_answer,
            "summary": f"Ops watch: {watch.get('label') or 'Watch'} | feeds: {', '.join(effective_feeds)}",
            "watch_id": watch.get("watch_id"),
            "watch_context": watch,
            "effective_feeds": effective_feeds,
            "ops_report": report,
        }
        # The text answer and map must refer to the same current OVATION
        # issuance. The browser holds that frame until Aurora is toggled.
        if str(direct_answer).startswith("The latest aurora model frame"):
            result["ui_action"] = "freeze_aurora_latest"
        if report.get("display_payloads"):
            result["display_payloads"] = report.get("display_payloads")
        if report.get("geojson"):
            result["geojson"] = report["geojson"]
        return result

    targeted_history = build_targeted_history_context(
        query=query,
        effective_feeds=effective_feeds,
        report=report,
        chat_history=chat_history,
        cache=cache,
        hints=hints,
    )
    prompt_safe_report = _build_prompt_safe_ops_report(report)
    system_prompt = ops_orchestrator.build_system_prompt(watch_context=watch_context, hints=hints)
    llm_runtime = ops_orchestrator.build_llm_runtime_context(system_prompt)
    system_blocks = llm_runtime["system_blocks"]
    llm_selection = llm_runtime["llm_selection"]
    client = llm_runtime["client"]

    messages = [
        {
            "role": "user",
            "content": [
                {
                    "type": "text",
                    "text": "Active Ops watch JSON:\n" + json.dumps(watch_context, default=str, separators=(",", ":")),
                    "cache_control": {"type": "ephemeral"},
                }
            ],
        },
        {
            "role": "user",
            "content": [
                {
                    "type": "text",
                    "text": "Compact Ops report JSON:\n" + json.dumps(prompt_safe_report, default=str, separators=(",", ":")),
                    "cache_control": {"type": "ephemeral"},
                }
            ],
        },
    ]
    if targeted_history:
        messages.append(
            {
                "role": "user",
                "content": [
                    {
                        "type": "text",
                        "text": "Targeted feed history JSON:\n" + json.dumps(targeted_history, default=str, separators=(",", ":")),
                        "cache_control": {"type": "ephemeral"},
                    }
                ],
            }
        )
    if isinstance(selected_popup, dict):
        messages.append(
            {
                "role": "user",
                "content": [
                    {
                        "type": "text",
                        "text": "Selected popup JSON:\n" + json.dumps(selected_popup, default=str, separators=(",", ":")),
                        "cache_control": {"type": "ephemeral"},
                    }
                ],
            }
        )
    messages.extend(_history_messages(chat_history))
    messages.append({"role": "user", "content": query})

    response = client.messages.create(
        model=llm_selection.model,
        system=system_blocks,
        messages=messages,
        max_tokens=700,
        **sampling_kwargs(llm_selection.model, llm_selection.temperature),
    )
    if usage_recorder is not None:
        usage_recorder.record(response)
    message = _extract_text(response) or "Ops report loaded, but I could not produce a fuller answer yet."
    summary = f"Ops watch: {watch.get('label') or 'Watch'} | feeds: {', '.join(effective_feeds)}"
    result = {
        "type": "chat",
        "message": message,
        "summary": summary,
        "watch_id": watch.get("watch_id"),
        "watch_context": watch_context,
        "effective_feeds": effective_feeds,
        "ops_report": report,
    }
    if report.get("display_payloads"):
        result["display_payloads"] = report.get("display_payloads")
    if targeted_history:
        result["ops_targeted_history"] = targeted_history
    if report.get("geojson"):
        result["geojson"] = report["geojson"]
    return result
