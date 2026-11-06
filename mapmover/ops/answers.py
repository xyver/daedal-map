"""Ops answers."""

from __future__ import annotations

import re
from mapmover.ops.area import _build_area_impact_answer, _resolve_area_target
from mapmover.ops.config import WILDFIRE_LIVE_FEED
from mapmover.ops.display import _build_history_event_payload, _build_wildfire_display_payload
from mapmover.ops.feeds import _feed_prefers_history_by_default, _feed_status_time
from mapmover.ops.focus import (
    _infer_followup_feed,
    _resolve_cached_history_payload,
    _store_ops_history_payload,
)
from mapmover.ops.history import (
    _active_count_for_feed,
    _build_cached_history_followup_count_answer,
    _build_history_count_answer,
    _feature_matches_metric_filter,
    _history_entries_in_window,
)
from mapmover.ops.live_state import load_current_state_history, load_current_state_snapshot
from mapmover.ops.nws_answers import _try_warning_severity_answer
from mapmover.ops.query_intent import (
    _is_count_query,
    _query_explicitly_requests_current_snapshot,
    _query_requests_area_impact,
    _query_requests_deep_history,
    _wildfire_area_request,
    _wildfire_country_request,
)
from mapmover.ops.report import _report_display_payload_by_feed, _report_snapshot_by_feed
from mapmover.ops.times import _format_ops_timestamp


def _try_wildfire_snapshot_filter_result(
    *,
    query: str,
    report: dict,
    effective_feeds: list[str],
    chat_history: list | None,
    cache,
) -> dict | None:
    if WILDFIRE_LIVE_FEED not in effective_feeds:
        return None
    explicit_wildfire = bool(re.search(r"\b(?:wild)?fires?\b", str(query or "").lower()))
    inferred_feed = _infer_followup_feed(
        query=query,
        chat_history=chat_history,
        effective_feeds=effective_feeds,
        cache=cache,
        report=report,
    )
    wildfire_context = explicit_wildfire or inferred_feed == WILDFIRE_LIVE_FEED
    requested = _wildfire_area_request(
        query,
        wildfire_context=wildfire_context,
    )
    country_scope = _wildfire_country_request(query, wildfire_context=wildfire_context)
    if requested is None and country_scope is None:
        return None
    # A country-only command requests the complete current roster for that
    # country rather than silently reapplying the 5 km² readability default.
    operator, threshold_km2, threshold_label = requested or (">=", 0.0, "all sizes")
    # The normal report intentionally ships only the map-readable wildfire
    # overview.  A direct filter is entitled to inspect the full current
    # snapshot, but still keeps low-area fires as markers rather than sending
    # their often enormous native perimeters across the interactive path.
    source_payload = _build_wildfire_display_payload(
        load_current_state_snapshot(WILDFIRE_LIVE_FEED),
        minimum_area_km2=0.0,
        perimeter_minimum_area_km2=None,
    )
    # Keep the pure report path useful in offline QA fixtures and when a
    # transient current-state read fails after the report was already built.
    if source_payload is None:
        source_payload = _report_display_payload_by_feed(report).get(WILDFIRE_LIVE_FEED)
    geojson = source_payload.get("geojson") if isinstance(source_payload, dict) else None
    features = geojson.get("features") if isinstance(geojson, dict) else None
    if not isinstance(features, list):
        return None
    filtered = [
        feature for feature in features
        if isinstance(feature, dict)
        and _feature_matches_metric_filter(feature, ("area_km2",), operator, threshold_km2)
        and (
            country_scope is None
            or str((feature.get("properties") or {}).get("iso3") or "").upper() == country_scope
        )
    ]
    filtered_payload = {
        **source_payload,
        "ops_min_area_km2": threshold_km2 if operator in {">", ">="} else None,
        "ops_show_all": threshold_km2 == 0 and operator == ">=",
        "ops_country_iso3": country_scope,
        "summary": f"Showing {len(filtered):,} current {country_scope + ' ' if country_scope else ''}wildfires at {operator} {threshold_label}.",
        "count": len(filtered),
        "geojson": {**geojson, "features": filtered},
    }
    display_payloads = [
        filtered_payload if str(item.get("source_id") or "") == str(source_payload.get("source_id") or "") else item
        for item in (report.get("display_payloads") or [])
        if isinstance(item, dict)
    ]
    return {
        "message": f"Showing all {len(filtered):,} current {country_scope + ' ' if country_scope else ''}wildfires with area {operator} {threshold_label}.",
        "display_payloads": display_payloads,
    }


def _format_lat_band(north_boundary: object, south_boundary: object) -> str | None:
    try:
        north = float(north_boundary) if north_boundary is not None else None
    except (TypeError, ValueError):
        north = None
    try:
        south = float(south_boundary) if south_boundary is not None else None
    except (TypeError, ValueError):
        south = None
    parts: list[str] = []
    if north is not None:
        parts.append(f"north of about {abs(north):.0f}N")
    if south is not None:
        parts.append(f"south of about {abs(south):.0f}S")
    if not parts:
        return None
    return " and ".join(parts)


def _try_aurora_visibility_answer(*, effective_feeds: list[str], report: dict) -> str | None:
    if "noaa_aurora" not in effective_feeds:
        return None
    snapshot = _report_snapshot_by_feed(report).get("noaa_aurora") or {}
    summary = snapshot.get("summary") if isinstance(snapshot.get("summary"), dict) else {}
    if not summary:
        return None
    visible = bool(summary.get("aurora_visible"))
    max_probability = summary.get("max_probability")
    band = _format_lat_band(summary.get("north_boundary_lat"), summary.get("south_boundary_lat"))
    forecast_time = _format_ops_timestamp(summary.get("forecast_time")) or str(summary.get("forecast_time") or "").strip()
    if not visible:
        if forecast_time:
            return f"The latest aurora model frame does not show a visible band right now. Model time: {forecast_time}."
        return "The latest aurora model frame does not show a visible band right now."
    probability_text = ""
    if max_probability not in (None, ""):
        probability_text = f" with peak probability around {max_probability}%"
    if band and forecast_time:
        return f"The latest aurora model frame shows a visible band {band}{probability_text}. Model time: {forecast_time}."
    if band:
        return f"The latest aurora model frame shows a visible band {band}{probability_text}."
    if forecast_time:
        return f"The latest aurora model frame shows a visible band{probability_text}. Model time: {forecast_time}."
    return f"The latest aurora model frame shows a visible band{probability_text}."


def _try_ocean_hotspot_answer(*, query: str, effective_feeds: list[str], report: dict) -> str | None:
    lower = str(query or "").lower()
    asks_ocean = bool(re.search(r"\b(ocean|sea|sst|temperature|water|buoy|buoys)\b", lower))
    asks_hot = bool(re.search(r"\b(hottest|warmest|highest|maximum|max|hot spot|hotspot)\b", lower))
    asks_cold = bool(re.search(r"\b(coldest|coolest|lowest|minimum|min)\b", lower))
    if not asks_ocean or not (asks_hot or asks_cold):
        return None
    if "noaa_ndbc" not in effective_feeds:
        return None

    snapshot = _report_snapshot_by_feed(report).get("noaa_ndbc") or {}
    summary = snapshot.get("summary") if isinstance(snapshot.get("summary"), dict) else {}
    key = "coldest_buoy" if asks_cold and not asks_hot else "warmest_buoy"
    buoy = summary.get(key) if isinstance(summary.get(key), dict) else {}
    if not buoy:
        live_snapshot = load_current_state_snapshot("noaa_ndbc") or {}
        live_summary = live_snapshot.get("payload_summary") if isinstance(live_snapshot.get("payload_summary"), dict) else {}
        station_key = "coldest_station" if asks_cold and not asks_hot else "warmest_station"
        station = live_summary.get(station_key)
        rows = [row for row in (live_summary.get("buoys") or []) if isinstance(row, dict)]
        buoy = next((row for row in rows if row.get("station_id") == station), {})
    if not buoy:
        return None

    station = buoy.get("station_id") or "unknown"
    sst = buoy.get("sst_c")
    lat = buoy.get("lat")
    lon = buoy.get("lon")
    observed = buoy.get("obs_utc")
    label = "coldest" if asks_cold and not asks_hot else "warmest"
    parts = [f"The {label} live ocean point I can answer from Ops right now is NDBC buoy {station}"]
    if sst is not None:
        parts.append(f"with sea temperature {sst} deg C")
    if lat is not None and lon is not None:
        parts.append(f"at {lat}, {lon}")
    sentence = " ".join(parts) + "."
    if observed:
        sentence += f" Observed at {observed} UTC."
    sentence += " This is from the live buoy snapshot, not a full raw-grid max over every OISST raster cell."
    return sentence


def _try_direct_ops_answer(
    *,
    query: str,
    report: dict,
    watch: dict,
    effective_feeds: list[str],
    chat_history: list | None = None,
    hints: dict | None = None,
    cache=None,
    selected_popup: dict | None = None,
) -> str | None:
    text = str(query or "").strip()
    lower = text.lower()
    if not text:
        return None

    if "what feeds" in lower and "active" in lower:
        return f"Active watch has {len(effective_feeds)} feeds: {', '.join(effective_feeds)}."
    if re.search(r"\bhow many feeds\b", lower):
        return f"Active watch has {len(effective_feeds)} feeds."

    ocean_hotspot_answer = _try_ocean_hotspot_answer(
        query=text,
        effective_feeds=effective_feeds,
        report=report,
    )
    if ocean_hotspot_answer:
        return ocean_hotspot_answer

    if (
        ("highest severity" in lower or "most severe" in lower)
        and ("warning" in lower or "warnings" in lower or "alert" in lower or "alerts" in lower)
    ):
        warning_answer = _try_warning_severity_answer(
            effective_feeds=effective_feeds,
            report=report,
        )
        if warning_answer:
            return warning_answer

    generic_aurora_query = (
        "aurora" in lower
        and ("where" in lower or "see" in lower or "visible" in lower)
        and not re.search(r"\b(here|near me|my area|from here|from my|in my area)\b", lower)
    )
    if generic_aurora_query:
        aurora_answer = _try_aurora_visibility_answer(
            effective_feeds=effective_feeds,
            report=report,
        )
        if aurora_answer:
            return aurora_answer

    if _query_requests_area_impact(text):
        target = _resolve_area_target(
            query=text,
            watch=watch,
            selected_popup=selected_popup,
        )
        if target:
            area_answer = _build_area_impact_answer(
                report=report,
                effective_feeds=effective_feeds,
                target=target,
            )
            if area_answer:
                return area_answer

    if not _is_count_query(text):
        return None

    feed = _infer_followup_feed(
        query=text,
        chat_history=chat_history,
        effective_feeds=effective_feeds,
        cache=cache,
        report=report,
    )
    if not feed:
        return None
    snapshot = _report_snapshot_by_feed(report).get(feed) or {}
    summary = snapshot.get("summary") if isinstance(snapshot.get("summary"), dict) else {}

    prefers_history = _feed_prefers_history_by_default(feed) and not _query_explicitly_requests_current_snapshot(text)
    if prefers_history or _query_requests_deep_history(text, hints=hints):
        history_entries = load_current_state_history(feed)
        live_snapshot = load_current_state_snapshot(feed) or {}
        history_answer = _build_history_count_answer(
            feed=feed,
            snapshot=live_snapshot,
            history_entries=history_entries,
            query=text,
            hints=hints,
        )
        in_window, window_label = _history_entries_in_window(
            snapshot=live_snapshot,
            history_entries=history_entries,
            query=text,
            hints=hints,
        )
        history_payload = _build_history_event_payload(
            feed=feed,
            in_window=in_window,
            window_label=window_label,
        )
        if history_payload:
            _store_ops_history_payload(cache, feed=feed, payload=history_payload)
        if history_answer:
            return history_answer

    cached_history_feed, cached_history_payload = _resolve_cached_history_payload(
        cache=cache,
        effective_feeds=effective_feeds,
    )
    if prefers_history and cached_history_feed == feed and isinstance(cached_history_payload, dict):
        cached_history_answer = _build_cached_history_followup_count_answer(
            feed=feed,
            payload=cached_history_payload,
            query=text,
        )
        if cached_history_answer:
            return cached_history_answer

    count, noun = _active_count_for_feed(feed, summary, lower)
    if count is None or not noun:
        return None

    freshness = _feed_status_time(snapshot)
    if freshness:
        return f"There are {count} {noun} in the current watch. Last update: {freshness}."
    return f"There are {count} {noun} in the current watch."
