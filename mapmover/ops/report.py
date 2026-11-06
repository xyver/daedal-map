"""Ops report."""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from mapmover.logging_analytics import logger
from mapmover.ops_feed_registry import ops_feed_ids, ops_feed_record
from mapmover.ops.config import HURRICANE_LIVE_FEED, WILDFIRE_LIVE_FEED
from mapmover.ops.display import _build_display_payloads, _sample_rows, _snapshot_to_geojson
from mapmover.ops.feeds import _is_hurricane_live_feed, _normalize_ops_feed_id
from mapmover.ops.live_state import (
    _LIVE_STATE_CACHE,
    _LIVE_STATE_CACHE_LOCK,
    _get_live_state_status,
    load_current_state_history,
    load_current_state_snapshot,
)
from mapmover.ops.times import _ops_history_display_hours_for_snapshot


def _compact_payload_summary(collector: str, summary: dict, *, sample_limit: int = 3) -> dict:
    if not isinstance(summary, dict):
        return {}

    if collector == "earthquakes":
        return {
            "event_count": summary.get("event_count"),
            "max_magnitude": summary.get("max_magnitude"),
            "top_events": _sample_rows(
                summary.get("events") or [],
                ("event_id", "timestamp", "place", "magnitude", "depth_km"),
                sample_limit,
            ),
        }
    if collector == "currency":
        priority = {"USD": 0, "EUR": 1, "JPY": 2, "GBP": 3, "CNY": 4, "CAD": 5}
        rates = sorted(
            [row for row in (summary.get("rates") or []) if isinstance(row, dict)],
            key=lambda row: (priority.get(str(row.get("currency_code") or "").upper(), 99), str(row.get("currency_code") or "")),
        )
        return {
            "rate_count": summary.get("rate_count"),
            "base_currency": summary.get("base_currency"),
            "latest_snapshot_date": summary.get("latest_snapshot_date"),
            "sample_rates": _sample_rows(
                rates,
                ("currency_code", "date", "local_per_usd", "source_id"),
                max(sample_limit, 5),
            ),
        }
    if collector == "tsunamis":
        return {
            "event_count": summary.get("event_count"),
            "runup_count": summary.get("runup_count"),
            "top_events": _sample_rows(
                summary.get("events") or [],
                ("event_id", "timestamp", "country", "location", "cause", "eq_magnitude", "max_water_height_m"),
                sample_limit,
            ),
        }
    if collector == "volcanoes":
        return {
            "event_count": summary.get("event_count"),
            "ongoing_count": summary.get("ongoing_count"),
            "top_events": _sample_rows(
                summary.get("events") or [],
                ("event_id", "timestamp", "volcano_name", "activity_type", "vei", "is_ongoing"),
                sample_limit,
            ),
        }
    if collector == WILDFIRE_LIVE_FEED:
        return {
            "event_count": summary.get("event_count"),
            "active_count": summary.get("active_count"),
            "max_area_km2": summary.get("max_area_km2"),
            "top_events": _sample_rows(
                summary.get("events") or [],
                ("event_id", "fire_name", "state", "county_name", "source", "status", "area_km2", "last_updated"),
                sample_limit,
            ),
        }
    if _is_hurricane_live_feed(collector):
        return {
            "storm_count": summary.get("storm_count"),
            "position_count": summary.get("position_count"),
            "top_storms": _sample_rows(
                summary.get("storms") or [],
                (
                    "storm_id", "name", "year", "basin", "source",
                    "issued_at", "max_wind_kt", "max_category", "end_date",
                ),
                sample_limit,
            ),
        }
    if collector == "noaa_swpc":
        return {
            "alert_count": summary.get("alert_count"),
            "active_scales": summary.get("active_scales"),
            "alerts": _sample_rows(
                summary.get("alerts") or [],
                ("alert_id", "issued_utc", "alert_type", "noaa_scale", "summary"),
                sample_limit,
            ),
        }
    if collector == "noaa_aurora":
        return {
            "forecast_time": summary.get("forecast_time"),
            "aurora_visible": summary.get("aurora_visible"),
            "max_probability": summary.get("max_probability"),
            "visible_cell_count": summary.get("visible_cell_count"),
            "strong_cell_count": summary.get("strong_cell_count"),
            "north_boundary_lat": summary.get("north_boundary_lat"),
            "south_boundary_lat": summary.get("south_boundary_lat"),
        }
    if collector == "ocean_sst":
        return {
            "product": summary.get("product"),
            "grid_date": summary.get("grid_date"),
            "variables": summary.get("variables"),
            "units": summary.get("units"),
            "grid_shape": summary.get("grid_shape"),
            "resolution_deg": summary.get("resolution_deg"),
        }
    if collector == "noaa_ndbc":
        warmest_station = summary.get("warmest_station")
        coldest_station = summary.get("coldest_station")
        rows = [row for row in (summary.get("buoys") or []) if isinstance(row, dict)]
        warmest_row = next((row for row in rows if row.get("station_id") == warmest_station), None)
        coldest_row = next((row for row in rows if row.get("station_id") == coldest_station), None)
        return {
            "buoy_count": summary.get("buoy_count"),
            "sst_buoy_count": summary.get("sst_buoy_count"),
            "warmest_sst_c": summary.get("warmest_sst_c"),
            "warmest_station": warmest_station,
            "warmest_buoy": {
                key: warmest_row.get(key)
                for key in ("station_id", "lat", "lon", "sst_c", "air_c", "wave_m", "wind_mps", "obs_utc")
                if isinstance(warmest_row, dict) and key in warmest_row
            },
            "coldest_sst_c": summary.get("coldest_sst_c"),
            "coldest_station": coldest_station,
            "coldest_buoy": {
                key: coldest_row.get(key)
                for key in ("station_id", "lat", "lon", "sst_c", "air_c", "wave_m", "wind_mps", "obs_utc")
                if isinstance(coldest_row, dict) and key in coldest_row
            },
        }
    if collector == "airnow":
        return {
            "reporting_area_count": summary.get("reporting_area_count"),
            "by_parameter": summary.get("by_parameter"),
            "worst_aqi": summary.get("worst_aqi"),
            "worst_area": summary.get("worst_area"),
            "observation_kind": summary.get("observation_kind"),
            "coverage_note": summary.get("coverage_note"),
        }
    compact: dict = {}
    for key in ("event_count", "incident_count", "storm_count", "position_count", "rate_count", "alert_count"):
        if key in summary:
            compact[key] = summary.get(key)
    if not compact:
        compact["keys"] = sorted(summary.keys())[:12]
    return compact


def _compact_feed_snapshot(feed: str, snapshot: dict | None, history_entries: list[dict]) -> dict:
    record = ops_feed_record(feed)
    raw_chat_default = record.get("chat_default") if isinstance(record, dict) else None
    chat_default = {
        field: str(raw_chat_default.get(field) or "").strip()
        for field in ("message",)
    } if isinstance(raw_chat_default, dict) else {}
    chat_default = {field: value for field, value in chat_default.items() if value}
    if not isinstance(snapshot, dict):
        snapshot_status = _get_live_state_status(feed, "snapshot")
        history_status = _get_live_state_status(feed, "history")
        return {
            "feed": feed,
            "collector_status": snapshot_status or "missing",
            "history_entry_count": len(history_entries),
            "history_available": bool(history_entries),
            "live_state_status": {
                "snapshot": snapshot_status or "missing",
                "history": history_status or "missing",
            },
            "chat_default": chat_default,
            "summary": {},
        }
    summary = snapshot.get("payload_summary") if isinstance(snapshot.get("payload_summary"), dict) else {}
    return {
        "feed": feed,
        "collector_status": snapshot.get("collector_status"),
        "fetched_at": snapshot.get("fetched_at"),
        "last_checked_at": snapshot.get("last_checked_at"),
        "last_changed_at": snapshot.get("last_changed_at"),
        "expected_next_at": snapshot.get("expected_next_at"),
        "payload_hash": snapshot.get("payload_hash"),
        "previous_payload_hash": snapshot.get("previous_payload_hash"),
        "changed_since_previous": snapshot.get("changed_since_previous"),
        "history_entry_count": len(history_entries),
        "history_available": bool(history_entries),
        # Chat and public copy describe the bounded replay window, never the
        # longer operator/archive retention period.
        "display_history_hours": _ops_history_display_hours_for_snapshot(snapshot),
        "live_state_status": {
            "snapshot": _get_live_state_status(feed, "snapshot") or "unknown",
            "history": _get_live_state_status(feed, "history") or "unknown",
        },
        "chat_default": chat_default,
        "summary": _compact_payload_summary(feed, summary),
    }


def _build_recent_change_entry(feed: str, snapshot: dict | None, history_entries: list[dict]) -> dict | None:
    if not isinstance(snapshot, dict):
        return None
    if not history_entries and not snapshot.get("last_changed_at"):
        return None
    latest_history = history_entries[-1] if history_entries else {}
    latest_summary = latest_history.get("payload_summary") if isinstance(latest_history, dict) else {}
    return {
        "feed": feed,
        "collector_status": snapshot.get("collector_status"),
        "last_changed_at": snapshot.get("last_changed_at"),
        "payload_hash": snapshot.get("payload_hash"),
        "previous_payload_hash": snapshot.get("previous_payload_hash"),
        "history_entry_count": len(history_entries),
        "latest_change": _compact_payload_summary(feed, latest_summary, sample_limit=2),
    }


def _build_headline_summary(feed_snapshots: list[dict]) -> str:
    if not feed_snapshots:
        return "No Ops feeds are active in this watch."
    status_counts: dict[str, int] = {}
    for item in feed_snapshots:
        status = str(item.get("collector_status") or "unknown").strip() or "unknown"
        status_counts[status] = status_counts.get(status, 0) + 1
    ordered_status = ", ".join(f"{status}:{count}" for status, count in sorted(status_counts.items()))
    notable_bits: list[str] = []
    for item in feed_snapshots[:3]:
        feed = str(item.get("feed") or "").strip()
        summary = item.get("summary") if isinstance(item.get("summary"), dict) else {}
        for key in ("event_count", "incident_count", "storm_count", "rate_count"):
            if key in summary and summary.get(key) is not None:
                notable_bits.append(f"{feed} {key}={summary.get(key)}")
                break
    if notable_bits:
        return f"Active Ops report with {len(feed_snapshots)} feeds ({ordered_status}). " + "; ".join(notable_bits)
    return f"Active Ops report with {len(feed_snapshots)} feeds ({ordered_status})."


def _build_map_items(feed_snapshots: list[dict]) -> list[dict]:
    items: list[dict] = []
    for snapshot in feed_snapshots:
        summary = snapshot.get("summary") if isinstance(snapshot.get("summary"), dict) else {}
        top_key = None
        for candidate in ("top_events", "top_storms", "sample_rates"):
            if summary.get(candidate):
                top_key = candidate
                break
        items.append(
            {
                "feed": snapshot.get("feed"),
                "collector_status": snapshot.get("collector_status"),
                "summary_key": top_key,
                "items": (summary.get(top_key) or [])[:3] if top_key else [],
            }
        )
    return items


def prewarm_ops_snapshots(
    feeds: list[str] | tuple[str, ...] | None = None,
    *,
    force_refresh: bool = False,
) -> dict:
    """Warm the bounded current snapshot for every default Ops watch feed."""
    targets = list(dict.fromkeys(
        _normalize_ops_feed_id(feed)
        for feed in (feeds or ops_feed_ids(flag="default_watch"))
        if _normalize_ops_feed_id(feed)
    ))
    if force_refresh:
        with _LIVE_STATE_CACHE_LOCK:
            for key in list(_LIVE_STATE_CACHE):
                if key[1] == "snapshot":
                    _LIVE_STATE_CACHE.pop(key, None)

    started = time.monotonic()
    warmed: list[str] = []
    missing: list[str] = []
    max_workers = max(1, min(len(targets), 8))
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        future_map = {executor.submit(load_current_state_snapshot, feed): feed for feed in targets}
        for future in as_completed(future_map):
            feed = future_map[future]
            try:
                snapshot = future.result()
            except Exception:
                logger.warning("Ops snapshot prewarm failed for %s", feed, exc_info=True)
                snapshot = None
            (warmed if isinstance(snapshot, dict) else missing).append(feed)

    result = {
        "requested": len(targets),
        "warmed": sorted(warmed),
        "missing": sorted(missing),
        "elapsed_seconds": round(time.monotonic() - started, 3),
    }
    if targets and not warmed:
        raise RuntimeError(f"No Ops snapshots could be warmed: {', '.join(sorted(missing))}")
    logger.info("Ops snapshot prewarm complete: %s", result)
    return result


def build_ops_report(
    *,
    watch: dict,
    effective_feeds: list[str],
    history_feeds: list[str] | None = None,
) -> dict:
    feed_snapshots: list[dict] = []
    recent_change_index: list[dict] = []
    geojson = None
    snapshot_hashes: dict[str, str] = {}
    snapshots_by_feed: dict[str, dict] = {}
    history_feed_set = {str(feed or "").strip() for feed in (history_feeds or []) if str(feed or "").strip()}
    state_by_feed: dict[str, tuple[dict | None, list[dict]]] = {}

    def _load_feed_state(feed: str) -> tuple[dict | None, list[dict]]:
        snapshot = load_current_state_snapshot(feed)
        # Initial Ops reports are snapshot-only. Retained histories belong to
        # the explicit timeline/deeper-load path and must not delay first paint.
        should_load_history = feed in history_feed_set
        history_entries = load_current_state_history(feed) if should_load_history else []
        return snapshot, history_entries

    max_workers = max(1, min(len(effective_feeds), 8))
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        future_map = {executor.submit(_load_feed_state, feed): feed for feed in effective_feeds}
        for future in as_completed(future_map):
            feed = future_map[future]
            try:
                state_by_feed[feed] = future.result()
            except Exception:
                state_by_feed[feed] = (None, [])

    for feed in effective_feeds:
        snapshot, history_entries = state_by_feed.get(feed, (None, []))
        if isinstance(snapshot, dict):
            snapshots_by_feed[feed] = snapshot
            payload_hash = str(snapshot.get("payload_hash") or "").strip()
            if payload_hash:
                snapshot_hashes[feed] = payload_hash
            if geojson is None:
                geojson = _snapshot_to_geojson(snapshot)
        feed_snapshot = _compact_feed_snapshot(feed, snapshot, history_entries)
        feed_snapshots.append(feed_snapshot)
        change_entry = _build_recent_change_entry(feed, snapshot, history_entries)
        if change_entry:
            recent_change_index.append(change_entry)

    recent_change_index.sort(
        key=lambda entry: str(entry.get("last_changed_at") or ""),
        reverse=True,
    )
    report = {
        "report_version": 1,
        "watch_id": watch.get("watch_id"),
        "generated_at": max((str(item.get("last_checked_at") or "") for item in feed_snapshots), default=None),
        "effective_feeds": effective_feeds,
        "snapshot_hashes": snapshot_hashes,
        "headline_summary": _build_headline_summary(feed_snapshots),
        "feed_snapshots": feed_snapshots,
        "recent_change_index": recent_change_index[:6],
        "map_items": _build_map_items(feed_snapshots),
        "geojson": geojson,
        "display_payloads": _build_display_payloads(state_by_feed),
    }
    return report


def _build_prompt_safe_ops_report(report: dict | None) -> dict:
    if not isinstance(report, dict):
        return {}
    raw_snapshots = report.get("feed_snapshots") or []
    prompt_safe_snapshots: list[dict] = []
    for item in raw_snapshots if isinstance(raw_snapshots, list) else []:
        if not isinstance(item, dict):
            continue
        cleaned = dict(item)
        history_entries = cleaned.pop("history_entry_count", None)
        if history_entries is not None:
            cleaned["retained_history_entry_count"] = history_entries
        prompt_safe_snapshots.append(cleaned)
    raw_recent_changes = report.get("recent_change_index") or []
    prompt_safe_recent_changes: list[dict] = []
    for item in raw_recent_changes if isinstance(raw_recent_changes, list) else []:
        if not isinstance(item, dict):
            continue
        cleaned = dict(item)
        history_entries = cleaned.pop("history_entry_count", None)
        if history_entries is not None:
            cleaned["retained_history_entry_count"] = history_entries
        prompt_safe_recent_changes.append(cleaned)
    return {
        "report_version": report.get("report_version"),
        "watch_id": report.get("watch_id"),
        "generated_at": report.get("generated_at"),
        "effective_feeds": report.get("effective_feeds") or [],
        "snapshot_hashes": report.get("snapshot_hashes") or {},
        "headline_summary": report.get("headline_summary"),
        "feed_snapshots": prompt_safe_snapshots,
        "recent_change_index": prompt_safe_recent_changes,
        "map_items": report.get("map_items") or [],
    }


def _report_display_payload_by_feed(report: dict | None) -> dict[str, dict]:
    payloads: dict[str, dict] = {}
    for payload in (report or {}).get("display_payloads") or []:
        if not isinstance(payload, dict):
            continue
        source_id = str(payload.get("source_id") or "").strip()
        if source_id == "currency_live_ops":
            payloads["currency"] = payload
        # `hurricanes_ops` was the retired IBTrACS-based display payload.
        # IBTrACS remains a canonical historical/API source, but it is not an
        # operational display authority.  Do not let an older cached report
        # reintroduce its completed best tracks into the live Hurricanes feed.
        elif source_id == "hurricanes_live_ops":
            payloads[HURRICANE_LIVE_FEED] = payload
        elif source_id.endswith("_live_ops"):
            payloads[source_id[:-9]] = payload
    return payloads


def _report_snapshot_by_feed(report: dict | None) -> dict[str, dict]:
    snapshots: dict[str, dict] = {}
    for item in (report or {}).get("feed_snapshots") or []:
        if not isinstance(item, dict):
            continue
        feed = str(item.get("feed") or "").strip()
        if feed:
            snapshots[feed] = item
    return snapshots
