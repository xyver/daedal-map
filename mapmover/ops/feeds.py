"""Ops feeds."""

from __future__ import annotations

from mapmover.ops_feed_registry import ops_feed_record
from mapmover.ops.config import HURRICANE_LEGACY_OPS_FEED, HURRICANE_LIVE_FEED, WILDFIRE_LIVE_FEED
from mapmover.ops.times import _format_ops_timestamp


def _normalize_ops_feed_id(feed: object) -> str:
    text = str(feed or "").strip()
    if text == HURRICANE_LEGACY_OPS_FEED:
        return HURRICANE_LIVE_FEED
    return text


def _is_hurricane_live_feed(feed: object) -> bool:
    return _normalize_ops_feed_id(feed) == HURRICANE_LIVE_FEED


def _feed_prefers_history_by_default(feed: str) -> bool:
    record = ops_feed_record(feed)
    timeline = record.get("timeline") if isinstance(record, dict) else {}
    if not isinstance(timeline, dict):
        return False
    if bool(timeline.get("preload_history")):
        return True
    mode = str(timeline.get("mode") or "").strip()
    presentation = {
        str(value).strip()
        for value in (record.get("presentation") or [])
        if str(value).strip()
    }
    return mode in {"full_snapshot", "additive_history"} or bool(presentation & {"ticker", "metric_values"})


def _feed_display_name(feed: str) -> str:
    names = {
        WILDFIRE_LIVE_FEED: "wildfires",
        HURRICANE_LIVE_FEED: "storms",
        "earthquakes": "earthquakes",
        "tsunamis": "tsunamis",
        "volcanoes": "volcanoes",
        "currency": "currencies",
        "usa_nws_alerts": "NWS alerts",
        "noaa_aurora": "aurora model cells",
        "noaa_swpc": "space weather alerts",
    }
    return names.get(feed, feed.replace("_", " "))


def _feed_singular_label(feed: str) -> str:
    names = {
        WILDFIRE_LIVE_FEED: "wildfire",
        HURRICANE_LIVE_FEED: "storm",
        "earthquakes": "earthquake",
        "tsunamis": "tsunami",
        "volcanoes": "volcano event",
        "currency": "currency rate",
        "usa_nws_alerts": "NWS alert",
        "noaa_aurora": "aurora model cell",
        "noaa_swpc": "space weather alert",
    }
    return names.get(feed, feed.replace("_", " "))


def _feed_status_time(snapshot: dict) -> str | None:
    for key in ("last_changed_at", "fetched_at", "last_checked_at"):
        formatted = _format_ops_timestamp(snapshot.get(key))
        if formatted:
            return formatted
    return None


def _feed_history_id_set(feed: str, summary: dict) -> set[str]:
    if not isinstance(summary, dict):
        return set()
    rows = []
    id_keys: tuple[str, ...] = ()
    if feed == "earthquakes":
        rows = summary.get("events") or []
        id_keys = ("event_id",)
    elif feed == "tsunamis":
        rows = summary.get("events") or []
        id_keys = ("event_id",)
    elif feed == "volcanoes":
        rows = summary.get("events") or []
        id_keys = ("event_id",)
    elif feed == WILDFIRE_LIVE_FEED:
        rows = summary.get("events") or []
        id_keys = ("event_id",)
    elif _is_hurricane_live_feed(feed):
        rows = summary.get("storms") or []
        id_keys = ("storm_id",)
    elif feed == "currency":
        rows = summary.get("rates") or []
        id_keys = ("currency_code",)
    elif feed == "noaa_swpc":
        rows = summary.get("alerts") or []
        id_keys = ("alert_id",)
    elif feed == "usa_nws_alerts":
        rows = summary.get("alerts") or []
        id_keys = ("alert_id",)

    ids: set[str] = set()
    for row in rows if isinstance(rows, list) else []:
        if not isinstance(row, dict):
            continue
        for key in id_keys:
            value = str(row.get(key) or "").strip()
            if value:
                ids.add(value)
                break
    return ids


def _history_count_noun(feed: str) -> str:
    nouns = {
        "earthquakes": "earthquakes",
        "tsunamis": "tsunami events",
        "volcanoes": "volcano events",
        WILDFIRE_LIVE_FEED: "wildfires",
        HURRICANE_LIVE_FEED: "storms",
        "currency": "currency rates",
        "noaa_swpc": "space weather alerts",
        "usa_nws_alerts": "NWS alerts",
        "noaa_aurora": "aurora model cells",
    }
    return nouns.get(feed, _feed_display_name(feed))


def _feed_to_explore_pack(feed: str) -> str:
    mapping = {
        "earthquakes": "earthquakes",
        "tsunamis": "tsunamis",
        "volcanoes": "volcanoes",
        WILDFIRE_LIVE_FEED: "wildfires",
        HURRICANE_LIVE_FEED: "hurricanes",
    }
    return mapping.get(feed, "")
