"""Ops history."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
try:
    import requests
except ImportError:
    requests = None
from mapmover.ops.config import (
    DEFAULT_OPS_HISTORY_RETENTION_HOURS,
    FEED_FOCUS_SPECS,
    USGS_FDSN_EVENT_URL,
    WILDFIRE_LIVE_FEED,
)
from mapmover.ops.display import _build_history_event_payload
from mapmover.ops.feeds import (
    _feed_display_name,
    _feed_history_id_set,
    _feed_to_explore_pack,
    _history_count_noun,
    _is_hurricane_live_feed,
)
from mapmover.ops.focus import (
    _feature_numeric_value,
    _infer_followup_feed,
    _recent_feed_from_cache,
    _recent_feed_from_history,
    _store_ops_history_payload,
)
from mapmover.ops.live_state import (
    _get_live_state_status,
    load_current_state_history,
    load_current_state_snapshot,
)
from mapmover.ops.query_intent import (
    _extract_history_metric_filter,
    _extract_history_window,
    _mentioned_feeds,
    _query_requests_deep_history,
    _requested_history_window_hours,
)
from mapmover.ops.report import _compact_payload_summary
from mapmover.ops.times import _history_observed_at, _ops_history_retention_hours_for_snapshot


def _load_history_focus_payload(
    *,
    feed: str,
    query: str,
    hints: dict | None = None,
    cache=None,
) -> dict | None:
    live_snapshot = load_current_state_snapshot(feed) or {}
    history_entries = load_current_state_history(feed)
    in_window, window_label = _history_entries_in_window(
        snapshot=live_snapshot,
        history_entries=history_entries,
        query=query,
        hints=hints,
    )
    history_payload = _build_history_event_payload(
        feed=feed,
        in_window=in_window,
        window_label=window_label,
    )
    if history_payload:
        _store_ops_history_payload(cache, feed=feed, payload=history_payload)
    return history_payload


def _select_deep_history_feeds(
    *,
    query: str,
    effective_feeds: list[str],
    report: dict,
    chat_history: list | None = None,
    cache=None,
    hints: dict | None = None,
    max_feeds: int = 2,
) -> list[str]:
    explicit = _mentioned_feeds(query, effective_feeds)
    if explicit:
        if _query_requests_deep_history(query, hints=hints):
            return explicit[:max_feeds]
        return explicit[:1]

    if not _query_requests_deep_history(query, hints=hints):
        inferred_feed = _infer_followup_feed(
            query=query,
            chat_history=chat_history,
            effective_feeds=effective_feeds,
            cache=cache,
            report=report,
        )
        if inferred_feed:
            return [inferred_feed]
        return []

    recent_feed = _recent_feed_from_history(chat_history, effective_feeds)
    if recent_feed:
        return [recent_feed]
    cached_feed = _recent_feed_from_cache(cache=cache, effective_feeds=effective_feeds)
    if cached_feed:
        return [cached_feed]
    if len(effective_feeds) == 1:
        return effective_feeds[:1]
    recent = report.get("recent_change_index") if isinstance(report, dict) else []
    chosen: list[str] = []
    for entry in recent or []:
        feed = str((entry or {}).get("feed") or "").strip()
        if feed and feed in effective_feeds and feed not in chosen:
            chosen.append(feed)
        if len(chosen) >= max_feeds:
            return chosen
    return effective_feeds[:max_feeds]


def _build_exact_event_explore_handoff(feed: str, identifier_value: str) -> str:
    pack_id = _feed_to_explore_pack(feed)
    noun = _history_count_noun(feed)
    identifier = str(identifier_value or "").strip()
    if not pack_id or not identifier:
        return (
            f"I could not find that {noun} record in the retained Ops window. "
            "Ops only keeps a bounded live-history window; use Explore for the full historical record."
        )
    return (
        f"I could not find that {noun} record in the retained Ops window. "
        f"Ops only keeps a bounded live-history window; try Explore for the full historical record: "
        f"/?pack={pack_id}&event_id={identifier}"
    )


def _history_entries_in_window(
    *,
    snapshot: dict,
    history_entries: list[dict],
    query: str,
    hints: dict | None = None,
) -> tuple[list[dict], str | None]:
    cutoff, window_label = _extract_history_window(query, hints=hints)
    if cutoff is None:
        return [], None
    timeline: list[dict] = []
    if isinstance(snapshot, dict):
        timeline.append(snapshot)
    timeline.extend(entry for entry in history_entries if isinstance(entry, dict))
    in_window: list[dict] = []
    for entry in timeline:
        observed_at = _history_observed_at(entry)
        if observed_at is None or observed_at < cutoff:
            continue
        in_window.append(entry)
    return in_window, window_label


def _build_history_count_answer(*, feed: str, snapshot: dict, history_entries: list[dict], query: str, hints: dict | None = None) -> str | None:
    cutoff, _ = _extract_history_window(query, hints=hints)
    requested_hours = _requested_history_window_hours(query, hints=hints)
    configured_hours = _ops_history_retention_hours_for_snapshot(snapshot)
    in_window, window_label = _history_entries_in_window(
        snapshot=snapshot,
        history_entries=history_entries,
        query=query,
        hints=hints,
    )
    if window_label is None:
        return None

    noun = _history_count_noun(feed)
    if not in_window:
        available_count = len(history_entries)
        if available_count == 0:
            history_status = _get_live_state_status(feed, "history")
            if history_status == "cloud_unavailable":
                return f"I could not read cloud Ops history for {noun}, so I cannot answer for {window_label} right now."
            if history_status == "cloud_not_configured":
                return f"Cloud Ops history is not configured in this runtime for {noun}, so I cannot answer for {window_label}."
            return f"I do not have retained Ops history for {noun} in this environment yet, so I cannot answer for {window_label}."
        return f"I do not have any retained {noun} history entries covering {window_label}."

    unique_ids: set[str] = set()
    peak_count: int | None = None
    newest_time: datetime | None = None
    oldest_time: datetime | None = None
    for entry in in_window:
        summary = entry.get("payload_summary") if isinstance(entry.get("payload_summary"), dict) else {}
        unique_ids.update(_feed_history_id_set(feed, summary))
        count_value, _ = _active_count_for_feed(feed, summary, query.lower())
        if count_value is not None:
            peak_count = count_value if peak_count is None else max(peak_count, count_value)
        observed_at = _history_observed_at(entry)
        if observed_at is not None:
            newest_time = observed_at if newest_time is None or observed_at > newest_time else newest_time
            oldest_time = observed_at if oldest_time is None or observed_at < oldest_time else oldest_time

    if unique_ids:
        count = len(unique_ids)
        message = f"There {'was' if count == 1 else 'were'} {count} {noun} seen in retained Ops history over {window_label}."
    elif peak_count is not None:
        message = f"The peak retained count for {noun} over {window_label} was {peak_count}."
    else:
        return f"I found retained history for {noun} over {window_label}, but not a stable count field to summarize it yet."

    availability_prefix = ""
    if oldest_time and newest_time:
        retained_span = newest_time - oldest_time
        requested_span = None
        if cutoff is not None:
            requested_span = datetime.now(timezone.utc) - cutoff
        requested_exceeds_contract = bool(requested_hours and requested_hours > configured_hours)
        retained_is_shorter_than_request = bool(requested_span and retained_span < requested_span)
        if requested_exceeds_contract or retained_is_shorter_than_request:
            availability_prefix = (
                f"Ops only retains about {configured_hours} hours of history for {noun}, "
                f"so this answer uses the available retained window from "
                f"{oldest_time.strftime('%b %d, %Y %H:%M UTC')} to {newest_time.strftime('%b %d, %Y %H:%M UTC')}. "
            )
        else:
            message += f" Latest update: {newest_time.strftime('%b %d, %Y %H:%M UTC')}."
    return f"{availability_prefix}{message}".strip()


def _cached_history_features(payload: dict | None) -> list[dict]:
    if not isinstance(payload, dict):
        return []
    geojson = payload.get("geojson")
    if not isinstance(geojson, dict):
        return []
    features = geojson.get("features")
    return features if isinstance(features, list) else []


def _feature_matches_metric_filter(feature: dict, metric_keys: tuple[str, ...], operator: str, threshold: float) -> bool:
    value = _feature_numeric_value(feature, metric_keys)
    if value is None:
        return False
    if operator == ">":
        return value > threshold
    if operator == ">=":
        return value >= threshold
    if operator == "<":
        return value < threshold
    if operator == "<=":
        return value <= threshold
    return False


def _build_cached_history_followup_count_answer(*, feed: str, payload: dict, query: str) -> str | None:
    features = _cached_history_features(payload)
    if not features:
        return None
    window_label = str(payload.get("window_label") or "that retained window").strip()
    noun = _history_count_noun(feed)
    metric_filter = _extract_history_metric_filter(query, feed)
    if metric_filter is None:
        count = len(features)
        return f"There {'was' if count == 1 else 'were'} {count} {noun} in {window_label}."
    metric_keys, operator, threshold, metric_label = metric_filter
    filtered = [
        feature for feature in features
        if isinstance(feature, dict) and _feature_matches_metric_filter(feature, metric_keys, operator, threshold)
    ]
    count = len(filtered)
    threshold_text = int(threshold) if float(threshold).is_integer() else threshold
    return (
        f"There {'was' if count == 1 else 'were'} {count} {noun} with {metric_label} {operator} {threshold_text} "
        f"in {window_label}."
    )


def _load_exact_history_feature(
    *,
    feed: str,
    identifier_key: str | None,
    identifier_value: str | None,
    cache=None,
) -> tuple[dict, dict] | tuple[None, None]:
    if feed not in {"earthquakes", "tsunamis", "volcanoes", WILDFIRE_LIVE_FEED}:
        return None, None
    if not identifier_value:
        return None, None
    history_entries = load_current_state_history(feed)
    features: list[dict] = []
    for entry in history_entries:
        summary = entry.get("payload_summary") if isinstance(entry.get("payload_summary"), dict) else {}
        rows = summary.get("events") if isinstance(summary.get("events"), list) else []
        for row in rows:
            if not isinstance(row, dict):
                continue
            identifier = str(
                row.get(identifier_key or "")
                or row.get("event_id")
                or row.get("storm_id")
                or row.get("incident_id")
                or ""
            ).strip()
            if not identifier or identifier.lower() != str(identifier_value).strip().lower():
                continue
            try:
                lon = float(row.get("longitude"))
                lat = float(row.get("latitude"))
            except (TypeError, ValueError):
                continue
            props = dict(row)
            props.setdefault("collector", feed)
            feature = {
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [lon, lat]},
                "properties": props,
            }
            features.append(feature)
    if not features:
        if feed == "earthquakes":
            return _recover_exact_earthquake_feature(
                identifier_value=identifier_value,
                retention_hours=DEFAULT_OPS_HISTORY_RETENTION_HOURS,
                cache=cache,
            )
        return None, None
    payload = {
        "type": "events",
        "data_type": "events",
        "event_type": FEED_FOCUS_SPECS.get(feed, {}).get("label") or _feed_display_name(feed),
        "source_id": f"{feed}_history_ops",
        "dataset_name": f"Ops {feed.replace('_', ' ').title()} Exact Event",
        "source_name": f"Ops {feed.replace('_', ' ').title()} Exact Event",
        "summary": f"Showing retained {_feed_display_name(feed)} event {identifier_value}.",
        "count": len(features),
        "window_label": "the retained Ops window",
        "fit": True,
        "geojson": {
            "type": "FeatureCollection",
            "features": features,
        },
    }
    _store_ops_history_payload(cache, feed=feed, payload=payload)
    return payload, features[0]


def _earthquake_feature_to_row(feature: dict) -> dict | None:
    if not isinstance(feature, dict):
        return None
    props = feature.get("properties") if isinstance(feature.get("properties"), dict) else {}
    geometry = feature.get("geometry") if isinstance(feature.get("geometry"), dict) else {}
    coords = geometry.get("coordinates") if isinstance(geometry.get("coordinates"), list) else []
    if len(coords) < 2:
        return None
    timestamp_ms = props.get("time")
    magnitude = props.get("mag")
    if not isinstance(timestamp_ms, (int, float)) or magnitude is None:
        return None
    try:
        timestamp = datetime.fromtimestamp(float(timestamp_ms) / 1000.0, tz=timezone.utc)
        lon = float(coords[0])
        lat = float(coords[1])
        depth_km = float(coords[2]) if len(coords) > 2 else 0.0
        magnitude_value = float(magnitude)
    except (TypeError, ValueError, OverflowError):
        return None
    raw_id = str(feature.get("id") or "").strip()
    if not raw_id:
        return None
    event_id = raw_id if raw_id.startswith("us") else f"us{raw_id}"
    return {
        "event_id": event_id,
        "timestamp": timestamp.strftime("%Y-%m-%d %H:%M:%S"),
        "latitude": lat,
        "longitude": lon,
        "magnitude": magnitude_value,
        "depth_km": depth_km,
        "place": str(props.get("place") or "").strip(),
        "source": "usgs",
    }


def _recover_exact_earthquake_feature(
    *,
    identifier_value: str | None,
    retention_hours: int = DEFAULT_OPS_HISTORY_RETENTION_HOURS,
    cache=None,
) -> tuple[dict, dict] | tuple[None, None]:
    if requests is None:
        return None, None
    event_id = str(identifier_value or "").strip()
    if not event_id:
        return None, None
    try:
        response = requests.get(
            USGS_FDSN_EVENT_URL,
            params={"format": "geojson", "eventid": event_id},
            timeout=10,
        )
        if response.status_code >= 300:
            return None, None
        payload = response.json()
    except Exception:
        return None, None
    feature_payload = None
    if isinstance(payload, dict):
        if payload.get("type") == "Feature":
            feature_payload = payload
        else:
            features = payload.get("features")
            if isinstance(features, list) and features:
                feature_payload = features[0]
    if not isinstance(feature_payload, dict):
        return None, None
    row = _earthquake_feature_to_row(feature_payload)
    if not isinstance(row, dict):
        return None, None
    try:
        event_dt = datetime.strptime(str(row.get("timestamp") or ""), "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    except ValueError:
        return None, None
    if event_dt < datetime.now(timezone.utc) - timedelta(hours=max(int(retention_hours), 1)):
        return None, None
    props = dict(row)
    props.setdefault("collector", "earthquakes")
    feature = {
        "type": "Feature",
        "geometry": {"type": "Point", "coordinates": [row["longitude"], row["latitude"]]},
        "properties": props,
    }
    recovered_payload = {
        "type": "events",
        "data_type": "events",
        "event_type": FEED_FOCUS_SPECS.get("earthquakes", {}).get("label") or "earthquake",
        "source_id": "earthquakes_recent_api_recovery",
        "dataset_name": "Ops Earthquakes Exact Event Recovery",
        "source_name": "Ops Earthquakes Exact Event Recovery",
        "summary": f"Showing recovered earthquake event {event_id} from the recent USGS window.",
        "count": 1,
        "window_label": "the retained Ops window",
        "fit": True,
        "geojson": {
            "type": "FeatureCollection",
            "features": [feature],
        },
    }
    _store_ops_history_payload(cache, feed="earthquakes", payload=recovered_payload)
    return recovered_payload, feature


def _active_count_for_feed(feed: str, summary: dict, query_text: str) -> tuple[int | None, str | None]:
    if not isinstance(summary, dict):
        return None, None
    if feed == WILDFIRE_LIVE_FEED:
        value = summary.get("active_count")
        return (int(value), "active wildfires") if value is not None else (None, None)
    if _is_hurricane_live_feed(feed):
        value = summary.get("storm_count")
        return (int(value), "active storms") if value is not None else (None, None)
    if feed == "volcanoes":
        value = summary.get("ongoing_count")
        if value is not None:
            return int(value), "ongoing volcano events"
        value = summary.get("event_count")
        return (int(value), "volcano events") if value is not None else (None, None)
    if feed == "earthquakes":
        value = summary.get("event_count")
        return (int(value), "earthquakes") if value is not None else (None, None)
    if feed == "tsunamis":
        value = summary.get("event_count")
        return (int(value), "tsunami events") if value is not None else (None, None)
    if feed == "currency":
        value = summary.get("rate_count")
        return (int(value), "currency rates") if value is not None else (None, None)
    if feed == "noaa_swpc":
        value = summary.get("alert_count")
        return (int(value), "space weather alerts") if value is not None else (None, None)
    if feed == "usa_nws_alerts":
        value = summary.get("alert_count")
        return (int(value), "NWS alerts") if value is not None else (None, None)
    if feed == "noaa_aurora":
        value = summary.get("visible_cell_count")
        return (int(value), "aurora model cells") if value is not None else (None, None)
    for key in ("active_count", "ongoing_count", "storm_count", "event_count", "incident_count", "rate_count"):
        value = summary.get(key)
        if value is not None:
            return int(value), _feed_display_name(feed)
    return None, None


def _compact_history_entries(feed: str, entries: list[dict], *, limit: int = 6) -> list[dict]:
    compact: list[dict] = []
    for entry in entries[-limit:]:
        if not isinstance(entry, dict):
            continue
        summary = entry.get("payload_summary") if isinstance(entry.get("payload_summary"), dict) else {}
        compact.append(
            {
                "fetched_at": entry.get("fetched_at"),
                "last_checked_at": entry.get("last_checked_at"),
                "last_changed_at": entry.get("last_changed_at"),
                "collector_status": entry.get("collector_status"),
                "payload_hash": entry.get("payload_hash"),
                "previous_payload_hash": entry.get("previous_payload_hash"),
                "changed_since_previous": entry.get("changed_since_previous"),
                "summary": _compact_payload_summary(feed, summary, sample_limit=2),
            }
        )
    return compact


def build_targeted_history_context(
    *,
    query: str,
    effective_feeds: list[str],
    report: dict,
    chat_history: list | None = None,
    cache=None,
    hints: dict | None = None,
) -> dict | None:
    feeds = _select_deep_history_feeds(
        query=query,
        effective_feeds=effective_feeds,
        report=report,
        chat_history=chat_history,
        cache=cache,
        hints=hints,
    )
    if not feeds:
        return None
    feed_contexts: list[dict] = []
    for feed in feeds:
        entries = load_current_state_history(feed)
        feed_contexts.append(
            {
                "feed": feed,
                "retained_history_entry_count": len(entries),
                "history_entry_count_note": "This is the number of retained history snapshots, not the number of events/items.",
                "entries": _compact_history_entries(feed, entries),
            }
        )
    return {
        "requested_by_query": True,
        "feeds": feed_contexts,
    }
