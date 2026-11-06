"""Ops focus."""

from __future__ import annotations

from mapmover.ops.config import FEED_FOCUS_SPECS, WILDFIRE_LIVE_FEED
from mapmover.ops.display import _build_ops_payload_for_feed
from mapmover.ops.feeds import _feed_display_name, _is_hurricane_live_feed
from mapmover.ops.query_intent import _mentioned_feeds, _superlative_word
from mapmover.ops.report import _report_display_payload_by_feed
from mapmover.ops.times import _format_ops_timestamp


def _recent_feed_from_history(chat_history: list | None, effective_feeds: list[str]) -> str | None:
    for message in reversed(chat_history or []):
        if str((message or {}).get("role") or "").strip().lower() != "user":
            continue
        content = str((message or {}).get("content") or "").strip()
        mentioned = _mentioned_feeds(content, effective_feeds)
        if len(mentioned) == 1:
            return mentioned[0]
    return None


def _recent_feed_from_cache(*, cache, effective_feeds: list[str]) -> str | None:
    history_feed, _history_payload = _resolve_cached_history_payload(
        cache=cache,
        effective_feeds=effective_feeds,
    )
    if history_feed:
        return history_feed
    focus_feed, _focus_payload, _focus_feature = _resolve_cached_focus_target(
        cache=cache,
        report={"display_payloads": []},
        effective_feeds=effective_feeds,
    )
    if focus_feed:
        return focus_feed
    return None


def _infer_followup_feed(
    *,
    query: str,
    chat_history: list | None,
    effective_feeds: list[str],
    cache,
    report: dict | None = None,
) -> str | None:
    explicit = _mentioned_feeds(query, effective_feeds)
    if len(explicit) == 1:
        return explicit[0]
    recent_feed = _recent_feed_from_history(chat_history, effective_feeds)
    if recent_feed:
        return recent_feed
    cached_feed = _recent_feed_from_cache(cache=cache, effective_feeds=effective_feeds)
    if cached_feed:
        return cached_feed
    if isinstance(report, dict):
        recent = report.get("recent_change_index") if isinstance(report.get("recent_change_index"), list) else []
        for entry in recent:
            feed = str((entry or {}).get("feed") or "").strip()
            if feed in effective_feeds:
                return feed
    if len(effective_feeds) == 1:
        return effective_feeds[0]
    return None


def _feature_numeric_value(feature: dict, keys: tuple[str, ...]) -> float | None:
    props = feature.get("properties") if isinstance(feature.get("properties"), dict) else {}
    for key in keys:
        value = props.get(key)
        if value in (None, ""):
            continue
        try:
            return float(value)
        except (TypeError, ValueError):
            continue
    return None


def _focus_feature_name(feed: str, props: dict) -> str:
    if feed == WILDFIRE_LIVE_FEED:
        return str(props.get("fire_name") or props.get("event_id") or "Unnamed wildfire").strip()
    if feed == "earthquakes":
        return str(props.get("place") or props.get("event_id") or "Unnamed earthquake").strip()
    if feed == "tsunamis":
        return str(props.get("location") or props.get("country") or props.get("event_id") or "Unnamed tsunami").strip()
    if feed == "volcanoes":
        return str(props.get("volcano_name") or props.get("event_id") or "Unnamed volcano").strip()
    if _is_hurricane_live_feed(feed):
        return str(props.get("name") or props.get("storm_id") or "Unnamed storm").strip()
    return str(props.get("event_id") or props.get("storm_id") or "Unnamed event").strip()


def _focus_feature_location(feed: str, props: dict) -> str | None:
    if feed == WILDFIRE_LIVE_FEED:
        county = str(props.get("county_name") or "").strip()
        state = str(props.get("state") or "").strip()
        if county and state:
            return f"{county}, {state}"
        if str(props.get("source") or "").strip().lower() == "cwfis_m3":
            return "Canada"
        return county or state or None
    if feed == "tsunamis":
        location = str(props.get("location") or "").strip()
        country = str(props.get("country") or "").strip()
        if location and country and location.lower() not in country.lower():
            return f"{location}, {country}"
        return location or country or None
    if _is_hurricane_live_feed(feed):
        basin = str(props.get("basin") or "").strip()
        return basin or None
    return None


def _focus_metric_text(feed: str, props: dict) -> str | None:
    if feed == WILDFIRE_LIVE_FEED:
        try:
            return f"{float(props.get('area_km2')):,.2f} km² burned"
        except (TypeError, ValueError):
            return None
    if feed == "earthquakes":
        value = props.get("magnitude")
        return f"magnitude {value}" if value not in (None, "") else None
    if feed == "tsunamis":
        value = props.get("max_water_height_m")
        return f"{value} m max water height" if value not in (None, "") else None
    if feed == "volcanoes":
        value = props.get("VEI") if props.get("VEI") not in (None, "") else props.get("vei")
        return f"VEI {value}" if value not in (None, "") else None
    if _is_hurricane_live_feed(feed):
        category = props.get("max_category") if props.get("max_category") not in (None, "") else props.get("category")
        wind = props.get("max_wind_kt")
        if category not in (None, "") and wind not in (None, ""):
            return f"Category {category}, {wind} kt"
        if category not in (None, ""):
            return f"Category {category}"
        if wind not in (None, ""):
            return f"{wind} kt"
    return None


def _focus_timestamp(feed: str, props: dict) -> str | None:
    for key in ("last_updated", "timestamp", "end_date", "start_date"):
        formatted = _format_ops_timestamp(props.get(key))
        if formatted:
            return formatted
    return None


def _payload_features(payload: dict | None) -> list[dict]:
    if not isinstance(payload, dict):
        return []
    geojson = payload.get("geojson")
    if not isinstance(geojson, dict):
        return []
    features = geojson.get("features")
    return features if isinstance(features, list) else []


def _select_extrema_feature_from_payload(
    *,
    feed: str,
    payload: dict | None,
    pick: str = "max",
) -> tuple[dict, dict, float] | tuple[None, None, None]:
    spec = FEED_FOCUS_SPECS.get(feed)
    if not spec:
        return None, None, None
    best_feature = None
    best_value = None
    for feature in _payload_features(payload):
        if not isinstance(feature, dict):
            continue
        value = _feature_numeric_value(feature, spec["metric_keys"])
        if value is None:
            continue
        if (
            best_value is None
            or (pick == "max" and value > best_value)
            or (pick == "min" and value < best_value)
        ):
            best_feature = feature
            best_value = value
    if best_feature is None or best_value is None:
        return None, None, None
    return payload, best_feature, float(best_value)


def _category_rank(value: object) -> float:
    text = str(value or "").strip().upper()
    ranks = {
        "TD": 0.0,
        "TS": 1.0,
        "CAT1": 2.0,
        "CAT2": 3.0,
        "CAT3": 4.0,
        "CAT4": 5.0,
        "CAT5": 6.0,
    }
    return ranks.get(text, -1.0)


def _coords_text(lat: object, lon: object) -> str | None:
    try:
        lat_value = float(lat)
        lon_value = float(lon)
    except (TypeError, ValueError):
        return None
    lat_dir = "N" if lat_value >= 0 else "S"
    lon_dir = "E" if lon_value >= 0 else "W"
    return f"{abs(lat_value):.1f}{lat_dir}, {abs(lon_value):.1f}{lon_dir}"


def _select_focus_candidate(
    *,
    feed: str,
    report: dict,
    pick: str = "max",
) -> tuple[dict, dict, float] | tuple[None, None, None]:
    spec = FEED_FOCUS_SPECS.get(feed)
    if not spec:
        return None, None, None
    payload = _report_display_payload_by_feed(report).get(feed) or _build_ops_payload_for_feed(feed)
    return _select_focus_candidate_from_payload(feed=feed, payload=payload, pick=pick)


def _select_focus_candidate_from_payload(
    *,
    feed: str,
    payload: dict | None,
    pick: str = "max",
) -> tuple[dict, dict, float] | tuple[None, None, None]:
    spec = FEED_FOCUS_SPECS.get(feed)
    if not spec or not isinstance(payload, dict):
        return None, None, None
    return _select_extrema_feature_from_payload(feed=feed, payload=payload, pick=pick)


def _feature_matches_identifier(feed: str, feature: dict, identifier_key: str | None, identifier_value: str | None) -> bool:
    if not identifier_value:
        return False
    props = feature.get("properties") if isinstance(feature.get("properties"), dict) else {}
    candidate_keys: list[str] = []
    if identifier_key:
        candidate_keys.append(identifier_key)
    candidate_keys.extend(FEED_FOCUS_SPECS.get(feed, {}).get("id_keys", ()))
    lowered_value = str(identifier_value).strip().lower()
    for key in candidate_keys:
        value = str(props.get(key) or "").strip().lower()
        if value and value == lowered_value:
            return True
    return False


def _find_feature_by_identifier(
    *,
    feed: str,
    payload: dict | None,
    identifier_key: str | None,
    identifier_value: str | None,
) -> tuple[dict, dict] | tuple[None, None]:
    if not isinstance(payload, dict) or not identifier_value:
        return None, None
    features = (payload.get("geojson") or {}).get("features") if isinstance(payload.get("geojson"), dict) else None
    if not isinstance(features, list):
        return None, None
    for feature in features:
        if isinstance(feature, dict) and _feature_matches_identifier(feed, feature, identifier_key, identifier_value):
            return payload, feature
    return None, None


def _focus_identifier(feed: str, feature: dict) -> dict:
    props = feature.get("properties") if isinstance(feature.get("properties"), dict) else {}
    spec = FEED_FOCUS_SPECS.get(feed) or {}
    for key in spec.get("id_keys", ()):
        value = str(props.get(key) or "").strip()
        if value:
            return {"key": key, "value": value}
    return {}


def _store_ops_focus_target(cache, *, feed: str, payload: dict, feature: dict) -> None:
    if not isinstance(getattr(cache, "map_state", None), dict):
        return
    cache.map_state["ops_focus_target"] = {
        "feed": feed,
        "source_id": payload.get("source_id"),
        "identifier": _focus_identifier(feed, feature),
        "feature": feature,
    }


def _store_ops_history_payload(cache, *, feed: str, payload: dict) -> None:
    if not isinstance(getattr(cache, "map_state", None), dict):
        return
    cache.map_state["ops_history_payload"] = {
        "feed": feed,
        "payload": payload,
    }


def _resolve_cached_history_payload(*, cache, effective_feeds: list[str]) -> tuple[str, dict] | tuple[None, None]:
    map_state = cache.map_state if isinstance(getattr(cache, "map_state", None), dict) else {}
    stored = map_state.get("ops_history_payload") if isinstance(map_state, dict) else None
    if not isinstance(stored, dict):
        return None, None
    feed = str(stored.get("feed") or "").strip()
    payload = stored.get("payload")
    if not feed or feed not in effective_feeds or not isinstance(payload, dict):
        return None, None
    return feed, payload


def _resolve_cached_focus_target(*, cache, report: dict, effective_feeds: list[str]) -> tuple[str, dict, dict] | tuple[None, None, None]:
    map_state = cache.map_state if isinstance(getattr(cache, "map_state", None), dict) else {}
    stored = map_state.get("ops_focus_target") if isinstance(map_state, dict) else None
    if not isinstance(stored, dict):
        return None, None, None
    feed = str(stored.get("feed") or "").strip()
    if not feed or feed not in effective_feeds:
        return None, None, None
    payload = _report_display_payload_by_feed(report).get(feed) or _build_ops_payload_for_feed(feed)
    if not isinstance(payload, dict):
        fallback_feature = stored.get("feature")
        if isinstance(fallback_feature, dict):
            return feed, {
                "type": stored.get("source_id") == "hurricanes_live_ops" and "data" or "events",
                "data_type": "events",
                "event_type": FEED_FOCUS_SPECS.get(feed, {}).get("label"),
                "source_id": stored.get("source_id"),
                "geojson": {"type": "FeatureCollection", "features": [fallback_feature]},
            }, fallback_feature
        return None, None, None
    features = (payload.get("geojson") or {}).get("features") if isinstance(payload.get("geojson"), dict) else []
    identifier = stored.get("identifier") if isinstance(stored.get("identifier"), dict) else {}
    key = str(identifier.get("key") or "").strip()
    value = str(identifier.get("value") or "").strip()
    if key and value:
        for feature in features or []:
            props = feature.get("properties") if isinstance(feature.get("properties"), dict) else {}
            if str(props.get(key) or "").strip() == value:
                return feed, payload, feature
    fallback_feature = stored.get("feature")
    if isinstance(fallback_feature, dict):
        return feed, payload, fallback_feature
    return None, None, None


def _build_focus_chat_message(*, feed: str, feature: dict, pick: str = "max") -> str:
    props = feature.get("properties") if isinstance(feature.get("properties"), dict) else {}
    label = FEED_FOCUS_SPECS.get(feed, {}).get("label") or "event"
    name = _focus_feature_name(feed, props)
    location = _focus_feature_location(feed, props)
    metric = _focus_metric_text(feed, props)
    timestamp = _focus_timestamp(feed, props)
    pieces = [f"The {_superlative_word(pick)} active {label} is {name}"]
    if location:
        pieces[-1] += f" in {location}"
    if metric:
        pieces[-1] += f", with {metric}"
    pieces[-1] += "."
    if timestamp:
        pieces.append(f"Last updated {timestamp}.")
    return " ".join(pieces)


def _build_history_focus_chat_message(*, feed: str, feature: dict, pick: str = "max") -> str:
    props = feature.get("properties") if isinstance(feature.get("properties"), dict) else {}
    label = FEED_FOCUS_SPECS.get(feed, {}).get("label") or "event"
    name = _focus_feature_name(feed, props)
    location = _focus_feature_location(feed, props)
    metric = _focus_metric_text(feed, props)
    timestamp = _focus_timestamp(feed, props)
    pieces = [f"The {_superlative_word(pick)} retained {label} in that window is {name}"]
    if location:
        pieces[-1] += f" in {location}"
    if metric:
        pieces[-1] += f", with {metric}"
    pieces[-1] += "."
    if timestamp:
        pieces.append(f"Observed {timestamp}.")
    return " ".join(pieces)


def _build_multi_focus_chat_message(
    *,
    feed: str,
    picks: list[str],
    features_by_pick: dict[str, dict],
    retained: bool,
) -> str | None:
    lines: list[str] = []
    for pick in picks:
        feature = features_by_pick.get(pick)
        if not isinstance(feature, dict):
            continue
        if retained:
            lines.append(_build_history_focus_chat_message(feed=feed, feature=feature, pick=pick))
        else:
            lines.append(_build_focus_chat_message(feed=feed, feature=feature, pick=pick))
    if not lines:
        return None
    lines.append(
        "This answer uses the retained Ops history window, not the current live snapshot."
        if retained
        else "This answer uses the current displayed Ops snapshot."
    )
    return " ".join(lines)


def _build_focus_map_result(*, feed: str, payload: dict, feature: dict, watch: dict, effective_feeds: list[str], message: str | None = None) -> dict:
    subset_payload = dict(payload)
    subset_payload["geojson"] = {
        "type": "FeatureCollection",
        "features": [feature],
    }
    subset_payload["count"] = 1
    subset_payload["fit"] = True
    summary = message or _build_focus_chat_message(feed=feed, feature=feature)
    subset_payload["summary"] = summary
    subset_payload["message"] = summary
    subset_payload["watch_id"] = watch.get("watch_id")
    subset_payload["watch_context"] = watch
    subset_payload["effective_feeds"] = effective_feeds
    return subset_payload


def _build_ranked_focus_map_result(*, feed: str, payload: dict, features: list[dict], watch: dict, effective_feeds: list[str]) -> dict:
    """Return a requested ranked subset as a map payload, not one focused item."""
    subset_payload = dict(payload)
    subset_payload["geojson"] = {"type": "FeatureCollection", "features": features}
    subset_payload["count"] = len(features)
    subset_payload["fit"] = True
    label = _feed_display_name(feed)
    summary = f"Showing the {len(features)} largest active {label} by area."
    subset_payload["summary"] = summary
    subset_payload["message"] = summary
    subset_payload["watch_id"] = watch.get("watch_id")
    subset_payload["watch_context"] = watch
    subset_payload["effective_feeds"] = effective_feeds
    return subset_payload


def _focus_feed_from_query(
    *,
    query: str,
    chat_history: list | None,
    effective_feeds: list[str],
    cache,
) -> str | None:
    mentioned = _mentioned_feeds(query, effective_feeds)
    if len(mentioned) == 1:
        return mentioned[0]
    recent_feed = _recent_feed_from_history(chat_history, effective_feeds)
    if recent_feed:
        return recent_feed
    cached_feed, _payload, _feature = _resolve_cached_focus_target(
        cache=cache,
        report={"display_payloads": []},
        effective_feeds=effective_feeds,
    )
    return cached_feed
