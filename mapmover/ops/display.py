"""Ops display."""

from __future__ import annotations

import csv
import json
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from mapmover.geometry_handlers import get_selection_geometries
from mapmover.ops.config import (
    CURRENCY_MAP_PATH,
    FEED_FOCUS_SPECS,
    HURRICANE_LIVE_FEED,
    OPS_DEFAULT_LOAD_HISTORY,
    OPS_DEFAULT_LOAD_SNAPSHOT,
    OPS_DEFAULT_LOAD_VALUES,
    WILDFIRE_DEFAULT_MIN_AREA_KM2,
    WILDFIRE_LIVE_FEED,
    WILDFIRE_MAP_MAX_PERIMETER_POSITIONS,
)
from mapmover.ops.feeds import _feed_display_name, _history_count_noun, _is_hurricane_live_feed
from mapmover.ops.hurricane import (
    _build_live_hurricane_display_payload,
    _with_hurricane_history_tracks,
)
from mapmover.ops.live_state import load_current_state_history, load_current_state_snapshot
from mapmover.ops.times import _history_observed_at, _ops_history_display_hours_for_snapshot


def _snapshot_to_geojson(snapshot: dict) -> dict | None:
    if not isinstance(snapshot, dict):
        return None
    collector = str(snapshot.get("collector") or "").strip()
    summary = snapshot.get("payload_summary") if isinstance(snapshot.get("payload_summary"), dict) else {}
    if collector != "earthquakes":
        return None
    events = summary.get("events") or []
    features = []
    for event in events:
        try:
            lon = float(event.get("longitude"))
            lat = float(event.get("latitude"))
        except (TypeError, ValueError):
            continue
        props = {
            "event_id": event.get("event_id"),
            "timestamp": event.get("timestamp"),
            "magnitude": event.get("magnitude"),
            "depth_km": event.get("depth_km"),
            "place": event.get("place"),
            "source": event.get("source"),
            "collector": collector,
        }
        features.append(
            {
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [lon, lat]},
                "properties": props,
            }
        )
    if not features:
        return None
    return {"type": "FeatureCollection", "features": features}


def _simplify_wildfire_perimeter_geometry(geometry: dict, *, max_positions: int) -> dict:
    """Decimate perimeter rings deterministically for an interactive map.

    This is deliberately not an area calculation or an attempt to improve the
    source geometry.  It simply preserves a closed, representative outline at
    the zoom level where an Ops overview is useful.
    """
    if max_positions < 8:
        return geometry
    geometry_type = str(geometry.get("type") or "")
    coordinates = geometry.get("coordinates")
    polygons = coordinates if geometry_type == "MultiPolygon" else [coordinates]
    if not isinstance(polygons, list):
        return geometry
    total_positions = sum(
        len(ring)
        for polygon in polygons if isinstance(polygon, list)
        for ring in polygon if isinstance(ring, list)
    )
    if total_positions <= max_positions:
        return geometry

    def compact_ring(ring: list, budget: int) -> list:
        closed = len(ring) >= 2 and ring[0] == ring[-1]
        points = ring[:-1] if closed else ring[:]
        if len(points) <= max(3, budget - 1):
            result = points[:]
        else:
            keep = max(3, budget - 1)
            result = [points[min(len(points) - 1, int(index * len(points) / keep))] for index in range(keep)]
        if result and (closed or len(result) >= 3):
            result.append(result[0])
        return result

    # Source multipolygons can carry thousands of tiny islands/holes. A
    # per-ring cap is not a payload cap in that case. For the overview keep
    # the largest exterior rings only; the detailed source geometry remains
    # available in the current artifact and event drill-down path.
    exterior_rings = [
        (index, polygon[0])
        for index, polygon in enumerate(polygons)
        if isinstance(polygon, list) and polygon and isinstance(polygon[0], list) and len(polygon[0]) >= 4
    ]
    if not exterior_rings:
        return geometry
    max_rings = max(1, max_positions // 4)
    selected_indexes = {
        index for index, _ring in sorted(exterior_rings, key=lambda item: len(item[1]), reverse=True)[:max_rings]
    }
    selected_total = sum(len(ring) for index, ring in exterior_rings if index in selected_indexes)
    simplified_polygons = []
    for index, polygon in enumerate(polygons):
        if index not in selected_indexes:
            continue
        ring = polygon[0]
        budget = max(4, round(max_positions * len(ring) / max(selected_total, 1)))
        simplified_rings = [compact_ring(ring, budget)]
        simplified_polygons.append(simplified_rings)
    return {
        **geometry,
        "coordinates": simplified_polygons if geometry_type == "MultiPolygon" else simplified_polygons[0],
    }


def _wildfire_perimeter_geometry(row: dict, *, max_positions: int | None = None) -> dict | None:
    """Return a valid perimeter geometry when a live collector supplied one."""
    perimeter = row.get("perimeter")
    if isinstance(perimeter, str):
        try:
            perimeter = json.loads(perimeter)
        except (TypeError, ValueError):
            return None
    if not isinstance(perimeter, dict):
        return None
    geometry = perimeter.get("geometry") if perimeter.get("type") == "Feature" else perimeter
    if str(geometry.get("type") or "") not in {"Polygon", "MultiPolygon"}:
        return None
    if not geometry.get("coordinates"):
        return None
    if max_positions is not None:
        return _simplify_wildfire_perimeter_geometry(geometry, max_positions=max_positions)
    return geometry


def _build_point_event_display_payload(
    snapshot: dict | None,
    *,
    collector: str,
    event_type: str,
    label: str,
    minimum_area_km2: float | None = None,
    perimeter_minimum_area_km2: float | None = None,
) -> dict | None:
    if not isinstance(snapshot, dict):
        return None
    summary = snapshot.get("payload_summary") if isinstance(snapshot.get("payload_summary"), dict) else {}
    rows = summary.get("events") if isinstance(summary.get("events"), list) else None
    if not rows:
        return None

    features: list[dict] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        props = dict(row)
        props.setdefault("collector", collector)
        if collector == "volcanoes":
            props.setdefault("VEI", row.get("vei"))
        if collector == WILDFIRE_LIVE_FEED:
            acres = row.get("burned_acres")
            try:
                props.setdefault("area_km2", float(acres) * 0.00404686)
            except (TypeError, ValueError):
                pass
        wildfire_area_km2 = None
        if collector == WILDFIRE_LIVE_FEED:
            try:
                wildfire_area_km2 = float(props.get("area_km2"))
            except (TypeError, ValueError):
                wildfire_area_km2 = None
            if minimum_area_km2 is not None and (wildfire_area_km2 is None or wildfire_area_km2 < minimum_area_km2):
                continue
        include_perimeter = (
            collector == WILDFIRE_LIVE_FEED
            and perimeter_minimum_area_km2 is not None
            and wildfire_area_km2 is not None
            and wildfire_area_km2 >= perimeter_minimum_area_km2
        )
        geometry = (
            _wildfire_perimeter_geometry(row, max_positions=WILDFIRE_MAP_MAX_PERIMETER_POSITIONS)
            if include_perimeter else None
        )
        # Perimeters are either promoted to bounded feature geometry above or
        # fetched through the viewport detail endpoint. Keeping the original
        # polygon JSON in properties duplicates megabytes of coordinates in
        # the ordinary point-marker response.
        if collector == WILDFIRE_LIVE_FEED:
            props.pop("perimeter", None)
        if geometry is None:
            try:
                lon = float(row.get("longitude"))
                lat = float(row.get("latitude"))
            except (TypeError, ValueError):
                continue
            geometry = {"type": "Point", "coordinates": [lon, lat]}
        features.append(
            {
                "type": "Feature",
                "geometry": geometry,
                "properties": props,
            }
        )

    if not features:
        return None

    count = len(features)
    return {
        "type": "events",
        "data_type": "events",
        "event_type": event_type,
        "source_id": f"{collector}_live_ops",
        "snapshot_hash": snapshot.get("payload_hash"),
        "dataset_name": label,
        "source_name": label,
        "summary": f"Showing latest {label.lower()} snapshot ({count} items).",
        "count": count,
        "fit": False,
        "geojson": {
            "type": "FeatureCollection",
            "features": features,
        },
    }


def _build_wildfire_display_payload(
    snapshot: dict | None,
    *,
    minimum_area_km2: float = WILDFIRE_DEFAULT_MIN_AREA_KM2,
    perimeter_minimum_area_km2: float | None = None,
) -> dict | None:
    """Build a bounded overview payload without discarding the full snapshot.

    Default Ops loading is a readability view.  Explicit chat filters may ask
    for every current incident; in that case small fires remain renderable as
    source-coordinate markers while only map-scale fires carry a simplified
    perimeter.
    """
    payload = _build_point_event_display_payload(
        snapshot,
        collector=WILDFIRE_LIVE_FEED,
        event_type="wildfire",
        label="Ops Wildfire Snapshot",
        minimum_area_km2=minimum_area_km2,
        # The initial Ops overview is marker-only. Perimeters are a separate
        # viewport detail request once the operator zooms in far enough for
        # their shape to be useful.
        perimeter_minimum_area_km2=perimeter_minimum_area_km2,
    )
    if payload:
        payload["ops_min_area_km2"] = minimum_area_km2
        payload["ops_show_all"] = minimum_area_km2 <= 0
        payload["ops_perimeter_min_area_km2"] = perimeter_minimum_area_km2
    return payload


def _sample_rows(rows: list[dict], fields: tuple[str, ...], limit: int) -> list[dict]:
    sampled: list[dict] = []
    for row in (rows or [])[:limit]:
        if not isinstance(row, dict):
            continue
        sampled.append({field: row.get(field) for field in fields if field in row})
    return sampled


@lru_cache(maxsize=1)
def _load_country_currency_map() -> list[dict]:
    rows: list[dict] = []
    if not CURRENCY_MAP_PATH.exists():
        return rows
    try:
        with open(CURRENCY_MAP_PATH, "r", encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            for row in reader:
                if not isinstance(row, dict):
                    continue
                loc_id = str(row.get("loc_id") or "").strip()
                currency_code = str(row.get("currency_code") or "").strip().upper()
                if not loc_id or not currency_code:
                    continue
                rows.append(
                    {
                        "loc_id": loc_id,
                        "currency_code": currency_code,
                    }
                )
    except Exception:
        return []
    return rows


def _build_currency_display_payload(snapshot: dict | None) -> dict | None:
    if not isinstance(snapshot, dict):
        return None
    summary = snapshot.get("payload_summary") if isinstance(snapshot.get("payload_summary"), dict) else {}
    rates = summary.get("rates") if isinstance(summary.get("rates"), list) else []
    if not rates:
        return None

    latest_by_code: dict[str, dict] = {}
    for rate in rates:
        if not isinstance(rate, dict):
            continue
        code = str(rate.get("currency_code") or "").strip().upper()
        if not code:
            continue
        latest_by_code[code] = rate

    loc_ids: list[str] = []
    rows_by_loc_id: dict[str, dict] = {}
    for mapping in _load_country_currency_map():
        loc_id = str(mapping.get("loc_id") or "").strip()
        code = str(mapping.get("currency_code") or "").strip().upper()
        rate = latest_by_code.get(code)
        if not loc_id or rate is None:
            continue
        try:
            local_per_usd = float(rate.get("local_per_usd"))
        except (TypeError, ValueError):
            continue
        rows_by_loc_id[loc_id] = {
            "loc_id": loc_id,
            "local_per_usd": local_per_usd,
            "currency_code": code,
            "date": rate.get("date"),
            "source_id": rate.get("source_id"),
        }
        loc_ids.append(loc_id)

    if not rows_by_loc_id:
        return None

    selection_geojson = get_selection_geometries(loc_ids) or {}
    features = []
    year_bucket: dict[str, dict] = {}
    for feature in selection_geojson.get("features") or []:
        if not isinstance(feature, dict):
            continue
        props = dict(feature.get("properties") or {})
        loc_id = str(props.get("loc_id") or "").strip()
        row = rows_by_loc_id.get(loc_id)
        if row is None:
            continue
        metric_props = {
            **props,
            "local_per_usd": row.get("local_per_usd"),
            "currency_code": row.get("currency_code"),
            "date": row.get("date"),
            "source_id": row.get("source_id"),
        }
        features.append(
            {
                "type": "Feature",
                "geometry": feature.get("geometry"),
                "properties": metric_props,
            }
        )
        year_bucket[loc_id] = {
            "local_per_usd": row.get("local_per_usd"),
            "currency_code": row.get("currency_code"),
            "date": row.get("date"),
            "source_id": row.get("source_id"),
        }

    if not features:
        return None

    return {
        "type": "data",
        "data_type": "metrics",
        "source_id": "currency_live_ops",
        "snapshot_hash": snapshot.get("payload_hash"),
        "dataset_name": "Ops Currency Snapshot",
        "source_name": "Live currency snapshot",
        "geographic_level": "admin_0",
        "summary": f"Showing latest FX snapshot for {len(features)} countries.",
        "count": len(features),
        "fit": False,
        "metric_key": "local_per_usd",
        "available_metrics": ["local_per_usd"],
        "loc_ids": sorted(year_bucket.keys()),
        "geojson": {
            "type": "FeatureCollection",
            "features": features,
        },
    }


def _default_history_window_entries(*, snapshot: dict, history_entries: list[dict]) -> tuple[list[dict], str]:
    hours = _ops_history_display_hours_for_snapshot(snapshot)
    cutoff = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(hours=max(hours, 1))
    timeline: list[dict] = []
    if isinstance(snapshot, dict):
        timeline.append(snapshot)
    timeline.extend(entry for entry in history_entries if isinstance(entry, dict))
    in_window = []
    for entry in timeline:
        observed_at = _history_observed_at(entry)
        if observed_at is None or observed_at < cutoff:
            continue
        in_window.append(entry)
    return in_window, f"the default Ops display window ({hours}h)"


def _ops_default_load_mode(snapshot: dict | None) -> str:
    if not isinstance(snapshot, dict):
        return OPS_DEFAULT_LOAD_SNAPSHOT
    raw = str(snapshot.get("ops_default_load") or "").strip().lower()
    if raw in OPS_DEFAULT_LOAD_VALUES:
        return raw
    return OPS_DEFAULT_LOAD_SNAPSHOT


def _build_default_history_payload(*, feed: str, snapshot: dict, history_entries: list[dict]) -> dict | None:
    in_window, window_label = _default_history_window_entries(
        snapshot=snapshot,
        history_entries=history_entries,
    )
    if _is_hurricane_live_feed(feed):
        payload = _build_live_hurricane_display_payload(
            _with_hurricane_history_tracks(snapshot, in_window)
        )
        if payload and window_label:
            payload["window_label"] = window_label
        return payload
    return _build_history_event_payload(feed=feed, in_window=in_window, window_label=window_label)


def _build_snapshot_display_payload(
    feed: str,
    snapshot: dict | None,
    *,
    as_of: datetime | None = None,
) -> dict | None:
    if feed == "earthquakes":
        return _build_point_event_display_payload(
            snapshot,
            collector="earthquakes",
            event_type="earthquake",
            label="Ops Earthquake Snapshot",
        )
    if feed == "tsunamis":
        return _build_point_event_display_payload(
            snapshot,
            collector="tsunamis",
            event_type="tsunami",
            label="Ops Tsunami Snapshot",
        )
    if feed == "volcanoes":
        return _build_point_event_display_payload(
            snapshot,
            collector="volcanoes",
            event_type="volcano",
            label="Ops Volcano Snapshot",
        )
    if feed == WILDFIRE_LIVE_FEED:
        return _build_wildfire_display_payload(snapshot)
    if _is_hurricane_live_feed(feed):
        return _build_live_hurricane_display_payload(snapshot, as_of=as_of)
    if feed == "currency":
        return _build_currency_display_payload(snapshot)
    return None


def _build_display_payloads(state_by_feed: dict[str, tuple[dict | None, list[dict]]]) -> list[dict]:
    payloads: list[dict] = []
    for feed in (
        "earthquakes",
        "tsunamis",
        "volcanoes",
        WILDFIRE_LIVE_FEED,
        HURRICANE_LIVE_FEED,
        "currency",
    ):
        snapshot, history_entries = state_by_feed.get(feed, (None, []))
        default_load = _ops_default_load_mode(snapshot)
        payload = None
        if default_load == OPS_DEFAULT_LOAD_HISTORY and isinstance(snapshot, dict):
            payload = _build_default_history_payload(
                feed=feed,
                snapshot=snapshot,
                history_entries=history_entries,
            )
        if payload is None:
            payload = _build_snapshot_display_payload(feed, snapshot)
        if payload:
            payload["ops_default_view"] = default_load
            payloads.append(payload)
    return payloads


def _build_ops_payload_for_feed(feed: str) -> dict | None:
    snapshot = load_current_state_snapshot(feed)
    if not isinstance(snapshot, dict):
        return None
    default_load = _ops_default_load_mode(snapshot)
    if default_load == OPS_DEFAULT_LOAD_HISTORY:
        history_payload = _build_default_history_payload(
            feed=feed,
            snapshot=snapshot,
            history_entries=load_current_state_history(feed),
        )
        if history_payload:
            history_payload["ops_default_view"] = default_load
            return history_payload
    payload = _build_snapshot_display_payload(feed, snapshot)
    if payload:
        payload["ops_default_view"] = default_load
    return payload


def _build_history_event_payload(*, feed: str, in_window: list[dict], window_label: str | None) -> dict | None:
    if feed not in {"earthquakes", "tsunamis", "volcanoes", WILDFIRE_LIVE_FEED}:
        return None
    features: list[dict] = []
    seen_ids: set[str] = set()
    for entry in in_window:
        summary = entry.get("payload_summary") if isinstance(entry.get("payload_summary"), dict) else {}
        rows = summary.get("events") if isinstance(summary.get("events"), list) else []
        for row in rows:
            if not isinstance(row, dict):
                continue
            try:
                lon = float(row.get("longitude"))
                lat = float(row.get("latitude"))
            except (TypeError, ValueError):
                continue
            identifier = str(row.get("event_id") or row.get("id") or "").strip()
            if not identifier:
                identifier = f"{feed}:{row.get('timestamp')}:{row.get('place') or row.get('location') or lat}:{lon}"
            if identifier in seen_ids:
                continue
            seen_ids.add(identifier)
            props = dict(row)
            props.setdefault("collector", feed)
            if feed == "volcanoes":
                props.setdefault("VEI", row.get("vei"))
            if feed == WILDFIRE_LIVE_FEED:
                acres = row.get("burned_acres")
                try:
                    props.setdefault("area_km2", float(acres) * 0.00404686)
                except (TypeError, ValueError):
                    pass
            features.append(
                {
                    "type": "Feature",
                    "geometry": {"type": "Point", "coordinates": [lon, lat]},
                    "properties": props,
                }
            )
    if not features:
        return None
    title = f"Ops {feed.replace('_', ' ').title()} History"
    label = window_label or "the retained window"
    return {
        "type": "events",
        "data_type": "events",
        "event_type": FEED_FOCUS_SPECS.get(feed, {}).get("label") or _feed_display_name(feed),
        "source_id": f"{feed}_history_ops",
        "dataset_name": title,
        "source_name": title,
        "summary": f"Showing {len(features)} retained {_history_count_noun(feed)} from {label}.",
        "count": len(features),
        "window_label": label,
        "fit": True,
        "geojson": {
            "type": "FeatureCollection",
            "features": features,
        },
    }
