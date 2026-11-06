"""Ops hurricane."""

from __future__ import annotations

import hashlib
import math
import re
from datetime import datetime, timedelta, timezone
from mapmover.logging_analytics import logger
from mapmover.ops.config import (
    HURRICANE_ACTIVE_FIX_MAX_AGE_HOURS,
    HURRICANE_AUTHORITY_FALLBACK_MAX_AGE_HOURS,
    HURRICANE_BASIN_SOURCE_PRIORITY,
    HURRICANE_PLACEHOLDER_NAMES,
    HURRICANE_SOURCE_LABELS,
    HURRICANE_SOURCE_PAGES,
    HURRICANE_SOURCE_PRIORITY,
    HURRICANE_STORM_COLORS,
    HURRICANE_TRACK_SLOT_HOURS,
)
from mapmover.ops.times import _ops_history_display_hours_for_snapshot, _parse_iso_datetime


def _hurricane_storm_color(storm_id: object) -> str:
    """Return one stable display colour for a canonical live storm ID."""
    encoded = str(storm_id or "").strip().upper().encode("utf-8")
    digest = hashlib.sha256(encoded).digest()
    return HURRICANE_STORM_COLORS[digest[0] % len(HURRICANE_STORM_COLORS)]


def _normalize_hurricane_source_identity(storm: dict) -> dict:
    """Return one source record with a collision-free agency identity.

    Older retained JMA snapshots incorrectly exposed the JMA annual sequence
    as an ATCF/JTWC ``WP`` ID.  Normalize at composition time as well as in the
    collector so the current 72-hour replay repairs itself immediately after a
    runtime deploy instead of waiting for the old records to expire.
    """
    normalized = dict(storm)
    source = str(normalized.get("source") or "").strip().upper()
    identity = dict(normalized.get("identity")) if isinstance(normalized.get("identity"), dict) else {}
    aliases = dict(identity.get("aliases")) if isinstance(identity.get("aliases"), dict) else {}
    if source == "JMA":
        jma_number = str(aliases.get("jma_number") or "").strip().upper()
        if jma_number:
            source_id = f"JMA-{jma_number}"
            original_id = str(normalized.get("storm_id") or "").strip()
            if original_id and original_id != source_id:
                normalized["source_storm_id"] = original_id
            aliases.pop("atcf_id", None)
            identity = {**identity, "canonical_id": source_id, "aliases": aliases}
            normalized["identity"] = identity
            normalized["storm_id"] = source_id
    return normalized


def _hurricane_name_year_key(storm: dict) -> str:
    """Return a conservative cross-agency correlation key for named storms."""
    name = str(storm.get("name") or "").strip()
    normalized_name = re.sub(r"[-_\s]?\d{2,4}$", "", name).strip().lower()
    if not normalized_name or normalized_name in HURRICANE_PLACEHOLDER_NAMES:
        return ""
    if re.fullmatch(r"(?:tropical\s+(?:depression|storm)\s+)?\d+[a-z]?", normalized_name):
        return ""
    year = str(storm.get("year") or "")[:4]
    return f"{normalized_name}:{year}" if year else ""


def _hurricane_logical_identity(storm: dict, fallback_key: str) -> tuple[str, dict]:
    """Choose one stable logical ID without mistaking JMA numbers for ATCF."""
    source_identities = storm.get("source_identities") if isinstance(storm.get("source_identities"), dict) else {}
    for source in ("NHC", "JTWC", "JMA", "GDACS"):
        identity = source_identities.get(source)
        if not isinstance(identity, dict):
            continue
        canonical_id = str(identity.get("canonical_id") or "").strip()
        if canonical_id:
            return canonical_id, dict(identity)
    identity = storm.get("identity") if isinstance(storm.get("identity"), dict) else {}
    canonical_id = str(identity.get("canonical_id") or fallback_key or storm.get("storm_id") or "").strip()
    return canonical_id, {**identity, "canonical_id": canonical_id}


def _hurricane_source_priority_for_storm(storm: dict, source: object | None = None) -> int:
    """Return the dynamic warning-centre preference for one storm/basin."""
    basin = str(storm.get("basin") or "").strip().upper()
    source_key = str(source or storm.get("source") or "").strip().upper()
    return HURRICANE_BASIN_SOURCE_PRIORITY.get(basin, HURRICANE_SOURCE_PRIORITY).get(source_key, 0)


def _hurricane_candidate_time(candidate: dict) -> datetime:
    """Return the advisory time that best describes a candidate's live fix.

    Collectors do not all populate ``issued_at`` consistently.  A current
    position timestamp is therefore the most dependable freshness signal;
    using only issuance time made an older preferred-basin source win over a
    newer usable advisory (and could select an otherwise unrenderable one).
    """
    current = candidate.get("current_position") if isinstance(candidate.get("current_position"), dict) else {}
    return (
        _parse_iso_datetime(current.get("timestamp") or current.get("valid_at") or current.get("time"))
        or _parse_iso_datetime(candidate.get("issued_at") or candidate.get("valid_from"))
        or datetime.min.replace(tzinfo=timezone.utc)
    )


def _hurricane_has_position(candidate: dict) -> bool:
    point = candidate.get("current_position") if isinstance(candidate.get("current_position"), dict) else {}
    try:
        float(point.get("latitude")); float(point.get("longitude"))
        return True
    except (TypeError, ValueError):
        return False


def _hurricane_has_forecast(candidate: dict) -> bool:
    return bool(candidate.get("forecast_points") or candidate.get("forecast_track"))


def _hurricane_candidate_is_fresh(candidate: dict, *, now: datetime | None = None) -> bool:
    observed_at = _hurricane_candidate_time(candidate)
    if observed_at == datetime.min.replace(tzinfo=timezone.utc):
        return False
    reference = now or datetime.now(timezone.utc)
    age_hours = (reference - observed_at).total_seconds() / 3600.0
    return -1.0 <= age_hours <= HURRICANE_AUTHORITY_FALLBACK_MAX_AGE_HOURS


def _select_hurricane_authority_candidate(
    storm: dict,
    candidates: list[dict],
    *,
    usable,
    now: datetime | None = None,
) -> dict | None:
    """Select the basin authority, falling back only when it is missing/stale."""
    eligible = [
        item for item in candidates
        if usable(item) and str(item.get("source") or "").strip().upper() != "GDACS"
    ]
    if not eligible:
        return None
    fresh = [item for item in eligible if _hurricane_candidate_is_fresh(item, now=now)]
    pool = fresh or eligible
    return max(
        pool,
        key=lambda item: (
            _hurricane_source_priority_for_storm(storm, item.get("source")),
            _hurricane_candidate_time(item),
        ),
    )


def _compose_hurricane_candidates(storm: dict) -> dict:
    """Choose one observed and one forecast authority for a canonical storm."""
    candidates = [item for item in (storm.get("source_candidates") or {}).values() if isinstance(item, dict)]
    if not candidates:
        return storm
    observed = _select_hurricane_authority_candidate(
        storm,
        candidates,
        usable=_hurricane_has_position,
    )
    forecast = _select_hurricane_authority_candidate(
        storm,
        candidates,
        usable=_hurricane_has_forecast,
    )
    selected = dict(observed or forecast or storm)
    if forecast:
        for field in ("forecast_points", "forecast_track", "uncertainty_geometry", "forecast_horizon_hours", "valid_through"):
            selected[field] = forecast.get(field)
    selected["contributing_sources"] = list(dict.fromkeys(
        str(item.get("source") or "").upper() for item in candidates if item.get("source")
    ))
    selected["selected_observed_source"] = str(observed.get("source") or "").upper() if observed else None
    selected["selected_forecast_source"] = str(forecast.get("source") or "").upper() if forecast else None
    selected["source_candidates"] = []
    return selected


def _build_live_hurricane_display_payload(
    snapshot: dict | None,
    *,
    as_of: datetime | None = None,
) -> dict | None:
    """Build one display payload from the merged live advisory collectors.

    ``as_of`` makes retained replay answer the cursor's time rather than the
    server's wall clock.  That keeps a trail additive between advisory fixes:
    the last known position remains current until a newer one arrives.
    """
    if not isinstance(snapshot, dict):
        return None
    summary = snapshot.get("payload_summary") if isinstance(snapshot.get("payload_summary"), dict) else {}
    storms = summary.get("storms") if isinstance(summary.get("storms"), list) else []
    features = []
    storm_ids = set()
    now = (as_of or datetime.now(timezone.utc)).astimezone(timezone.utc).replace(microsecond=0)
    history_hours = _ops_history_display_hours_for_snapshot(snapshot)
    history_cutoff = now - timedelta(hours=max(history_hours, 1))

    def source_key(storm: dict) -> str:
        return str(storm.get("source") or "").strip().upper()

    def source_page_url(storm: dict) -> str | None:
        explicit = str(storm.get("source_page_url") or "").strip()
        if explicit:
            return explicit
        return HURRICANE_SOURCE_PAGES.get(source_key(storm))

    def source_label(storm: dict) -> str:
        key = source_key(storm)
        return (
            HURRICANE_SOURCE_LABELS.get(key)
            or str(storm.get("source_name") or storm.get("source") or "").strip()
            or "Tropical cyclone advisory source"
        )

    def numeric_value(*values) -> float | None:
        for value in values:
            try:
                parsed = float(value)
            except (TypeError, ValueError):
                continue
            if math.isfinite(parsed):
                return parsed
        return None

    def category_from_wind(wind_kt: float | None) -> str | None:
        if wind_kt is None:
            return None
        if wind_kt >= 137:
            return "Cat5"
        if wind_kt >= 113:
            return "Cat4"
        if wind_kt >= 96:
            return "Cat3"
        if wind_kt >= 83:
            return "Cat2"
        if wind_kt >= 64:
            return "Cat1"
        if wind_kt >= 34:
            return "TS"
        return "TD"

    def point_time(point: dict | None, *fallbacks: object) -> datetime | None:
        if not isinstance(point, dict):
            for fallback in fallbacks:
                parsed = _parse_iso_datetime(fallback)
                if parsed is not None:
                    return parsed
            return None
        for key in ("timestamp", "valid_at", "time", "issued_at"):
            parsed = _parse_iso_datetime(point.get(key))
            if parsed is not None:
                return parsed
        for fallback in fallbacks:
            parsed = _parse_iso_datetime(fallback)
            if parsed is not None:
                return parsed
        return None

    def forecast_horizon_cutoff(storm: dict) -> datetime:
        try:
            hours = int(storm.get("forecast_horizon_hours") or 120)
        except Exception:
            hours = 120
        return now + timedelta(hours=max(hours, 1))

    def point_coord(storm: dict, point: dict) -> list[float] | None:
        try:
            longitude = float(point.get("longitude"))
            latitude = float(point.get("latitude"))
        except (TypeError, ValueError):
            return None
        # NHC source positions are west-longitude for the Atlantic and east/
        # central Pacific basins. Older retained NHC snapshots were parsed by
        # a numeric-only reader and lost the `W` suffix (for example Fausto
        # 151.7W became +151.7). Repair that known legacy shape at display time
        # so the current view and every retained replay frame stay coherent
        # while corrected collector snapshots replace the old rows.
        if source_key(storm) == "NHC" and 0.0 < longitude <= 180.0:
            longitude = -longitude
        if not (-180.0 <= longitude <= 180.0 and -90.0 <= latitude <= 90.0):
            return None
        return [longitude, latitude]

    def distance_km(first: list[float], second: list[float]) -> float:
        lon1, lat1 = map(math.radians, first)
        lon2, lat2 = map(math.radians, second)
        a = (
            math.sin((lat2 - lat1) / 2) ** 2
            + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
        )
        return 6371.0088 * 2 * math.asin(min(1.0, math.sqrt(a)))

    def normalized_coord_pair(storm: dict, raw_coord: object) -> list[float] | None:
        if not isinstance(raw_coord, (list, tuple)) or len(raw_coord) < 2:
            return None
        return point_coord(storm, {"longitude": raw_coord[0], "latitude": raw_coord[1]})

    for storm in storms:
        if not isinstance(storm, dict):
            continue
        storm_id = str(storm.get("storm_id") or "").strip()
        if not storm_id:
            continue
        current = storm.get("current_position") if isinstance(storm.get("current_position"), dict) else {}
        future_cutoff = forecast_horizon_cutoff(storm)
        observed_points = [
            point for point in (storm.get("observed_track") or [])
            if (
                isinstance(point, dict)
                and (observed_time := point_time(point, storm.get("issued_at"))) is not None
                and history_cutoff <= observed_time <= now
            )
        ]
        observed_points.sort(key=lambda point: point_time(point, storm.get("issued_at")) or datetime.min.replace(tzinfo=timezone.utc))
        forecast_points = [
            point for point in (storm.get("forecast_points") or [])
            if (
                isinstance(point, dict)
                and (forecast_time := point_time(point, storm.get("issued_at"))) is not None
                and now <= forecast_time <= future_cutoff
            )
        ]
        wind_candidates = [
            numeric_value(storm.get("max_wind_kt"), storm.get("wind_kt"), current.get("wind_kt"))
        ]
        wind_candidates.extend(
            numeric_value(point.get("wind_kt"))
            for point in observed_points
        )
        wind_candidates.extend(
            numeric_value(point.get("wind_kt"))
            for point in forecast_points
        )
        max_wind_kt = max(
            [value for value in wind_candidates if value is not None],
            default=None,
        )
        current_wind_kt = numeric_value(current.get("wind_kt"), storm.get("wind_kt"), max_wind_kt)
        category = (
            storm.get("category")
            or storm.get("max_category")
            or category_from_wind(max_wind_kt)
            or category_from_wind(current_wind_kt)
        )
        product_url = str(storm.get("source_product_url") or storm.get("source_url") or "").strip() or None
        page_url = source_page_url(storm)
        base_props = {
            "storm_id": storm_id,
            "storm_color": _hurricane_storm_color(storm_id),
            "name": storm.get("name"),
            "basin": storm.get("basin"),
            "source": storm.get("source"),
            "selected_observed_source": storm.get("selected_observed_source"),
            "selected_forecast_source": storm.get("selected_forecast_source"),
            "source_name": source_label(storm),
            "source_url": page_url or product_url,
            "source_page_url": page_url,
            "source_product_url": product_url,
            "advisory_number": storm.get("advisory_number"),
            "issued_at": storm.get("issued_at"),
            "wind_kt": current_wind_kt,
            "max_wind_kt": max_wind_kt,
            "category": category,
            "max_category": category,
            "event_type": "hurricane",
        }
        observed = []
        observed_times = []
        for point in observed_points:
            coord = point_coord(storm, point)
            observed_at = point_time(point, storm.get("issued_at"))
            if not coord or observed_at is None:
                continue
            if observed and observed_times:
                prior_at = observed_times[-1]
                elapsed_hours = max(0.0, (observed_at - prior_at).total_seconds() / 3600.0) if prior_at else 0.0
                # A real tropical cyclone cannot cross an ocean basin between
                # two advisory fixes.  Keep generous room for fast motion and
                # sparse reports, but reject a malformed longitude/latitude
                # before it turns one bad row into a map-spanning line.
                allowed_km = 500.0 + (300.0 * elapsed_hours)
                if elapsed_hours > 0 and distance_km(observed[-1], coord) > allowed_km:
                    logger.warning("ops hurricane: dropped implausible track jump storm=%s at=%s", storm_id, observed_at.isoformat())
                    continue
            if observed and observed[-1] == coord:
                continue
            observed.append(coord)
            observed_times.append(observed_at)
        current_time = point_time(current, storm.get("issued_at"))
        current_in_history_window = current_time is not None and history_cutoff <= current_time <= now
        current_coord = point_coord(storm, current) if current_in_history_window else None
        latest_observed_time = max(
            [value for value in observed_times if value is not None],
            default=None,
        )
        current_is_latest_observed = (
            current_time is not None
            and (latest_observed_time is None or current_time >= latest_observed_time)
        )
        if current_coord and current_is_latest_observed and (not observed or observed[-1] != current_coord):
            observed.append(current_coord)
        last_observed_time = max(
            [value for value in [*observed_times, current_time] if value is not None],
            default=None,
        )
        age_hours = max(0.0, (now - last_observed_time).total_seconds() / 3600.0) if last_observed_time else None
        # A forecast belongs to an active advisory, not merely to a recently
        # received position.  Agencies can leave a final position fresh while
        # explicitly closing the advisory; that terminal timestamp must win
        # so a completed storm never keeps a stale forecast on the live map.
        advisory_ended_at = _parse_iso_datetime(storm.get("valid_through"))
        advisory_has_ended = bool(advisory_ended_at is not None and advisory_ended_at < now)
        is_active = bool(
            age_hours is not None
            and age_hours <= HURRICANE_ACTIVE_FIX_MAX_AGE_HOURS
            and not storm.get("retained_history_only")
            and not advisory_has_ended
        )
        # Ended/recently inactive storms remain useful in Ops history, but take
        # an immediate readability drop before slowly fading through retention.
        if is_active:
            track_opacity = 0.95
        else:
            fade_age = max(0.0, (age_hours or HURRICANE_ACTIVE_FIX_MAX_AGE_HOURS) - HURRICANE_ACTIVE_FIX_MAX_AGE_HOURS)
            retention_hours = max(1.0, (now - history_cutoff).total_seconds() / 3600.0)
            track_opacity = max(0.10, 0.65 * (1.0 - min(0.82, fade_age / retention_hours)))
        base_props.update({
            "track_state": "active" if is_active else "ended_recent",
            "track_opacity": round(track_opacity, 3),
            "last_observed_at": last_observed_time.isoformat() if last_observed_time else None,
            "advisory_ended_at": advisory_ended_at.isoformat() if advisory_ended_at else None,
            "source_priority": _hurricane_source_priority_for_storm(storm),
        })
        forecast_pairs = [
            (coord, forecast_at)
            for point in forecast_points
            if (coord := point_coord(storm, point)) is not None
            and (forecast_at := point_time(point, storm.get("issued_at"))) is not None
        ]
        forecast_coords = [coord for coord, _ in forecast_pairs]
        if not forecast_coords:
            raw_track = storm.get("forecast_track") if isinstance(storm.get("forecast_track"), dict) else {}
            raw_coords = raw_track.get("coordinates") if raw_track.get("type") == "LineString" else []
            forecast_coords = [coord for coord in (normalized_coord_pair(storm, raw_coord) for raw_coord in raw_coords) if coord]
        if not observed and not current_coord and not forecast_coords:
            continue
        storm_ids.add(storm_id)
        if len(observed) >= 2:
            features.append({
                "type": "Feature",
                "geometry": {"type": "LineString", "coordinates": observed},
                "properties": {
                    **base_props,
                    "track_kind": "observed",
                    "line_style": "solid",
                },
            })
        if current_coord:
            current_properties = dict(current)
            current_properties["longitude"] = current_coord[0]
            current_properties["latitude"] = current_coord[1]
            features.append({
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": current_coord},
                "properties": {
                    **base_props,
                    **current_properties,
                    "track_kind": "current",
                },
            })
        if is_active and forecast_coords:
            coords = forecast_coords
            forecast_times = [stamp for _, stamp in forecast_pairs]
            if current_coord and (not coords or coords[0] != current_coord):
                coords = [current_coord, *coords]
                # The source current fix is the honest first forecast anchor.
                # Preserve its time so the browser can reveal only the
                # source-issued dotted segments that are valid at its cursor.
                forecast_times = [current_time, *forecast_times]
            if len(coords) >= 2:
                features.append({
                    "type": "Feature",
                    "geometry": {"type": "LineString", "coordinates": coords},
                    "properties": {
                        **base_props,
                        "track_kind": "forecast",
                        "line_style": "dotted",
                        "forecast_timestamps": [
                            stamp.isoformat() if stamp is not None else None
                            for stamp in forecast_times
                        ],
                    },
                })
        uncertainty = storm.get("uncertainty_geometry")
        if is_active and forecast_coords and isinstance(uncertainty, dict) and uncertainty.get("type") in {"Polygon", "MultiPolygon"}:
            features.append({
                "type": "Feature",
                "geometry": uncertainty,
                "properties": {
                    **base_props,
                    "track_kind": "forecast_uncertainty",
                },
            })
    if not features:
        return None
    forecast_times = [
        _parse_iso_datetime(stamp)
        for feature in features
        if isinstance(feature, dict)
        and isinstance(feature.get("properties"), dict)
        and feature["properties"].get("track_kind") == "forecast"
        for stamp in (feature["properties"].get("forecast_timestamps") or [])
    ]
    forecast_times = [stamp for stamp in forecast_times if stamp is not None]
    return {
        "type": "data",
        "data_type": "events",
        "event_type": "hurricane",
        "source_id": "hurricanes_live_ops",
        "snapshot_hash": snapshot.get("payload_hash"),
        "dataset_name": "Hurricanes",
        "source_name": "Tropical cyclone advisory sources",
        "summary": f"Showing {len(storm_ids)} active storms from advisory sources.",
        "count": len(storm_ids),
        "fit": False,
        "forecast_end_at": max(forecast_times).isoformat() if forecast_times else None,
        "geojson": {"type": "FeatureCollection", "features": features},
    }


def _with_hurricane_history_tracks(snapshot: dict, entries: list[dict]) -> dict:
    summary = snapshot.get("payload_summary") if isinstance(snapshot.get("payload_summary"), dict) else {}
    storms = [dict(item) for item in summary.get("storms") or [] if isinstance(item, dict)]
    positions: dict[str, dict[str, dict]] = {}
    source_priority_by_storm: dict[str, int] = {}

    def identity_keys(storm: dict) -> set[str]:
        identity = storm.get("identity") if isinstance(storm.get("identity"), dict) else {}
        canonical = str(identity.get("canonical_id") or storm.get("storm_id") or "").strip().lower()
        name = re.sub(
            r"[-_\s]?\d{2,4}$",
            "",
            str(storm.get("name") or "").strip(),
        ).strip().lower()
        year = str(storm.get("year") or "")[:4]
        return {value for value in (canonical, f"{name}:{year}" if name else "") if value}

    current_by_key = {}

    def register_storm(storm: dict, *, retained_only: bool = False, append_if_new: bool = True) -> dict | None:
        storm_id = str(storm.get("storm_id") or "").strip()
        if not storm_id:
            return None
        target = next(
            (current_by_key.get(key) for key in identity_keys(storm) if current_by_key.get(key)),
            None,
        )
        source_priority = _hurricane_source_priority_for_storm(storm)
        if target is None:
            target = dict(storm)
            if retained_only:
                target["retained_history_only"] = True
            if append_if_new:
                storms.append(target)
        else:
            target_id = str(target.get("storm_id") or storm_id)
            existing_priority = source_priority_by_storm.get(target_id, 0)
            if source_priority > existing_priority:
                for field in (
                    "name", "basin", "source", "source_url", "advisory_number",
                    "issued_at", "forecast_track", "forecast_points",
                    "uncertainty_geometry", "identity",
                ):
                    if storm.get(field) not in (None, "", []):
                        target[field] = storm.get(field)
        target_id = str(target.get("storm_id") or storm_id)
        source_priority_by_storm[target_id] = max(
            source_priority_by_storm.get(target_id, 0),
            source_priority,
        )
        for key in identity_keys(target) | identity_keys(storm):
            current_by_key[key] = target
        return target

    def add_position(target: dict, point: dict | None, *, source: str | None = None, fallback_timestamp: str | None = None) -> None:
        if not isinstance(point, dict):
            return
        candidate_source = str(source or "").strip().upper()
        # GDACS is impact/alert context, not a warning centre. Its collector
        # timestamps the last supplied storm location with every alert poll,
        # which can replay one old fix hundreds of times and turn retained
        # history into a false fan of lines. Keep its alert metadata, but let
        # only advisory agencies contribute the observed track/current point.
        if candidate_source == "GDACS":
            return
        timestamp = str(point.get("timestamp") or fallback_timestamp or "").strip()
        if not timestamp:
            return
        observed_at = _parse_iso_datetime(timestamp)
        if observed_at is None:
            return
        try:
            latitude = float(point.get("latitude"))
            longitude = float(point.get("longitude"))
        except (TypeError, ValueError):
            return
        # Preserve the NHC longitude repair at the point's actual provenance,
        # not only at the eventual composed-storm record. A retained storm can
        # start from a fallback authority and later receive NHC positions; if
        # the legacy NHC row lost its W suffix, using target.source below
        # would fail to repair it and create a world-spanning join.
        if candidate_source == "NHC" and 0.0 < longitude <= 180.0:
            longitude = -longitude
        if not (-180.0 <= longitude <= 180.0 and -90.0 <= latitude <= 90.0):
            return
        storm_id = str(target.get("storm_id") or "").strip()
        if not storm_id:
            return
        # One source-owned fix per three-hour slot.  This keeps the primary
        # warning centre's geometry coherent while allowing an overlapping
        # source to fill an actual gap instead of producing parallel/fan
        # tracks from every collector poll.
        slot_hour = (observed_at.hour // HURRICANE_TRACK_SLOT_HOURS) * HURRICANE_TRACK_SLOT_HOURS
        slot_at = observed_at.replace(hour=slot_hour, minute=0, second=0, microsecond=0)
        slot_key = slot_at.isoformat()
        storm_positions = positions.setdefault(storm_id, {})
        priority = _hurricane_source_priority_for_storm(target, source)
        existing = storm_positions.get(slot_key)
        existing_priority = int(existing.get("_source_priority") or 0) if existing else -1
        existing_timestamp = _parse_iso_datetime(existing.get("timestamp")) if existing else None
        # Basin authority wins an overlap; the later same-source fix is the
        # most accurate representative for its slot.
        if existing and (
            existing_priority > priority
            or (existing_priority == priority and existing_timestamp is not None and existing_timestamp >= observed_at)
        ):
            return
        storm_positions[slot_key] = {
            **point,
            "timestamp": timestamp,
            "latitude": latitude,
            "longitude": longitude,
            "_source_priority": priority,
        }

    for storm in storms:
        target = register_storm(storm, append_if_new=False)
        if target is None:
            continue
        for point in storm.get("observed_track") or []:
            if isinstance(point, dict):
                add_position(
                    target,
                    point,
                    source=str(storm.get("source") or ""),
                    fallback_timestamp=str(point.get("timestamp") or storm.get("issued_at") or ""),
                )
        add_position(
            target,
            storm.get("current_position") if isinstance(storm.get("current_position"), dict) else None,
            source=str(storm.get("source") or ""),
            fallback_timestamp=str(storm.get("issued_at") or ""),
        )

    for entry in entries:
        entry_summary = entry.get("payload_summary") if isinstance(entry.get("payload_summary"), dict) else {}
        for historical in entry_summary.get("storms") or []:
            if not isinstance(historical, dict):
                continue
            target = next(
                (current_by_key.get(key) for key in identity_keys(historical) if current_by_key.get(key)),
                None,
            )
            if target is None:
                # A GDACS alert is not enough to establish a retained track.
                # If a warning-centre record for the storm exists it will
                # create the display event; the raw GDACS history remains
                # retained by its collector for alert/impact research.
                if str(historical.get("source") or "").strip().upper() == "GDACS":
                    continue
                target = register_storm(historical, retained_only=True)
            if target is None:
                continue
            for point in historical.get("observed_track") or []:
                if isinstance(point, dict):
                    add_position(
                        target,
                        point,
                        source=str(historical.get("source") or ""),
                        fallback_timestamp=str(point.get("timestamp") or historical.get("issued_at") or ""),
                    )
            add_position(
                target,
                historical.get("current_position") if isinstance(historical.get("current_position"), dict) else None,
                source=str(historical.get("source") or ""),
                fallback_timestamp=str(historical.get("issued_at") or ""),
            )

    for storm in storms:
        storm_positions = positions.get(str(storm.get("storm_id")), {})
        if storm_positions:
            sorted_position_keys = sorted(storm_positions)
            storm["observed_track"] = [
                {
                    field: value
                    for field, value in storm_positions[key].items()
                    if field != "_source_priority"
                }
                for key in sorted_position_keys
            ]
            if storm.get("retained_history_only") or not isinstance(storm.get("current_position"), dict):
                latest_key = sorted_position_keys[-1]
                storm["current_position"] = {
                    field: value
                    for field, value in storm_positions[latest_key].items()
                    if field != "_source_priority"
                }
    return {
        **snapshot,
        "payload_summary": {
            **summary,
            "storms": storms,
        },
    }


def _build_hurricane_replay_payload(
    snapshot: dict | None,
    entries: list[dict],
    *,
    as_of: datetime,
    history_hours: int,
) -> dict | None:
    """Return bounded storm track records for browser-side Ops replay."""
    if not isinstance(snapshot, dict):
        return None
    composed = _with_hurricane_history_tracks(snapshot, entries)
    summary = composed.get("payload_summary") if isinstance(composed.get("payload_summary"), dict) else {}
    cutoff = as_of - timedelta(hours=max(1, int(history_hours)))
    storms = []
    for storm in summary.get("storms") or []:
        if not isinstance(storm, dict):
            continue
        storm_id = str(storm.get("storm_id") or "").strip()
        if not storm_id:
            continue
        points = []
        for point in storm.get("observed_track") or []:
            if not isinstance(point, dict):
                continue
            observed_at = _parse_iso_datetime(point.get("timestamp"))
            if observed_at is None or observed_at < cutoff or observed_at > as_of:
                continue
            try:
                latitude = float(point.get("latitude"))
                longitude = float(point.get("longitude"))
            except (TypeError, ValueError):
                continue
            points.append({
                "timestamp": observed_at.isoformat(),
                "latitude": latitude,
                "longitude": longitude,
                "wind_kt": point.get("wind_kt"),
                "pressure_mb": point.get("pressure_mb"),
                "category": point.get("category"),
                "status": point.get("status"),
                "r34_ne": point.get("r34_ne"),
                "r34_se": point.get("r34_se"),
                "r34_sw": point.get("r34_sw"),
                "r34_nw": point.get("r34_nw"),
                "r50_ne": point.get("r50_ne"),
                "r50_se": point.get("r50_se"),
                "r50_sw": point.get("r50_sw"),
                "r50_nw": point.get("r50_nw"),
                "r64_ne": point.get("r64_ne"),
                "r64_se": point.get("r64_se"),
                "r64_sw": point.get("r64_sw"),
                "r64_nw": point.get("r64_nw"),
            })
        points.sort(key=lambda item: item["timestamp"])
        if not points:
            continue
        storms.append({
            "storm_id": storm_id,
            "name": storm.get("name"),
            "basin": storm.get("basin"),
            "source": storm.get("source"),
            "storm_color": _hurricane_storm_color(storm_id),
            "source_name": storm.get("source_name"),
            "source_url": storm.get("source_url"),
            "source_page_url": storm.get("source_page_url"),
            "source_product_url": storm.get("source_product_url"),
            "advisory_number": storm.get("advisory_number"),
            "issued_at": storm.get("issued_at"),
            "valid_through": storm.get("valid_through"),
            "current_position": storm.get("current_position") if isinstance(storm.get("current_position"), dict) else None,
            "forecast_horizon_hours": storm.get("forecast_horizon_hours"),
            "forecast_points": storm.get("forecast_points") if isinstance(storm.get("forecast_points"), list) else [],
            "forecast_track": storm.get("forecast_track") if isinstance(storm.get("forecast_track"), dict) else None,
            "uncertainty_geometry": storm.get("uncertainty_geometry") if isinstance(storm.get("uncertainty_geometry"), dict) else None,
            "selected_observed_source": storm.get("selected_observed_source"),
            "selected_forecast_source": storm.get("selected_forecast_source"),
            "observed_track": points,
        })
    if not storms:
        return None
    return {
        "type": "hurricane_replay",
        "history_hours": history_hours,
        "range_end": as_of.isoformat(),
        "storms": storms,
    }


def _hurricane_replay_cursor_times(replay_payload: dict | None, *, range_start: datetime, now: datetime) -> list[datetime]:
    """Return cursor anchors from bounded storm records, not display frames."""
    if not isinstance(replay_payload, dict):
        return []
    times: set[datetime] = {range_start, now}
    for storm in replay_payload.get("storms") or []:
        if not isinstance(storm, dict):
            continue
        for point in [*(storm.get("observed_track") or []), *(storm.get("forecast_points") or [])]:
            if not isinstance(point, dict):
                continue
            parsed = (
                _parse_iso_datetime(point.get("timestamp"))
                or _parse_iso_datetime(point.get("valid_at"))
                or _parse_iso_datetime(point.get("time"))
                or _parse_iso_datetime(point.get("issued_at"))
            )
            if parsed is not None and parsed >= range_start:
                times.add(parsed)
    return sorted(times)
