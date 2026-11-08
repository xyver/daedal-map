"""Earthquake disaster endpoints."""

from datetime import timedelta

import numpy as np
from fastapi import APIRouter
from fastapi.responses import JSONResponse
import pandas as pd

from mapmover.disaster_filters import get_affected_event_ids
from mapmover.data_loading import get_source_path
from mapmover.duckdb_helpers import (
    cache_get,
    cache_set,
    is_default_preload_range,
    make_cache_key,
    make_preload_cache_key,
    parquet_available,
    parquet_columns,
    select_compatible_preload_slice,
)
from mapmover.queries.tables import select_rows
from mapmover.queries.events import (
    select_earthquake_event_slice,
    select_earthquakes_in_box,
    select_filtered_event_rows,
    select_filtered_event_rows_cached,
    select_linked_values,
)
from mapmover.logging_analytics import logger
from mapmover.paths import GLOBAL_DIR

from .helpers import build_geojson_features, ensure_year_column, safe_float, safe_int, safe_str
from mapmover.msgpack_transport import msgpack_error, msgpack_response


router = APIRouter()


EARTHQUAKE_MAP_COLUMNS = (
    "event_id",
    "magnitude",
    "depth_km",
    "felt_radius_km",
    "damage_radius_km",
    "place",
    "timestamp",
    "year",
    "loc_id",
    "latitude",
    "longitude",
    "mainshock_id",
    "sequence_id",
    "is_mainshock",
)

# Map columns plus source_event_id (used to resolve aftershock anchors).
# Sequence, aftershock, and nearby reads keep the event lifecycle fields the
# point-radius display reads when the file carries them.
EARTHQUAKE_EVENT_COLUMNS = EARTHQUAKE_MAP_COLUMNS + (
    "source_event_id", "display_start_timestamp", "display_end_timestamp",
    "display_animation_kind", "display_wave_speed_km_per_ms", "display_max_radius_km",
)

TSUNAMI_LINK_SUMMARY_COLUMNS = (
    "event_id",
    "loc_id",
    "year",
    "cause",
    "max_water_height_m",
)


def _earthquake_events_path():
    """Use the active catalog's source layout, with legacy data as fallback."""
    source_path = get_source_path("earthquakes_events") / "events.parquet"
    if parquet_available(source_path):
        return source_path
    return GLOBAL_DIR / "disasters/earthquakes/events.parquet"


def get_earthquake_property_builders():
    """Return property builders dict for earthquake GeoJSON features."""
    return {
        "event_id": lambda r: r.get("event_id", ""),
        "magnitude": lambda r: safe_float(r, "magnitude"),
        "depth_km": lambda r: safe_float(r, "depth_km"),
        "felt_radius_km": lambda r: safe_float(r, "felt_radius_km", 0),
        "damage_radius_km": lambda r: safe_float(r, "damage_radius_km", 0),
        "place": lambda r: r.get("place", ""),
        "time": lambda r: safe_str(r, "timestamp", None),
        "timestamp": lambda r: safe_str(r, "timestamp", None),
        "year": lambda r: safe_int(r, "year"),
        "loc_id": lambda r: r.get("loc_id", ""),
        "latitude": lambda r: safe_float(r, "latitude"),
        "longitude": lambda r: safe_float(r, "longitude"),
        "mainshock_id": lambda r: r.get("mainshock_id") if r.get("mainshock_id") else None,
        "sequence_id": lambda r: r.get("sequence_id") if r.get("sequence_id") else None,
    }


def _load_earthquakes_duckdb(
    *,
    year: int = None,
    start: str = None,
    end: str = None,
    min_magnitude: float = None,
    limit: int = None,
    loc_prefix: str = None,
    affected_loc_id: str = None,
    sequence_id: str = None,
    event_id: str = None,
    source_event_id: str = None,
    mainshock_id: str = None,
    columns=None,
) -> pd.DataFrame:
    """Load filtered earthquake rows via DuckDB."""
    events_path = _earthquake_events_path()
    if not parquet_available(events_path):
        return pd.DataFrame()
    event_ids = None
    if affected_loc_id is not None:
        event_ids = sorted(get_affected_event_ids("earthquakes", affected_loc_id))
    return select_earthquake_event_slice(
        events_path,
        columns=columns or EARTHQUAKE_EVENT_COLUMNS,
        year=year,
        start=start,
        end=end,
        min_magnitude=min_magnitude,
        loc_prefix=loc_prefix,
        sequence_id=sequence_id,
        event_id=event_id,
        source_event_id=source_event_id,
        mainshock_id=mainshock_id,
        event_ids=event_ids,
        limit=limit,
    )


def _load_earthquake_event_row(event_id: str) -> pd.DataFrame:
    return _load_earthquakes_duckdb(event_id=event_id)


def _load_earthquake_source_event_row(source_event_id: str) -> pd.DataFrame:
    events_path = _earthquake_events_path()
    if "source_event_id" not in parquet_columns(events_path):
        return pd.DataFrame()
    return _load_earthquakes_duckdb(source_event_id=source_event_id)


def _resolve_aftershock_anchor_event_id(event_id: str) -> tuple[str | None, str | None, pd.DataFrame]:
    main_df = _load_earthquake_event_row(event_id)
    if len(main_df) == 0:
        main_df = _load_earthquake_source_event_row(event_id)
    if len(main_df) == 0:
        return None, None, main_df

    seed_row = main_df.iloc[0]
    mainshock_id = seed_row.get("mainshock_id")
    if pd.notna(mainshock_id) and mainshock_id:
        anchor_df = _load_earthquake_event_row(str(mainshock_id))
        if len(anchor_df) == 0:
            anchor_df = _load_earthquake_source_event_row(str(mainshock_id))
        if len(anchor_df) > 0:
            return str(anchor_df.iloc[0]["event_id"]), str(mainshock_id), anchor_df
    anchor = main_df.iloc[0]
    source_id = anchor.get("source_event_id")
    return str(anchor["event_id"]), str(source_id) if pd.notna(source_id) and source_id else str(anchor["event_id"]), main_df


def load_earthquake_aftershock_rows(event_id: str, min_magnitude: float = None, *, limit: int | None = None):
    """Read one anchored aftershock sequence for both map and MCP."""
    events_path = _earthquake_events_path()
    if not parquet_available(events_path):
        return None
    anchor_event_id, anchor_source_id, mainshock_df = _resolve_aftershock_anchor_event_id(event_id)
    if not anchor_event_id or mainshock_df.empty:
        return None
    if limit is None:
        aftershocks_df = _load_earthquakes_duckdb(mainshock_id=anchor_source_id, min_magnitude=min_magnitude)
        if anchor_source_id != anchor_event_id:
            alternate_df = _load_earthquakes_duckdb(mainshock_id=anchor_event_id, min_magnitude=min_magnitude)
            aftershocks_df = pd.concat([aftershocks_df, alternate_df], ignore_index=True)
    else:
        aftershocks_df = select_rows(
            events_path, columns=EARTHQUAKE_EVENT_COLUMNS,
            in_filters={"mainshock_id": list(dict.fromkeys((anchor_source_id, anchor_event_id)))},
            compare_filters=[("magnitude", ">=", min_magnitude)] if min_magnitude is not None else None,
            order_by="timestamp", limit=limit,
        )
    result_df = pd.concat([mainshock_df, aftershocks_df], ignore_index=True)
    if min_magnitude is not None:
        result_df = result_df[(result_df["event_id"] == anchor_event_id) | (result_df["magnitude"] >= min_magnitude)]
    result_df = ensure_year_column(result_df.drop_duplicates(subset=["event_id"]))
    return anchor_event_id, result_df.sort_values("timestamp", kind="stable", na_position="last")


def _build_aftershock_feature_collection(event_id: str, min_magnitude: float = None) -> dict | None:
    loaded = load_earthquake_aftershock_rows(event_id, min_magnitude=min_magnitude)
    if loaded is None:
        return None
    anchor_event_id, result_df = loaded
    features = build_geojson_features(result_df, get_earthquake_property_builders())

    return {
        "type": "FeatureCollection",
        "features": features,
        "metadata": {
            "query_event_id": event_id,
            "event_id": anchor_event_id,
            "event_type": "earthquake",
            "total_count": len(features),
            "aftershock_count": max(0, len(features) - 1),
        },
    }


@router.get("/api/earthquakes/geojson")
async def get_earthquakes_geojson(
    year: int = None,
    start: str = None,
    end: str = None,
    min_magnitude: float = None,
    limit: int = None,
    loc_prefix: str = None,
    affected_loc_id: str = None,
):
    """Get earthquakes as GeoJSON points for map display."""
    try:
        events_path = _earthquake_events_path()
        if not parquet_available(events_path):
            return msgpack_error("Earthquake data not available", 404)

        # Check the pre-warmer cache for the common animation case:
        # year + min_magnitude with no loc or limit filters.
        ck = None
        if (year is not None and start is None and end is None
                and loc_prefix is None and affected_loc_id is None and limit is None):
            ck = make_cache_key("earthquakes", year=year, min_magnitude=min_magnitude)
            cached_df = cache_get(ck)
            if cached_df is not None:
                df = cached_df
            else:
                df = _load_earthquakes_duckdb(
                    year=year, start=start, end=end, min_magnitude=min_magnitude,
                    limit=limit, loc_prefix=loc_prefix, affected_loc_id=affected_loc_id,
                    columns=EARTHQUAKE_MAP_COLUMNS,
                )
                if not df.empty:
                    cache_set(ck, df)
        elif start is not None and end is not None and limit is None and loc_prefix is None and affected_loc_id is None:
            ck = make_preload_cache_key("earthquakes", min_magnitude=min_magnitude)
            cached_slice = select_compatible_preload_slice(ck, start=start, end=end)
            if cached_slice is not None:
                df = cached_slice
            elif is_default_preload_range(start, end):
                df = select_filtered_event_rows_cached(
                    events_path,
                    cache_key=ck,
                    permanent=True,
                    columns=EARTHQUAKE_MAP_COLUMNS,
                    start=start,
                    end=end,
                    min_value_filters={"magnitude": min_magnitude} if min_magnitude is not None else None,
                )
            else:
                df = _load_earthquakes_duckdb(
                    year=year,
                    start=start,
                    end=end,
                    min_magnitude=min_magnitude,
                    limit=limit,
                    loc_prefix=loc_prefix,
                    affected_loc_id=affected_loc_id,
                    columns=EARTHQUAKE_MAP_COLUMNS,
                )
        else:
            df = _load_earthquakes_duckdb(
                year=year,
                start=start,
                end=end,
                min_magnitude=min_magnitude,
                limit=limit,
                loc_prefix=loc_prefix,
                affected_loc_id=affected_loc_id,
                columns=EARTHQUAKE_MAP_COLUMNS,
            )
        features = build_geojson_features(df, get_earthquake_property_builders())
        return msgpack_response({"type": "FeatureCollection", "features": features})

    except Exception as e:
        logger.error(f"Error fetching earthquakes GeoJSON: {e}")
        return msgpack_error(str(e), 500)


@router.get("/api/earthquakes/sequence/{sequence_id}")
async def get_earthquake_sequence(sequence_id: str, min_magnitude: float = None):
    """Get all earthquakes in a specific aftershock sequence."""
    try:
        events_path = _earthquake_events_path()
        if not parquet_available(events_path):
            return msgpack_error("Earthquake data not available", 404)

        df = _load_earthquakes_duckdb(sequence_id=sequence_id, min_magnitude=min_magnitude)

        if len(df) == 0:
            return msgpack_error(f"Sequence {sequence_id} not found", 404)

        df = ensure_year_column(df)
        features = build_geojson_features(df, get_earthquake_property_builders())

        logger.info(f"Returning {len(features)} events for sequence {sequence_id}")
        return msgpack_response(
            {
                "type": "FeatureCollection",
                "features": features,
                "sequence_id": sequence_id,
            }
        )

    except Exception as e:
        logger.error(f"Error fetching earthquake sequence {sequence_id}: {e}")
        return msgpack_error(str(e), 500)


@router.get("/api/earthquakes/aftershocks/{event_id}")
async def get_earthquake_aftershocks(event_id: str, min_magnitude: float = None):
    """Get mainshock + aftershocks for a specific event ID."""
    try:
        payload = _build_aftershock_feature_collection(event_id, min_magnitude=min_magnitude)
        if payload is None:
            return msgpack_error("Earthquake data not available", 404)
        if payload.get("metadata", {}).get("total_count", 0) == 0:
            return msgpack_error(f"Event {event_id} not found", 404)
        logger.info(
            "Returning %s events for aftershock query %s anchored at %s",
            payload["metadata"]["total_count"],
            event_id,
            payload["metadata"]["event_id"],
        )
        return msgpack_response(payload)

    except Exception as e:
        logger.error(f"Error fetching aftershocks for {event_id}: {e}")
        return msgpack_error(str(e), 500)


@router.get("/api/v1/earthquakes/aftershocks/{event_id}")
async def get_earthquake_aftershocks_json(event_id: str, min_magnitude: float = None):
    """JSON API helper for mainshock + aftershocks for any earthquake in a sequence."""
    try:
        payload = _build_aftershock_feature_collection(event_id, min_magnitude=min_magnitude)
        if payload is None:
            return JSONResponse({"error": "Earthquake data not available"}, status_code=404)
        if payload.get("metadata", {}).get("total_count", 0) == 0:
            return JSONResponse({"error": f"Event {event_id} not found"}, status_code=404)
        return JSONResponse(payload)
    except Exception as e:
        logger.error(f"Error fetching earthquake aftershocks JSON for {event_id}: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)


@router.get("/api/earthquakes/{event_id}/related-tsunamis")
async def get_related_tsunamis_for_earthquake(event_id: str):
    """Return tsunami events linked to an earthquake through links.parquet."""
    try:
        events_path = _earthquake_events_path()
        tsunami_path = GLOBAL_DIR / "disasters/tsunamis/events.parquet"
        links_path = GLOBAL_DIR / "disasters/links.parquet"
        if not parquet_available(events_path) or not parquet_available(tsunami_path) or not parquet_available(links_path):
            return msgpack_error("Linked disaster data not available", 404)

        eq_df = _load_earthquakes_duckdb(event_id=event_id)
        if eq_df.empty:
            return msgpack_error(f"Earthquake event {event_id} not found", 404)

        event_row = eq_df.iloc[0]
        source_loc_id = event_row.get("loc_id")
        source_event_id = event_row.get("event_id") or event_id
        if not source_loc_id and not source_event_id:
            return msgpack_response({"event_id": event_id, "related_tsunamis": [], "count": 0})

        link_columns = parquet_columns(links_path)
        target_event_ids: list[str] = []
        target_loc_ids: list[str] = []
        if "parent_event_id" in link_columns and "child_event_id" in link_columns and source_event_id:
            target_event_ids = select_linked_values(
                links_path,
                source_column="parent_event_id",
                source_value=source_event_id,
                target_column="child_event_id",
                link_type="triggered",
            )
        if not target_event_ids and source_loc_id:
            target_loc_ids = select_linked_values(
                links_path,
                source_column="parent_loc_id",
                source_value=source_loc_id,
                target_column="child_loc_id",
                link_type="triggered",
            )
        if not target_event_ids and not target_loc_ids:
            return msgpack_response({"event_id": event_id, "related_tsunamis": [], "count": 0})

        ts_df = select_filtered_event_rows(
            tsunami_path,
            columns=TSUNAMI_LINK_SUMMARY_COLUMNS,
            in_filters={"event_id": target_event_ids} if target_event_ids else {"loc_id": target_loc_ids},
            order_by_desc="year",
        )

        related = []
        for _, row in ts_df.iterrows():
            related.append(
                {
                    "event_id": row.get("event_id"),
                    "loc_id": row.get("loc_id"),
                    "year": safe_int(row, "year"),
                    "cause": row.get("cause"),
                    "max_water_height_m": safe_float(row, "max_water_height_m"),
                }
            )

        return msgpack_response(
            {
                "event_id": event_id,
                "earthquake_loc_id": source_loc_id,
                "related_tsunamis": related,
                "count": len(related),
            }
        )
    except Exception as e:
        logger.error(f"Error fetching related tsunamis for earthquake {event_id}: {e}")
        return msgpack_error(str(e), 500)


def _nearby_time_window(timestamp: str, days_before: int, days_after: int):
    """Naive-UTC window text around timestamp, or None when it cannot be parsed."""
    try:
        event_time = pd.to_datetime(timestamp)
        if event_time.tzinfo is not None:
            event_time = event_time.tz_convert("UTC").tz_localize(None)
        fmt = "%Y-%m-%d %H:%M:%S.%f"
        return (
            (event_time - timedelta(days=days_before)).strftime(fmt),
            (event_time + timedelta(days=days_after)).strftime(fmt),
        )
    except Exception:
        return None


@router.get("/api/events/nearby-earthquakes")
async def get_nearby_earthquakes(
    lat: float,
    lon: float,
    timestamp: str = None,
    year: int = None,
    radius_km: float = 150.0,
    days_before: int = 30,
    days_after: int = 60,
    min_magnitude: float = 3.0,
):
    """Find earthquakes near a location within a time window."""
    try:
        events_path = _earthquake_events_path()
        if not parquet_available(events_path):
            return msgpack_error("Earthquake data not available", 404)

        lat_range = radius_km / 111.0
        lon_range = radius_km / (111.0 * max(0.01, float(np.cos(np.radians(lat)))))
        window_start = window_end = None
        if timestamp:
            window = _nearby_time_window(timestamp, days_before, days_after)
            if window is not None:
                window_start, window_end = window
        df = select_earthquakes_in_box(
            events_path,
            columns=EARTHQUAKE_EVENT_COLUMNS,
            lat_min=lat - lat_range,
            lat_max=lat + lat_range,
            lon_min=lon - lon_range,
            lon_max=lon + lon_range,
            min_magnitude=min_magnitude,
            window_start=window_start,
            window_end=window_end,
            year=None if timestamp else (year or None),
        )
        if len(df) == 0:
            return msgpack_response(
                {
                    "type": "FeatureCollection",
                    "features": [],
                    "count": 0,
                    "search_params": {"lat": lat, "lon": lon, "radius_km": radius_km},
                }
            )

        df = ensure_year_column(df)
        features = build_geojson_features(df, get_earthquake_property_builders())
        logger.info(f"Found {len(features)} earthquakes within {radius_km}km of ({lat}, {lon})")
        return msgpack_response(
            {
                "type": "FeatureCollection",
                "features": features,
                "count": len(features),
                "search_params": {
                    "lat": lat,
                    "lon": lon,
                    "radius_km": radius_km,
                    "days_after": days_after,
                    "min_magnitude": min_magnitude,
                },
            }
        )
    except Exception as e:
        logger.error(f"Error finding nearby earthquakes: {e}")
        return msgpack_error(str(e), 500)
