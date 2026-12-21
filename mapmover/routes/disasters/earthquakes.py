"""Earthquake disaster endpoints."""

from mapmover.map_workers import map_read
from mapmover.queries.disaster_columns import EARTHQUAKE_MAP_COLUMNS, EARTHQUAKE_EVENT_COLUMNS, TSUNAMI_LINK_SUMMARY_COLUMNS

from datetime import timedelta

import numpy as np
from fastapi import APIRouter
from fastapi.responses import JSONResponse
import pandas as pd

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
from mapmover.queries.events import (
    select_earthquakes_in_box,
    select_filtered_event_rows,
    select_filtered_event_rows_cached,
    select_linked_values,
)
from mapmover.logging_analytics import logger
from mapmover.paths import GLOBAL_DIR

from mapmover.runtime.disaster_features import build_geojson_features, safe_float, safe_int, get_earthquake_property_builders
from mapmover.runtime.event_payload_service import selected_disaster_links_path
from mapmover.queries.disaster_paths import source_file_or_fallback
from mapmover.queries.disaster_frames import ensure_year_column
from mapmover.msgpack_transport import msgpack_error, msgpack_response


from mapmover.queries.disaster_observations import (
    _earthquake_events_path,
    _load_earthquakes_duckdb,
    load_earthquake_aftershock_rows,
)


router = APIRouter()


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
@map_read
def get_earthquakes_geojson(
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
        selected_links = selected_disaster_links_path()
        tsunami_path = GLOBAL_DIR / "disasters/tsunamis/events.parquet"
        if selected_links:
            tsunami_path = source_file_or_fallback("tsunamis_events", "events.parquet", tsunami_path)
        links_path = selected_links or GLOBAL_DIR / "disasters/links.parquet"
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
        if not selected_links and not target_event_ids and source_loc_id:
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
