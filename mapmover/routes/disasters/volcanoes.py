"""Volcano and eruption disaster endpoints."""

from mapmover.map_workers import map_read
from mapmover.queries.disaster_columns import VOLCANO_EVENT_COLUMNS, VOLCANO_RELATED_EARTHQUAKE_COLUMNS

import numpy as np
from fastapi import APIRouter
import pandas as pd

from mapmover.disaster_filters import apply_location_filters
from mapmover.queries.disaster_paths import source_file_or_fallback, volcano_vei_column
from mapmover.duckdb_helpers import (
    make_cache_key,
    parquet_available,
)
from mapmover.queries.events import (
    select_filtered_event_rows,
    select_filtered_event_rows_cached,
    select_preload_or_live_event_rows,
    select_volcanoes_in_box,
)
from mapmover.logging_analytics import logger
from mapmover.paths import GLOBAL_DIR

from mapmover.runtime.disaster_features import build_geojson_features, nearby_time_window, get_eruption_property_builders
from mapmover.runtime.event_payload_service import (
    _event_relationship_rows, _resolve_exact_event_payload, selected_disaster_links_path,
)
from mapmover.msgpack_transport import msgpack_error, msgpack_response


router = APIRouter()



def _eruption_events_path():
    """Resolve the installed volcano pack's event source, with legacy fallback."""
    return source_file_or_fallback("volcanoes_events", "events.parquet", GLOBAL_DIR / "disasters/volcanoes/events.parquet")


@router.get("/api/eruptions/geojson")
@map_read
def get_eruptions_geojson(
    year: int = None,
    start: str = None,
    end: str = None,
    min_vei: int = None,
    min_year: int = None,
    exclude_ongoing: bool = False,
    loc_prefix: str = None,
    affected_loc_id: str = None,
):
    """Get volcanic eruptions as GeoJSON points for map display."""
    try:
        eruptions_path = _eruption_events_path()
        if not parquet_available(eruptions_path):
            return msgpack_error("Eruption data not available", 404)

        if year is not None and start is None and end is None and min_vei is None and loc_prefix is None:
            df = select_filtered_event_rows_cached(
                eruptions_path,
                columns=VOLCANO_EVENT_COLUMNS,
                cache_key=make_cache_key("volcanoes", year=year),
                year=year,
            )
        else:
            df = select_preload_or_live_event_rows(
                eruptions_path,
                source="volcanoes",
                start=start,
                end=end,
                preload_eligible=(year is None and start is not None and end is not None
                                  and loc_prefix is None and affected_loc_id is None),
                cache_params={"min_vei": min_vei, "exclude_ongoing": exclude_ongoing},
                columns=VOLCANO_EVENT_COLUMNS,
                year=year,
                min_value_filters={volcano_vei_column(eruptions_path): min_vei} if min_vei is not None else None,
                like_filters={"loc_id": f"{loc_prefix}%"} if loc_prefix else None,
            )
        if min_year is not None and "year" in df.columns:
            df = df[df["year"] >= min_year]
        if exclude_ongoing and "is_ongoing" in df.columns:
            df = df[df["is_ongoing"] != True]
        if affected_loc_id is not None and not df.empty:
            df = apply_location_filters(
                df,
                "volcanoes",
                loc_prefix=None,
                affected_loc_id=affected_loc_id,
            )

        features = build_geojson_features(df, get_eruption_property_builders())
        return msgpack_response({"type": "FeatureCollection", "features": features})

    except Exception as e:
        logger.error(f"Error fetching eruptions GeoJSON: {e}")
        return msgpack_error(str(e), 500)


@router.get("/api/events/nearby-volcanoes")
async def get_nearby_volcanoes(
    lat: float,
    lon: float,
    timestamp: str = None,
    year: int = None,
    radius_km: float = 150.0,
    days_before: int = 30,
    min_vei: int = None,
):
    """Find volcanic eruptions near a location within a time window."""
    try:
        eruptions_path = _eruption_events_path()
        if not parquet_available(eruptions_path):
            return msgpack_error("Volcano data not available", 404)

        lat_range = radius_km / 111.0
        lon_range = radius_km / (111.0 * max(0.01, float(np.cos(np.radians(lat)))))
        window_start = window_end = None
        if timestamp:
            window = nearby_time_window(timestamp, days_before, 0)
            if window is not None:
                window_start, window_end = window
        df = select_volcanoes_in_box(
            eruptions_path,
            columns=VOLCANO_EVENT_COLUMNS,
            lat_min=lat - lat_range,
            lat_max=lat + lat_range,
            lon_min=lon - lon_range,
            lon_max=lon + lon_range,
            window_start=window_start,
            window_end=window_end,
            year=None if timestamp else (year or None),
            min_vei=min_vei,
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

        features = build_geojson_features(df, get_eruption_property_builders())

        logger.info(f"Found {len(features)} eruptions within {radius_km}km of ({lat}, {lon})")
        return msgpack_response(
            {
                "type": "FeatureCollection",
                "features": features,
                "count": len(features),
                "search_params": {
                    "lat": lat,
                    "lon": lon,
                    "radius_km": radius_km,
                    "days_before": days_before,
                    "min_vei": min_vei,
                },
            }
        )

    except Exception as e:
        logger.error(f"Error finding nearby volcanoes: {e}")
        return msgpack_error(str(e), 500)


@router.get("/api/volcanoes/{event_id}/related-earthquakes")
async def get_related_earthquakes_for_volcano(event_id: str):
    """Return linked earthquake event IDs stored on a volcano eruption event."""
    try:
        if selected_disaster_links_path():
            payload = _resolve_exact_event_payload(event_id, pack_id='volcanoes') or {}
            feature = next(iter((payload.get('geojson') or {}).get('features', [])), None)
            if not feature:
                return msgpack_error(f'Volcano event {event_id} not found', 404)
            props = feature['properties']
            links = _event_relationship_rows(props['event_id'], depth=1, limit=100)['links']
            earthquake_ids = sorted({row['related_event_id'] for row in links
                                     if row['related_event_type'] == 'earthquake'})
            return msgpack_response(dict(event_id=event_id, volcano_name=props.get('volcano_name'),
                                         earthquake_event_ids=earthquake_ids, count=len(earthquake_ids)))
        eruptions_path = _eruption_events_path()
        if not parquet_available(eruptions_path):
            return msgpack_error("Volcano data not available", 404)

        df = select_filtered_event_rows(
            eruptions_path,
            columns=VOLCANO_RELATED_EARTHQUAKE_COLUMNS,
            exact_filters={"event_id": event_id},
            limit=1,
        )
        if df.empty:
            return msgpack_error(f"Volcano event {event_id} not found", 404)

        row = df.iloc[0]
        raw_ids = row.get("earthquake_event_ids")
        if raw_ids is None or (hasattr(pd, "isna") and pd.isna(raw_ids)):
            earthquake_ids = []
        else:
            earthquake_ids = [s.strip() for s in str(raw_ids).split(",") if s and s.strip()]

        return msgpack_response(
            {
                "event_id": event_id,
                "volcano_name": row.get("volcano_name"),
                "earthquake_event_ids": earthquake_ids,
                "count": len(earthquake_ids),
            }
        )
    except Exception as e:
        logger.error(f"Error fetching related earthquakes for volcano {event_id}: {e}")
        return msgpack_error(str(e), 500)
