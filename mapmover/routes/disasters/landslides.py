"""Landslide disaster endpoints."""

from mapmover.map_workers import map_read
from mapmover.queries.disaster_columns import LANDSLIDE_EVENT_COLUMNS

from fastapi import APIRouter

from mapmover.duckdb_helpers import parquet_available
from mapmover.queries.events import select_filtered_event_rows
from mapmover.logging_analytics import logger
from mapmover.paths import GLOBAL_DIR

from mapmover.runtime.disaster_features import build_geojson_features, get_landslide_property_builders
from mapmover.msgpack_transport import msgpack_error, msgpack_response


router = APIRouter()


@router.get("/api/landslides/geojson")
@map_read
def get_landslides_geojson(
    year: int = None,
    start: str = None,
    end: str = None,
    min_deaths: int = 1,
    require_coords: bool = True,
):
    """Get landslide events as GeoJSON points for map display."""
    try:
        events_path = GLOBAL_DIR / "disasters/landslides/events.parquet"
        if not parquet_available(events_path):
            return msgpack_error("Landslide data not available", 404)

        min_filters = {"deaths": min_deaths} if min_deaths > 0 else None
        df = select_filtered_event_rows(
            events_path,
            columns=LANDSLIDE_EVENT_COLUMNS,
            year=year,
            start=start,
            end=end,
            min_value_filters=min_filters,
        )

        if require_coords:
            df = df[df["latitude"].notna() & df["longitude"].notna()]

        features = build_geojson_features(df, get_landslide_property_builders())

        return msgpack_response(
            {
                "type": "FeatureCollection",
                "features": features,
                "metadata": {
                    "count": len(features),
                    "year_range": [int(df["year"].min()), int(df["year"].max())] if len(df) > 0 else None,
                },
            }
        )

    except Exception as e:
        logger.error(f"Error fetching landslides GeoJSON: {e}")
        return msgpack_error(str(e), 500)
