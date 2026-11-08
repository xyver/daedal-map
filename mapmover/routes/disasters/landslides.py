"""Landslide disaster endpoints."""

from fastapi import APIRouter

from mapmover.duckdb_helpers import parquet_available
from mapmover.queries.events import select_filtered_event_rows
from mapmover.logging_analytics import logger
from mapmover.paths import GLOBAL_DIR

from .helpers import DISPLAY_LIFECYCLE_FIELDS, build_geojson_features, safe_float, safe_int, safe_str
from mapmover.msgpack_transport import msgpack_error, msgpack_response


router = APIRouter()


LANDSLIDE_EVENT_COLUMNS = (
    "event_id",
    "year",
    "timestamp",
    "event_name",
    "deaths",
    "injuries",
    "missing",
    "affected",
    "houses_destroyed",
    "damage_usd",
    "source",
    "loc_id",
    "latitude",
    "longitude",
) + tuple(DISPLAY_LIFECYCLE_FIELDS)


def get_landslide_property_builders():
    """Return property builders dict for landslide GeoJSON features."""
    import math

    return {
        "event_id": lambda r: r.get("event_id", ""),
        "year": lambda r: safe_int(r, "year"),
        "timestamp": lambda r: safe_str(r, "timestamp", None),
        "event_name": lambda r: safe_str(r, "event_name", None),
        "deaths": lambda r: safe_int(r, "deaths", 0),
        "injuries": lambda r: safe_int(r, "injuries", 0),
        "missing": lambda r: safe_int(r, "missing", 0),
        "affected": lambda r: safe_int(r, "affected", 0),
        "houses_destroyed": lambda r: safe_int(r, "houses_destroyed", 0),
        "damage_usd": lambda r: safe_float(r, "damage_usd"),
        "source": lambda r: r.get("source", ""),
        "loc_id": lambda r: r.get("loc_id", ""),
        "latitude": lambda r: safe_float(r, "latitude"),
        "longitude": lambda r: safe_float(r, "longitude"),
        "intensity": lambda r: min(5, 1 + math.log10(max(1, safe_int(r, "deaths", 0) or 1))),
        "felt_radius_km": lambda r: 5 + 5 * min(5, math.log10(max(1, safe_int(r, "deaths", 0) or 1))),
        "damage_radius_km": lambda r: 2 + 3 * min(5, math.log10(max(1, safe_int(r, "deaths", 0) or 1))),
    }


@router.get("/api/landslides/geojson")
async def get_landslides_geojson(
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
