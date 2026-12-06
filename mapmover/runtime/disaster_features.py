"""Shared disaster event feature and display projection helpers."""

from __future__ import annotations

from mapmover.queries.disaster_columns import DISPLAY_LIFECYCLE_FIELDS


def nearby_time_window(timestamp: str, days_before: int, days_after: int):
    """Naive-UTC (start, end) window text around timestamp, or None when it cannot be parsed."""
    import pandas as pd
    from datetime import timedelta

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


def filter_by_time_range(df, start: str = None, end: str = None, time_col: str = "timestamp"):
    """Filter DataFrame by start/end timestamp range."""
    import pandas as pd

    if start is None and end is None:
        return df

    try:
        def parse_ts(val):
            if val is None:
                return None
            if str(val).isdigit():
                return pd.Timestamp(int(val), unit="ms")
            return pd.to_datetime(val)

        start_ts = parse_ts(start)
        end_ts = parse_ts(end)

        if start_ts and start_ts.tzinfo is not None:
            start_ts = start_ts.tz_convert("UTC").tz_localize(None)
        if end_ts and end_ts.tzinfo is not None:
            end_ts = end_ts.tz_convert("UTC").tz_localize(None)

        if time_col in df.columns:
            df[time_col] = pd.to_datetime(df[time_col], errors="coerce")
            if df[time_col].dt.tz is not None:
                df[time_col] = df[time_col].dt.tz_convert("UTC").dt.tz_localize(None)
            if start_ts is not None:
                df = df[df[time_col] >= start_ts]
            if end_ts is not None:
                df = df[df[time_col] <= end_ts]
        elif "year" in df.columns:
            if start_ts is not None:
                df = df[df["year"] >= start_ts.year]
            if end_ts is not None:
                df = df[df["year"] <= end_ts.year]

        return df
    except Exception:
        return df


def safe_float(row, col, default=None):
    """Safely read optional float field from a row dict-like object."""
    import pandas as pd

    val = row.get(col)
    return float(val) if pd.notna(val) else default


def safe_int(row, col, default=None):
    """Safely read optional int field from a row dict-like object."""
    import pandas as pd

    val = row.get(col)
    return int(val) if pd.notna(val) else default


def safe_str(row, col, default=""):
    """Safely read optional string field from a row dict-like object."""
    import pandas as pd

    val = row.get(col)
    return str(val) if pd.notna(val) else default


def safe_bool(row, col, default=False):
    """Safely read optional bool field from a row dict-like object."""
    import pandas as pd

    val = row.get(col)
    return bool(val) if pd.notna(val) else default


def add_display_lifecycle_properties(row, props: dict) -> dict:
    """Copy prepared presentation timing into a GeoJSON feature payload.

    These fields are authored during source preparation. Routes only serialize
    them; the browser must not recreate them from an event-type heuristic.
    """
    import pandas as pd

    for field in DISPLAY_LIFECYCLE_FIELDS:
        value = row.get(field)
        if value is None or pd.isna(value):
            continue
        props[field] = value.isoformat() if hasattr(value, "isoformat") else value.item() if hasattr(value, "item") else value
    return props


def build_geojson_features(df, property_builders: dict, lat_col: str = "latitude", lon_col: str = "longitude"):
    """Build GeoJSON point features from a DataFrame."""
    if lat_col == "latitude" and lat_col not in df.columns and "source_lat" in df.columns:
        lat_col = "source_lat"
    if lon_col == "longitude" and lon_col not in df.columns and "source_lon" in df.columns:
        lon_col = "source_lon"
    if df.empty or lat_col not in df.columns or lon_col not in df.columns:
        return []
    valid_mask = df[lat_col].notna() & df[lon_col].notna()
    valid_df = df[valid_mask]

    if valid_df.empty:
        return []

    records = valid_df.to_dict("records")

    features = []
    for row in records:
        props = {name: builder(row) for name, builder in property_builders.items()}
        add_display_lifecycle_properties(row, props)
        features.append(
            {
                "type": "Feature",
                "geometry": {
                    "type": "Point",
                    "coordinates": [float(row[lon_col]), float(row[lat_col])],
                },
                "properties": props,
            }
        )

    return features


# Hazard-specific feature properties; all use the shared serializer above.
def get_earthquake_property_builders():
    """Return property builders dict for earthquake GeoJSON features."""
    return {
        "event_id": lambda r: r.get("event_id", ""),
        "source_event_id": lambda r: r.get("source_event_id"),
        "source_id": lambda r: r.get("source_id"),
        "magnitude": lambda r: safe_float(r, "magnitude"),
        "depth_km": lambda r: safe_float(r, "depth_km"),
        "felt_radius_km": lambda r: safe_float(r, "felt_radius_km", 0),
        "damage_radius_km": lambda r: safe_float(r, "damage_radius_km", 0),
        "place": lambda r: r.get("place", ""),
        "time": lambda r: safe_str(r, "timestamp", None),
        "timestamp": lambda r: safe_str(r, "timestamp", None),
        "year": lambda r: safe_int(r, "year"),
        "loc_id": lambda r: r.get("loc_id", ""),
        "latitude": lambda r: safe_float(r, "latitude", safe_float(r, "source_lat")),
        "longitude": lambda r: safe_float(r, "longitude", safe_float(r, "source_lon")),
        "mainshock_id": lambda r: r.get("mainshock_id") if r.get("mainshock_id") else None,
        "sequence_id": lambda r: r.get("sequence_id") if r.get("sequence_id") else None,
    }


def get_tsunami_property_builders():
    """Return property builders dict for tsunami source event GeoJSON features."""
    return {
        "event_id": lambda r: r.get("event_id", ""),
        "source_event_id": lambda r: r.get("source_event_id"),
        "source_id": lambda r: r.get("source_id"),
        "year": lambda r: safe_int(r, "year"),
        "timestamp": lambda r: safe_str(r, "timestamp", None),
        "country": lambda r: r.get("country", ""),
        "location": lambda r: safe_str(r, "location", None),
        "cause": lambda r: r.get("cause", ""),
        "cause_code": lambda r: safe_int(r, "cause_code"),
        "eq_magnitude": lambda r: safe_float(r, "eq_magnitude"),
        "max_water_height_m": lambda r: safe_float(r, "max_water_height_m"),
        "intensity": lambda r: safe_float(r, "intensity"),
        "runup_count": lambda r: safe_int(r, "runup_count", 0),
        "deaths": lambda r: safe_int(r, "deaths"),
        "damage_millions": lambda r: safe_float(r, "damage_millions"),
        "loc_id": lambda r: r.get("loc_id", ""),
        # ``loc_id`` above is the one geometry-spine key. These generic
        # provenance fields explain its point-in-polygon derivation without
        # introducing a second marine-specific location namespace.
        "geometry_assignment_kind": lambda r: safe_str(r, "geometry_assignment_kind", None),
        "geometry_family": lambda r: safe_str(r, "geometry_family", None),
        "geometry_bank": lambda r: safe_str(r, "geometry_bank", None),
        "geometry_candidate_count": lambda r: safe_int(r, "geometry_candidate_count"),
        "physical_surface": lambda r: safe_str(r, "physical_surface", None),
        "latitude": lambda r: safe_float(r, "latitude", safe_float(r, "source_lat")),
        "longitude": lambda r: safe_float(r, "longitude", safe_float(r, "source_lon")),
        "is_source": lambda r: True,
    }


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
        "latitude": lambda r: safe_float(r, "latitude", safe_float(r, "source_lat")),
        "longitude": lambda r: safe_float(r, "longitude", safe_float(r, "source_lon")),
        "intensity": lambda r: min(5, 1 + math.log10(max(1, safe_int(r, "deaths", 0) or 1))),
        "felt_radius_km": lambda r: 5 + 5 * min(5, math.log10(max(1, safe_int(r, "deaths", 0) or 1))),
        "damage_radius_km": lambda r: 2 + 3 * min(5, math.log10(max(1, safe_int(r, "deaths", 0) or 1))),
    }


def get_eruption_property_builders():
    """Return property builders dict for volcanic eruption GeoJSON features."""
    return {
        "event_id": lambda r: r.get("event_id", ""),
        "source_event_id": lambda r: r.get("source_event_id"),
        "source_id": lambda r: r.get("source_id"),
        "eruption_id": lambda r: safe_int(r, "eruption_id"),
        "volcano_name": lambda r: r.get("volcano_name", ""),
        "volcano_number": lambda r: r.get("volcano_number"),
        "VEI": lambda r: safe_int(r, "vei", safe_int(r, "VEI", safe_int(r, "vei_max"))),
        "felt_radius_km": lambda r: safe_float(r, "felt_radius_km", 10.0),
        "damage_radius_km": lambda r: safe_float(r, "damage_radius_km", 3.0),
        "activity_type": lambda r: r.get("activity_type", ""),
        "activity_area": lambda r: safe_str(r, "activity_area", None),
        "year": lambda r: safe_int(r, "year"),
        "end_year": lambda r: safe_int(r, "end_year"),
        "timestamp": lambda r: safe_str(r, "timestamp", None),
        "end_timestamp": lambda r: safe_str(r, "end_timestamp", None),
        "duration_days": lambda r: safe_float(r, "duration_days"),
        "is_ongoing": lambda r: safe_bool(r, "is_ongoing", False),
        "loc_id": lambda r: r.get("loc_id", ""),
        "latitude": lambda r: safe_float(r, "latitude", safe_float(r, "source_lat")),
        "longitude": lambda r: safe_float(r, "longitude", safe_float(r, "source_lon")),
    }
