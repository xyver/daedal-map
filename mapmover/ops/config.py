"""Ops config."""

from __future__ import annotations

import os
from pathlib import Path
from mapmover.foundation_helpers import REFERENCE_DIR


PRIVATE_ROOT = Path(__file__).resolve().parents[3] / "county-map-private"


CURRENCY_MAP_PATH = REFERENCE_DIR / "country_currency_map.csv"


def _bounded_float_env(name: str, default: float, minimum: float) -> float:
    try:
        return max(minimum, float(os.environ.get(name, str(default))))
    except (TypeError, ValueError):
        return default


LIVE_STATE_SNAPSHOT_TTL_SECONDS = _bounded_float_env(
    "OPS_SNAPSHOT_CACHE_TTL_SECONDS", 300.0, 60.0
)


LIVE_STATE_HISTORY_TTL_SECONDS = 60.0


DEFAULT_OPS_HISTORY_RETENTION_HOURS = 72


DEFAULT_OPS_HISTORY_DISPLAY_HOURS = 72


DEFAULT_OPS_LIVE_STATE_BASE_URL = "https://daedalmap.com"


HURRICANE_LIVE_FEED = "hurricanes_live"


WILDFIRE_LIVE_FEED = "wildfires"


WILDFIRE_OPS_COLLECTORS = ("wildfires_us_nifc", "wildfires_can_cwfis")


WILDFIRE_COLLECTOR_ISO3 = {
    "wildfires_us_nifc": "USA",
    "wildfires_can_cwfis": "CAN",
}


HURRICANE_LEGACY_OPS_FEED = "hurricanes"


HURRICANE_OPS_COLLECTORS = ("tc_nhc", "tc_gdacs", "tc_jtwc", "tc_jma")


# A 50 km² default keeps the combined North American live fire snapshot quick
# enough to be a dependable Ops overlay. Chat can still explicitly request a
# lower cutoff or all fires; detailed perimeters are fetched separately for a
# settled close viewport.
WILDFIRE_DEFAULT_MIN_AREA_KM2 = 50.0


# The live source perimeters are authoritative, but several incidents contain
# hundreds of thousands of vertices.  Sending those raw shapes to every Ops
# page load made a normal wildfire report exceed 40 MB.  Keep an honestly
# shaped, map-scale outline while reserving source-native detail for the
# collector/archive and event drill-down paths.
WILDFIRE_MAP_MAX_PERIMETER_POSITIONS = 240


HURRICANE_SOURCE_PRIORITY = {"NHC": 50, "JTWC": 40, "JMA": 35, "GDACS": 10}


# The advisory authority varies by basin.  GDACS deliberately remains context
# only: it may identify an event, but it never wins an observed/forecast track
# while a warning centre has a usable advisory.
HURRICANE_BASIN_SOURCE_PRIORITY = {
    "AL": {"NHC": 70, "JTWC": 35, "JMA": 20, "GDACS": 10},
    "EP": {"NHC": 70, "JTWC": 35, "JMA": 20, "GDACS": 10},
    "CP": {"NHC": 70, "JTWC": 40, "JMA": 20, "GDACS": 10},
    "WP": {"JMA": 70, "JTWC": 65, "NHC": 20, "GDACS": 10},
    "IO": {"JTWC": 70, "JMA": 25, "NHC": 20, "GDACS": 10},
    "SH": {"JTWC": 70, "JMA": 30, "NHC": 20, "GDACS": 10},
}


# A current source is authoritative while its advisory is still reasonably
# current.  Beyond this window, a basin-overlapping warning centre may take
# over the live marker/forecast until the primary source resumes.
HURRICANE_AUTHORITY_FALLBACK_MAX_AGE_HOURS = 6


# Observed tracks are intentionally composited at this cadence.  It matches
# the native 3–6h advisory cadence, collapses repeated poll copies, and lets
# a fallback fill a genuine primary-source gap without creating zigzags.
HURRICANE_TRACK_SLOT_HOURS = 3


HURRICANE_ACTIVE_FIX_MAX_AGE_HOURS = 18


HURRICANE_SOURCE_PAGES = {
    "NHC": "https://www.nhc.noaa.gov/cyclones/",
    "GDACS": "https://www.gdacs.org/",
    "JTWC": "https://www.metoc.navy.mil/jtwc/jtwc.html",
    "JMA": "https://www.data.jma.go.jp/multi/cyclone/index.html?lang=en",
}


HURRICANE_SOURCE_LABELS = {
    "NHC": "National Hurricane Center",
    "GDACS": "GDACS Tropical Cyclone Alerts",
    "JTWC": "Joint Typhoon Warning Center",
    "JMA": "Japan Meteorological Agency",
}


# Live-track colour is an identity property, not an advisory property.  A
# warning centre can revise intensity/category between retained snapshots;
# changing the visual identity of the same storm while an operator scrubs the
# timeline makes a continuous track look like a different event.  Keep a
# small, high-contrast deterministic palette so every feature for one storm
# (observed line, current fix, forecast, and hover geometry) has one colour.
HURRICANE_STORM_COLORS = (
    "#35d0ff", "#ffcf5c", "#ff6f91", "#a78bfa",
    "#44d7a8", "#ff9f5c", "#60a5fa", "#f472b6",
)


HURRICANE_PLACEHOLDER_NAMES = {
    "unnamed", "invest", "tropical depression", "tropical storm",
    "one", "two", "three", "four", "five", "six", "seven", "eight",
    "nine", "ten", "eleven", "twelve", "thirteen", "fourteen",
    "fifteen", "sixteen", "seventeen", "eighteen", "nineteen", "twenty",
}


USGS_FDSN_EVENT_URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"


FEED_ALIASES = {
    "earthquakes": ("earthquake", "earthquakes", "quake", "quakes", "seismic"),
    "currency": ("currency", "currencies", "fx", "exchange rate", "exchange rates", "usd"),
    "tsunamis": ("tsunami", "tsunamis", "runup", "runups"),
    "volcanoes": ("volcano", "volcanoes", "eruption", "eruptions", "vei"),
    WILDFIRE_LIVE_FEED: ("wildfire", "wildfires", "fire", "fires", "nifc", "cwfis"),
    HURRICANE_LIVE_FEED: ("hurricane", "hurricanes", "storm", "storms", "cyclone", "typhoon"),
    "usa_nws_alerts": ("nws", "nws alerts", "weather alert", "weather alerts", "warning", "warnings", "alert", "alerts"),
    "noaa_swpc": ("space weather", "space weather alerts", "geomagnetic", "solar storm", "radio blackout"),
    "noaa_aurora": ("aurora", "aurora conditions", "northern lights"),
    "era5_land_temperature": (
        "land temperature", "land-air temperature", "air temperature",
        "temperature anomaly", "temperature anomalies", "2m temperature",
    ),
    "cams_air_quality": ("air quality", "air pollution", "cams air quality", "particulate matter"),
    "noaa_ndbc": ("buoy", "buoys", "ocean buoy", "marine buoy", "ndbc"),
    "ocean_sst": ("sea surface temperature", "ocean temperature", "ocean sst", "sst"),
}


COUNT_QUERY_PATTERNS = (
    r"\bhow many\b",
    r"\bnumber of\b",
    r"\bcount of\b",
    r"\bcount\b",
)


MAP_FOCUS_PATTERNS = (
    r"\bshow me\b",
    r"\bshow them\b",
    r"\bshow those\b",
    r"\bshow it\b",
    r"\btake me to\b",
    r"\bzoom to\b",
    r"\bgo to\b",
    r"\bmap them\b",
    r"\bmap those\b",
    r"\bmap it\b",
    r"\bput them on the map\b",
    r"\bput those on the map\b",
    r"\blocate\b",
    r"\bwhere is\b",
)


SINGULAR_FOCUS_PATTERNS = (
    r"\bshow it\b",
    r"\bshow that\b",
    r"\bshow this\b",
    r"\bmap it\b",
    r"\bmap that\b",
    r"\bmap this\b",
    r"\bshow the biggest\b",
    r"\bshow the largest\b",
    r"\bshow the strongest\b",
    r"\bshow the worst\b",
    r"\bshow the highest\b",
    r"\bshow the lowest\b",
    r"\bshow the smallest\b",
    r"\bshow the one\b",
    r"\bmap the biggest\b",
    r"\bmap the largest\b",
    r"\bmap the strongest\b",
    r"\bmap the worst\b",
    r"\bmap the highest\b",
    r"\bmap the lowest\b",
    r"\bmap the smallest\b",
    r"\bmap the one\b",
)


SUPERLATIVE_PATTERNS = (
    r"\bbiggest\b",
    r"\blargest\b",
    r"\bsmallest\b",
    r"\bworst\b",
    r"\bstrongest\b",
    r"\bhighest\b",
    r"\blowest\b",
    r"\bmost severe\b",
    r"\bleast severe\b",
)


AREA_IMPACT_PATTERNS = (
    r"\baffect(?:ing|ed|s)?\b",
    r"\bnear(?:by)?\b",
    r"\bclose to\b",
    r"\baround\b",
    r"\bin this area\b",
    r"\bin that area\b",
    r"\bin my area\b",
    r"\bfrom here\b",
    r"\bhere\b",
)


FEED_FOCUS_SPECS = {
    WILDFIRE_LIVE_FEED: {
        "metric_keys": ("area_km2", "burned_acres"),
        "label": "wildfire",
        "id_keys": ("event_id", "incident_id", "fire_name"),
    },
    "earthquakes": {
        "metric_keys": ("magnitude",),
        "label": "earthquake",
        "id_keys": ("event_id",),
    },
    "tsunamis": {
        "metric_keys": ("max_water_height_m", "runup_m", "eq_magnitude"),
        "label": "tsunami event",
        "id_keys": ("event_id",),
    },
    "volcanoes": {
        "metric_keys": ("VEI", "vei"),
        "label": "volcano event",
        "id_keys": ("event_id", "volcano_name"),
    },
    HURRICANE_LIVE_FEED: {
        "metric_keys": ("max_category", "category", "max_wind_kt"),
        "label": "storm",
        "id_keys": ("storm_id", "name"),
    },
}


FEED_HISTORY_METRIC_ALIASES = {
    "earthquakes": {
        "metric_keys": ("magnitude",),
        "aliases": ("magnitude", "mag", "m"),
        "label": "magnitude",
    },
    "tsunamis": {
        "metric_keys": ("max_water_height_m", "runup_m", "eq_magnitude"),
        "aliases": ("runup", "height", "water height", "magnitude", "mag"),
        "label": "severity",
    },
    "volcanoes": {
        "metric_keys": ("VEI", "vei"),
        "aliases": ("vei",),
        "label": "VEI",
    },
    WILDFIRE_LIVE_FEED: {
        "metric_keys": ("area_km2", "burned_acres"),
        "aliases": ("area", "area km2", "acres", "burned acres"),
        "label": "size",
    },
}


OPS_DEFAULT_LOAD_SNAPSHOT = "snapshot"


OPS_DEFAULT_LOAD_HISTORY = "history"


OPS_DEFAULT_LOAD_VALUES = {OPS_DEFAULT_LOAD_SNAPSHOT, OPS_DEFAULT_LOAD_HISTORY}


DEEP_HISTORY_PATTERNS = (
    r"\bchange\b",
    r"\bchanged\b",
    r"\bchanges\b",
    r"\bhistory\b",
    r"\bhistorical\b",
    r"\btrend\b",
    r"\btrends\b",
    r"\btimeline\b",
    r"\bsince\b",
    r"\bprevious\b",
    r"\bearlier\b",
    r"\bbefore\b",
    r"\bhow has\b",
    r"\bwhat changed\b",
    r"\blast\s+\d+",
    r"\bpast\s+\d+",
    r"\btoday\b",
    r"\byesterday\b",
    r"\bintensif",
    r"\bworsen",
    r"\bimprov",
    r"\bgrow",
    r"\bgrew\b",
    r"\bdecrease\b",
    r"\bincrease\b",
)
