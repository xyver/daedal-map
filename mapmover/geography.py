"""
Geography and regional grouping functions.
Handles country codes, region lookups, and coordinate fallbacks.
"""

import logging
from .runtime.geography_reference import (
    load_capital_coordinates_by_iso3,
    load_conversions as load_conversions_impl,
    load_iso_codes as load_iso_codes_impl,
)

# Compatibility alias backed by the shared runtime loader.
CONVERSIONS_DATA = load_conversions_impl() or {}

logger = logging.getLogger("mapmover")


def load_conversions():
    """Load conversions.json through the shared runtime loader path."""
    global CONVERSIONS_DATA
    try:
        CONVERSIONS_DATA = load_conversions_impl() or {}
        logger.debug(
            "Loaded conversions.json with %d regional groupings",
            len(CONVERSIONS_DATA.get("regional_groupings", {})),
        )
    except Exception as e:
        logger.warning("Failed to load conversions.json: %s", e)
        CONVERSIONS_DATA = {}
    return CONVERSIONS_DATA


def get_conversions_data():
    """Get conversions data through the shared runtime loader path."""
    global CONVERSIONS_DATA
    CONVERSIONS_DATA = load_conversions_impl() or {}
    return CONVERSIONS_DATA


def load_iso_codes():
    """Load ISO codes through the shared runtime loader path."""
    data = load_iso_codes_impl()
    if isinstance(data, dict):
        logger.debug("Loaded iso_codes.json with %d countries", len(data.get("iso3_to_name", {})))
        return data
    logger.warning("iso_codes.json not found")
    return {}


def get_iso_codes():
    """Get ISO codes through the shared runtime loader path."""
    return load_iso_codes()


def get_country_names_from_codes(country_codes):
    """Convert ISO 3-letter codes to country names."""
    iso_data = get_iso_codes()
    iso3_to_name = iso_data.get('iso3_to_name', {})

    names = []
    for code in country_codes:
        if code in iso3_to_name:
            names.append(iso3_to_name[code])
        else:
            names.append(code)  # Fallback to code if not found
    return names


def get_fallback_coordinates(country_code, log_missing=True):
    """
    Get fallback coordinates for countries missing from the shared world
    bootstrap geometry layer.
    First checks Populated Places capitals, then conversions.json fallback.
    Returns (lat, lon) tuple or None if not found.

    Args:
        country_code: ISO-3 country code
        log_missing: If True, log missing places to the hosted control plane for tracking
    """
    if not country_code:
        return None

    # 1. First try the shared runtime capital-coordinate spine
    capitals = load_capital_coordinates_by_iso3()
    if country_code in capitals:
        cap = capitals[country_code]
        if cap.get('lat') and cap.get('lon'):
            return (cap['lat'], cap['lon'])

    # 2. Fall back to conversions.json (only 3 countries: COK, NIU, NRU)
    limited_geom = get_conversions_data().get('limited_geometry_countries', {})
    coords_data = limited_geom.get('fallback_coordinates', {})

    if country_code in coords_data:
        coords = coords_data[country_code].get('coords')
        if coords and len(coords) == 2:
            # coords is [lon, lat] format (GeoJSON standard)
            return (coords[1], coords[0])  # Return as (lat, lon)

    # 3. Not found anywhere - log to the hosted control plane if enabled
    if log_missing:
        try:
            from .logging_analytics import log_data_quality_issue_to_cloud

            log_data_quality_issue_to_cloud(
                issue_type="missing_geometry",
                name=country_code,
                metadata={"source": "get_fallback_coordinates"},
            )
        except Exception as e:
            logging.debug(f"Could not log missing geometry: {e}")

    return None


