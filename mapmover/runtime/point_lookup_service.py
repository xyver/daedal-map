"""Shared single-point request and resolution flow for HTTP transports."""

from __future__ import annotations

from typing import Any

from mapmover.geometry_handlers import resolve_points_to_locations
from mapmover.point_bulk_policy import point_lookup_request_options


def resolve_single_point(body: dict[str, Any]) -> tuple[dict | None, dict[str, Any], dict | None]:
    """Return result, normalized options, and a request error if present."""
    lon, lat = body.get("lon"), body.get("lat")
    if lon is None or lat is None:
        return None, {}, {"code": "missing_coordinates", "message": "lon and lat are required"}
    options, error = point_lookup_request_options(body)
    if error is not None:
        return None, options, error
    results = resolve_points_to_locations(
        [{"lon": lon, "lat": lat}],
        include_geometry=False,
        **{key: options[key] for key in (
            "target_admin_level", "max_admin_level", "country_scope",
            "admin_1_scope", "shallow_banks_only",
        )},
    )
    return (results[0] if results else {"error": "point did not resolve"}), options, None
