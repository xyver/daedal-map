"""Resolve archived alert point targets from local admitted boundary editions."""

from __future__ import annotations

import logging
import re

from duckdb import Error as DuckDBError

_ZONE_FAMILY = "weather_zone"
_ZONE_ID = re.compile(r"USA-NWSZ-[A-Z]{2}Z[0-9]{3}")
_COUNTY_ID = re.compile(r"USA-[A-Z]{2}-[0-9]{3}")
_LOG = logging.getLogger(__name__)


def _covers_period(start, end, first, last):
    return bool(start and start <= first and (not end or last < end))


def _forecast_zones(point, first, last):
    from .family_point_resolution import resolve_family_points
    from .geometry_catalog import load_geometry_catalog
    from .selected_family_query import resolve_routed_family_points, selected_family_point_route

    route = selected_family_point_route("USA", _ZONE_FAMILY)
    if route and route.supports_as_of:
        dated = resolve_routed_family_points(route, _ZONE_FAMILY, [point], as_of=first)[0]
        zones = [row for row in dated["matches"] if _ZONE_ID.fullmatch(row["loc_id"])]
        if zones and all(_covers_period(row.get("valid_from"), row.get("valid_to"), first, last)
                         for row in zones):
            return [dict(row, boundary_basis="dated_edition") for row in zones]

    current = resolve_family_points("USA", [_ZONE_FAMILY], [point])[0][_ZONE_FAMILY]
    zones = [row for row in current["matches"] if _ZONE_ID.fullmatch(row["loc_id"])]
    if not zones:
        return []
    snapshots = {row["source_release_id"]: row for row in load_geometry_catalog().get("family_edition_index", [])
                 if row.get("scope_id") == "USA" and row.get("family_id") == _ZONE_FAMILY
                 and row.get("publication_status") in {"published", "approved_for_publication"}
                 and row.get("source_release_id")}
    for row in zones:
        snapshot = snapshots.get(row.get("source_edition")) or {}
        row.setdefault("source_evidence_url", snapshot.get("source_reference_url"))
        row.setdefault("source_product", snapshot.get("source_product"))
    return [dict(row, boundary_basis="current_boundary_comparison") for row in zones]


def _county_match(result):
    if not result or result.get("error"):
        return None
    review = result.get("geometry_review") or {}
    if any(conflict.get("admin_level") == "admin_2" for conflict in review.get("conflicts", [])):
        return None
    return next((row for row in result["stack"] if row["admin_level"] == 2
                 and not row.get("identity_only") and _COUNTY_ID.fullmatch(row["loc_id"])), None)


def _counties(point, first, last):
    from .admin_spine_query import resolve_point
    from .temporal_admin_point_query import resolve_points

    try:
        dated = _county_match(resolve_points("USA", [point], as_of=first)[0])
    except (OSError, ValueError, KeyError, DuckDBError):
        dated = None
        _LOG.debug("Dated county point lookup unavailable", exc_info=True)
    if dated:
        edition = dated["source_edition"]
        if _covers_period(edition.get("selection_start"), edition.get("selection_end_exclusive"), first, last):
            return [dict(dated, boundary_basis="dated_edition",
                         source_evidence_url=edition.get("source_evidence_url"))]

    current = resolve_point("USA", point["lon"], point["lat"], target_admin_level=2)
    county = _county_match(current)
    if not county:
        return []
    year = (current.get("selected_source_years") or {}).get("2")
    return [dict(county, source_year=int(year) if year else None,
                 boundary_basis="current_boundary_comparison")]


def resolve_point_areas(point, lo, hi):
    """Return exact boundary matches and identify unavailable area types."""
    first, last = lo.date().isoformat(), hi.date().isoformat()
    matches, unavailable = [], []
    for kind, lookup in (("forecast_zone", _forecast_zones), ("county", _counties)):
        try:
            rows = lookup(point, first, last)
        except (OSError, ValueError, KeyError, DuckDBError):
            _LOG.warning("NWS point %s lookup unavailable", kind, exc_info=True)
            rows = []
        # The normal archive place limit bounds the spatial join even if a
        # geometry bank has overlapping or duplicate records at the point.
        rows = list({row["loc_id"]: row for row in rows}.values())
        if not rows or len(matches) + len(rows) > 25:
            unavailable.append(kind)
            continue
        matches.extend({"kind": kind, **{key: row[key] for key in (
            "loc_id", "name", "boundary_basis", "source_year", "source_edition",
            "source_product", "source_evidence_url",
        ) if row.get(key) is not None}} for row in rows)
    return matches, unavailable
