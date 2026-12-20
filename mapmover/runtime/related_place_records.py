"""Group spatially verified alternate records without conflating distinct areas."""

import logging

from .selected_family_query import _exact_shapes, _selected_shape_path

logger = logging.getLogger(__name__)


def _related(current, other, role):
    if current.is_empty or other.is_empty or not current.is_valid or not other.is_valid:
        return False
    if current.geom_type not in {"Polygon", "MultiPolygon"}:
        return False
    if role == "point":
        return other.geom_type in {"Point", "MultiPoint"} and current.covers(other)
    if role == "earlier_area" and other.geom_type in {"Polygon", "MultiPolygon"}:
        return current.intersection(other).area >= 0.99 * current.union(other).area
    return False


def group_place_records(catalog, country, candidates, sources):
    """Keep all candidates when proof is unavailable, ambiguous or too expensive."""
    if not sources or not 2 <= len(candidates) <= 8:
        return candidates
    records = []
    for row in candidates:
        spec = sources.get(str(row.get("source_vintage")))
        if spec and row["family"] == "place_or_municipality" and row["name_match_strength"] == "exact":
            records.append((row, spec))
    current = [(r, s) for r, s in records if s["role"] == "current_area"]
    if len(current) != 1 or len(records) < 2:
        return candidates
    primary, _ = current[0]
    if any(r["name"].casefold() != primary["name"].casefold() for r, _ in records):
        return candidates
    shapes = {}
    try:
        for row, spec in records:
            bank = next((b for b in catalog["geometry_banks"] if b.get("scope") == country
                         and b.get("family_id") == row["family"] and b.get("bank_id") == spec["bank_id"]
                         and b.get("geometry_sha256") == spec["geometry_sha256"]), None)
            if not bank:
                return candidates
            path = _selected_shape_path(catalog, country, row["family"], {
                "bank_id": bank["bank_id"], "shape_path": bank["geometry_path"],
                "shape_sha256": spec["geometry_sha256"],
            })
            if not path:
                return candidates
            key = row["loc_id"], spec["source_release"]
            shapes[key[0]] = _exact_shapes(path, [{"loc_id": key[0], "source_edition": key[1]}],
                                           "source_release")[key]
        related = [{"loc_id": r["loc_id"], "source_vintage": r["source_vintage"],
                    "relationship": "contained_gazetteer_point" if spec["role"] == "point"
                                    else "overlapping_earlier_boundary"}
                   for r, spec in records if r is not primary
                   and _related(shapes[primary["loc_id"]], shapes[r["loc_id"]], spec["role"])]
    except Exception:
        logger.warning("Could not compare selected place geometries for %s", country, exc_info=True)
        return candidates
    if not related:
        return candidates
    grouped = {r["loc_id"] for r in related}
    return [dict(row, related_records=related) if row is primary else row
            for row in candidates if row["loc_id"] not in grouped]
